import datetime
from pathlib import Path

import numpy as np
import pytest
import rasterio

from fetcheo.downloaders.apn_acoustic_survey import APNAcousticSurveyDownloader
from fetcheo.loader import DOWNLOADER_DICT


TEST_POLYGON = {
    "type": "Polygon",
    "coordinates": [
        [
            [16.0, 69.7],
            [17.4, 69.7],
            [17.4, 70.4],
            [16.0, 70.4],
            [16.0, 69.7],
        ]
    ],
}

SAMPLE_CSV = """survey,year,region_name,datetime_UTC,latitude_dd,longitude_dd,layer_depth_min_m,layer_depth_max_m,layer_depth_mean_m,acoustic_density_dB,acoustic_biomass_m2nmi2,flag,note
Migratory Crossroads,2024,D20240514-T151449_reg1,2024-05-14T15:08:52Z,69.75147,17.28497,15.6,55.57,31.47,-68.98,161.17,0,NA
Migratory Crossroads,2024,D20240514-T151449_reg2,2024-05-14T15:08:52Z,69.75147,17.28497,53.43,65.75,58.68,-72.96,13.83,0,NA
Migratory Crossroads,2024,D20240514-T154448_reg1,2024-05-14T15:38:51Z,69.75098,17.29796,16.17,88.49,43.31,-69.99,251.53,0,NA
Migratory Crossroads,2024,D20240514-T161450_reg1,2024-05-14T16:08:53Z,69.74763,17.29565,13.53,83.67,40.93,-68.66,298.67,1,flagged
Migratory Crossroads,2024,D20240515-T001450_reg1,2024-05-15T00:08:53Z,69.82696,16.96803,27.55,78.04,46.35,-70.76,88.02,0,NA
Migratory Crossroads,2024,D20240516-T101450_reg1,2024-05-16T10:08:53Z,70.2947,17.02783,10.67,17.75,13.78,-69.33,21.84,0,NA
"""


def _write_sample_csv(path, content=SAMPLE_CSV):
    path.write_text(content, encoding="utf-8")
    return path


def test_constructor_validation():
    with pytest.raises(ValueError, match="resolution_deg"):
        APNAcousticSurveyDownloader(resolution_deg=0)
    with pytest.raises(ValueError, match="temporal_resolution"):
        APNAcousticSurveyDownloader(temporal_resolution="hourly")
    with pytest.raises(ValueError, match="aggregation"):
        APNAcousticSurveyDownloader(aggregation="mode")
    with pytest.raises(ValueError, match="At least one variable"):
        APNAcousticSurveyDownloader(variables=[])


def test_registered_in_downloader_dict():
    assert "apn_acoustic_survey" in DOWNLOADER_DICT
    assert DOWNLOADER_DICT["apn_acoustic_survey"].endswith("APNAcousticSurveyDownloader")


def test_fetch_two_step_echogram_aggregation_nan_fill_and_depth_metadata(tmp_path: Path):
    csv_path = _write_sample_csv(tmp_path / "acoustics.csv")
    output_dir = tmp_path / "output"
    downloader = APNAcousticSurveyDownloader(
        local_csv_path=csv_path,
        resolution_deg=0.01,
        temporal_resolution="daily",
    )

    assert downloader.frequency == "daily"

    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(
            datetime.datetime(2024, 5, 14, 0, 0),
            datetime.datetime(2024, 5, 15, 23, 59, 59),
        ),
        output_dir=output_dir,
        show_progress=False,
    )

    # 2 days x 3 default variables (biomass, density, layer_depth_mean_m) = 6 GeoTIFFs
    assert len(reports) == 6
    assert all(r.download_successful for r in reports)
    assert all(r.path.is_file() for r in reports)

    biomass_day1 = next(
        r
        for r in reports
        if r.variable_name == "acoustic_biomass_m2nmi2"
        and r.acquisition_time == datetime.datetime(2024, 5, 14)
    )
    density_day1 = next(
        r
        for r in reports
        if r.variable_name == "acoustic_density_dB"
        and r.acquisition_time == datetime.datetime(2024, 5, 14)
    )
    depth_day1 = next(
        r
        for r in reports
        if r.variable_name == "layer_depth_mean_m"
        and r.acquisition_time == datetime.datetime(2024, 5, 14)
    )

    # Flagged row excluded; reg1 + reg2 collapsed into 1 echogram + 1 other echogram = 2
    assert biomass_day1.metadata["observation_count"] == 2
    assert biomass_day1.metadata["layer_depth_min_m"] == pytest.approx(15.6)
    assert biomass_day1.metadata["layer_depth_max_m"] == pytest.approx(88.49)

    echo1_wmd = (31.47 * 161.17 + 58.68 * 13.83) / (161.17 + 13.83)
    expected_day1_wmd = (echo1_wmd * 175.0 + 43.31 * 251.53) / (175.0 + 251.53)
    assert biomass_day1.metadata["layer_depth_mean_m"] == pytest.approx(expected_day1_wmd, rel=1e-5)

    with rasterio.open(biomass_day1.path) as src:
        assert src.count == 1
        assert src.crs.to_string() == "EPSG:4326"
        assert src.compression.name.lower() == "deflate"
        assert np.isnan(src.nodata)
        assert src.descriptions == ("acoustic_biomass_m2nmi2",)
        tags = src.tags()
        assert tags["units"] == "m2/nmi2"
        assert float(tags["layer_depth_min_m"]) == pytest.approx(15.6)
        assert float(tags["layer_depth_max_m"]) == pytest.approx(88.49)
        assert float(tags["layer_depth_mean_m"]) == pytest.approx(expected_day1_wmd, rel=1e-4)

        data = src.read(1)
        # Pixel for echogram D20240514-T151449: reg1 (161.17) + reg2 (13.83) = 175.0
        row, col = src.index(17.28497, 69.75147)
        assert data[row, col] == pytest.approx(175.0, rel=1e-5)
        # Pixel for echogram D20240514-T154448: 251.53
        row2, col2 = src.index(17.29796, 69.75098)
        assert data[row2, col2] == pytest.approx(251.53, rel=1e-5)
        # Only 2 valid pixels; all unobserved pixels are NaN
        assert np.count_nonzero(np.isfinite(data)) == 2
        assert np.isnan(data[0, 0])

    with rasterio.open(density_day1.path) as src:
        data = src.read(1)
        row, col = src.index(17.28497, 69.75147)
        w1 = 55.57 - 15.6
        w2 = 65.75 - 53.43
        lin_avg = (w1 * 10.0 ** (-68.98 / 10.0) + w2 * 10.0 ** (-72.96 / 10.0)) / (w1 + w2)
        expected_db = 10.0 * np.log10(lin_avg)
        assert data[row, col] == pytest.approx(expected_db, rel=1e-5)

    with rasterio.open(depth_day1.path) as src:
        data = src.read(1)
        row, col = src.index(17.28497, 69.75147)
        assert data[row, col] == pytest.approx(echo1_wmd, rel=1e-5)


def test_multiple_echograms_in_same_pixel_are_averaged_not_summed(tmp_path: Path):
    csv_path = _write_sample_csv(tmp_path / "acoustics.csv")
    # Coarse 0.1 deg grid puts both May 14 echograms (175.0 and 251.53) in one pixel.
    downloader = APNAcousticSurveyDownloader(
        local_csv_path=csv_path,
        variables=["acoustic_biomass_m2nmi2"],
        resolution_deg=0.1,
    )

    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(
            datetime.datetime(2024, 5, 14, 0, 0),
            datetime.datetime(2024, 5, 14, 23, 59, 59),
        ),
        output_dir=tmp_path / "output",
        show_progress=False,
    )

    assert len(reports) == 1
    with rasterio.open(reports[0].path) as src:
        data = src.read(1)
        row, col = src.index(17.28497, 69.75147)
        assert data[row, col] == pytest.approx((175.0 + 251.53) / 2.0, rel=1e-5)


def test_raw_row_mode_arithmetic_db_zero_fill_and_all_flags(tmp_path: Path):
    csv_path = _write_sample_csv(tmp_path / "acoustics.csv")
    downloader = APNAcousticSurveyDownloader(
        local_csv_path=csv_path,
        variables=["acoustic_density_dB"],
        resolution_deg=0.01,
        aggregate_echogram_regions=False,
        linear_db_mean=False,
        valid_flags=None,
        fill_value=0.0,
    )

    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(
            datetime.datetime(2024, 5, 14, 0, 0),
            datetime.datetime(2024, 5, 14, 23, 59, 59),
        ),
        output_dir=tmp_path / "output",
        show_progress=False,
    )

    assert len(reports) == 1
    assert reports[0].metadata["observation_count"] == 4
    with rasterio.open(reports[0].path) as src:
        assert src.nodata == 0.0
        data = src.read(1)
        row, col = src.index(17.28497, 69.75147)
        assert data[row, col] == pytest.approx((-68.98 + -72.96) / 2.0, rel=1e-5)
        assert data[0, 0] == 0.0


def test_temporal_resolution_all_and_monthly(tmp_path: Path):
    csv_path = _write_sample_csv(tmp_path / "acoustics.csv")
    time_frame = (
        datetime.datetime(2024, 5, 1, 0, 0),
        datetime.datetime(2024, 5, 31, 23, 59, 59),
    )

    for mode in ("monthly", "all"):
        downloader = APNAcousticSurveyDownloader(
            local_csv_path=csv_path,
            variables=["acoustic_biomass_m2nmi2"],
            temporal_resolution=mode,
        )
        reports = downloader.fetch(
            polygon=TEST_POLYGON,
            time_frame=time_frame,
            output_dir=tmp_path / f"out_{mode}",
            show_progress=False,
        )
        assert len(reports) == 1
        assert reports[0].download_successful
        # 4 distinct unflagged echograms across the 3 days
        assert reports[0].metadata["observation_count"] == 4


def test_fetch_reuses_cache_with_depth_metadata_and_invalidates_on_config_change(tmp_path: Path):
    csv_path = _write_sample_csv(tmp_path / "acoustics.csv")
    output_dir = tmp_path / "output"
    time_frame = (
        datetime.datetime(2024, 5, 14, 0, 0),
        datetime.datetime(2024, 5, 14, 23, 59, 59),
    )

    downloader = APNAcousticSurveyDownloader(
        local_csv_path=csv_path,
        variables=["acoustic_biomass_m2nmi2"],
        resolution_deg=0.01,
    )
    first = downloader.fetch(
        polygon=TEST_POLYGON, time_frame=time_frame, output_dir=output_dir, show_progress=False
    )
    first_mtime = first[0].path.stat().st_mtime_ns

    second = downloader.fetch(
        polygon=TEST_POLYGON, time_frame=time_frame, output_dir=output_dir, show_progress=False
    )
    assert second[0].metadata["cached"] is True
    assert second[0].metadata["layer_depth_min_m"] == pytest.approx(15.6)
    assert second[0].metadata["layer_depth_max_m"] == pytest.approx(88.49)
    assert second[0].path.stat().st_mtime_ns == first_mtime

    coarser = APNAcousticSurveyDownloader(
        local_csv_path=csv_path,
        variables=["acoustic_biomass_m2nmi2"],
        resolution_deg=0.05,
    )
    third = coarser.fetch(
        polygon=TEST_POLYGON, time_frame=time_frame, output_dir=output_dir, show_progress=False
    )
    assert third[0].metadata["cached"] is False
    assert third[0].path != first[0].path


def test_polygon_filters_observations_and_distinguishes_cache(tmp_path: Path):
    csv_path = _write_sample_csv(
        tmp_path / "acoustics.csv",
        """datetime_UTC,latitude_dd,longitude_dd,acoustic_biomass_m2nmi2,layer_depth_min_m,layer_depth_max_m
2024-05-14T12:00:00Z,0.25,0.25,10,1,2
2024-05-14T12:00:00Z,4,4,100,10,20
2024-05-14T12:00:00Z,1.5,1.5,1000,100,200
2024-05-14T12:00:00Z,5,3,20,3,4
""",
    )
    polygon = {
        "type": "Polygon",
        "coordinates": [
            [[0, 0], [8, 0], [8, 3], [3, 3], [3, 8], [0, 8], [0, 0]],
            [[0.5, 0.5], [2.5, 0.5], [2.5, 2.5], [0.5, 2.5], [0.5, 0.5]],
        ],
    }
    rectangle = {
        "type": "Polygon",
        "coordinates": [[[0, 0], [8, 0], [8, 8], [0, 8], [0, 0]]],
    }
    downloader = APNAcousticSurveyDownloader(
        local_csv_path=csv_path,
        variables=["acoustic_biomass_m2nmi2"],
        resolution_deg=0.5,
    )
    kwargs = {
        "time_frame": (datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 15)),
        "output_dir": tmp_path / "output",
        "show_progress": False,
    }
    report = downloader.fetch(polygon=polygon, **kwargs)[0]
    assert report.metadata["observation_count"] == 2
    assert report.metadata["layer_depth_min_m"] == 1
    assert report.metadata["layer_depth_max_m"] == 4
    with rasterio.open(report.path) as src:
        data = src.read(1)
        assert data[src.index(0.25, 0.25)] == 10
        assert data[src.index(3, 5)] == 20
        assert np.isnan(data[src.index(4, 4)])
        assert np.isnan(data[src.index(1.5, 1.5)])

    other = downloader.fetch(polygon=rectangle, **kwargs)[0]
    assert other.path != report.path
    assert other.metadata["observation_count"] == 4
    assert downloader.fetch(polygon=polygon, **kwargs)[0].metadata["cached"] is True


def test_polygon_mask_preserves_boundary_pixels_and_masks_holes(tmp_path: Path, monkeypatch):
    csv_path = _write_sample_csv(
        tmp_path / "acoustics.csv",
        "datetime_UTC,latitude_dd,longitude_dd,acoustic_biomass_m2nmi2\n"
        "2024-05-14T12:00:00Z,0.25,0.25,10\n"
        "2024-05-14T12:00:00Z,5,3,20\n",
    )
    polygon = {
        "type": "Polygon",
        "coordinates": [
            [[0, 0], [8, 0], [8, 3], [3, 3], [3, 8], [0, 8], [0, 0]],
            [[0.5, 0.5], [2.5, 0.5], [2.5, 2.5], [0.5, 2.5], [0.5, 0.5]],
        ],
    }
    downloader = APNAcousticSurveyDownloader(
        local_csv_path=csv_path,
        variables=["acoustic_biomass_m2nmi2"],
        resolution_deg=0.5,
        fill_value=-9999,
    )
    monkeypatch.setattr(
        downloader, "_rasterize_variable",
        lambda group, variable, west, north, width, height: (
            np.ones((height, width), dtype=np.float32), 1
        ),
    )
    report = downloader.fetch(
        polygon=polygon,
        time_frame=(datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 15)),
        output_dir=tmp_path / "output",
        show_progress=False,
    )[0]
    with rasterio.open(report.path) as src:
        data = src.read(1)
        assert data[src.index(0.25, 0.25)] == 1
        assert data[src.index(3, 5)] == 1
        assert data[src.index(4, 4)] == -9999
        assert data[src.index(1.5, 1.5)] == -9999


def test_collapsed_echogram_midpoint_on_grid_boundary_is_not_masked(tmp_path: Path):
    """Two regions on a grid-aligned polygon edge whose collapsed midpoint lands in a third boundary cell."""
    csv_path = _write_sample_csv(
        tmp_path / "acoustics.csv",
        "region_name,datetime_UTC,latitude_dd,longitude_dd,acoustic_biomass_m2nmi2\n"
        "E1_reg1,2024-05-14T12:00:00Z,4.0,3.0,10\n"
        "E1_reg2,2024-05-14T12:00:00Z,6.0,3.0,15\n",
    )
    polygon = {
        "type": "Polygon",
        "coordinates": [[[0, 0], [8, 0], [8, 3], [3, 3], [3, 8], [0, 8], [0, 0]]],
    }
    downloader = APNAcousticSurveyDownloader(
        local_csv_path=csv_path,
        variables=["acoustic_biomass_m2nmi2"],
        resolution_deg=0.5,
    )
    reports = downloader.fetch(
        polygon=polygon,
        time_frame=(datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 15)),
        output_dir=tmp_path / "output",
        show_progress=False,
    )
    assert len(reports) == 1
    with rasterio.open(reports[0].path) as src:
        data = src.read(1)
        # Collapsed echogram midpoint is (lat=5.0, lon=3.0) with summed biomass = 25.0
        assert data[src.index(3.0, 5.0)] == pytest.approx(25.0)


def test_fetch_returns_empty_when_no_matching_rows(tmp_path: Path):
    csv_path = _write_sample_csv(tmp_path / "acoustics.csv")
    downloader = APNAcousticSurveyDownloader(local_csv_path=csv_path)

    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(datetime.datetime(2020, 1, 1), datetime.datetime(2020, 1, 2)),
        output_dir=tmp_path / "output",
        show_progress=False,
    )
    assert reports == []


def test_fetch_reports_missing_csv_and_bad_schema(tmp_path: Path):
    missing_downloader = APNAcousticSurveyDownloader(local_csv_path=tmp_path / "does_not_exist.csv")
    reports = missing_downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 15)),
        output_dir=tmp_path / "output",
        show_progress=False,
    )
    assert len(reports) == 1
    assert not reports[0].download_successful
    assert "not found" in reports[0].error

    bad_csv = tmp_path / "bad.csv"
    bad_csv.write_text("col_a,col_b\n1,2\n", encoding="utf-8")
    bad_downloader = APNAcousticSurveyDownloader(local_csv_path=bad_csv)
    bad_reports = bad_downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 15)),
        output_dir=tmp_path / "output",
        show_progress=False,
    )
    assert len(bad_reports) == 1
    assert not bad_reports[0].download_successful
    assert "missing required columns" in bad_reports[0].error


def test_fetch_reports_geotiff_write_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture):
    csv_path = _write_sample_csv(tmp_path / "acoustics.csv")
    downloader = APNAcousticSurveyDownloader(
        local_csv_path=csv_path,
        variables=["acoustic_biomass_m2nmi2"],
    )

    def fail_open(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr("fetcheo.downloaders.apn_acoustic_survey.rasterio.open", fail_open)
    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(
            datetime.datetime(2024, 5, 14, 0, 0),
            datetime.datetime(2024, 5, 14, 23, 59, 59),
        ),
        output_dir=tmp_path / "output",
        show_progress=False,
    )

    assert len(reports) == 1
    assert not reports[0].download_successful
    assert "disk full" in reports[0].error
    assert "disk full" in caplog.text
