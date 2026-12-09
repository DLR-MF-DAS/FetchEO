import datetime
import os
import zipfile
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
import rasterio
import xarray as xr

from fetcheo.downloaders._downloader import ItemDownloadReport
from fetcheo.downloaders.era5_single_levels import ERA5SingleLevelsDownloader
from fetcheo.loader import DOWNLOADER_DICT


TEST_START_DATE = datetime.datetime(2024, 5, 1)
TEST_END_DATE = datetime.datetime(2024, 5, 31)

# Norwegian Sea / Lofoten marine bounding box
TEST_POLYGON = {
    "type": "Polygon",
    "coordinates": [
        [
            [16.0, 69.5],
            [17.5, 69.5],
            [17.5, 70.5],
            [16.0, 70.5],
            [16.0, 69.5],
        ]
    ],
}


def _write_era5_nc(path: Path, variables: dict[str, np.ndarray], times, time_dim: str = "valid_time"):
    lats = np.array([70.5, 70.25, 70.0, 69.75, 69.5], dtype=np.float32)
    lons = np.array([16.0, 16.25, 16.5, 16.75, 17.0, 17.25, 17.5], dtype=np.float32)
    data_vars = {
        name: ((time_dim, "latitude", "longitude"), values)
        for name, values in variables.items()
    }
    ds = xr.Dataset(
        data_vars,
        coords={
            time_dim: times,
            "latitude": lats,
            "longitude": lons,
            "number": 0,
            "expver": "0001",
        },
    )
    ds.to_netcdf(path)
    return path


def test_era5_single_levels_registered_in_downloader_dict():
    assert "era5_single_levels" in DOWNLOADER_DICT
    assert DOWNLOADER_DICT["era5_single_levels"].endswith("ERA5SingleLevelsDownloader")


@patch("fetcheo.downloaders.era5_single_levels.cdsapi.Client")
def test_era5_single_levels_constructor_and_request_params(mock_client):
    monthly = ERA5SingleLevelsDownloader(frequency="monthly")
    assert monthly.frequency == "monthly"
    assert monthly.dataset == "reanalysis-era5-single-levels-monthly-means"
    assert monthly.product_type == "monthly_averaged_reanalysis"
    assert "sst" in monthly.variables_dict
    assert "u10" in monthly.variables_dict

    monthly_req = monthly._build_cds_request(TEST_POLYGON, 2024, 5)
    assert monthly_req["product_type"] == "monthly_averaged_reanalysis"
    assert monthly_req["data_format"] == "netcdf"
    assert monthly_req["download_format"] == "unarchived"
    assert monthly_req["year"] == "2024"
    assert monthly_req["month"] == "05"
    assert monthly_req["time"] == "00:00"
    assert monthly_req["area"] == [70.5, 16.0, 69.5, 17.5]
    assert "day" not in monthly_req

    daily = ERA5SingleLevelsDownloader(
        variables_dict={"sst": "sea_surface_temperature", "tp": "total_precipitation"},
        frequency="daily",
        daily_aggregation="max",
        time_zone="utc+01:00",
        subdaily_frequency="3_hourly",
    )
    assert daily.frequency == "daily"
    assert daily.dataset == "derived-era5-single-levels-daily-statistics"
    assert daily.product_type == "reanalysis"

    daily_req = daily._build_cds_request(TEST_POLYGON, 2024, 5, days=[14, 15])
    assert daily_req["product_type"] == "reanalysis"
    assert daily_req["year"] == "2024"
    assert daily_req["month"] == ["05"]
    assert daily_req["day"] == ["14", "15"]
    assert daily_req["daily_statistic"] == "daily_maximum"
    assert daily_req["time_zone"] == "utc+01:00"
    assert daily_req["frequency"] == "3_hourly"
    assert daily_req["area"] == [70.5, 16.0, 69.5, 17.5]
    assert "download_format" not in daily_req


def test_era5_single_levels_validation_errors():
    with pytest.raises(ValueError, match="frequency"):
        ERA5SingleLevelsDownloader(frequency="hourly")
    with pytest.raises(ValueError, match="subdaily_frequency"):
        ERA5SingleLevelsDownloader(subdaily_frequency="2_hourly")
    with pytest.raises(ValueError, match="variables_dict"):
        ERA5SingleLevelsDownloader(variables_dict={})
    with pytest.raises(ValueError, match="daily_aggregation"):
        ERA5SingleLevelsDownloader(daily_aggregation="median")
    with pytest.raises(ValueError, match="daily_aggregation"):
        ERA5SingleLevelsDownloader(daily_aggregation={"tp": "invalid"})


@patch("fetcheo.downloaders.era5_single_levels.cdsapi.Client")
def test_era5_single_levels_daily_batches_by_month_and_daily_statistic(mock_client, tmp_path):
    """
    Daily mode queries `derived-era5-single-levels-daily-statistics` once per
    month per distinct `daily_statistic`, handles ZIP responses, and writes one
    GeoTIFF per day per variable.
    """
    times = pd.date_range("2024-05-14", periods=3, freq="D")
    sst_vals = np.stack([
        np.full((5, 7), 280.0, dtype=np.float32),
        np.full((5, 7), 281.0, dtype=np.float32),
        np.full((5, 7), 282.0, dtype=np.float32),
    ])
    tp_vals = np.stack([
        np.full((5, 7), 0.010, dtype=np.float32),
        np.full((5, 7), 0.020, dtype=np.float32),
        np.full((5, 7), 0.030, dtype=np.float32),
    ])
    seen_requests = []

    def fake_retrieve(dataset, request, target_path):
        assert dataset == "derived-era5-single-levels-daily-statistics"
        assert request["product_type"] == "reanalysis"
        assert request["day"] == ["14", "15", "16"]
        seen_requests.append(request)

        if request["daily_statistic"] == "daily_mean":
            assert request["variable"] == ["sea_surface_temperature"]
            nc = tmp_path / "sst_daily.nc"
            _write_era5_nc(nc, {"sst": sst_vals}, times)
            with zipfile.ZipFile(target_path, "w") as zf:
                zf.write(nc, arcname=nc.name)
        elif request["daily_statistic"] == "daily_sum":
            assert request["variable"] == ["total_precipitation"]
            _write_era5_nc(Path(target_path), {"tp": tp_vals}, times)
        else:
            raise AssertionError(f"Unexpected statistic: {request['daily_statistic']}")

    mock_client.return_value.retrieve.side_effect = fake_retrieve

    downloader = ERA5SingleLevelsDownloader(
        variables_dict={"sst": "sea_surface_temperature", "tp": "total_precipitation"},
        frequency="daily",
        daily_aggregation={"sst": "mean", "tp": "sum"},
    )

    output_dir = tmp_path / "output"
    cache_dir = tmp_path / "cache"
    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 16)),
        output_dir=output_dir,
        cache_dir=cache_dir,
        show_progress=False,
    )

    # Only 2 CDS requests for 3 days (1 for daily_mean, 1 for daily_sum)
    assert len(seen_requests) == 2
    assert len(reports) == 6
    assert all(isinstance(r, ItemDownloadReport) for r in reports)
    assert all(r.download_successful for r in reports)
    assert all(r.data_source == "era5_single_levels" for r in reports)
    assert len(list(cache_dir.glob("ERA5_SINGLE_LEVELS_202405_*.nc"))) == 2

    by_key = {(r.acquisition_time.date(), r.variable_name): r for r in reports}
    for idx, day in enumerate([14, 15, 16]):
        with rasterio.open(by_key[(datetime.date(2024, 5, day), "sst")].path) as src:
            assert src.crs.to_string() == "EPSG:4326"
            np.testing.assert_allclose(src.read(1), 280.0 + idx, rtol=1e-5)
        with rasterio.open(by_key[(datetime.date(2024, 5, day), "tp")].path) as src:
            np.testing.assert_allclose(src.read(1), 0.010 * (idx + 1), rtol=1e-5)


@patch("fetcheo.downloaders.era5_single_levels.cdsapi.Client")
def test_era5_single_levels_merges_multi_nc_zip_archive(mock_client, tmp_path):
    """Verify ZIP archives split into multiple NetCDF files are merged cleanly."""
    times = pd.date_range("2024-05-14", periods=1, freq="D")
    sst_vals = np.full((1, 5, 7), 281.5, dtype=np.float32)
    tp_vals = np.full((1, 5, 7), 0.012, dtype=np.float32)

    def fake_retrieve(dataset, request, target_path):
        assert dataset == "derived-era5-single-levels-daily-statistics"
        instant_nc = tmp_path / "data_stream-oper_stepType-instant.nc"
        accum_nc = tmp_path / "data_stream-oper_stepType-accum.nc"
        _write_era5_nc(instant_nc, {"sst": sst_vals}, times)
        _write_era5_nc(accum_nc, {"tp": tp_vals}, times)
        with zipfile.ZipFile(target_path, "w") as zf:
            zf.write(instant_nc, arcname=instant_nc.name)
            zf.write(accum_nc, arcname=accum_nc.name)

    mock_client.return_value.retrieve.side_effect = fake_retrieve

    downloader = ERA5SingleLevelsDownloader(
        variables_dict={"sst": "sea_surface_temperature", "tp": "total_precipitation"},
        frequency="daily",
        daily_aggregation="mean",
    )
    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 14)),
        output_dir=tmp_path / "output",
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )

    assert len(reports) == 2
    assert all(r.download_successful for r in reports)
    assert len(list((tmp_path / "cache").glob("ERA5_SINGLE_LEVELS_20240514_*.nc"))) == 1


@patch("fetcheo.downloaders.era5_single_levels.cdsapi.Client")
def test_era5_single_levels_handles_expver_dimension_and_monthly_unarchived_nc(mock_client, tmp_path):
    """Verify ERA5/ERA5T combined `expver` dimension is collapsed cleanly."""
    times = pd.date_range("2024-05-01", periods=1, freq="MS")
    lats = np.array([70.5, 70.0, 69.5], dtype=np.float32)
    lons = np.array([16.0, 16.5, 17.0, 17.5], dtype=np.float32)

    values = np.full((1, 2, 3, 4), np.nan, dtype=np.float32)
    values[0, 1, :, :] = 279.5  # data present only in second expver slice

    def fake_retrieve(dataset, request, target_path):
        assert dataset == "reanalysis-era5-single-levels-monthly-means"
        ds = xr.Dataset(
            {"2m_temperature": (("valid_time", "expver", "latitude", "longitude"), values)},
            coords={
                "valid_time": times,
                "expver": [1, 5],
                "latitude": lats,
                "longitude": lons,
            },
        )
        ds.to_netcdf(target_path)

    mock_client.return_value.retrieve.side_effect = fake_retrieve

    downloader = ERA5SingleLevelsDownloader(
        variables_dict={"t2m": "2m_temperature"},
        frequency="monthly",
    )

    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(TEST_START_DATE, TEST_END_DATE),
        output_dir=tmp_path / "output",
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )

    assert len(reports) == 1
    assert reports[0].download_successful
    assert reports[0].acquisition_time == datetime.datetime(2024, 5, 1)
    assert reports[0].path.name == "era5_single_levels_202405_t2m.tif"

    with rasterio.open(reports[0].path) as src:
        np.testing.assert_allclose(src.read(1), 279.5, rtol=1e-5)


@patch("fetcheo.downloaders.era5_single_levels.cdsapi.Client")
def test_era5_single_levels_reports_missing_variable_and_download_errors(mock_client, tmp_path):
    # Case 1: CDS request raises an exception in monthly mode
    mock_client.return_value.retrieve.side_effect = RuntimeError("CDS API unreachable")
    downloader = ERA5SingleLevelsDownloader(
        variables_dict={"sst": "sea_surface_temperature", "u10": "10m_u_component_of_wind"},
        frequency="monthly",
    )

    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(TEST_START_DATE, TEST_END_DATE),
        output_dir=tmp_path / "output_err",
        cache_dir=tmp_path / "cache_err",
        show_progress=False,
    )

    assert len(reports) == 2
    assert all(not r.download_successful for r in reports)
    assert all("CDS API unreachable" in r.error for r in reports)

    # Case 2: Downloaded NetCDF is missing one requested variable
    times = pd.date_range("2024-05-01", periods=1, freq="MS")

    def write_partial_nc(_dataset, _request, target_path):
        _write_era5_nc(
            Path(target_path),
            {"sst": np.full((1, 5, 7), 280.0, dtype=np.float32)},
            times,
        )

    mock_client.return_value.retrieve.side_effect = write_partial_nc
    partial_reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(TEST_START_DATE, TEST_END_DATE),
        output_dir=tmp_path / "output_partial",
        cache_dir=tmp_path / "cache_partial",
        show_progress=False,
    )

    by_var = {r.variable_name: r for r in partial_reports}
    assert by_var["sst"].download_successful is True
    assert by_var["u10"].download_successful is False
    assert "missing" in by_var["u10"].error.lower()

    # Case 3: Partial statistic failure in daily mode (sst succeeds, tp fails)
    def partial_daily_retrieve(_dataset, request, target_path):
        if request["daily_statistic"] == "daily_sum":
            raise RuntimeError("daily_sum rejected")
        _write_era5_nc(
            Path(target_path),
            {"sst": np.full((1, 5, 7), 280.5, dtype=np.float32)},
            pd.date_range("2024-05-14", periods=1, freq="D"),
        )

    mock_client.return_value.retrieve.side_effect = partial_daily_retrieve
    daily_mixed = ERA5SingleLevelsDownloader(
        variables_dict={"sst": "sea_surface_temperature", "tp": "total_precipitation"},
        frequency="daily",
        daily_aggregation={"sst": "mean", "tp": "sum"},
    )
    daily_reports = daily_mixed.fetch(
        polygon=TEST_POLYGON,
        time_frame=(datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 14)),
        output_dir=tmp_path / "output_daily_partial",
        cache_dir=tmp_path / "cache_daily_partial",
        show_progress=False,
    )
    by_daily_var = {r.variable_name: r for r in daily_reports}
    assert by_daily_var["sst"].download_successful is True
    assert by_daily_var["tp"].download_successful is False
    assert "daily_sum rejected" in by_daily_var["tp"].error


@patch("fetcheo.downloaders.era5_single_levels.cdsapi.Client")
def test_era5_single_levels_cache_key_isolates_requests_and_preserves_nan(mock_client, tmp_path):
    """Verify request-keyed cache reuse/isolation and NaN preservation on daily statistics."""
    times = pd.date_range("2024-05-14", periods=1, freq="D")

    def fake_retrieve(_dataset, _request, target_path):
        tp_vals = np.full((1, 5, 7), 0.048, dtype=np.float32)
        tp_vals[:, 0, 0] = np.nan
        _write_era5_nc(Path(target_path), {"tp": tp_vals}, times)

    mock_client.return_value.retrieve.side_effect = fake_retrieve

    downloader = ERA5SingleLevelsDownloader(
        variables_dict={"tp": "total_precipitation"},
        frequency="daily",
        daily_aggregation="sum",
    )
    cache_dir = tmp_path / "cache"
    time_frame = (datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 14))

    first = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=time_frame,
        output_dir=tmp_path / "out1",
        cache_dir=cache_dir,
        show_progress=False,
    )
    assert len(first) == 1 and first[0].download_successful
    assert mock_client.return_value.retrieve.call_count == 1

    with rasterio.open(first[0].path) as src:
        data = src.read(1)
        assert np.isnan(data[0, 0])
        np.testing.assert_allclose(data[1, 1], 0.048, rtol=1e-5)

    # Identical request reuses the cached NetCDF file without calling CDS again.
    second = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=time_frame,
        output_dir=tmp_path / "out2",
        cache_dir=cache_dir,
        show_progress=False,
    )
    assert len(second) == 1 and second[0].download_successful
    assert mock_client.return_value.retrieve.call_count == 1

    # Different polygon produces a different request key and triggers a new CDS fetch.
    shifted_polygon = {
        "type": "Polygon",
        "coordinates": [[[16.25, 69.5], [17.5, 69.5], [17.5, 70.5], [16.25, 70.5], [16.25, 69.5]]],
    }
    third = downloader.fetch(
        polygon=shifted_polygon,
        time_frame=time_frame,
        output_dir=tmp_path / "out3",
        cache_dir=cache_dir,
        show_progress=False,
    )
    assert len(third) == 1 and third[0].download_successful
    assert mock_client.return_value.retrieve.call_count == 2
    assert len(list(cache_dir.glob("ERA5_SINGLE_LEVELS_20240514_*.nc"))) == 2


def test_era5_single_levels_integration(tmp_path):
    """
    Integration test for ERA5SingleLevelsDownloader: actually downloads small
    ERA5 single-levels daily and monthly files from CDS.
    Only runs if RUN_INTEGRATION=1 is set in the environment.
    """
    if os.environ.get("RUN_INTEGRATION") != "1":
        pytest.skip("Set RUN_INTEGRATION=1 to run this test (requires CDS credentials and internet).")

    daily_downloader = ERA5SingleLevelsDownloader(
        variables_dict={"sst": "sea_surface_temperature"},
        frequency="daily",
    )
    daily_reports = daily_downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 15)),
        output_dir=tmp_path / "output_daily",
        cache_dir=tmp_path / "cache_daily",
        show_progress=False,
    )
    assert len(daily_reports) == 2
    assert all(r.download_successful for r in daily_reports), [r.error for r in daily_reports]
    assert all(Path(r.path).exists() for r in daily_reports)

    monthly_downloader = ERA5SingleLevelsDownloader(
        variables_dict={"sst": "sea_surface_temperature"},
        frequency="monthly",
    )
    monthly_reports = monthly_downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(TEST_START_DATE, TEST_END_DATE),
        output_dir=tmp_path / "output_monthly",
        cache_dir=tmp_path / "cache_monthly",
        show_progress=False,
    )
    assert len(monthly_reports) == 1
    assert monthly_reports[0].download_successful, monthly_reports[0].error
    assert Path(monthly_reports[0].path).exists()
