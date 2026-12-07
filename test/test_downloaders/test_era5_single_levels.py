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
    )
    assert daily.frequency == "daily"
    assert daily.dataset == "reanalysis-era5-single-levels"
    assert daily.product_type == "reanalysis"

    daily_req = daily._build_cds_request(TEST_POLYGON, 2024, 5, 14)
    # Single-levels hourly requires product_type="reanalysis"
    assert daily_req["product_type"] == "reanalysis"
    assert daily_req["day"] == "14"
    assert len(daily_req["time"]) == 24
    assert daily_req["time"][0] == "00:00"
    assert daily_req["time"][-1] == "23:00"


def test_era5_single_levels_validation_errors():
    with pytest.raises(ValueError, match="frequency"):
        ERA5SingleLevelsDownloader(frequency="hourly")
    with pytest.raises(ValueError, match="variables_dict"):
        ERA5SingleLevelsDownloader(variables_dict={})
    with pytest.raises(ValueError, match="daily_aggregation"):
        ERA5SingleLevelsDownloader(daily_aggregation="median")
    with pytest.raises(ValueError, match="daily_aggregation"):
        ERA5SingleLevelsDownloader(daily_aggregation={"tp": "invalid"})


@patch("fetcheo.downloaders.era5_single_levels.cdsapi.Client")
def test_era5_single_levels_merges_multi_nc_zip_and_resamples_daily(mock_client, tmp_path):
    """
    CDS splits mixed instantaneous + accumulated single-level requests into a ZIP
    containing separate instant and accum NetCDF files. Verify both are extracted,
    merged, resampled daily (with per-variable aggregation), clipped, and written.
    """
    times = pd.date_range("2024-05-14 00:00", periods=24, freq="h")
    sst_vals = np.full((24, 5, 7), 280.0, dtype=np.float32)
    sst_vals[12:] = 282.0  # daily mean = 281.0
    tp_vals = np.full((24, 5, 7), 0.001, dtype=np.float32)  # daily sum = 0.024

    def fake_retrieve(dataset, request, target_path):
        assert dataset == "reanalysis-era5-single-levels"
        assert request["product_type"] == "reanalysis"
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
        daily_aggregation={"sst": "mean", "tp": "sum"},
    )

    output_dir = tmp_path / "output"
    cache_dir = tmp_path / "cache"
    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 14)),
        output_dir=output_dir,
        cache_dir=cache_dir,
        show_progress=False,
    )

    assert len(reports) == 2
    assert all(isinstance(r, ItemDownloadReport) for r in reports)
    assert all(r.download_successful for r in reports)
    assert all(r.data_source == "era5_single_levels" for r in reports)
    assert {r.variable_name for r in reports} == {"sst", "tp"}
    cached_nc_files = list(cache_dir.glob("ERA5_SINGLE_LEVELS_20240514_*.nc"))
    assert len(cached_nc_files) == 1
    assert cached_nc_files[0].is_file()

    sst_report = next(r for r in reports if r.variable_name == "sst")
    tp_report = next(r for r in reports if r.variable_name == "tp")

    with rasterio.open(sst_report.path) as src:
        assert src.crs.to_string() == "EPSG:4326"
        np.testing.assert_allclose(src.read(1), 281.0, rtol=1e-5)

    with rasterio.open(tp_report.path) as src:
        assert src.crs.to_string() == "EPSG:4326"
        np.testing.assert_allclose(src.read(1), 0.024, rtol=1e-5)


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
    # Case 1: CDS request raises an exception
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


@patch("fetcheo.downloaders.era5_single_levels.cdsapi.Client")
def test_era5_single_levels_cache_key_isolates_requests_and_sum_preserves_nan(mock_client, tmp_path):
    """Verify request-keyed cache reuse/isolation and min_count=1 preserving all-NaN pixels on sum."""
    times = pd.date_range("2024-05-14 00:00", periods=24, freq="h")

    def fake_retrieve(_dataset, _request, target_path):
        tp_vals = np.full((24, 5, 7), 0.002, dtype=np.float32)
        tp_vals[:, 0, 0] = np.nan  # masked pixel across all 24 hours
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
    Integration test for ERA5SingleLevelsDownloader: actually downloads a small
    ERA5 single-levels file from CDS.
    Only runs if RUN_INTEGRATION=1 is set in the environment.
    """
    if os.environ.get("RUN_INTEGRATION") != "1":
        pytest.skip("Set RUN_INTEGRATION=1 to run this test (requires CDS credentials and internet).")

    downloader = ERA5SingleLevelsDownloader(
        variables_dict={"sst": "sea_surface_temperature"},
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
    assert reports[0].download_successful, f"Download failed: {reports[0].error}"
    assert Path(reports[0].path).exists()
