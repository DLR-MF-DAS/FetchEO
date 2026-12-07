import datetime
import os
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pytest
import xarray as xr

from fetcheo.downloaders._downloader import ItemDownloadReport
from fetcheo.downloaders.era5_land import ERA5LandDownloader
from fetcheo.loader import DOWNLOADER_DICT


TEST_START_DATE = datetime.datetime(2021, 1, 1)
TEST_END_DATE = datetime.datetime(2021, 1, 31)

TEST_POLYGON = {
    "type": "Polygon",
    "coordinates": [
        [
            [-124.0, 32.0],
            [-123.0, 32.0],
            [-123.0, 33.0],
            [-124.0, 33.0],
            [-124.0, 32.0],
        ]
    ],
}


def _dummy_da():
    """Small dummy DataArray with proper x/y spatial dims."""
    data = np.zeros((1, 2, 2), dtype=float)
    coords = {
        "time": [0],
        "y": [0.0, 1.0],
        "x": [0.0, 1.0],
    }
    da = xr.DataArray(data, coords=coords, dims=("time", "y", "x"))

    try:
        import rioxarray  # noqa: F401

        da = da.rio.write_crs("EPSG:4326")
        da = da.rio.set_spatial_dims(x_dim="x", y_dim="y")
    except Exception:
        pass

    return da


def _dummy_era5_land_ds():
    """Dummy ERA5-Land Dataset with default variables."""
    da = _dummy_da()
    return xr.Dataset({"t2m": da, "ssrd": da, "tp": da, "swvl1": da})


def test_era5_land_registered_in_downloader_dict():
    assert "era5_land" in DOWNLOADER_DICT
    assert DOWNLOADER_DICT["era5_land"].endswith("ERA5LandDownloader")


@patch("fetcheo.downloaders.era5_land.cdsapi.Client")
def test_era5_land_core(mock_client, tmp_path):
    """Test ERA5LandDownloader: download (mocked), _save_geotiff, _validate_geotiff."""
    instance = mock_client.return_value
    instance.retrieve.return_value = None

    dummy_report = [
        ItemDownloadReport(
            data_source="era5_land",
            variable_name="t2m",
            acquisition_time=datetime.datetime(2020, 1, 1),
            polygon=TEST_POLYGON,
            bbox=[-124.0, 32.0, -123.0, 33.0],
            path=tmp_path / "era5_land_202001_t2m.tif",
            download_successful=True,
            error=None,
            metadata=None,
        )
    ]

    with patch("fetcheo.downloaders.era5_land.ERA5LandDownloader.fetch") as mock_download:
        mock_download.return_value = dummy_report
        downloader = ERA5LandDownloader()
        report = downloader.fetch(
            polygon=TEST_POLYGON,
            time_frame=(TEST_START_DATE, TEST_END_DATE),
            output_dir=tmp_path,
            cache_dir=tmp_path,
        )
        mock_download.assert_called_once_with(
            polygon=TEST_POLYGON,
            time_frame=(TEST_START_DATE, TEST_END_DATE),
            output_dir=tmp_path,
            cache_dir=tmp_path,
        )
        assert isinstance(report, list)
        assert all(isinstance(item, ItemDownloadReport) for item in report)
        assert all(item.download_successful for item in report)
        assert downloader.frequency == "monthly"
        assert downloader.dataset == "reanalysis-era5-land-monthly-means"

    da = _dummy_era5_land_ds()
    save_paths = downloader._save_geotiff(
        data=da,
        output_dir=tmp_path,
        basename="era5_land_test",
    )
    for path in save_paths.values():
        assert Path(path).exists()
    validate_paths = downloader._validate_geotiff(
        output_dir=tmp_path,
        basename="era5_land_test",
    )
    assert all(validate_paths.values())
    assert len(validate_paths) == len(save_paths)


@patch("fetcheo.downloaders.era5_land.cdsapi.Client")
def test_era5_land_request_structure(mock_client):
    monthly = ERA5LandDownloader(variables_dict={"t2m": "2m_temperature"}, frequency="monthly")
    monthly_req = monthly._build_cds_request(TEST_POLYGON, 2021, 1)
    assert monthly.dataset == "reanalysis-era5-land-monthly-means"
    assert monthly_req["product_type"] == "monthly_averaged_reanalysis"
    assert monthly_req["data_format"] == "netcdf"
    assert monthly_req["time"] == "00:00"
    assert "day" not in monthly_req

    daily = ERA5LandDownloader(variables_dict={"t2m": "2m_temperature"}, frequency="daily")
    daily_req = daily._build_cds_request(TEST_POLYGON, 2021, 1, 15)
    assert daily.dataset == "reanalysis-era5-land"
    assert "product_type" not in daily_req
    assert daily_req["day"] == "15"
    assert len(daily_req["time"]) == 24


def test_era5_land_integration(tmp_path):
    """
    Integration test for ERA5LandDownloader: actually downloads a small ERA5-Land file from CDS.
    Only runs if RUN_INTEGRATION=1 is set in the environment.
    """
    if os.environ.get("RUN_INTEGRATION") != "1":
        pytest.skip("Set RUN_INTEGRATION=1 to run this test (requires CDS credentials and internet).")

    variables_dict = {"t2m": "2m_temperature"}
    downloader = ERA5LandDownloader(variables_dict=variables_dict)
    report = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(TEST_START_DATE, TEST_END_DATE),
        output_dir=tmp_path,
        cache_dir=tmp_path,
        show_progress=False,
    )
    assert isinstance(report, list)
    expected_months = (
        (TEST_END_DATE.year - TEST_START_DATE.year) * 12
        + (TEST_END_DATE.month - TEST_START_DATE.month)
        + 1
    )
    assert len(report) == expected_months
    for item in report:
        assert item.download_successful, f"Download failed: {item.error}"
        assert Path(item.path).exists(), f"GeoTIFF not found: {item.path}"


@patch("fetcheo.downloaders.era5_land.cdsapi.Client")
def test_era5_land_daily_frequency_reports_each_day(mock_client, tmp_path, monkeypatch):
    downloader = ERA5LandDownloader(variables_dict={"t2m": "2m_temperature"}, frequency="daily")

    def fake_download(*_args, **_kwargs):
        return xr.Dataset({"t2m": _dummy_da()})

    def fake_save(_data, output_dir, basename):
        output_dir.mkdir(parents=True, exist_ok=True)
        path = output_dir / f"{basename}_t2m.tif"
        path.write_bytes(b"test")
        return {"t2m": path}

    def fake_validate(output_dir, basename):
        return {output_dir / f"{basename}_t2m.tif": True}

    monkeypatch.setattr(downloader, "_download_single_file", fake_download)
    monkeypatch.setattr(downloader, "_save_geotiff", fake_save)
    monkeypatch.setattr(downloader, "_validate_geotiff", fake_validate)

    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(datetime.datetime(2021, 1, 1), datetime.datetime(2021, 1, 3)),
        output_dir=tmp_path,
        cache_dir=tmp_path,
        show_progress=False,
    )

    assert downloader.frequency == "daily"
    assert len(reports) == 3
    assert all(report.download_successful for report in reports)
    assert all(report.data_source == "era5_land" for report in reports)
    assert [r.acquisition_time.date() for r in reports] == [
        datetime.date(2021, 1, 1),
        datetime.date(2021, 1, 2),
        datetime.date(2021, 1, 3),
    ]


def test_era5_land_invalid_frequency_raises():
    with pytest.raises(ValueError, match="frequency"):
        ERA5LandDownloader(frequency="hourly")


@patch("fetcheo.downloaders.era5_land.cdsapi.Client")
def test_era5_land_cache_key_isolates_requests_and_sum_preserves_nan(mock_client, tmp_path):
    """Verify request-keyed cache reuse/isolation and min_count=1 preserving NaN on daily sum."""
    import pandas as pd
    import rasterio

    times = pd.date_range("2021-01-01 00:00", periods=24, freq="h")
    lats = np.array([33.0, 32.5, 32.0], dtype=np.float32)
    lons = np.array([-124.0, -123.5, -123.0], dtype=np.float32)

    def fake_retrieve(_dataset, _request, target_path):
        tp_vals = np.full((24, 3, 3), 0.005, dtype=np.float32)
        tp_vals[:, 0, 0] = np.nan  # ocean-masked pixel across all 24 hours
        ds = xr.Dataset(
            {"tp": (("valid_time", "latitude", "longitude"), tp_vals)},
            coords={"valid_time": times, "latitude": lats, "longitude": lons},
        )
        ds.to_netcdf(target_path)

    mock_client.return_value.retrieve.side_effect = fake_retrieve

    downloader = ERA5LandDownloader(
        variables_dict={"tp": "total_precipitation"},
        frequency="daily",
        daily_aggregation={"tp": "sum"},
    )
    cache_dir = tmp_path / "cache"
    time_frame = (datetime.datetime(2021, 1, 1), datetime.datetime(2021, 1, 1))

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
        np.testing.assert_allclose(data[1, 1], 0.12, rtol=1e-5)

    # Identical request hits cache
    downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=time_frame,
        output_dir=tmp_path / "out2",
        cache_dir=cache_dir,
        show_progress=False,
    )
    assert mock_client.return_value.retrieve.call_count == 1

    # Different variables request gets its own cache key
    other = ERA5LandDownloader(
        variables_dict={"tp": "total_precipitation", "t2m": "2m_temperature"},
        frequency="daily",
        daily_aggregation={"tp": "sum"},
    )
    other.fetch(
        polygon=TEST_POLYGON,
        time_frame=time_frame,
        output_dir=tmp_path / "out3",
        cache_dir=cache_dir,
        show_progress=False,
    )
    assert mock_client.return_value.retrieve.call_count == 2
    assert len(list(cache_dir.glob("ERA5_LAND_20210101_*.nc"))) == 2
