import datetime
import logging
import os
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
import rasterio
import xarray as xr

from fetcheo.downloaders._downloader import ItemDownloadReport
from fetcheo.downloaders.era5_land import ERA5LandDownloader
from fetcheo.loader import DOWNLOADER_DICT


TEST_START_DATE = datetime.datetime(2021, 1, 1)
TEST_END_DATE = datetime.datetime(2021, 1, 31)

# California bounding box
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


def _dummy_era5_ds():
    """Dummy ERA5-Land-like Dataset with monthly default variables."""
    da = _dummy_da()
    return xr.Dataset({"t2m": da, "ssrd": da, "tp": da, "swvl1": da})


def test_era5_land_registered_in_downloader_dict():
    assert "era5_land" in DOWNLOADER_DICT
    assert DOWNLOADER_DICT["era5_land"].endswith("ERA5LandDownloader")


@patch("fetcheo.downloaders.era5_land.cdsapi.Client")
def test_era5_land_core(mock_client, tmp_path):
    """Test ERA5LandDownloader monthly defaults, _save_geotiff, and _validate_geotiff."""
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

    da = _dummy_era5_ds()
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
def test_era5_land_daily_excludes_accumulated_variables_and_logs(mock_client, caplog):
    with caplog.at_level(logging.INFO, logger="fetcheo.downloaders.era5_land"):
        default_daily = ERA5LandDownloader(frequency="daily")
    assert default_daily.dataset == "derived-era5-land-daily-statistics"
    assert set(default_daily.variables_dict.keys()) == {"t2m", "swvl1"}
    assert "excludes accumulated variables" in caplog.text

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="fetcheo.downloaders.era5_land"):
        filtered = ERA5LandDownloader(
            variables_dict={
                "t2m": "2m_temperature",
                "tp": "total_precipitation",
                "ssrd": "surface_solar_radiation_downwards",
            },
            frequency="daily",
            daily_statistic="max",
        )
    assert filtered.variables_dict == {"t2m": "2m_temperature"}
    assert filtered.daily_statistic == "daily_maximum"
    assert "tp" in caplog.text and "ssrd" in caplog.text

    with pytest.raises(ValueError, match="No supported variables"):
        ERA5LandDownloader(
            variables_dict={"tp": "total_precipitation"},
            frequency="daily",
        )


@patch("fetcheo.downloaders.era5_land.cdsapi.Client")
def test_era5_land_daily_statistics_batches_month_and_exports_each_day(mock_client, tmp_path):
    times = pd.date_range("2021-01-01", periods=3, freq="D")
    lats = np.array([33.0, 32.5, 32.0], dtype=np.float32)
    lons = np.array([-124.0, -123.5, -123.0], dtype=np.float32)
    vals = np.stack([
        np.full((3, 3), 280.0, dtype=np.float32),
        np.full((3, 3), 281.0, dtype=np.float32),
        np.full((3, 3), 282.0, dtype=np.float32),
    ])
    seen_requests = []

    def fake_retrieve(dataset, request, target_path):
        assert dataset == "derived-era5-land-daily-statistics"
        assert request["daily_statistic"] == "daily_mean"
        assert request["day"] == ["01", "02", "03"]
        assert request["frequency"] == "1_hourly"
        assert request["time_zone"] == "utc+00:00"
        assert "product_type" not in request
        seen_requests.append(request)
        ds = xr.Dataset(
            {"t2m": (("valid_time", "latitude", "longitude"), vals)},
            coords={"valid_time": times, "latitude": lats, "longitude": lons},
        )
        ds.to_netcdf(target_path)

    mock_client.return_value.retrieve.side_effect = fake_retrieve

    downloader = ERA5LandDownloader(
        variables_dict={"t2m": "2m_temperature"},
        frequency="daily",
    )
    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(datetime.datetime(2021, 1, 1), datetime.datetime(2021, 1, 3)),
        output_dir=tmp_path / "output",
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )

    assert len(seen_requests) == 1
    assert len(reports) == 3
    assert all(r.download_successful for r in reports)
    assert [r.acquisition_time.date() for r in reports] == [
        datetime.date(2021, 1, 1),
        datetime.date(2021, 1, 2),
        datetime.date(2021, 1, 3),
    ]
    for idx, report in enumerate(reports):
        with rasterio.open(report.path) as src:
            np.testing.assert_allclose(src.read(1), 280.0 + idx, rtol=1e-5)


def test_era5_land_invalid_options_raise():
    with pytest.raises(ValueError, match="frequency"):
        ERA5LandDownloader(frequency="hourly")
    with pytest.raises(ValueError, match="daily_statistic"):
        ERA5LandDownloader(frequency="daily", daily_statistic="sum")


@patch("fetcheo.downloaders.era5_land.cdsapi.Client")
def test_era5_land_extract_multi_netcdf_zip(mock_client, tmp_path):
    """Multi-variable CDS daily ZIP archives containing multiple .nc files must be merged."""
    import zipfile

    times = pd.to_datetime(["2024-08-26"])
    lats = np.array([64.5, 64.0])
    lons = np.array([-22.0, -21.5])
    ds_t2m = xr.Dataset(
        {"t2m": (("valid_time", "latitude", "longitude"), np.full((1, 2, 2), 283.0))},
        coords={"valid_time": times, "latitude": lats, "longitude": lons},
    )
    ds_d2m = xr.Dataset(
        {"d2m": (("valid_time", "latitude", "longitude"), np.full((1, 2, 2), 278.0))},
        coords={"valid_time": times, "latitude": lats, "longitude": lons},
    )
    ds_swvl1 = xr.Dataset(
        {"swvl1": (("valid_time", "latitude", "longitude"), np.full((1, 2, 2), 0.35))},
        coords={"valid_time": times, "latitude": lats, "longitude": lons},
    )

    p1 = tmp_path / "t2m.nc"
    p2 = tmp_path / "d2m.nc"
    p3 = tmp_path / "swvl1.nc"
    ds_t2m.to_netcdf(p1)
    ds_d2m.to_netcdf(p2)
    ds_swvl1.to_netcdf(p3)

    zip_path = tmp_path / "cds_multi.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.write(p1, arcname="2m_temperature_0_daily-mean.nc")
        zf.write(p2, arcname="2m_dewpoint_temperature_0_daily-mean.nc")
        zf.write(p3, arcname="volumetric_soil_water_layer_1_0_daily-mean.nc")

    dl = ERA5LandDownloader(
        frequency="daily",
        variables_dict={
            "t2m": "2m_temperature",
            "d2m": "2m_dewpoint_temperature",
            "swvl1": "volumetric_soil_water_layer_1",
        },
    )
    dl.cache_dir = tmp_path / "cache"
    dl.cache_dir.mkdir(parents=True, exist_ok=True)

    merged_nc = dl._extract_zip_to_netcdf(zip_path, dl.cache_dir / "merged.nc")
    assert merged_nc.exists()
    with xr.open_dataset(merged_nc) as ds:
        assert set(ds.data_vars) == {"t2m", "d2m", "swvl1"}
        assert "time" in ds.dims


def test_era5_land_integration(tmp_path):
    """
    Integration test for ERA5LandDownloader monthly mode: downloads 1 month from CDS.
    Only runs if RUN_INTEGRATION=1 is set in the environment.
    """
    if os.environ.get("RUN_INTEGRATION") != "1":
        pytest.skip("Set RUN_INTEGRATION=1 to run this test (requires CDS credentials and internet).")

    downloader = ERA5LandDownloader(variables_dict={"t2m": "2m_temperature"})
    report = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(TEST_START_DATE, TEST_END_DATE),
        output_dir=tmp_path / "output",
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )
    assert len(report) == 1
    assert report[0].download_successful, f"Download failed: {report[0].error}"
    assert Path(report[0].path).exists()


def test_era5_land_daily_integration(tmp_path):
    """
    Integration test for ERA5LandDownloader daily mode (`derived-era5-land-daily-statistics`):
    downloads 2 days from CDS.
    Only runs if RUN_INTEGRATION=1 is set in the environment.
    """
    if os.environ.get("RUN_INTEGRATION") != "1":
        pytest.skip("Set RUN_INTEGRATION=1 to run this test (requires CDS credentials and internet).")

    downloader = ERA5LandDownloader(
        variables_dict={"t2m": "2m_temperature"},
        frequency="daily",
    )
    reports = downloader.fetch(
        polygon=TEST_POLYGON,
        time_frame=(datetime.datetime(2021, 1, 1), datetime.datetime(2021, 1, 2)),
        output_dir=tmp_path / "output",
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )
    assert len(reports) == 2
    assert all(r.download_successful for r in reports), [r.error for r in reports]
    assert all(Path(r.path).exists() for r in reports)
