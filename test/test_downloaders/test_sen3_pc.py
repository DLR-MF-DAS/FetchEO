import datetime
import os
from pathlib import Path
from unittest.mock import MagicMock

import numpy as np
import pytest
import rasterio
import xarray as xr

from fetcheo.downloaders.sen3_pc import Sen3PlanetaryComputerDownloader

TEST_POLYGON = {
    "type": "Polygon",
    "coordinates": [
        [
            [-124.0, 32.9],
            [-123.9, 32.9],
            [-123.9, 33.0],
            [-124.0, 33.0],
            [-124.0, 32.9],
        ]
    ],
}

TEST_TIME_FRAME = (
    datetime.datetime(2021, 1, 1),
    datetime.datetime(2021, 1, 3),
)


def _write_synthetic_pc_assets(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    lons_1d = np.linspace(-124.05, -123.85, 20)
    lats_1d = np.linspace(33.05, 32.85, 20)
    lon_grid, lat_grid = np.meshgrid(lons_1d, lats_1d)

    geo_nc = base_dir / "geo_coordinates.nc"
    xr.Dataset(
        {
            "longitude": (("rows", "columns"), lon_grid),
            "latitude": (("rows", "columns"), lat_grid),
        }
    ).to_netcdf(geo_nc)

    wqsf_vals = np.full((20, 20), 2, dtype=np.uint64)
    wqsf_vals[:10, :] |= np.uint64(8)  # CLOUD across north half of AOI
    wqsf_nc = base_dir / "wqsf.nc"
    xr.Dataset(
        {
            "WQSF": xr.DataArray(
                wqsf_vals,
                dims=["rows", "columns"],
                attrs={
                    "flag_meanings": "INVALID WATER LAND CLOUD CLOUD_AMBIGUOUS CLOUD_MARGIN",
                    "flag_masks": np.array([1, 2, 4, 8, 8388608, 16777216], dtype=np.uint64),
                },
            )
        }
    ).to_netcdf(wqsf_nc)

    oa01_nc = base_dir / "Oa01_reflectance.nc"
    xr.Dataset(
        {"Oa01_reflectance": (("rows", "columns"), np.full((20, 20), 0.04, dtype=np.float32))}
    ).to_netcdf(oa01_nc)

    return {
        "geo-coordinates": geo_nc,
        "wqsf": wqsf_nc,
        "oa01-reflectance": oa01_nc,
    }


def test_sen3_pc_rejects_unsupported_wrr():
    with pytest.raises(ValueError, match="does not host"):
        Sen3PlanetaryComputerDownloader(product_type="OL_2_WRR")


def test_sen3_pc_zero_auth_fetch_emits_cloud_mask_and_unmasked_band(tmp_path, monkeypatch):
    # Ensure no CDSE env vars are needed at all
    for key in ("CDSE_USER", "CDSE_PASS", "CDSE_USERNAME", "CDSE_PASSWORD"):
        monkeypatch.delenv(key, raising=False)

    nc_files = _write_synthetic_pc_assets(tmp_path / "src_nc")
    item = {
        "id": "S3A_OL_2_WFR_20210102T182219_20210102T182519_0179_067_027_2340",
        "properties": {
            "datetime": "2021-01-02T18:22:19Z",
            "start_datetime": "2021-01-02T18:22:19Z",
            "platform": "Sentinel-3A",
            "eo:cloud_cover": 25.0,
        },
        "assets": {
            "geo-coordinates": {"href": "https://blob.example/geo_coordinates.nc"},
            "wqsf": {"href": "https://blob.example/wqsf.nc"},
            "oa01-reflectance": {"href": "https://blob.example/Oa01_reflectance.nc"},
        },
    }

    dl = Sen3PlanetaryComputerDownloader(
        product_type="OL_2_WFR",
        variables=["Oa01_reflectance"],
        resolution_deg=0.02,
        max_workers=1,
    )
    assert dl.frequency == "daily"
    assert dl.variables == ["Oa01_reflectance", "CLOUD_MASK"]

    fake_resp = MagicMock()
    fake_resp.json.return_value = {"features": [item], "links": []}
    fake_resp.raise_for_status.return_value = None
    monkeypatch.setattr(dl.session, "request", lambda *a, **k: fake_resp)
    monkeypatch.setattr(dl, "_download_asset", lambda _d, k, _a: nc_files[k])

    reports = dl.fetch(
        polygon=TEST_POLYGON,
        time_frame=TEST_TIME_FRAME,
        output_dir=tmp_path / "out",
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )

    assert len(reports) == 2
    assert all(r.download_successful for r in reports)
    by_var = {r.variable_name: r for r in reports}
    assert set(by_var.keys()) == {"Oa01_reflectance", "CLOUD_MASK"}
    assert by_var["CLOUD_MASK"].data_source == "Sen3_PC"

    with rasterio.open(by_var["CLOUD_MASK"].path) as src:
        cm = src.read(1)
        assert 0 in cm and 1 in cm

    with rasterio.open(by_var["Oa01_reflectance"].path) as src:
        band = src.read(1)
        assert np.allclose(band, 0.04)


def test_sen3_pc_distinct_configs_do_not_reuse_stale_geotiffs(tmp_path, monkeypatch):
    nc_files = _write_synthetic_pc_assets(tmp_path / "src_nc")
    item = {
        "id": "S3A_OL_2_WFR_20210102T182219_20210102T182519_0179_067_027_2340",
        "properties": {
            "datetime": "2021-01-02T18:22:19Z",
            "start_datetime": "2021-01-02T18:22:19Z",
            "platform": "Sentinel-3A",
            "eo:cloud_cover": 25.0,
        },
        "assets": {
            "geo-coordinates": {"href": "https://blob.example/geo_coordinates.nc"},
            "wqsf": {"href": "https://blob.example/wqsf.nc"},
            "oa01-reflectance": {"href": "https://blob.example/Oa01_reflectance.nc"},
        },
    }
    out_dir = tmp_path / "out"
    cache_dir = tmp_path / "cache"

    def _run(mask_clouds: bool):
        dl = Sen3PlanetaryComputerDownloader(
            product_type="OL_2_WFR",
            variables=["Oa01_reflectance"],
            include_cloud_mask=False,
            mask_clouds=mask_clouds,
            resolution_deg=0.02,
            max_workers=1,
        )
        fake_resp = MagicMock()
        fake_resp.json.return_value = {"features": [item], "links": []}
        fake_resp.raise_for_status.return_value = None
        monkeypatch.setattr(dl.session, "request", lambda *a, **k: fake_resp)
        monkeypatch.setattr(dl, "_download_asset", lambda _d, k, _a: nc_files[k])
        reports = dl.fetch(
            polygon=TEST_POLYGON,
            time_frame=TEST_TIME_FRAME,
            output_dir=out_dir,
            cache_dir=cache_dir,
            show_progress=False,
        )
        assert len(reports) == 1
        assert reports[0].download_successful is True
        return reports[0]

    r_unmasked = _run(mask_clouds=False)
    r_masked = _run(mask_clouds=True)
    assert r_unmasked.path != r_masked.path
    with rasterio.open(r_masked.path) as src:
        arr = src.read(1)
        assert np.isnan(arr).any() and np.isfinite(arr).any()


def test_sen3_pc_mask_clouds_fails_when_flag_asset_missing(tmp_path, monkeypatch):
    nc_files = _write_synthetic_pc_assets(tmp_path / "src_nc")
    item = {
        "id": "S3A_OL_2_WFR_20210102T182219_20210102T182519_0179_067_027_2340",
        "properties": {
            "datetime": "2021-01-02T18:22:19Z",
            "start_datetime": "2021-01-02T18:22:19Z",
            "platform": "Sentinel-3A",
            "eo:cloud_cover": 25.0,
        },
        "assets": {
            "geo-coordinates": {"href": "https://blob.example/geo_coordinates.nc"},
            "oa01-reflectance": {"href": "https://blob.example/Oa01_reflectance.nc"},
        },
    }

    dl = Sen3PlanetaryComputerDownloader(
        product_type="OL_2_WFR",
        variables=["Oa01_reflectance"],
        include_cloud_mask=False,
        mask_clouds=True,
        resolution_deg=0.02,
        max_workers=1,
    )
    fake_resp = MagicMock()
    fake_resp.json.return_value = {"features": [item], "links": []}
    fake_resp.raise_for_status.return_value = None
    monkeypatch.setattr(dl.session, "request", lambda *a, **k: fake_resp)
    monkeypatch.setattr(dl, "_download_asset", lambda _d, k, _a: nc_files[k])

    out_dir = tmp_path / "out"
    reports = dl.fetch(
        polygon=TEST_POLYGON,
        time_frame=TEST_TIME_FRAME,
        output_dir=out_dir,
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )
    assert len(reports) == 1
    assert reports[0].download_successful is False
    assert "cloud mask is unavailable" in (reports[0].error or "").lower()
    assert not list(out_dir.glob("*.tif"))


def test_sen3_pc_integration(tmp_path):
    """Live zero-auth integration test; runs only when RUN_INTEGRATION=1."""
    if os.environ.get("RUN_INTEGRATION") != "1":
        pytest.skip("Set RUN_INTEGRATION=1 to run live Planetary Computer Sentinel-3 test.")
    dl = Sen3PlanetaryComputerDownloader(
        product_type="OL_2_WFR",
        variables=["CHL_NN", "Oa01_reflectance"],
        max_workers=2,
    )
    reports = dl.fetch(
        polygon=TEST_POLYGON,
        time_frame=(datetime.datetime(2021, 1, 1), datetime.datetime(2021, 1, 2)),
        output_dir=tmp_path / "out",
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )
    assert reports
    assert all(r.download_successful for r in reports)
    assert "CLOUD_MASK" in {r.variable_name for r in reports}
