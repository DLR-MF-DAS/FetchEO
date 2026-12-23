import datetime
import os
from pathlib import Path
from unittest.mock import MagicMock

import numpy as np
import pytest
import rasterio
import xarray as xr

from fetcheo.downloaders.sen3_cdse import Sen3CDSEDownloader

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
    datetime.datetime(2026, 7, 1),
    datetime.datetime(2026, 7, 3),
)


def _write_synthetic_s3_assets(base_dir: Path, all_cloudy: bool = False) -> dict[str, Path]:
    """Create tiny synthetic Collection 4 Sentinel-3 NetCDF files covering TEST_POLYGON."""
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

    # Col 4 WQSF: WATER=2, CLOUD=8, CLOUD_SHADOW=1<<31
    wqsf_vals = np.full((20, 20), 2, dtype=np.uint64)
    if all_cloudy:
        wqsf_vals[:, :] |= np.uint64(8)
    else:
        wqsf_vals[:10, :] |= np.uint64(8)  # North half cloudy, south half clear

    wqsf_nc = base_dir / "wqsf.nc"
    xr.Dataset(
        {
            "WQSF": xr.DataArray(
                wqsf_vals,
                dims=["rows", "columns"],
                attrs={
                    "flag_meanings": "INVALID WATER LAND CLOUD SNOW_ICE CLOUD_AMBIGUOUS CLOUD_MARGIN CLOUD_SHADOW",
                    "flag_masks": np.array([1, 2, 4, 8, 16, 8388608, 16777216, 1 << 31], dtype=np.uint64),
                },
            )
        }
    ).to_netcdf(wqsf_nc)

    chl_nc = base_dir / "chl_nn.nc"
    xr.Dataset({"CHL_NN": (("rows", "columns"), np.full((20, 20), 1.5, dtype=np.float32))}).to_netcdf(chl_nc)

    # Col 4 uses chlor_a.nc / chlor_a instead of chl_oc4me.nc / CHL_OC4ME
    chl_a_nc = base_dir / "chlor_a.nc"
    xr.Dataset({"chlor_a": (("rows", "columns"), np.full((20, 20), 2.25, dtype=np.float32))}).to_netcdf(chl_a_nc)

    return {
        "geo-coordinates": geo_nc,
        "wqsf": wqsf_nc,
        "chl-Nn": chl_nc,
        "chlor-a": chl_a_nc,
    }


def _fake_stac_item(item_id: str, start_dt: str, collection: str, cloud_cover: float = 50.0) -> dict:
    return {
        "id": item_id,
        "collection": collection,
        "properties": {
            "datetime": start_dt,
            "start_datetime": start_dt,
            "platform": "sentinel-3a",
            "eo:cloud_cover": cloud_cover,
            "product:timeliness_category": "NT" if collection.endswith("-ntc") else "NR",
        },
        "assets": {
            "geo-coordinates": {
                "href": "s3://eodata/x/geo_coordinates.nc",
                "alternate": {"https": {"href": "https://zipper.example/geo_coordinates.nc"}},
            },
            "wqsf": {
                "href": "s3://eodata/x/wqsf.nc",
                "alternate": {"https": {"href": "https://zipper.example/wqsf.nc"}},
            },
            "chl-Nn": {
                "href": "s3://eodata/x/chl_nn.nc",
                "alternate": {"https": {"href": "https://zipper.example/chl_nn.nc"}},
            },
            "chlor-a": {
                "href": "s3://eodata/x/chlor_a.nc",
                "alternate": {"https": {"href": "https://zipper.example/chlor_a.nc"}},
            },
        },
    }


def test_sen3_cdse_requires_credentials(monkeypatch):
    for key in ("CDSE_USER", "CDSE_PASS", "CDSE_USERNAME", "CDSE_PASSWORD"):
        monkeypatch.delenv(key, raising=False)
    with pytest.raises(ValueError, match="CDSE credentials required"):
        Sen3CDSEDownloader()


def test_sen3_cdse_accepts_both_env_var_conventions(monkeypatch):
    for key in ("CDSE_USER", "CDSE_PASS", "CDSE_USERNAME", "CDSE_PASSWORD"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("CDSE_USERNAME", "u")
    monkeypatch.setenv("CDSE_PASSWORD", "p")
    dl = Sen3CDSEDownloader(variables=["CHL_NN"])
    assert dl.frequency == "daily"
    # CLOUD_MASK is always included by default
    assert dl.variables == ["CHL_NN", "CLOUD_MASK"]


def test_sen3_cdse_fetch_emits_cloud_mask_and_resolves_col4_aliases(tmp_path, monkeypatch):
    monkeypatch.setenv("CDSE_USER", "u")
    monkeypatch.setenv("CDSE_PASS", "p")

    nc_files = _write_synthetic_s3_assets(tmp_path / "src_nc", all_cloudy=False)
    ntc_item = _fake_stac_item(
        "S3A_OL_2_WFR____20260702T180000_20260702T180300_20260703T000000_0180_141_266_1800_MAR_O_NT_004",
        "2026-07-02T18:00:00Z",
        "sentinel-3-olci-2-wfr-ntc",
    )
    # Duplicate NRT item for the same overpass should be deduplicated in favor of NTC
    nrt_dup = _fake_stac_item(
        "S3A_OL_2_WFR____20260702T180005_20260702T180305_20260702T190000_0180_141_266_1800_MAR_O_NR_004",
        "2026-07-02T18:00:05Z",
        "sentinel-3-olci-2-wfr-nrt",
    )

    dl = Sen3CDSEDownloader(
        product_type="OL_2_WFR",
        variables=["CHL_NN", "CHL_OC4ME"],  # CHL_OC4ME should seamlessly resolve to Col 4 chlor_a!
        resolution_deg=0.02,
        max_workers=1,
    )

    fake_resp = MagicMock()
    fake_resp.json.return_value = {"features": [nrt_dup, ntc_item], "links": []}
    monkeypatch.setattr(dl, "_request_with_rate_limit", lambda *a, **k: fake_resp)

    download_calls = []

    def fake_download_asset(item_cache_dir, asset_key, asset):
        download_calls.append(asset_key)
        return nc_files[asset_key]

    monkeypatch.setattr(dl, "_download_asset", fake_download_asset)

    out_dir = tmp_path / "out"
    reports = dl.fetch(
        polygon=TEST_POLYGON,
        time_frame=TEST_TIME_FRAME,
        output_dir=out_dir,
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )

    # 3 variables (CHL_NN, CHL_OC4ME, CLOUD_MASK) for 1 deduplicated NTC swath
    assert len(reports) == 3
    assert all(r.download_successful for r in reports)
    by_var = {r.variable_name: r for r in reports}
    assert set(by_var.keys()) == {"CHL_NN", "CHL_OC4ME", "CLOUD_MASK"}
    assert by_var["CHL_OC4ME"].metadata["source_variable"] == "chlor_a"
    assert by_var["CLOUD_MASK"].metadata["collection"] == "sentinel-3-olci-2-wfr-ntc"
    assert 0.3 < by_var["CLOUD_MASK"].metadata["aoi_cloud_fraction"] < 0.7

    # Verify CLOUD_MASK GeoTIFF has both 0 (clear) and 1 (cloud)
    with rasterio.open(by_var["CLOUD_MASK"].path) as src:
        cm = src.read(1)
        assert set(np.unique(cm)) <= {0, 1, 255}
        assert 0 in cm and 1 in cm

    # Verify raw CHL_NN is NOT masked by default (mask_clouds=False)
    with rasterio.open(by_var["CHL_NN"].path) as src:
        chl = src.read(1)
        assert np.allclose(chl, 1.5)

    # Re-running fetch should skip all downloads via pre-flight GeoTIFF validation
    download_calls.clear()
    reports_again = dl.fetch(
        polygon=TEST_POLYGON,
        time_frame=TEST_TIME_FRAME,
        output_dir=out_dir,
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )
    assert len(reports_again) == 3
    assert all(r.download_successful for r in reports_again)
    assert download_calls == []


def test_sen3_cdse_skip_fully_cloudy_avoids_band_downloads(tmp_path, monkeypatch):
    monkeypatch.setenv("CDSE_USER", "u")
    monkeypatch.setenv("CDSE_PASS", "p")

    nc_files = _write_synthetic_s3_assets(tmp_path / "src_nc", all_cloudy=True)
    item = _fake_stac_item(
        "S3A_OL_2_WFR____20260702T180000_20260702T180300_20260703T000000_0180_141_266_1800_MAR_O_NT_004",
        "2026-07-02T18:00:00Z",
        "sentinel-3-olci-2-wfr-ntc",
    )

    dl = Sen3CDSEDownloader(
        variables=["CHL_NN"],
        skip_fully_cloudy=True,
        resolution_deg=0.02,
        max_workers=1,
    )
    fake_resp = MagicMock()
    fake_resp.json.return_value = {"features": [item], "links": []}
    monkeypatch.setattr(dl, "_request_with_rate_limit", lambda *a, **k: fake_resp)

    downloaded = []
    monkeypatch.setattr(dl, "_download_asset", lambda _d, k, _a: (downloaded.append(k) or nc_files[k]))

    reports = dl.fetch(
        polygon=TEST_POLYGON,
        time_frame=TEST_TIME_FRAME,
        output_dir=tmp_path / "out",
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )
    assert reports == []
    # Only geo-coordinates and wqsf were fetched; chl-Nn was never downloaded!
    assert downloaded == ["geo-coordinates", "wqsf"]


def test_sen3_cdse_distinct_configs_do_not_reuse_stale_geotiffs(tmp_path, monkeypatch):
    monkeypatch.setenv("CDSE_USER", "u")
    monkeypatch.setenv("CDSE_PASS", "p")

    nc_files = _write_synthetic_s3_assets(tmp_path / "src_nc", all_cloudy=False)
    item = _fake_stac_item(
        "S3A_OL_2_WFR____20260702T180000_20260702T180300_20260703T000000_0180_141_266_1800_MAR_O_NT_004",
        "2026-07-02T18:00:00Z",
        "sentinel-3-olci-2-wfr-ntc",
    )
    out_dir = tmp_path / "out"
    cache_dir = tmp_path / "cache"

    def _run(resolution_deg: float, mask_clouds: bool):
        dl = Sen3CDSEDownloader(
            product_type="OL_2_WFR",
            variables=["CHL_NN"],
            include_cloud_mask=False,
            resolution_deg=resolution_deg,
            mask_clouds=mask_clouds,
            max_workers=1,
        )
        fake_resp = MagicMock()
        fake_resp.json.return_value = {"features": [item], "links": []}
        monkeypatch.setattr(dl, "_request_with_rate_limit", lambda *a, **k: fake_resp)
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

    r_unmasked = _run(resolution_deg=0.02, mask_clouds=False)
    r_masked = _run(resolution_deg=0.02, mask_clouds=True)
    r_finer = _run(resolution_deg=0.01, mask_clouds=False)

    assert len({r_unmasked.path, r_masked.path, r_finer.path}) == 3
    with rasterio.open(r_unmasked.path) as src:
        assert np.allclose(src.read(1), 1.5)
    with rasterio.open(r_masked.path) as src:
        arr = src.read(1)
        assert np.isnan(arr).any() and np.isfinite(arr).any()


def test_sen3_cdse_mask_clouds_fails_when_flag_asset_missing(tmp_path, monkeypatch):
    monkeypatch.setenv("CDSE_USER", "u")
    monkeypatch.setenv("CDSE_PASS", "p")

    nc_files = _write_synthetic_s3_assets(tmp_path / "src_nc", all_cloudy=False)
    item = _fake_stac_item(
        "S3A_OL_2_WFR____20260702T180000_20260702T180300_20260703T000000_0180_141_266_1800_MAR_O_NT_004",
        "2026-07-02T18:00:00Z",
        "sentinel-3-olci-2-wfr-ntc",
    )
    del item["assets"]["wqsf"]

    dl = Sen3CDSEDownloader(
        product_type="OL_2_WFR",
        variables=["CHL_NN"],
        include_cloud_mask=False,
        mask_clouds=True,
        resolution_deg=0.02,
        max_workers=1,
    )
    fake_resp = MagicMock()
    fake_resp.json.return_value = {"features": [item], "links": []}
    monkeypatch.setattr(dl, "_request_with_rate_limit", lambda *a, **k: fake_resp)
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


def test_sen3_cdse_integration(tmp_path):
    """Live integration test; runs only when RUN_INTEGRATION=1."""
    if os.environ.get("RUN_INTEGRATION") != "1":
        pytest.skip("Set RUN_INTEGRATION=1 to run live CDSE Sentinel-3 integration test.")
    dl = Sen3CDSEDownloader(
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
