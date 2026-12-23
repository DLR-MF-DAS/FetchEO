from __future__ import annotations

import datetime
import hashlib
import os
from pathlib import Path

import numpy as np
import pytest
import rasterio
import xarray as xr

from fetcheo.downloaders.dive_raincell import DIVERainCellDownloader
from fetcheo.loader import DOWNLOADER_DICT


ENGLISH_CHANNEL_POLYGON = {
    "type": "Polygon",
    "coordinates": [[
        [-6.0, 47.0],
        [2.0, 47.0],
        [2.0, 51.0],
        [-6.0, 51.0],
        [-6.0, 47.0],
    ]],
}


def _write_raincell_fixture(path: Path) -> Path:
    """Create a compact 3-patch NetCDF fixture matching Zenodo record 24937453."""
    x = np.array([-1.5, -0.5, 0.5, 1.5], dtype=np.float32)
    y = np.array([-1.5, -0.5, 0.5, 1.5], dtype=np.float32)
    ny, nx = len(y), len(x)

    # Patches 0 & 1 share the same SAR overpass timestamp (different cell_ids);
    # Patch 2 is outside the polygon (lon=5.0).
    times = np.array(
        ["2018-03-17T06:23:55", "2018-03-17T06:23:55", "2018-03-18T06:23:55"],
        dtype="datetime64[ns]",
    )
    valid = np.ones((3, ny, nx), dtype=np.uint8)
    valid[0, 0, 0] = 0  # bottom-left pixel (y=-1.5, x=-1.5) invalid -> bottom row after flip

    arome_speed = np.arange(3 * ny * nx, dtype=np.float32).reshape(3, ny, nx)
    sar_speed = arome_speed + 1.5
    precip = np.full((3, ny, nx), 0.25, dtype=np.float32)

    ds = xr.Dataset(
        {
            "valid": (("patch", "y", "x"), valid, {"units": "1", "long_name": "Valid pixel mask"}),
            "arome_speed": (
                ("patch", "y", "x"),
                arome_speed,
                {"units": "m s-1", "long_name": "AROME 10 m wind speed"},
            ),
            "sar_speed": (
                ("patch", "y", "x"),
                sar_speed,
                {"units": "m s-1", "long_name": "SAR sea surface wind speed"},
            ),
            "arome_along": (("patch", "y", "x"), arome_speed, {"units": "m s-1"}),
            "arome_cross": (("patch", "y", "x"), np.zeros((3, ny, nx), dtype=np.float32), {"units": "m s-1"}),
            "sar_along": (("patch", "y", "x"), sar_speed, {"units": "m s-1"}),
            "sar_cross": (("patch", "y", "x"), np.zeros((3, ny, nx), dtype=np.float32), {"units": "m s-1"}),
            "precipitation": (
                ("patch", "y", "x"),
                precip,
                {"units": "mm", "long_name": "Radar precipitation accumulated over 5 min"},
            ),
            "cell_id": (("patch",), np.array([29, 42, 7], dtype=np.uint16)),
            "file_id": (
                ("patch",),
                np.array([
                    "radar_cell_composite_2018_03_17_c29.nc",
                    "radar_cell_composite_2018_03_17_c42.nc",
                    "radar_cell_composite_2018_03_18_c7.nc",
                ]),
            ),
            "centroid_lon": (("patch",), np.array([-5.06, -3.20, 5.00], dtype=np.float32)),
            "centroid_lat": (("patch",), np.array([47.58, 49.10, 48.00], dtype=np.float32)),
            "ambient_wind_to_dir": (("patch",), np.array([90.0, 275.0, 180.0], dtype=np.float32)),
            "ambient_wind_speed": (("patch",), np.array([8.5, 11.2, 6.0], dtype=np.float32)),
            "rc_max_rain": (("patch",), np.array([1.8, 3.4, 0.9], dtype=np.float32)),
        },
        coords={
            "patch": np.array([0, 1, 2], dtype=np.int32),
            "y": y,
            "x": x,
            "time": ("patch", times),
        },
    )
    ds.to_netcdf(path)
    return path


def test_constructor_defaults_validation_and_registry():
    assert "dive_raincell" in DOWNLOADER_DICT
    assert DOWNLOADER_DICT["dive_raincell"].endswith("DIVERainCellDownloader")

    downloader = DIVERainCellDownloader()
    assert downloader.frequency == "event"
    assert downloader.source_url_or_path == "https://zenodo.org/records/24937453"
    assert downloader.data_source_name == "DIVE_RAINCELL"
    assert len(downloader.variables) == 8
    assert downloader.split_variables is True
    assert downloader.mask_invalid is False
    assert downloader.verify_md5 is True

    with pytest.raises(ValueError, match="At least one variable"):
        DIVERainCellDownloader(variables=[])


def test_patch_georeferencing_rotation_math():
    x_km = np.arange(-15.5, 16.0, 1.0, dtype=np.float64)
    y_km = np.arange(-15.5, 16.0, 1.0, dtype=np.float64)

    # Wind blowing East (90 deg): +x = East, +y = North -> standard North-up grid
    crs_e, tf_e, bbox_e = DIVERainCellDownloader._build_patch_georeferencing(
        centroid_lon=-4.0, centroid_lat=49.0, wind_to_dir_deg=90.0, x_km=x_km, y_km=y_km
    )
    assert crs_e.to_proj4().startswith("+proj=aeqd")
    assert tf_e.a == pytest.approx(1000.0)
    assert tf_e.b == pytest.approx(0.0, abs=1e-9)
    assert tf_e.c == pytest.approx(-16000.0)
    assert tf_e.d == pytest.approx(0.0, abs=1e-9)
    assert tf_e.e == pytest.approx(-1000.0)
    assert tf_e.f == pytest.approx(16000.0)
    assert bbox_e[0] < -4.0 < bbox_e[2]
    assert bbox_e[1] < 49.0 < bbox_e[3]

    # Wind blowing North (0 deg): +x = North, +y = West
    _crs_n, tf_n, _bbox_n = DIVERainCellDownloader._build_patch_georeferencing(
        centroid_lon=-4.0, centroid_lat=49.0, wind_to_dir_deg=0.0, x_km=x_km, y_km=y_km
    )
    # Center (col=16, row=16) maps to (0, 0) meters
    center_e, center_n = tf_n * (16.0, 16.0)
    assert center_e == pytest.approx(0.0, abs=1e-6)
    assert center_n == pytest.approx(0.0, abs=1e-6)
    # Determinant = -1e6 (right-handed, no reflection)
    assert tf_n.determinant == pytest.approx(-1e6)


def test_fetch_exports_split_geotiffs_and_distinguishes_same_timestamp_cells(tmp_path):
    nc_path = _write_raincell_fixture(tmp_path / "raincells.nc")
    output_dir = tmp_path / "output"
    downloader = DIVERainCellDownloader(
        source_url_or_path=str(nc_path),
        variables=["arome_speed", "sar_speed"],
    )

    reports = downloader.fetch(
        polygon=ENGLISH_CHANNEL_POLYGON,
        time_frame=(datetime.datetime(2018, 3, 17), datetime.datetime(2018, 3, 19)),
        output_dir=output_dir,
        show_progress=False,
    )

    # Patch 2 is outside polygon -> 2 matching patches x 2 variables = 4 GeoTIFFs
    assert len(reports) == 4
    assert all(r.download_successful for r in reports)
    assert len({r.path for r in reports}) == 4
    assert {r.variable_name for r in reports} == {
        "arome_speed_c29",
        "sar_speed_c29",
        "arome_speed_c42",
        "sar_speed_c42",
    }

    c29_arome = next(r for r in reports if r.variable_name == "arome_speed_c29")
    assert c29_arome.metadata["cell_id"] == 29
    assert c29_arome.metadata["ambient_wind_to_dir"] == pytest.approx(90.0)
    assert c29_arome.metadata["rc_max_rain"] == pytest.approx(1.8)
    assert c29_arome.metadata["base_variable"] == "arome_speed"

    with rasterio.open(c29_arome.path) as src:
        assert src.count == 1
        assert src.width == 4
        assert src.height == 4
        assert src.descriptions == ("arome_speed",)
        assert src.tags()["source_doi"] == "10.5281/zenodo.24937453"
        assert src.tags()["cell_id"] == "29"
        # y is flipped so row 0 is y=+1.5 (indices 12..15) and row 3 is y=-1.5 (indices 0..3)
        np.testing.assert_array_equal(
            src.read(1)[0], np.array([12, 13, 14, 15], dtype=np.float32)
        )
        np.testing.assert_array_equal(
            src.read(1)[3], np.array([0, 1, 2, 3], dtype=np.float32)
        )


def test_fetch_multiband_mask_invalid_and_cache_reuse(tmp_path):
    nc_path = _write_raincell_fixture(tmp_path / "raincells.nc")
    output_dir = tmp_path / "output"
    downloader = DIVERainCellDownloader(
        source_url_or_path=str(nc_path),
        variables=["sar_speed", "valid"],
        split_variables=False,
        mask_invalid=True,
    )
    time_frame = (datetime.datetime(2018, 3, 17), datetime.datetime(2018, 3, 18))

    first = downloader.fetch(
        polygon=ENGLISH_CHANNEL_POLYGON,
        time_frame=time_frame,
        output_dir=output_dir,
        show_progress=False,
    )
    assert len(first) == 2
    assert {r.variable_name for r in first} == {"patch_c29", "patch_c42"}

    c29 = next(r for r in first if r.variable_name == "patch_c29")
    first_mtime = c29.path.stat().st_mtime_ns
    with rasterio.open(c29.path) as src:
        assert src.count == 2
        assert src.descriptions == ("sar_speed", "valid")
        sar_band = src.read(1)
        valid_band = src.read(2)
        # Pixel (y=-1.5, x=-1.5) is row 3, col 0 after flip -> masked to NaN on sar_speed
        assert np.isnan(sar_band[3, 0])
        assert valid_band[3, 0] == 0.0
        assert np.isfinite(sar_band[0, 0])

    # Second call reuses existing GeoTIFFs without rewriting
    second = downloader.fetch(
        polygon=ENGLISH_CHANNEL_POLYGON,
        time_frame=time_frame,
        output_dir=output_dir,
        show_progress=False,
    )
    c29_cached = next(r for r in second if r.variable_name == "patch_c29")
    assert c29_cached.metadata["cached"] is True
    assert c29_cached.path.stat().st_mtime_ns == first_mtime


def test_fetch_handles_empty_window_missing_var_and_acquisition_errors(tmp_path, monkeypatch):
    nc_path = _write_raincell_fixture(tmp_path / "raincells.nc")

    # Empty time range
    downloader = DIVERainCellDownloader(source_url_or_path=str(nc_path))
    empty = downloader.fetch(
        polygon=ENGLISH_CHANNEL_POLYGON,
        time_frame=(datetime.datetime(2025, 1, 1), datetime.datetime(2025, 1, 2)),
        output_dir=tmp_path / "out_empty",
        show_progress=False,
    )
    assert empty == []

    # Unknown variable
    bad_var = DIVERainCellDownloader(
        source_url_or_path=str(nc_path),
        variables=["nonexistent_var"],
    )
    bad_reports = bad_var.fetch(
        polygon=ENGLISH_CHANNEL_POLYGON,
        time_frame=(datetime.datetime(2018, 3, 17), datetime.datetime(2018, 3, 18)),
        output_dir=tmp_path / "out_bad_var",
        show_progress=False,
    )
    assert len(bad_reports) == 1
    assert not bad_reports[0].download_successful
    assert "nonexistent_var" in bad_reports[0].error

    # Acquisition error
    failing = DIVERainCellDownloader()
    monkeypatch.setattr(
        failing,
        "_ensure_local_netcdf",
        lambda *_a, **_kw: (_ for _ in ()).throw(OSError("offline")),
    )
    err_reports = failing.fetch(
        polygon=ENGLISH_CHANNEL_POLYGON,
        time_frame=(datetime.datetime(2018, 3, 17), datetime.datetime(2018, 3, 18)),
        output_dir=tmp_path / "out_err",
        cache_dir=tmp_path / "cache_err",
        show_progress=False,
    )
    assert len(err_reports) == 1
    assert not err_reports[0].download_successful
    assert "offline" in err_reports[0].error


def test_checksum_mismatch_quarantines_corrupt_download(tmp_path):
    content = b"corrupt-raincell-payload"
    actual_md5 = hashlib.md5(content).hexdigest()

    class FakeResponse:
        status_code = 200
        headers = {"content-length": str(len(content))}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def raise_for_status(self):
            pass

        def iter_content(self, chunk_size):
            yield content

    class FakeSession:
        def get(self, url, **kwargs):
            return FakeResponse()

    downloader = DIVERainCellDownloader(verify_md5=True)
    target = tmp_path / downloader.FILENAME
    with pytest.raises(ValueError, match="quarantined"):
        downloader._download_with_resume(
            download_url="https://example.invalid/file.nc",
            target_path=target,
            expected_md5="0" * 32,
            session=FakeSession(),
            show_progress=False,
        )

    quarantined = tmp_path / f"{downloader.FILENAME}.corrupt.{actual_md5[:8]}"
    assert quarantined.read_bytes() == content
    assert not target.exists()


def test_cache_key_invalidates_on_source_path_or_file_change(tmp_path):
    nc_a = _write_raincell_fixture(tmp_path / "raincells_a.nc")
    nc_b = _write_raincell_fixture(tmp_path / "raincells_b.nc")
    output_dir = tmp_path / "output"
    time_frame = (datetime.datetime(2018, 3, 17), datetime.datetime(2018, 3, 18))

    dl_a = DIVERainCellDownloader(source_url_or_path=str(nc_a), variables=["arome_speed"])
    dl_b = DIVERainCellDownloader(source_url_or_path=str(nc_b), variables=["arome_speed"])
    key_a = dl_a._build_cache_key(["arome_speed"], nc_path=nc_a)
    key_b = dl_b._build_cache_key(["arome_speed"], nc_path=nc_b)
    assert key_a != key_b

    first_reports = dl_a.fetch(
        polygon=ENGLISH_CHANNEL_POLYGON,
        time_frame=time_frame,
        output_dir=output_dir,
        show_progress=False,
    )
    assert len(first_reports) == 2
    first_paths = {r.path for r in first_reports}

    # Updating the source NetCDF mtime simulates replacing the local dataset in place
    st = nc_a.stat()
    os.utime(nc_a, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
    key_a_updated = dl_a._build_cache_key(["arome_speed"], nc_path=nc_a)
    assert key_a_updated != key_a

    second_reports = dl_a.fetch(
        polygon=ENGLISH_CHANNEL_POLYGON,
        time_frame=time_frame,
        output_dir=output_dir,
        show_progress=False,
    )
    assert len(second_reports) == 2
    assert all(not r.metadata.get("cached", False) for r in second_reports)
    assert {r.path for r in second_reports}.isdisjoint(first_paths)


def test_dive_raincell_zenodo_integration(tmp_path):
    """Download the 10.7 MB Zenodo record 24937453 NetCDF and export sample patches."""
    if os.environ.get("RUN_INTEGRATION") != "1":
        pytest.skip("Set RUN_INTEGRATION=1 to download Zenodo record 24937453.")

    downloader = DIVERainCellDownloader(
        variables=["arome_speed", "sar_speed", "precipitation"],
        download_companion_files=True,
    )
    cache_dir = tmp_path / "cache"
    reports = downloader.fetch(
        polygon=ENGLISH_CHANNEL_POLYGON,
        time_frame=(datetime.datetime(2018, 3, 17), datetime.datetime(2018, 3, 18)),
        output_dir=tmp_path / "output",
        cache_dir=cache_dir,
        show_progress=False,
    )

    assert (cache_dir / downloader.FILENAME).is_file()
    assert (cache_dir / "dive_uc3_raincell_catalogue.csv").is_file()
    assert (cache_dir / "dive_uc3_raincell_cells.geojson").is_file()
    assert len(reports) >= 3
    assert all(r.download_successful for r in reports)
    for report in reports:
        with rasterio.open(report.path) as src:
            assert src.width == 32 and src.height == 32
            assert src.count == 1
            assert src.tags()["source_doi"] == "10.5281/zenodo.24937453"
