import datetime
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import duckdb
import numpy as np
import pyproj
import pytest
import rasterio
from affine import Affine
from shapely.geometry import box, mapping
from shapely.ops import transform as shapely_transform

from fetcheo.downloaders._downloader import ItemDownloadReport
from fetcheo.downloaders.sen2_aws import Sen2AWSDownloader
from fetcheo.loader import DOWNLOADER_DICT, FetchEOLoader


def _utm_box_to_wgs84_polygon(minx: float, miny: float, maxx: float, maxy: float, epsg: int = 32627) -> dict:
    """Convert a UTM bounding box into a WGS84 GeoJSON Polygon geometry."""
    transformer = pyproj.Transformer.from_crs(f"EPSG:{epsg}", "EPSG:4326", always_xy=True).transform
    geom = shapely_transform(transformer, box(minx, miny, maxx, maxy))
    return mapping(geom)


def _write_synthetic_utm_tif(
    path: Path,
    *,
    data: np.ndarray,
    origin_x: float = 400000.0,
    origin_y: float = 7110000.0,
    res_m: float = 10.0,
    epsg: int = 32627,
    descriptions: tuple[str, ...] = (),
) -> Path:
    """Create a synthetic UTM GeoTIFF on disk for offline tests."""
    if data.ndim == 2:
        data = data[np.newaxis, :, :]
    count, height, width = data.shape
    transform = Affine(res_m, 0.0, origin_x, 0.0, -res_m, origin_y)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=height,
        width=width,
        count=count,
        dtype=data.dtype,
        crs=f"EPSG:{epsg}",
        transform=transform,
    ) as dst:
        dst.write(data)
        for i, desc in enumerate(descriptions, start=1):
            dst.set_band_description(i, desc)
    return path


def _make_mock_stac_item(
    *,
    item_id: str,
    mgrs_tile: str,
    dt_str: str,
    tile_geom: dict,
    assets: dict,
    cloud_cover: float = 5.0,
):
    coords = tile_geom["coordinates"][0]
    lons = [p[0] for p in coords]
    lats = [p[1] for p in coords]
    bbox = [min(lons), min(lats), max(lons), max(lats)]
    return SimpleNamespace(
        id=item_id,
        properties={
            "datetime": dt_str,
            "s2:mgrs_tile": mgrs_tile,
            "eo:cloud_cover": cloud_cover,
        },
        geometry=tile_geom,
        bbox=bbox,
        assets={k: SimpleNamespace(href=v) for k, v in assets.items()},
    )


def test_sen2_aws_registered_in_downloader_dict():
    assert "sen2_aws" in DOWNLOADER_DICT
    assert DOWNLOADER_DICT["sen2_aws"].endswith("Sen2AWSDownloader")


def test_sen2_aws_init_is_lazy_and_validates_args():
    with patch("fetcheo.downloaders.sen2_aws.Client.open") as mock_open:
        dl = Sen2AWSDownloader(
            data_type="l2a",
            bands=["B4", "B3", "B2"],
            target_resolution_m=100.0,
            max_cloud_cover=20.0,
            max_workers=2,
        )
        # Must NOT touch the network during __init__
        mock_open.assert_not_called()
        assert dl.frequency == "daily"
        assert dl.bands == ["B4", "B3", "B2"]
        assert dl.target_resolution_m == 100.0
        assert dl.max_cloud_cover == 20.0

    with pytest.raises(ValueError, match="target_resolution_m"):
        Sen2AWSDownloader(target_resolution_m=-10.0)
    with pytest.raises(ValueError, match="max_cloud_cover"):
        Sen2AWSDownloader(max_cloud_cover=150.0)
    with pytest.raises(ValueError, match="bands"):
        Sen2AWSDownloader(bands=[])
    with pytest.raises(ValueError, match="max_workers"):
        Sen2AWSDownloader(max_workers=0)


def test_visual_three_band_stacking_crop_and_downsample_preserves_rgb_bounds_and_descriptions(tmp_path):
    """Regression test for bugs #1, #4, #5: 3-band VISUAL, band descriptions, and exact bounds."""
    # Tile covers 400000..401000 E, 7109000..7110000 N (100x100 px at 10 m)
    rgb = np.zeros((3, 100, 100), dtype=np.uint8)
    rgb[0, :, :] = 50   # R
    rgb[1, :, :] = 120  # G
    rgb[2, :, :] = 210  # B
    cached_visual = tmp_path / "cache" / "S2_27VWL_20240715T125311_visual.tif"
    cached_visual.parent.mkdir(parents=True, exist_ok=True)
    _write_synthetic_utm_tif(
        cached_visual,
        data=rgb,
        origin_x=400000.0,
        origin_y=7110000.0,
        res_m=10.0,
    )

    tile_geom = _utm_box_to_wgs84_polygon(400000.0, 7109000.0, 401000.0, 7110000.0)
    # Request a sub-box (400100..400850 E, 7109200..7109900 N) -> 750m x 700m (non-multiple of 100m!)
    req_poly = _utm_box_to_wgs84_polygon(400100.0, 7109200.0, 400850.0, 7109900.0)

    item = _make_mock_stac_item(
        item_id="S2A_27VWL_20240715_0_L2A",
        mgrs_tile="27VWL",
        dt_str="2024-07-15T12:53:11Z",
        tile_geom=tile_geom,
        assets={"visual": "https://example.com/TCI.tif"},
    )

    mock_search = MagicMock()
    mock_search.items.return_value = [item]
    mock_catalog = MagicMock()
    mock_catalog.search.return_value = mock_search

    dl = Sen2AWSDownloader(
        bands=["VISUAL"],
        target_resolution_m=100.0,
        max_cloud_cover=15.0,
        max_workers=1,
    )
    dl.catalog = mock_catalog

    out_dir = tmp_path / "out"
    reports = dl.fetch(
        polygon=req_poly,
        time_frame=(datetime.datetime(2024, 7, 1), datetime.datetime(2024, 7, 31)),
        output_dir=out_dir,
        cache_dir=cached_visual.parent,
        show_progress=False,
    )

    # Cloud cover query forwarded to STAC search
    search_kwargs = mock_catalog.search.call_args.kwargs
    assert search_kwargs["query"] == {"eo:cloud_cover": {"lte": 15.0}}

    assert len(reports) == 1
    rep = reports[0]
    assert rep.download_successful is True
    assert rep.path.exists()

    with rasterio.open(rep.path) as src:
        assert src.count == 3
        assert src.descriptions == ("VISUAL_R", "VISUAL_G", "VISUAL_B")
        arr = src.read()
        # Interior pixels should preserve distinct R, G, B channel values
        assert np.any(arr[0] == 50)
        assert np.any(arr[1] == 120)
        assert np.any(arr[2] == 210)
        # Pixel resolution is close to 100 m and bounds match cropped extent cleanly
        assert 85.0 <= abs(src.res[0]) <= 115.0
        assert 85.0 <= abs(src.res[1]) <= 115.0
        # Bounds must cover the requested UTM box (no eastern/southern truncation drift)
        assert src.bounds.left <= 400100.0 + 10.0
        assert src.bounds.right >= 400850.0 - 10.0
        assert src.bounds.bottom <= 7109200.0 + 10.0
        assert src.bounds.top >= 7109900.0 - 10.0


def test_mixed_resolution_spectral_bands_and_failure_preserves_cache(tmp_path):
    """Verify 10m + 20m band stacking preserves descriptions and failures don't delete cached bands."""
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    # 10 m Red band (40x40) and 20 m SWIR band (20x20) covering identical 400m x 400m area
    _write_synthetic_utm_tif(
        cache_dir / "S2_27VWL_20240715T125311_red.tif",
        data=np.full((1, 40, 40), 1000, dtype=np.uint16),
        origin_x=400000.0,
        origin_y=7110000.0,
        res_m=10.0,
    )
    _write_synthetic_utm_tif(
        cache_dir / "S2_27VWL_20240715T125311_swir16.tif",
        data=np.full((1, 20, 20), 2500, dtype=np.uint16),
        origin_x=400000.0,
        origin_y=7110000.0,
        res_m=20.0,
    )

    tile_geom = _utm_box_to_wgs84_polygon(400000.0, 7109600.0, 400400.0, 7110000.0)
    item = _make_mock_stac_item(
        item_id="S2A_27VWL_20240715_0_L2A",
        mgrs_tile="27VWL",
        dt_str="2024-07-15T12:53:11Z",
        tile_geom=tile_geom,
        assets={"red": "https://example.com/B04.tif", "swir16": "https://example.com/B11.tif"},
    )

    mock_search = MagicMock()
    mock_search.items.return_value = [item]
    mock_catalog = MagicMock()
    mock_catalog.search.return_value = mock_search

    dl = Sen2AWSDownloader(bands=["B4", "B11"], max_workers=1)
    dl.catalog = mock_catalog

    # Success case
    reports = dl.fetch(
        polygon=tile_geom,
        time_frame=(datetime.datetime(2024, 7, 15), datetime.datetime(2024, 7, 15)),
        output_dir=tmp_path / "out_ok",
        cache_dir=cache_dir,
        show_progress=False,
    )
    assert len(reports) == 1 and reports[0].download_successful
    with rasterio.open(reports[0].path) as src:
        assert src.count == 2
        assert src.descriptions == ("B4", "B11")
        assert src.shape == (40, 40)
        assert int(src.read(1).mean()) == 1000
        assert int(src.read(2).mean()) == 2500

    # Failure during post-processing must NOT delete cached raw bands
    with patch.object(dl, "_downsample_raster", side_effect=RuntimeError("boom")):
        fail_reports = dl.fetch(
            polygon=tile_geom,
            time_frame=(datetime.datetime(2024, 7, 15), datetime.datetime(2024, 7, 15)),
            output_dir=tmp_path / "out_fail",
            cache_dir=cache_dir,
            target_resolution_m=50.0,
            show_progress=False,
        )
    assert len(fail_reports) == 1
    assert fail_reports[0].download_successful is False
    assert "boom" in fail_reports[0].error
    assert not fail_reports[0].path.exists()
    assert (cache_dir / "S2_27VWL_20240715T125311_red.tif").exists()
    assert (cache_dir / "S2_27VWL_20240715T125311_swir16.tif").exists()


def test_fetcheo_loader_and_duckdb_no_collision_for_same_timestamp_tiles(tmp_path):
    """Two adjacent MGRS tiles at the exact same timestamp must both be stored in DuckDB."""
    cache_dir = tmp_path / "cache" / "sen2_aws"
    cache_dir.mkdir(parents=True, exist_ok=True)

    for tile, origin_x in [("27VWL", 400000.0), ("27VWM", 401000.0)]:
        _write_synthetic_utm_tif(
            cache_dir / f"S2_{tile}_20240715T125311_visual.tif",
            data=np.full((3, 50, 50), 100, dtype=np.uint8),
            origin_x=origin_x,
            origin_y=7110000.0,
            res_m=10.0,
        )

    tile1_geom = _utm_box_to_wgs84_polygon(400000.0, 7109500.0, 400500.0, 7110000.0)
    tile2_geom = _utm_box_to_wgs84_polygon(401000.0, 7109500.0, 401500.0, 7110000.0)
    req_poly = _utm_box_to_wgs84_polygon(399900.0, 7109400.0, 401600.0, 7110100.0)

    items = [
        _make_mock_stac_item(
            item_id="S2A_27VWL_20240715_0_L2A",
            mgrs_tile="27VWL",
            dt_str="2024-07-15T12:53:11Z",
            tile_geom=tile1_geom,
            assets={"visual": "https://example.com/1.tif"},
        ),
        _make_mock_stac_item(
            item_id="S2A_27VWM_20240715_0_L2A",
            mgrs_tile="27VWM",
            dt_str="2024-07-15T12:53:11Z",
            tile_geom=tile2_geom,
            assets={"visual": "https://example.com/2.tif"},
        ),
    ]

    mock_search = MagicMock()
    mock_search.items.return_value = items
    mock_catalog = MagicMock()
    mock_catalog.search.return_value = mock_search

    db_path = tmp_path / "test.duckdb"
    loader = FetchEOLoader(
        downloader_config={"sen2_aws": True},
        downloader_kwargs={
            "sen2_aws": {
                "bands": ["VISUAL"],
                "target_resolution_m": 50.0,
                "max_workers": 2,
            }
        },
        db_path=db_path,
    )
    loader.downloaders["sen2_aws"].catalog = mock_catalog

    reports = loader.fetch(
        polygon=req_poly,
        time_frame=(datetime.datetime(2024, 7, 15), datetime.datetime(2024, 7, 15)),
        location_nickname="iceland_unit",
        output_dir=tmp_path / "data",
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )

    assert len(reports) == 2
    assert all(r.download_successful for r in reports)

    con = duckdb.connect(str(db_path))
    try:
        rows = con.execute(
            "SELECT variable_name, frequency, download_status, file_size_bytes, metadata "
            "FROM geotiff_catalog ORDER BY variable_name"
        ).fetchall()
    finally:
        con.close()

    assert len(rows) == 2
    assert rows[0][0] == "sentinel-2-l2a_27VWL_VISUAL"
    assert rows[1][0] == "sentinel-2-l2a_27VWM_VISUAL"
    assert all(r[1] == "daily" and r[2] == "success" and r[3] > 0 for r in rows)
    meta0 = json.loads(rows[0][4]) if isinstance(rows[0][4], str) else rows[0][4]
    assert meta0["mgrs_tile"] == "27VWL"


def test_split_bands_exports_separate_geotiffs_preserving_native_resolution(tmp_path):
    """When split_bands=True, each requested band is exported as its own GeoTIFF at native resolution."""
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    _write_synthetic_utm_tif(
        cache_dir / "S2_27VWL_20240715T125311_red.tif",
        data=np.full((1, 40, 40), 1000, dtype=np.uint16),
        origin_x=400000.0,
        origin_y=7110000.0,
        res_m=10.0,
    )
    _write_synthetic_utm_tif(
        cache_dir / "S2_27VWL_20240715T125311_swir16.tif",
        data=np.full((1, 20, 20), 2500, dtype=np.uint16),
        origin_x=400000.0,
        origin_y=7110000.0,
        res_m=20.0,
    )

    tile_geom = _utm_box_to_wgs84_polygon(400000.0, 7109600.0, 400400.0, 7110000.0)
    item = _make_mock_stac_item(
        item_id="S2A_27VWL_20240715_0_L2A",
        mgrs_tile="27VWL",
        dt_str="2024-07-15T12:53:11Z",
        tile_geom=tile_geom,
        assets={"red": "https://example.com/B04.tif", "swir16": "https://example.com/B11.tif"},
    )

    mock_search = MagicMock()
    mock_search.items.return_value = [item]
    mock_catalog = MagicMock()
    mock_catalog.search.return_value = mock_search

    dl = Sen2AWSDownloader(bands=["B4", "B11"], split_bands=True, max_workers=1)
    dl.catalog = mock_catalog

    reports = dl.fetch(
        polygon=tile_geom,
        time_frame=(datetime.datetime(2024, 7, 15), datetime.datetime(2024, 7, 15)),
        output_dir=tmp_path / "out_split",
        cache_dir=cache_dir,
        show_progress=False,
    )

    assert len(reports) == 2
    assert all(r.download_successful for r in reports)
    by_var = {r.variable_name: r for r in reports}
    assert set(by_var.keys()) == {"sentinel-2-l2a_27VWL_B4", "sentinel-2-l2a_27VWL_B11"}

    with rasterio.open(by_var["sentinel-2-l2a_27VWL_B4"].path) as src_b4:
        assert src_b4.count == 1
        assert src_b4.descriptions == ("B4",)
        assert src_b4.shape == (40, 40)
        assert abs(src_b4.res[0]) == pytest.approx(10.0)

    with rasterio.open(by_var["sentinel-2-l2a_27VWL_B11"].path) as src_b11:
        assert src_b11.count == 1
        assert src_b11.descriptions == ("B11",)
        assert src_b11.shape == (20, 20)
        assert abs(src_b11.res[0]) == pytest.approx(20.0)


def test_resolution_tag_formatting_distinct_and_clean():
    """Integer resolutions keep clean '_100m' tags while fractional resolutions never collide."""
    assert Sen2AWSDownloader._format_resolution_tag(None) == ""
    assert Sen2AWSDownloader._format_resolution_tag(100.0) == "_100m"
    assert Sen2AWSDownloader._format_resolution_tag(10.1) == "_10p1m"
    assert Sen2AWSDownloader._format_resolution_tag(10.4) == "_10p4m"
    assert "." not in Sen2AWSDownloader._format_resolution_tag(12.75)


def test_corrupt_cached_band_is_evicted_and_redownloaded(tmp_path):
    """Non-empty corrupt cached GeoTIFFs must be evicted and re-downloaded cleanly."""
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir(parents=True, exist_ok=True)

    # Plant a corrupt non-empty file in cache for B4
    corrupt_path = cache_dir / "S2_27VWL_20240715T125311_red.tif"
    corrupt_path.write_bytes(b"not a real geotiff payload")

    # Prepare valid GeoTIFF bytes that our mocked HTTP response will serve
    valid_source = tmp_path / "source_red.tif"
    _write_synthetic_utm_tif(
        valid_source,
        data=np.full((1, 20, 20), 777, dtype=np.uint16),
        origin_x=400000.0,
        origin_y=7110000.0,
        res_m=10.0,
    )
    valid_bytes = valid_source.read_bytes()

    tile_geom = _utm_box_to_wgs84_polygon(400000.0, 7109800.0, 400200.0, 7110000.0)
    item = _make_mock_stac_item(
        item_id="S2A_27VWL_20240715_0_L2A",
        mgrs_tile="27VWL",
        dt_str="2024-07-15T12:53:11Z",
        tile_geom=tile_geom,
        assets={"red": "https://example.com/B04.tif"},
    )

    mock_resp = MagicMock()
    mock_resp.__enter__.return_value = mock_resp
    mock_resp.__exit__.return_value = False
    mock_resp.raise_for_status.return_value = None
    mock_resp.iter_content.return_value = [valid_bytes]

    mock_session = MagicMock()
    mock_session.get.return_value = mock_resp

    dl = Sen2AWSDownloader(bands=["B4"], max_workers=1)
    with patch.object(dl, "_build_session", return_value=mock_session):
        paths = dl._ensure_download(
            item, ["B4"], "S2_27VWL_20240715T125311", cache_dir=cache_dir
        )

    assert len(paths) == 1
    assert mock_session.get.call_count == 1
    assert Sen2AWSDownloader._is_readable_raster(paths[0])
    with rasterio.open(paths[0]) as src:
        assert int(src.read(1).mean()) == 777


def test_interrupted_postprocessing_never_publishes_out_path(tmp_path):
    """If post-processing fails, final out_path must never exist and temp stack must be cleaned."""
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    _write_synthetic_utm_tif(
        cache_dir / "S2_27VWL_20240715T125311_red.tif",
        data=np.full((1, 40, 40), 1000, dtype=np.uint16),
        origin_x=400000.0,
        origin_y=7110000.0,
        res_m=10.0,
    )

    tile_geom = _utm_box_to_wgs84_polygon(400000.0, 7109600.0, 400400.0, 7110000.0)
    item = _make_mock_stac_item(
        item_id="S2A_27VWL_20240715_0_L2A",
        mgrs_tile="27VWL",
        dt_str="2024-07-15T12:53:11Z",
        tile_geom=tile_geom,
        assets={"red": "https://example.com/B04.tif"},
    )
    mock_search = MagicMock()
    mock_search.items.return_value = [item]
    mock_catalog = MagicMock()
    mock_catalog.search.return_value = mock_search

    out_dir = tmp_path / "out_atomic"
    dl = Sen2AWSDownloader(bands=["B4"], target_resolution_m=50.0, max_workers=1)
    dl.catalog = mock_catalog

    def _fail_and_verify_unpublished(raster_path, res_m):
        # Verify out_path has NOT been published yet when downsampling starts!
        published_tifs = [p for p in out_dir.glob("*.tif") if not p.name.startswith(".")]
        assert published_tifs == []
        raise RuntimeError("simulated interruption")

    with patch.object(dl, "_downsample_raster", side_effect=_fail_and_verify_unpublished):
        reports = dl.fetch(
            polygon=tile_geom,
            time_frame=(datetime.datetime(2024, 7, 15), datetime.datetime(2024, 7, 15)),
            output_dir=out_dir,
            cache_dir=cache_dir,
            show_progress=False,
        )

    assert len(reports) == 1
    assert reports[0].download_successful is False
    # Neither final out_path nor hidden temp files should remain
    assert list(out_dir.glob("*.tif")) == []


def test_sen2_aws_integration(tmp_path):
    """
    Live integration test for Sen2AWSDownloader against Element84 Earth Search STAC on AWS.
    Only runs when RUN_INTEGRATION=1 is set in the environment.
    """
    if os.environ.get("RUN_INTEGRATION") != "1":
        pytest.skip("Set RUN_INTEGRATION=1 to run live Sentinel-2 AWS integration test.")

    test_polygon = {
        "type": "Polygon",
        "coordinates": [
            [
                [-21.95, 64.10],
                [-21.75, 64.10],
                [-21.75, 64.20],
                [-21.95, 64.20],
                [-21.95, 64.10],
            ]
        ],
    }

    downloader = Sen2AWSDownloader(
        data_type="l2a",
        bands=["VISUAL"],
        target_resolution_m=100.0,
        max_cloud_cover=25.0,
        max_workers=2,
    )

    reports = downloader.fetch(
        polygon=test_polygon,
        time_frame=(datetime.datetime(2025, 7, 10), datetime.datetime(2025, 7, 18)),
        output_dir=tmp_path / "out",
        cache_dir=tmp_path / "cache",
        show_progress=False,
    )

    assert len(reports) >= 1, "Expected at least one matching Sentinel-2 scene"
    assert all(isinstance(r, ItemDownloadReport) for r in reports)
    successful = [r for r in reports if r.download_successful]
    assert len(successful) >= 1

    # Verify GeoTIFF integrity, 3-band RGB, descriptions, and ~100 m downsampled resolution
    sample_report = successful[0]
    assert sample_report.data_source == "S2"
    assert sample_report.path.exists()
    with rasterio.open(sample_report.path) as src:
        assert src.count == 3
        assert src.descriptions == ("VISUAL_R", "VISUAL_G", "VISUAL_B")
        assert 90.0 <= abs(src.res[0]) <= 110.0
        assert 90.0 <= abs(src.res[1]) <= 110.0
        assert src.read().size > 0
