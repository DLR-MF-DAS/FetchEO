import re

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_bounds
import xarray as xr

from fetcheo.downloaders._sen3_common import (
    build_area_definition,
    build_output_config_hash,
    decode_cloud_mask,
    decode_quality_mask,
    make_short_product_id,
    prepare_swath_grid,
    read_sliced_variable,
    write_cog_atomic,
)


def _make_col3_wqsf(values: np.ndarray) -> xr.DataArray:
    """Create a synthetic Collection 3 WQSF DataArray (no COASTLINE bit at 64)."""
    meanings = [
        "INVALID", "WATER", "LAND", "CLOUD", "SNOW_ICE", "INLAND_WATER",
        "TIDAL", "COSMETIC", "SUSPECT", "HISOLZEN", "SATURATED", "MEGLINT",
        "HIGHGLINT", "WHITECAPS", "ADJAC", "WV_FAIL", "PAR_FAIL", "AC_FAIL",
        "OC4ME_FAIL", "OCNN_FAIL", "KDM_FAIL", "CLOUD_AMBIGUOUS", "CLOUD_MARGIN",
    ]
    masks = [
        1, 2, 4, 8, 16, 32,
        64, 128, 256, 512, 1024, 2048,
        4096, 8192, 16384, 32768, 65536, 131072,
        262144, 524288, 2097152, 8388608, 16777216,
    ]
    return xr.DataArray(
        values.astype(np.uint64),
        dims=["rows", "columns"],
        attrs={"flag_meanings": " ".join(meanings), "flag_masks": np.array(masks, dtype=np.uint64)},
    )


def _make_col4_wqsf(values: np.ndarray) -> xr.DataArray:
    """Create a synthetic Collection 4 WQSF DataArray (COASTLINE at 64, CLOUD_SHADOW at 1<<31)."""
    meanings = [
        "INVALID", "WATER", "LAND", "CLOUD", "SNOW_ICE", "INLAND_WATER",
        "COASTLINE", "TIDAL", "COSMETIC", "SUSPECT", "HISOLZEN", "SATURATED",
        "MEGLINT", "HIGHGLINT", "TURBID_ATM", "CLOUD_AMBIGUOUS", "CLOUD_MARGIN",
        "CLOUD_SHADOW",
    ]
    masks = [
        1, 2, 4, 8, 16, 32,
        64, 128, 256, 512, 1024, 2048,
        4096, 8192, 4194304, 8388608, 16777216,
        1 << 31,
    ]
    return xr.DataArray(
        values.astype(np.uint64),
        dims=["rows", "columns"],
        attrs={"flag_meanings": " ".join(meanings), "flag_masks": np.array(masks, dtype=np.uint64)},
    )


def test_dynamic_wqsf_decoding_handles_col3_and_col4_bit_shifts():
    # In Col 3: WATER=2, SUSPECT=256, CLOUD=8, CLOUD_AMBIGUOUS=1<<23
    col3 = _make_col3_wqsf(np.array([[2, 2 | 8, 2 | 256, 2 | (1 << 23)]], dtype=np.uint64))
    assert decode_cloud_mask(col3).tolist() == [[False, True, False, True]]
    assert decode_quality_mask(col3, domain="water").tolist() == [[True, False, False, False]]

    # In Col 4: WATER=2, COSMETIC=256 (not bad!), SUSPECT=512 (bad!), CLOUD_SHADOW=1<<31 (cloud!)
    col4 = _make_col4_wqsf(
        np.array([[2, 2 | 256, 2 | 512, 2 | (1 << 31)]], dtype=np.uint64)
    )
    assert decode_cloud_mask(col4).tolist() == [[False, False, False, True]]
    assert decode_quality_mask(col4, domain="water").tolist() == [[True, True, False, False]]


def test_prepare_swath_grid_subsets_and_resamples_accurately(tmp_path):
    # Create a 50x50 swath covering lon [-125, -123], lat [32, 34]
    lons_1d = np.linspace(-125.0, -123.0, 50)
    lats_1d = np.linspace(34.0, 32.0, 50)
    lon_grid, lat_grid = np.meshgrid(lons_1d, lats_1d)

    geo_path = tmp_path / "geo_coordinates.nc"
    xr.Dataset(
        {
            "longitude": (("rows", "columns"), lon_grid),
            "latitude": (("rows", "columns"), lat_grid),
        }
    ).to_netcdf(geo_path)

    chl_path = tmp_path / "chl_nn.nc"
    chl_data = (lon_grid + 125.0).astype(np.float32)
    xr.Dataset({"CHL_NN": (("rows", "columns"), chl_data)}).to_netcdf(chl_path)

    bbox = [-124.2, 32.8, -123.8, 33.2]
    area_def = build_area_definition(bbox, resolution_deg=0.05)

    prepared = prepare_swath_grid(geo_path, bbox, area_def, radius_of_influence_m=8000.0)
    assert prepared is not None
    # Verify AOI subsetting actually shrank the swath slice dramatically
    assert (prepared.row_slice.stop - prepared.row_slice.start) < 30
    assert (prepared.col_slice.stop - prepared.col_slice.start) < 30

    var_name, sub_da = read_sliced_variable(chl_path, ("CHL_NN",), prepared.row_slice, prepared.col_slice)
    assert var_name == "CHL_NN"
    resampled = prepared.resample(sub_da.values, fill_value=np.nan)
    assert resampled.shape == area_def.shape
    assert np.isfinite(resampled).all()
    assert 0.7 < float(np.nanmean(resampled)) < 1.3

    tif_path = write_cog_atomic(prepared.to_dataarray(resampled, nodata=np.nan), tmp_path / "out.tif")
    assert tif_path.exists()
    with rasterio.open(tif_path) as src:
        assert src.crs.to_string() == "EPSG:4326"
        assert src.count == 1
        assert src.shape == area_def.shape


def test_build_area_definition_guards_tiny_bbox():
    area = build_area_definition([10.0, 60.0, 10.0001, 60.0001], resolution_m=300.0)
    assert area.width >= 1
    assert area.height >= 1


def test_make_short_product_id():
    cdse_id = "S3A_OL_2_WFR____20260710T122933_20260710T123233_20260711T171820_0179_141_266_1800_MAR_O_NT_004"
    short_cdse = make_short_product_id(cdse_id)
    assert re.fullmatch(r"S3A_C141_O266_F1800_[0-9a-f]{10}", short_cdse)

    pc_id = "S3A_OL_2_WFR_20210105T184447_20210105T184747_0179_067_070_2340"
    short_pc = make_short_product_id(pc_id)
    assert re.fullmatch(r"S3A_C067_O070_F2340_[0-9a-f]{10}", short_pc)

    # Distinct product types / timeliness / baselines with identical orbit+frame must not collide
    lfr_id = cdse_id.replace("_WFR_", "_LFR_")
    nrt_id = cdse_id.replace("_NT_004", "_NR_004")
    baseline3_id = cdse_id.replace("_NT_004", "_NT_003")
    ids = {short_cdse, make_short_product_id(lfr_id), make_short_product_id(nrt_id), make_short_product_id(baseline3_id)}
    assert len(ids) == 4


def test_prepared_swath_grid_singleton_axis_preserves_spatial_transform(tmp_path):
    lons_1d = np.linspace(9.9, 10.1, 20)
    lats_1d = np.linspace(60.1, 59.9, 20)
    lon_grid, lat_grid = np.meshgrid(lons_1d, lats_1d)

    geo_path = tmp_path / "geo_coordinates.nc"
    xr.Dataset(
        {
            "longitude": (("rows", "columns"), lon_grid),
            "latitude": (("rows", "columns"), lat_grid),
        }
    ).to_netcdf(geo_path)

    bbox = [10.0, 60.0, 10.002, 60.003]
    area_def = build_area_definition(bbox, resolution_deg=0.05)
    assert area_def.width == 1
    assert area_def.height == 1

    prepared = prepare_swath_grid(geo_path, bbox, area_def, radius_of_influence_m=5000.0)
    assert prepared is not None

    slice_shape = (
        prepared.row_slice.stop - prepared.row_slice.start,
        prepared.col_slice.stop - prepared.col_slice.start,
    )
    resampled = prepared.resample(np.ones(slice_shape, dtype=np.float32), fill_value=np.nan)
    da = prepared.to_dataarray(resampled, nodata=np.nan)
    tif_path = write_cog_atomic(da, tmp_path / "singleton.tif")

    xmin, ymin, xmax, ymax = [float(v) for v in area_def.area_extent]
    expected_transform = from_bounds(xmin, ymin, xmax, ymax, 1, 1)
    with rasterio.open(tif_path) as src:
        assert src.width == 1
        assert src.height == 1
        assert src.bounds.left == pytest.approx(xmin, abs=1e-6)
        assert src.bounds.bottom == pytest.approx(ymin, abs=1e-6)
        assert src.bounds.right == pytest.approx(xmax, abs=1e-6)
        assert src.bounds.top == pytest.approx(ymax, abs=1e-6)
        assert src.transform.almost_equals(expected_transform, precision=1e-6)


def test_prepare_swath_grid_tiny_aoi_between_swath_centers(tmp_path):
    # Swath pixel centers spaced every 0.04 deg: -124.20, -124.16, ..., -124.04, -124.00, -123.96, ...
    lons_1d = np.linspace(-124.2, -123.8, 11)
    lats_1d = np.linspace(33.2, 32.8, 11)
    lon_grid, lat_grid = np.meshgrid(lons_1d, lats_1d)

    # Confirm no native swath pixel center falls inside the tiny bbox
    bbox = [-124.025, 32.975, -124.015, 32.985]
    in_exact = (
        (lon_grid >= bbox[0])
        & (lon_grid <= bbox[2])
        & (lat_grid >= bbox[1])
        & (lat_grid <= bbox[3])
    )
    assert not np.any(in_exact)

    geo_path = tmp_path / "geo_coordinates.nc"
    xr.Dataset(
        {
            "longitude": (("rows", "columns"), lon_grid),
            "latitude": (("rows", "columns"), lat_grid),
        }
    ).to_netcdf(geo_path)

    area_def = build_area_definition(bbox, resolution_deg=0.005)
    prepared = prepare_swath_grid(geo_path, bbox, area_def, radius_of_influence_m=8000.0)
    assert prepared is not None

    slice_shape = (
        prepared.row_slice.stop - prepared.row_slice.start,
        prepared.col_slice.stop - prepared.col_slice.start,
    )
    resampled = prepared.resample(np.full(slice_shape, 3.5, dtype=np.float32), fill_value=np.nan)
    assert np.isfinite(resampled).all()
    assert np.allclose(resampled, 3.5)


def test_build_output_config_hash_changes_on_options():
    bbox = [-124.0, 32.9, -123.9, 33.0]
    area_a = build_area_definition(bbox, resolution_deg=0.02)
    area_b = build_area_definition(bbox, resolution_deg=0.01)
    h_base = build_output_config_hash(bbox, area_a, edge_trim_fraction=0.0, mask_clouds=False)
    assert len(h_base) == 10
    assert h_base != build_output_config_hash(bbox, area_b, edge_trim_fraction=0.0, mask_clouds=False)
    assert h_base != build_output_config_hash(bbox, area_a, edge_trim_fraction=0.05, mask_clouds=False)
    assert h_base != build_output_config_hash(bbox, area_a, edge_trim_fraction=0.0, mask_clouds=True)

