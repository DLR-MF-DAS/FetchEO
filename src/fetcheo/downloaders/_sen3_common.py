"""Shared utilities for Sentinel-3 OLCI Level-2 downloaders.

Provides:
- Collection 3 & Collection 4 variable / NetCDF file / STAC asset alias resolution
  for both Water (WFR/WRR) and Land (LFR/LRR) products.
- Dynamic WQSF / LQSF bitmask decoding from NetCDF ``flag_masks`` and
  ``flag_meanings`` attributes (preventing bit-shift corruption across baselines).
- First-class ``CLOUD_MASK`` generation (0=clear, 1=cloud, 255=nodata) plus
  optional cloud/quality masking of data bands.
- High-performance AOI-subsetted, single-KD-tree swath resampling via pyresample.
- Atomic Cloud-Optimized GeoTIFF (COG) writing and HTTP retry/backoff helpers.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

import numpy as np
import requests
import rioxarray  # noqa: F401
import xarray as xr
from pyresample.geometry import AreaDefinition, SwathDefinition
from pyresample.kd_tree import get_neighbour_info, get_sample_from_neighbour_info
from rasterio.transform import from_bounds
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Cloud & Quality Flag Name Sets (decoded dynamically via NetCDF attributes)
# ---------------------------------------------------------------------------

CLOUD_FLAG_NAMES: frozenset[str] = frozenset(
    {
        "CLOUD",
        "CLOUD_AMBIGUOUS",
        "CLOUD_MARGIN",
        "CLOUD_SHADOW",
    }
)

WATER_BAD_FLAG_NAMES: frozenset[str] = frozenset(
    {
        "INVALID",
        "LAND",
        "CLOUD",
        "TURBID_ATM",
        "CLOUD_AMBIGUOUS",
        "CLOUD_MARGIN",
        "CLOUD_SHADOW",
        "SNOW_ICE",
        "INLAND_WATER",
        "COASTLINE",
        "TIDAL",
        "SUSPECT",
        "HISOLZEN",
        "SATURATED",
        "HIGHGLINT",
        "WV_FAIL",
        "PAR_FAIL",
        "AC_FAIL",
        "OC4ME_FAIL",
        "OCNN_FAIL",
        "KDM_FAIL",
    }
)

LAND_BAD_FLAG_NAMES: frozenset[str] = frozenset(
    {
        "INVALID",
        "WATER",
        "CLOUD",
        "CLOUD_AMBIGUOUS",
        "CLOUD_MARGIN",
        "CLOUD_SHADOW",
        "SNOW_ICE",
        "INLAND_WATER",
        "COASTLINE",
        "TIDAL",
        "SUSPECT",
        "HISOLZEN",
        "SATURATED",
        "WV_FAIL",
        "GIFAPAR_FAIL",
        "OTCI_FAIL",
    }
)

# ---------------------------------------------------------------------------
# Variable Specifications (handling Collection 3 & Collection 4 seamlessly)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class VariableSpec:
    """Describes how to locate and read a Sentinel-3 OLCI variable across baselines."""

    canonical_name: str
    # Ordered list of (nc_stem, nc_var_name) candidates to try (Col 4 / Col 3)
    nc_candidates: Tuple[Tuple[str, str], ...]
    # Ordered list of STAC asset key aliases (case-insensitive matching also applied)
    stac_asset_candidates: Tuple[str, ...]
    is_flag: bool = False
    flag_kind: Optional[str] = None  # "cloud" | "water_quality" | "land_quality"


def _reflectance_spec(band_num: int) -> VariableSpec:
    tag = f"Oa{band_num:02d}_reflectance"
    return VariableSpec(
        canonical_name=tag,
        nc_candidates=((tag, tag),),
        stac_asset_candidates=(
            f"oa{band_num:02d}-reflectance",
            f"Oa{band_num:02d}_reflectanceData",
            f"oa{band_num:02d}_reflectance",
            tag,
        ),
    )


WATER_REFLECTANCE_BANDS: Tuple[int, ...] = (
    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 16, 17, 18, 21,
)

WATER_VARIABLE_SPECS: Dict[str, VariableSpec] = {
    **{f"Oa{n:02d}_reflectance": _reflectance_spec(n) for n in WATER_REFLECTANCE_BANDS},
    "CHL_NN": VariableSpec(
        canonical_name="CHL_NN",
        nc_candidates=(("chl_nn", "CHL_NN"),),
        stac_asset_candidates=("chl-nn", "chl-Nn", "chl_nn"),
    ),
    "CHL_OC4ME": VariableSpec(
        canonical_name="CHL_OC4ME",
        # Collection 3 uses chl_oc4me.nc (CHL_OC4ME); Collection 4 uses chlor_a.nc (chlor_a)
        nc_candidates=(("chl_oc4me", "CHL_OC4ME"), ("chlor_a", "chlor_a")),
        stac_asset_candidates=("chl-oc4me", "chl-Oc4me", "chlor-a", "chlor_a"),
    ),
    "chlor_a": VariableSpec(
        canonical_name="chlor_a",
        nc_candidates=(("chlor_a", "chlor_a"), ("chl_oc4me", "CHL_OC4ME")),
        stac_asset_candidates=("chlor-a", "chlor_a", "chl-oc4me", "chl-Oc4me"),
    ),
    "TSM_NN": VariableSpec(
        canonical_name="TSM_NN",
        nc_candidates=(("tsm_nn", "TSM_NN"),),
        stac_asset_candidates=("tsm-nn", "tsm-Nn", "tsm_nn"),
    ),
    "ADG443_NN": VariableSpec(
        canonical_name="ADG443_NN",
        nc_candidates=(("iop_nn", "ADG443_NN"),),
        stac_asset_candidates=("iop-nn", "iop-Nn", "iop_nn"),
    ),
    "KD490_M07": VariableSpec(
        canonical_name="KD490_M07",
        # Collection 3 uses KD490_M07 in trsp.nc; Collection 4 uses kd_490 in trsp.nc
        nc_candidates=(("trsp", "KD490_M07"), ("trsp", "kd_490")),
        stac_asset_candidates=("trsp",),
    ),
    "kd_490": VariableSpec(
        canonical_name="kd_490",
        nc_candidates=(("trsp", "kd_490"), ("trsp", "KD490_M07")),
        stac_asset_candidates=("trsp",),
    ),
    "IWV": VariableSpec(
        canonical_name="IWV",
        nc_candidates=(("iwv", "IWV"),),
        stac_asset_candidates=("iwv",),
    ),
    "PAR": VariableSpec(
        canonical_name="PAR",
        nc_candidates=(("par", "PAR"),),
        stac_asset_candidates=("par",),
    ),
    "A865": VariableSpec(
        canonical_name="A865",
        nc_candidates=(("w_aer", "A865"),),
        stac_asset_candidates=("w-aer", "w-Aer", "w_aer"),
    ),
    "T865": VariableSpec(
        canonical_name="T865",
        nc_candidates=(("w_aer", "T865"),),
        stac_asset_candidates=("w-aer", "w-Aer", "w_aer"),
    ),
    "CLOUD_MASK": VariableSpec(
        canonical_name="CLOUD_MASK",
        nc_candidates=(("wqsf", "WQSF"),),
        stac_asset_candidates=("wqsf",),
        is_flag=True,
        flag_kind="cloud",
    ),
    "WQSF": VariableSpec(
        canonical_name="WQSF",
        nc_candidates=(("wqsf", "WQSF"),),
        stac_asset_candidates=("wqsf",),
        is_flag=True,
        flag_kind="water_quality",
    ),
}

LAND_VARIABLE_SPECS: Dict[str, VariableSpec] = {
    "OTCI": VariableSpec(
        canonical_name="OTCI",
        nc_candidates=(("otci", "OTCI"),),
        stac_asset_candidates=("otci",),
    ),
    "GIFAPAR": VariableSpec(
        canonical_name="GIFAPAR",
        # Collection 4 uses gifapar.nc (GIFAPAR); Collection 3 uses ogvi.nc (OGVI)
        nc_candidates=(("gifapar", "GIFAPAR"), ("ogvi", "OGVI")),
        stac_asset_candidates=("gifapar", "ogvi"),
    ),
    "OGVI": VariableSpec(
        canonical_name="OGVI",
        nc_candidates=(("ogvi", "OGVI"), ("gifapar", "GIFAPAR")),
        stac_asset_candidates=("ogvi", "gifapar"),
    ),
    "RC_GIFAPAR": VariableSpec(
        canonical_name="RC_GIFAPAR",
        nc_candidates=(("rc_gifapar", "RC_GIFAPAR"), ("rc_ogvi", "RC_OGVI")),
        stac_asset_candidates=("rc-gifapar", "rc-ogvi"),
    ),
    "RC_OGVI": VariableSpec(
        canonical_name="RC_OGVI",
        nc_candidates=(("rc_ogvi", "RC_OGVI"), ("rc_gifapar", "RC_GIFAPAR")),
        stac_asset_candidates=("rc-ogvi", "rc-gifapar"),
    ),
    "IWV": VariableSpec(
        canonical_name="IWV",
        nc_candidates=(("iwv", "IWV"),),
        stac_asset_candidates=("iwv",),
    ),
    "CLOUD_MASK": VariableSpec(
        canonical_name="CLOUD_MASK",
        nc_candidates=(("lqsf", "LQSF"),),
        stac_asset_candidates=("lqsf",),
        is_flag=True,
        flag_kind="cloud",
    ),
    "LQSF": VariableSpec(
        canonical_name="LQSF",
        nc_candidates=(("lqsf", "LQSF"),),
        stac_asset_candidates=("lqsf",),
        is_flag=True,
        flag_kind="land_quality",
    ),
}

DEFAULT_WATER_VARIABLES: Tuple[str, ...] = (
    *(f"Oa{n:02d}_reflectance" for n in WATER_REFLECTANCE_BANDS),
    "CHL_NN",
    "CHL_OC4ME",
    "TSM_NN",
    "ADG443_NN",
    "KD490_M07",
    "IWV",
    "PAR",
    "A865",
    "T865",
    "WQSF",
    "CLOUD_MASK",
)

DEFAULT_LAND_VARIABLES: Tuple[str, ...] = (
    "OTCI",
    "GIFAPAR",
    "RC_GIFAPAR",
    "IWV",
    "LQSF",
    "CLOUD_MASK",
)

# Product type metadata: (domain, native_resolution_m, default_radius_of_influence_m)
PRODUCT_TYPE_INFO: Dict[str, Tuple[str, float, float]] = {
    "OL_2_WFR": ("water", 300.0, 1500.0),
    "OL_2_WRR": ("water", 1200.0, 4000.0),
    "OL_2_LFR": ("land", 300.0, 1500.0),
    "OL_2_LRR": ("land", 1200.0, 4000.0),
}


def normalize_product_type(product_type: str) -> str:
    """Normalize product type strings such as ``'OL_2_WFR___'`` -> ``'OL_2_WFR'``."""
    cleaned = product_type.strip().upper().rstrip("_")
    if cleaned not in PRODUCT_TYPE_INFO:
        raise ValueError(
            f"Unsupported Sentinel-3 OLCI product_type '{product_type}'. "
            f"Supported: {sorted(PRODUCT_TYPE_INFO.keys())}."
        )
    return cleaned


def get_variable_specs(product_type: str) -> Dict[str, VariableSpec]:
    """Return the variable specification catalog for a normalized product type."""
    norm = normalize_product_type(product_type)
    domain = PRODUCT_TYPE_INFO[norm][0]
    return WATER_VARIABLE_SPECS if domain == "water" else LAND_VARIABLE_SPECS


def get_default_variables(product_type: str) -> List[str]:
    """Return the default variable list for a normalized product type."""
    norm = normalize_product_type(product_type)
    domain = PRODUCT_TYPE_INFO[norm][0]
    return list(DEFAULT_WATER_VARIABLES if domain == "water" else DEFAULT_LAND_VARIABLES)


def resolve_stac_asset_key(
    assets: Dict[str, Any], candidates: Sequence[str]
) -> Optional[str]:
    """Find the first matching STAC asset key (exact first, then case-insensitive)."""
    for cand in candidates:
        if cand in assets:
            return cand
    lower_map = {k.lower(): k for k in assets}
    for cand in candidates:
        hit = lower_map.get(cand.lower())
        if hit is not None:
            return hit
    return None


def resolve_geo_asset_key(assets: Dict[str, Any]) -> Optional[str]:
    """Locate the geolocation NetCDF asset key in a STAC item."""
    return resolve_stac_asset_key(
        assets, ("geo-coordinates", "geo_coordinates", "geoCoordinates")
    )


def resolve_flag_asset_key(assets: Dict[str, Any], product_type: str) -> Optional[str]:
    """Locate the WQSF (water) or LQSF (land) asset key in a STAC item."""
    domain = PRODUCT_TYPE_INFO[normalize_product_type(product_type)][0]
    cands = ("wqsf",) if domain == "water" else ("lqsf",)
    return resolve_stac_asset_key(assets, cands)


# ---------------------------------------------------------------------------
# Dynamic NetCDF Flag Parsing (WQSF / LQSF)
# ---------------------------------------------------------------------------


def parse_flag_bitmasks(flag_da: xr.DataArray) -> Dict[str, int]:
    """Build ``{flag_name: bitmask_int}`` directly from NetCDF ``flag_masks`` & ``flag_meanings``.

    Reading masks dynamically from the NetCDF variable attributes ensures exact
    decoding across Collection 2, Collection 3, and Collection 4 without
    hardcoded bit positions.
    """
    meanings_raw = flag_da.attrs.get("flag_meanings")
    masks_raw = flag_da.attrs.get("flag_masks")
    if not meanings_raw or masks_raw is None:
        return {}

    if isinstance(meanings_raw, bytes):
        meanings_raw = meanings_raw.decode("utf-8")
    meanings = str(meanings_raw).split()
    masks = [int(m) for m in np.atleast_1d(masks_raw)]
    return {name: mask for name, mask in zip(meanings, masks)}


def _combine_bits(flag_map: Dict[str, int], names: Iterable[str]) -> int:
    combined = 0
    for name in names:
        bit = flag_map.get(name)
        if bit is not None:
            combined |= int(bit)
    return combined


def decode_cloud_mask(
    flag_da: xr.DataArray,
    cloud_flags: Iterable[str] = CLOUD_FLAG_NAMES,
) -> np.ndarray:
    """Decode a boolean cloud mask (True = cloud) from a WQSF or LQSF DataArray.

    Falls back to standard ESA bit positions (CLOUD=8, CLOUD_AMBIGUOUS=1<<23,
    CLOUD_MARGIN=1<<24) only when NetCDF flag attributes are absent.
    """
    vals = np.asarray(flag_da.values, dtype=np.uint64)
    flag_map = parse_flag_bitmasks(flag_da)
    if flag_map:
        cloud_bits = _combine_bits(flag_map, cloud_flags)
    else:
        cloud_bits = 8 | (1 << 23) | (1 << 24)
    return (vals & np.uint64(cloud_bits)) != 0


def decode_quality_mask(
    flag_da: xr.DataArray,
    domain: str = "water",
    bad_flags: Optional[Iterable[str]] = None,
) -> np.ndarray:
    """Decode a boolean valid-pixel mask (True = clean valid pixel) from WQSF or LQSF.

    For ``domain="water"``, pixels must have ``WATER`` set and must not have any
    flag in ``WATER_BAD_FLAG_NAMES``.
    For ``domain="land"``, pixels must have ``LAND`` set and must not have any
    flag in ``LAND_BAD_FLAG_NAMES``.
    """
    vals = np.asarray(flag_da.values, dtype=np.uint64)
    flag_map = parse_flag_bitmasks(flag_da)

    if domain == "water":
        required_name = "WATER"
        default_bad = WATER_BAD_FLAG_NAMES
        fallback_required = 2
        fallback_bad = 1 | 4 | 8 | 16 | 32 | (1 << 23) | (1 << 24)
    else:
        required_name = "LAND"
        default_bad = LAND_BAD_FLAG_NAMES
        fallback_required = 4
        fallback_bad = 1 | 2 | 8 | 16 | 32 | (1 << 23) | (1 << 24)

    target_bad = bad_flags if bad_flags is not None else default_bad
    if flag_map:
        required_bits = int(flag_map.get(required_name, fallback_required))
        bad_bits = _combine_bits(flag_map, target_bad)
    else:
        required_bits = fallback_required
        bad_bits = fallback_bad

    has_required = (vals & np.uint64(required_bits)) != 0
    is_bad = (vals & np.uint64(bad_bits)) != 0
    return has_required & ~is_bad


# ---------------------------------------------------------------------------
# Fast AOI-Subsetted Single-KD-Tree Swath Resampling
# ---------------------------------------------------------------------------


def build_area_definition(
    bbox: Sequence[float],
    resolution_m: Optional[float] = None,
    resolution_deg: Optional[float] = None,
) -> AreaDefinition:
    """Construct a WGS84 (EPSG:4326) ``AreaDefinition`` for ``bbox = [xmin, ymin, xmax, ymax]``.

    Guards against zero-width/zero-height grids for small AOIs and uses
    cosine-corrected longitude spacing when ``resolution_m`` is specified.
    """
    xmin, ymin, xmax, ymax = [float(v) for v in bbox]
    if xmax <= xmin or ymax <= ymin:
        raise ValueError(f"Invalid bounding box {bbox}: expected xmin < xmax and ymin < ymax.")

    if resolution_deg is not None:
        res_x = float(resolution_deg)
        res_y = float(resolution_deg)
    else:
        pixel_m = float(resolution_m if resolution_m is not None else 300.0)
        center_lat = (ymin + ymax) / 2.0
        cos_lat = max(math.cos(math.radians(center_lat)), 0.05)
        res_y = pixel_m / 111320.0
        res_x = pixel_m / (111320.0 * cos_lat)

    width = max(int(round((xmax - xmin) / res_x)), 1)
    height = max(int(round((ymax - ymin) / res_y)), 1)

    return AreaDefinition(
        area_id="sen3_wgs84_grid",
        description="WGS84 geographic grid",
        proj_id="longlat",
        projection={"proj": "longlat", "datum": "WGS84"},
        width=width,
        height=height,
        area_extent=(xmin, ymin, xmax, ymax),
    )


@dataclass
class PreparedSwathGrid:
    """Precomputed AOI slice and KD-tree neighbour indices for a single Sentinel-3 swath."""

    row_slice: slice
    col_slice: slice
    area_def: AreaDefinition
    valid_input_index: np.ndarray
    valid_output_index: np.ndarray
    index_array: np.ndarray
    target_x: np.ndarray
    target_y: np.ndarray

    def resample(
        self,
        sub_array: np.ndarray,
        fill_value: float | int = np.nan,
    ) -> np.ndarray:
        """Resample a pre-sliced 2D swath array onto the target grid using cached indices."""
        return get_sample_from_neighbour_info(
            "nn",
            self.area_def.shape,
            sub_array,
            self.valid_input_index,
            self.valid_output_index,
            self.index_array,
            fill_value=fill_value,
        )

    def to_dataarray(
        self,
        gridded: np.ndarray,
        nodata: float | int,
    ) -> xr.DataArray:
        """Wrap a 2D resampled array as a georeferenced 3D ``(band, y, x)`` DataArray.

        Writes an explicit affine transform from ``area_def.area_extent`` so that
        singleton-axis (1-pixel wide or tall) grids retain their exact spatial footprint.
        """
        da = xr.DataArray(
            gridded[np.newaxis, :, :],
            dims=["band", "y", "x"],
            coords={"band": [1], "y": self.target_y, "x": self.target_x},
        )
        xmin, ymin, xmax, ymax = [float(v) for v in self.area_def.area_extent]
        transform = from_bounds(
            xmin, ymin, xmax, ymax, int(self.area_def.width), int(self.area_def.height)
        )
        da.rio.write_crs("EPSG:4326", inplace=True)
        da.rio.write_transform(transform, inplace=True)
        da.rio.write_nodata(nodata, inplace=True)
        return da


def prepare_swath_grid(
    geo_nc_path: Path,
    bbox: Sequence[float],
    area_def: AreaDefinition,
    radius_of_influence_m: float = 1500.0,
    edge_trim_fraction: float = 0.0,
    bbox_pad_deg: Optional[float] = None,
) -> Optional[PreparedSwathGrid]:
    """Load ``geo_coordinates.nc`` once, subset to the AOI, and precompute KD-tree indices.

    Returns ``None`` if no valid swath pixels overlap ``bbox`` (after optional edge trimming).
    """
    with xr.open_dataset(geo_nc_path) as geo_ds:
        lons = geo_ds["longitude"].values
        lats = geo_ds["latitude"].values

    n_rows, n_cols = lons.shape
    trim = int(n_cols * edge_trim_fraction) if edge_trim_fraction > 0 else 0
    col_start_valid = trim
    col_end_valid = n_cols - trim if trim > 0 else n_cols
    if col_end_valid <= col_start_valid:
        return None

    trimmed_lons = lons[:, col_start_valid:col_end_valid]
    trimmed_lats = lats[:, col_start_valid:col_end_valid]

    xmin, ymin, xmax, ymax = [float(v) for v in bbox]
    if bbox_pad_deg is not None:
        pad_lat = float(bbox_pad_deg)
        pad_lon = float(bbox_pad_deg)
    else:
        center_lat = (ymin + ymax) / 2.0
        cos_lat = max(math.cos(math.radians(center_lat)), 0.05)
        pad_lat = max(0.05, (3.0 * radius_of_influence_m) / 111320.0)
        pad_lon = max(0.05, (3.0 * radius_of_influence_m) / (111320.0 * cos_lat))

    # Select swath candidates within the padded AOI so small AOIs falling between
    # native pixel centers (but within radius_of_influence_m) are not dropped prematurely.
    in_padded = (
        np.isfinite(trimmed_lons)
        & np.isfinite(trimmed_lats)
        & (trimmed_lons >= xmin - pad_lon)
        & (trimmed_lons <= xmax + pad_lon)
        & (trimmed_lats >= ymin - pad_lat)
        & (trimmed_lats <= ymax + pad_lat)
    )
    if not np.any(in_padded):
        return None
    rows, cols = np.where(in_padded)
    r0, r1 = int(rows.min()), int(rows.max()) + 1
    c0_rel, c1_rel = int(cols.min()), int(cols.max()) + 1
    c0 = col_start_valid + c0_rel
    c1 = col_start_valid + c1_rel

    sub_lons = np.ascontiguousarray(lons[r0:r1, c0:c1], dtype=np.float64)
    sub_lats = np.ascontiguousarray(lats[r0:r1, c0:c1], dtype=np.float64)

    swath_def = SwathDefinition(lons=sub_lons, lats=sub_lats)
    valid_in, valid_out, idx_arr, _ = get_neighbour_info(
        swath_def,
        area_def,
        radius_of_influence=radius_of_influence_m,
        neighbours=1,
        reduce_data=(area_def.width > 1 and area_def.height > 1),
    )

    if not np.any(valid_out):
        return None

    target_lon, target_lat = area_def.get_proj_coords()
    return PreparedSwathGrid(
        row_slice=slice(r0, r1),
        col_slice=slice(c0, c1),
        area_def=area_def,
        valid_input_index=valid_in,
        valid_output_index=valid_out,
        index_array=idx_arr,
        target_x=target_lon[0, :],
        target_y=target_lat[:, 0],
    )


def read_sliced_variable(
    nc_path: Path,
    var_candidates: Sequence[str],
    row_slice: slice,
    col_slice: slice,
) -> Tuple[str, xr.DataArray]:
    """Open a NetCDF file and lazily slice only ``[row_slice, col_slice]`` for the first matching variable."""
    with xr.open_dataset(nc_path) as ds:
        for var_name in var_candidates:
            if var_name in ds.data_vars:
                da = ds[var_name]
                dims = da.dims
                if len(dims) != 2:
                    raise ValueError(
                        f"Expected 2D variable '{var_name}' in {nc_path.name}, got dims={dims}"
                    )
                sliced = da.isel({dims[0]: row_slice, dims[1]: col_slice}).load()
                return var_name, sliced
    raise KeyError(
        f"None of variables {list(var_candidates)} found in {nc_path.name}"
    )


def write_cog_atomic(da: xr.DataArray, out_path: Path) -> Path:
    """Write a DataArray to a Cloud-Optimized GeoTIFF atomically via a temporary file."""
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_name(
        f".{out_path.stem}.{os.getpid()}.{threading.get_ident()}.tmp.tif"
    )
    try:
        da.rio.to_raster(tmp_path, driver="COG", compress="DEFLATE")
        tmp_path.replace(out_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return out_path


# ---------------------------------------------------------------------------
# HTTP Session, Retry/Backoff, and Atomic File Downloads
# ---------------------------------------------------------------------------


def build_retry_session(
    total_retries: int = 5,
    backoff_factor: float = 1.0,
    status_forcelist: Tuple[int, ...] = (429, 500, 502, 503, 504),
) -> requests.Session:
    """Create a ``requests.Session`` configured with exponential backoff on transient failures."""
    session = requests.Session()
    retry = Retry(
        total=total_retries,
        connect=total_retries,
        read=total_retries,
        status=total_retries,
        backoff_factor=backoff_factor,
        status_forcelist=status_forcelist,
        allowed_methods=frozenset({"GET", "POST", "HEAD"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=16, pool_maxsize=16)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def download_file_atomic(
    session: requests.Session,
    url: str,
    dest_path: Path,
    headers_factory: Optional[Callable[[], Dict[str, str]]] = None,
    on_unauthorized: Optional[Callable[[], None]] = None,
    timeout: Tuple[float, float] = (30.0, 180.0),
    max_attempts: int = 4,
    chunk_size: int = 256 * 1024,
) -> Path:
    """Stream-download ``url`` to ``dest_path`` atomically with retry, backoff, and 401 refresh."""
    dest_path = Path(dest_path)
    if dest_path.exists() and dest_path.stat().st_size > 0:
        return dest_path

    dest_path.parent.mkdir(parents=True, exist_ok=True)
    part_path = dest_path.with_name(
        f".{dest_path.name}.{os.getpid()}.{threading.get_ident()}.part"
    )

    last_exc: Optional[Exception] = None
    for attempt in range(1, max_attempts + 1):
        headers = headers_factory() if headers_factory is not None else {}
        try:
            with session.get(url, headers=headers, stream=True, timeout=timeout) as resp:
                if resp.status_code == 401 and on_unauthorized is not None and attempt < max_attempts:
                    logger.info("Received 401 for %s; refreshing auth and retrying.", dest_path.name)
                    on_unauthorized()
                    continue

                if resp.status_code == 429 or resp.status_code >= 500:
                    retry_after = resp.headers.get("Retry-After")
                    wait_s = (
                        float(retry_after)
                        if retry_after and retry_after.replace(".", "", 1).isdigit()
                        else min(2.0 ** attempt, 30.0)
                    )
                    if attempt < max_attempts:
                        logger.warning(
                            "HTTP %s downloading %s; retrying in %.1fs (attempt %d/%d).",
                            resp.status_code,
                            dest_path.name,
                            wait_s,
                            attempt,
                            max_attempts,
                        )
                        time.sleep(wait_s)
                        continue

                resp.raise_for_status()
                expected_len = resp.headers.get("Content-Length")
                written = 0
                with open(part_path, "wb") as f:
                    for chunk in resp.iter_content(chunk_size=chunk_size):
                        if chunk:
                            f.write(chunk)
                            written += len(chunk)

                if expected_len is not None and written < int(expected_len):
                    raise IOError(
                        f"Incomplete download for {dest_path.name}: "
                        f"got {written} of {expected_len} bytes"
                    )
                if written == 0:
                    raise IOError(f"Empty download received for {dest_path.name}")

                part_path.replace(dest_path)
                return dest_path

        except Exception as exc:
            part_path.unlink(missing_ok=True)
            last_exc = exc
            if attempt < max_attempts:
                wait_s = min(2.0 ** attempt, 20.0)
                logger.warning(
                    "Download error for %s (%s); retrying in %.1fs (attempt %d/%d).",
                    dest_path.name,
                    exc,
                    wait_s,
                    attempt,
                    max_attempts,
                )
                time.sleep(wait_s)

    raise RuntimeError(f"Failed to download {dest_path.name} after {max_attempts} attempts: {last_exc}") from last_exc


# ---------------------------------------------------------------------------
# Product ID / Filename Sanitization
# ---------------------------------------------------------------------------


def build_output_config_hash(
    bbox: Sequence[float],
    area_def: AreaDefinition,
    *,
    edge_trim_fraction: float = 0.0,
    mask_clouds: bool = False,
    radius_of_influence_m: Optional[float] = None,
) -> str:
    """Return a stable short digest encoding AOI grid geometry and processing options."""
    payload = {
        "bbox": [round(float(v), 6) for v in bbox],
        "extent": [round(float(v), 6) for v in area_def.area_extent],
        "width": int(area_def.width),
        "height": int(area_def.height),
        "edge_trim_fraction": round(float(edge_trim_fraction), 6),
        "mask_clouds": bool(mask_clouds),
        "radius_of_influence_m": (
            round(float(radius_of_influence_m), 3)
            if radius_of_influence_m is not None
            else None
        ),
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:10]


def make_short_product_id(product_id: str) -> str:
    """Derive a concise, filesystem-safe identifier from a Sentinel-3 product/STAC ID.

    Preserves platform (S3A/S3B), orbit cycle/relative orbit, and optional frame
    number alongside a 10-character SHA-256 digest of the full ``product_id`` so
    distinct product types (WFR/WRR/LFR/LRR), timeliness (NRT/NTC), and baselines
    never collide while keeping filenames compact.
    """
    product_digest = hashlib.sha256(product_id.encode("utf-8")).hexdigest()[:10]
    cleaned = product_id.replace(".SEN3", "").strip()
    match = re.match(
        r"^(S3[AB])_OL_2_(?:WFR|WRR|LFR|LRR)_+\d{8}T\d{6}_\d{8}T\d{6}_(?:\d{8}T\d{6}_)?\d{4}_(\d{3})_(\d{3})(?:_(\d{4}))?",
        cleaned,
    )
    if match:
        platform, cycle, rel_orbit, frame = match.groups()
        suffix = f"_F{frame}" if frame else ""
        return f"{platform}_C{cycle}_O{rel_orbit}{suffix}_{product_digest}"
    safe = re.sub(r"[^A-Za-z0-9_-]+", "_", cleaned)
    return f"{safe[:48]}_{product_digest}"
