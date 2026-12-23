from __future__ import annotations

import datetime
import hashlib
import logging
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import numpy as np
import pandas as pd
from pyproj import Transformer
import rasterio
from rasterio.crs import CRS
from rasterio.transform import Affine
import requests
from requests.adapters import HTTPAdapter
from shapely import intersects_xy
from shapely.geometry import shape
from tqdm import tqdm
from urllib3.util.retry import Retry
import xarray as xr

from fetcheo.downloaders._downloader import BaseDownloader, ItemDownloadReport

logger = logging.getLogger(__name__)


class DIVERainCellDownloader(BaseDownloader):
    """
    Downloader for the DIVE Use Case 3 rain-cell patch database on Zenodo
    (Record 24937453, DOI `10.5281/zenodo.24937453`):
    `dive_uc3_raincell_patches_6w2e_47n51n_32x32_1km_v1.0.0.nc`

    Dataset structure:
      - 522 patches of 32 x 32 pixels at 1 km spacing (x, y in [-15.5, 15.5] km)
        around isolated convective rain cells over the English Channel
        (6°W–2°E, 47°N–51°N, 2018-03-17 to 2025-06-25).
      - Dimensions: `(patch, y, x)` where `x` is along the ambient AROME 10 m
        wind direction (`ambient_wind_to_dir`, clockwise from North) and `y` is
        cross-wind (90° to the left of the wind).
      - Gridded raster variables: `arome_speed`, `sar_speed`, `arome_along`,
        `arome_cross`, `sar_along`, `sar_cross`, `precipitation`, `valid`.

    Each matching patch is exported as a georeferenced GeoTIFF in a local
    Azimuthal Equidistant CRS centered at `(centroid_lon, centroid_lat)` with
    the exact wind-relative rotation encoded in its GeoTIFF Affine transform,
    and per-patch radar/SAR descriptors stored in both GeoTIFF tags and
    `ItemDownloadReport.metadata`.
    """

    ZENODO_RECORD_ID = "24937453"
    SOURCE_DOI = "10.5281/zenodo.24937453"
    FILENAME = "dive_uc3_raincell_patches_6w2e_47n51n_32x32_1km_v1.0.0.nc"
    DEFAULT_SOURCE = f"https://zenodo.org/records/{ZENODO_RECORD_ID}"
    DOWNLOAD_URL = f"https://zenodo.org/records/{ZENODO_RECORD_ID}/files/{FILENAME}/content"
    DATA_SOURCE_NAME = "DIVE_RAINCELL"

    DEFAULT_VARIABLES = (
        "arome_speed",
        "sar_speed",
        "arome_along",
        "arome_cross",
        "sar_along",
        "sar_cross",
        "precipitation",
        "valid",
    )
    COMPANION_FILES = (
        "dive_uc3_raincell_catalogue.csv",
        "dive_uc3_raincell_cells.geojson",
    )
    SCALAR_METADATA_VARS = (
        "cell_id",
        "file_id",
        "centroid_lon",
        "centroid_lat",
        "ambient_wind_to_dir",
        "ambient_wind_speed",
        "rc_radius",
        "rc_surface",
        "rc_max_rain",
        "rc_total_rain",
        "rc_circ",
        "rc_elong",
        "n_sar_cells",
        "sc_index",
        "sc_dist",
        "sc_dir",
        "sc_radius",
        "sc_circ",
        "sc_elong",
        "sc_dws90",
        "sc_dws95",
        "sc_dws99",
        "radar_valid_time",
        "arome_valid_time",
        "sar_file",
        "quicklook",
    )

    def __init__(
        self,
        source_url_or_path: str = DEFAULT_SOURCE,
        data_source_name: str = DATA_SOURCE_NAME,
        variables: Optional[Sequence[str]] = None,
        split_variables: bool = True,
        mask_invalid: bool = False,
        verify_md5: bool = True,
        download_companion_files: bool = False,
    ):
        """
        Args:
            source_url_or_path: Local path to the NetCDF file, a Zenodo record URL
                (default `https://zenodo.org/records/24937453`), or a direct file URL.
            data_source_name: Data source identifier for reports and filenames.
            variables: Subset of `(patch, y, x)` raster variables to export.
                Defaults to all 8 gridded fields (`DEFAULT_VARIABLES`).
            split_variables:
                - `True` (default): Writes 1 single-band GeoTIFF per variable per patch.
                - `False`: Writes 1 multi-band GeoTIFF per patch containing all
                  selected variables as bands.
            mask_invalid: When `True`, replaces pixels where `valid == 0` with `NaN`
                on all variables other than `valid` itself. Defaults to `False`.
            verify_md5: Verify the MD5 checksum after downloading from Zenodo.
            download_companion_files: When `True`, also downloads and caches the
                companion catalogue CSV and cell contours GeoJSON into `cache_dir`.
        """
        super().__init__()
        self.source_url_or_path = str(source_url_or_path)
        self.data_source_name = data_source_name
        self.variables = (
            list(variables) if variables is not None else list(self.DEFAULT_VARIABLES)
        )
        if not self.variables:
            raise ValueError("At least one variable must be specified.")
        self.split_variables = bool(split_variables)
        self.mask_invalid = bool(mask_invalid)
        self.verify_md5 = bool(verify_md5)
        self.download_companion_files = bool(download_companion_files)

    @property
    def frequency(self) -> str:
        """Patches represent discrete convective rain-cell events on SAR overpasses."""
        return "event"

    @staticmethod
    def _to_naive_datetime64(dt: datetime.datetime) -> np.datetime64:
        if dt.tzinfo is not None:
            dt = dt.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        return np.datetime64(dt, "ns")

    @staticmethod
    def _build_retry_session() -> requests.Session:
        session = requests.Session()
        retry = Retry(
            total=5,
            backoff_factor=2.0,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["HEAD", "GET"],
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session

    def _resolve_zenodo_files(
        self,
        record_id: str,
        session: Optional[requests.Session] = None,
    ) -> Dict[str, tuple[str, Optional[str]]]:
        """Query the Zenodo REST API and return `{filename: (download_url, md5)}`."""
        active_session = session or self._build_retry_session()
        resp = active_session.get(
            f"https://zenodo.org/api/records/{record_id}", timeout=30
        )
        resp.raise_for_status()
        data = resp.json()

        resolved: Dict[str, tuple[str, Optional[str]]] = {}
        for file_info in data.get("files", []):
            key = file_info.get("key", "")
            if not key:
                continue
            download_url = file_info.get("links", {}).get(
                "self", f"https://zenodo.org/records/{record_id}/files/{key}/content"
            )
            checksum = file_info.get("checksum", "")
            md5 = checksum.split("md5:")[-1] if checksum.startswith("md5:") else None
            resolved[key] = (download_url, md5)
        return resolved

    def _download_with_resume(
        self,
        download_url: str,
        target_path: Path,
        expected_md5: Optional[str],
        session: requests.Session,
        show_progress: bool = True,
    ) -> Path:
        if target_path.exists() and target_path.stat().st_size > 0:
            return target_path

        target_path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = target_path.with_name(f"{target_path.name}.part")
        resume_byte_pos = temp_path.stat().st_size if temp_path.exists() else 0
        headers = {"Range": f"bytes={resume_byte_pos}-"} if resume_byte_pos > 0 else {}

        with session.get(download_url, headers=headers, stream=True, timeout=60) as response:
            if response.status_code == 416:
                expected_range = f"bytes */{resume_byte_pos}"
                if not resume_byte_pos or response.headers.get("Content-Range") != expected_range:
                    temp_path.unlink(missing_ok=True)
                    response.raise_for_status()
            else:
                response.raise_for_status()
                if response.status_code == 206:
                    mode = "ab"
                    initial_bytes = resume_byte_pos
                else:
                    mode = "wb"
                    initial_bytes = 0

                content_length = int(response.headers.get("content-length", 0))
                total_size = content_length + initial_bytes if content_length else 0

                with open(temp_path, mode) as f, tqdm(
                    total=total_size,
                    initial=initial_bytes,
                    unit="B",
                    unit_scale=True,
                    unit_divisor=1024,
                    desc=f"Downloading {target_path.name}",
                    disable=not show_progress,
                ) as pbar:
                    for chunk in response.iter_content(chunk_size=4 * 1024 * 1024):
                        if chunk:
                            f.write(chunk)
                            pbar.update(len(chunk))

        if self.verify_md5 and expected_md5:
            hash_md5 = hashlib.md5()
            with open(temp_path, "rb") as f:
                for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
                    hash_md5.update(chunk)
            actual_md5 = hash_md5.hexdigest()
            if actual_md5 != expected_md5:
                quarantine_path = target_path.with_name(
                    f"{target_path.name}.corrupt.{actual_md5[:8]}"
                )
                temp_path.replace(quarantine_path)
                raise ValueError(
                    f"MD5 mismatch for {target_path.name}: expected {expected_md5}, got {actual_md5}. "
                    f"Downloaded data was quarantined at {quarantine_path}."
                )

        temp_path.replace(target_path)
        return target_path

    def _ensure_local_netcdf(self, cache_dir: Path, show_progress: bool = True) -> Path:
        """Resolve a local `.nc` path or download and cache the NetCDF from Zenodo."""
        local_candidate = Path(self.source_url_or_path)
        if local_candidate.exists() and local_candidate.is_file():
            return local_candidate

        cache_dir.mkdir(parents=True, exist_ok=True)
        zenodo_match = re.search(r"zenodo\.org/records/(\d+)(?:$|/)", self.source_url_or_path)
        session = self._build_retry_session()

        if zenodo_match and "/files/" not in self.source_url_or_path:
            record_id = zenodo_match.group(1)
            default_cached = cache_dir / self.FILENAME
            need_companions = self.download_companion_files and any(
                not (cache_dir / name).exists() for name in self.COMPANION_FILES
            )
            if record_id == self.ZENODO_RECORD_ID and default_cached.exists() and not need_companions:
                return default_cached

            files_map = self._resolve_zenodo_files(record_id, session=session)
            if self.FILENAME in files_map:
                nc_filename = self.FILENAME
            else:
                nc_candidates = [k for k in files_map if k.endswith(".nc")]
                if not nc_candidates:
                    raise FileNotFoundError(f"No .nc file found in Zenodo record {record_id}")
                nc_filename = nc_candidates[0]

            download_url, expected_md5 = files_map[nc_filename]
            nc_path = self._download_with_resume(
                download_url=download_url,
                target_path=cache_dir / nc_filename,
                expected_md5=expected_md5,
                session=session,
                show_progress=show_progress,
            )

            if self.download_companion_files:
                for comp_name in self.COMPANION_FILES:
                    if comp_name in files_map:
                        comp_url, comp_md5 = files_map[comp_name]
                        self._download_with_resume(
                            download_url=comp_url,
                            target_path=cache_dir / comp_name,
                            expected_md5=comp_md5,
                            session=session,
                            show_progress=show_progress,
                        )
            return nc_path

        download_url = self.source_url_or_path
        filename = download_url.split("?")[0].rstrip("/").split("/")[-1]
        if filename == "content":
            parts = download_url.split("?")[0].rstrip("/").split("/")
            filename = parts[-2] if len(parts) >= 2 else self.FILENAME
        if not filename.endswith(".nc"):
            filename = self.FILENAME

        return self._download_with_resume(
            download_url=download_url,
            target_path=cache_dir / filename,
            expected_md5=None,
            session=session,
            show_progress=show_progress,
        )

    @staticmethod
    def _build_patch_georeferencing(
        centroid_lon: float,
        centroid_lat: float,
        wind_to_dir_deg: float,
        x_km: np.ndarray,
        y_km: np.ndarray,
    ) -> tuple[CRS, Affine, list[float]]:
        """
        Build a local Azimuthal Equidistant CRS and rotated Affine transform for a
        wind-relative `(y, x)` patch (flipped so row 0 corresponds to `y.max()`).

        Matches the dataset convention:
          - `x` is along the ambient AROME wind (`wind_to_dir_deg`, clockwise from North)
          - `y` is 90° to the left of the wind
          - Easting  E = x * sin(theta) - y * cos(theta)
          - Northing N = x * cos(theta) + y * sin(theta)
        """
        dx_km = float(np.median(np.abs(np.diff(x_km)))) if len(x_km) > 1 else 1.0
        dy_km = float(np.median(np.abs(np.diff(y_km)))) if len(y_km) > 1 else 1.0
        dx_m = dx_km * 1000.0
        dy_m = dy_km * 1000.0
        x_min_m = (float(np.min(x_km)) - dx_km / 2.0) * 1000.0
        y_max_m = (float(np.max(y_km)) + dy_km / 2.0) * 1000.0

        theta = float(np.deg2rad(wind_to_dir_deg))
        sin_t = float(np.sin(theta))
        cos_t = float(np.cos(theta))

        a = dx_m * sin_t
        b = dy_m * cos_t
        c = x_min_m * sin_t - y_max_m * cos_t
        d = dx_m * cos_t
        e = -dy_m * sin_t
        f = x_min_m * cos_t + y_max_m * sin_t
        transform = Affine(a, b, c, d, e, f)

        crs = CRS.from_proj4(
            f"+proj=aeqd +lat_0={centroid_lat:.6f} +lon_0={centroid_lon:.6f} "
            "+datum=WGS84 +units=m +no_defs"
        )

        width = len(x_km)
        height = len(y_km)
        corner_cols = [0, width, width, 0]
        corner_rows = [0, 0, height, height]
        eastings = [a * col + b * row + c for col, row in zip(corner_cols, corner_rows)]
        northings = [d * col + e * row + f for col, row in zip(corner_cols, corner_rows)]
        transformer = Transformer.from_crs(crs, "EPSG:4326", always_xy=True)
        lons, lats = transformer.transform(eastings, northings)
        wgs84_bbox = [float(min(lons)), float(min(lats)), float(max(lons)), float(max(lats))]
        return crs, transform, wgs84_bbox

    @staticmethod
    def _extract_patch_metadata(ds_patch: xr.Dataset, patch_index: int) -> dict[str, Any]:
        meta: dict[str, Any] = {"patch_index": int(patch_index)}
        for field in DIVERainCellDownloader.SCALAR_METADATA_VARS:
            if field not in ds_patch:
                continue
            raw_val = ds_patch[field].values.item()
            if isinstance(raw_val, bytes):
                meta[field] = raw_val.decode("utf-8", errors="replace")
            elif isinstance(raw_val, (np.floating, float)):
                meta[field] = None if np.isnan(raw_val) else float(raw_val)
            elif isinstance(raw_val, (np.integer, int)):
                meta[field] = int(raw_val)
            else:
                meta[field] = str(raw_val)
        return meta

    def _build_cache_key(self, var_names: Sequence[str], nc_path: Optional[Path] = None) -> str:
        hasher = hashlib.sha256()
        parts = [
            f"source={self.source_url_or_path}",
            f"vars={','.join(var_names)}",
            f"split={self.split_variables}",
            f"mask_invalid={self.mask_invalid}",
        ]
        if nc_path is not None:
            resolved = Path(nc_path).resolve()
            parts.append(f"nc_path={resolved}")
            if resolved.exists():
                st = resolved.stat()
                parts.append(f"size={st.st_size}")
                parts.append(f"mtime_ns={st.st_mtime_ns}")
        hasher.update("|".join(parts).encode("utf-8"))
        return hasher.hexdigest()[:12]

    def fetch(
        self,
        polygon: dict,
        time_frame: tuple[datetime.datetime, datetime.datetime],
        output_dir: Path,
        cache_dir: Optional[Path] = None,
        show_progress: bool = True,
    ) -> list[ItemDownloadReport]:
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        effective_cache_dir = cache_dir if cache_dir is not None else output_dir / ".cache"

        bbox = self._extract_bbox(polygon)
        start_dt, end_dt = time_frame

        try:
            nc_path = self._ensure_local_netcdf(effective_cache_dir, show_progress=show_progress)
        except Exception as exc:
            logger.exception("Failed to acquire DIVE rain-cell NetCDF from %s", effective_cache_dir)
            return [
                ItemDownloadReport(
                    data_source=self.data_source_name,
                    variable_name="ALL",
                    acquisition_time=start_dt,
                    polygon=polygon,
                    bbox=bbox,
                    path=effective_cache_dir / self.FILENAME,
                    download_successful=False,
                    error=f"Failed to acquire NetCDF: {exc}",
                )
            ]

        reports: List[ItemDownloadReport] = []

        with xr.open_dataset(nc_path) as ds:
            missing_vars = [v for v in self.variables if v not in ds.data_vars]
            if missing_vars:
                return [
                    ItemDownloadReport(
                        data_source=self.data_source_name,
                        variable_name=missing_vars[0],
                        acquisition_time=start_dt,
                        polygon=polygon,
                        bbox=bbox,
                        path=nc_path,
                        download_successful=False,
                        error=f"Requested variable(s) not found in dataset: {missing_vars}",
                    )
                ]

            if ds.sizes.get("patch", 0) == 0:
                return reports

            t_start = self._to_naive_datetime64(start_dt)
            t_end = self._to_naive_datetime64(end_dt)
            patch_times = ds["time"].values.astype("datetime64[ns]")
            time_mask = (patch_times >= t_start) & (patch_times <= t_end)

            centroid_lons = np.asarray(ds["centroid_lon"].values, dtype=np.float64)
            centroid_lats = np.asarray(ds["centroid_lat"].values, dtype=np.float64)
            geometry = shape(polygon)
            spatial_mask = intersects_xy(geometry, centroid_lons, centroid_lats)

            selected_indices = np.flatnonzero(time_mask & spatial_mask)
            if len(selected_indices) == 0:
                return reports

            x_km = np.asarray(ds["x"].values, dtype=np.float64)
            y_km = np.asarray(ds["y"].values, dtype=np.float64)
            height = len(y_km)
            width = len(x_km)

            if self.split_variables:
                var_configs = [
                    {
                        "base_var": v,
                        "vars": [v],
                        "units": str(ds[v].attrs.get("units", "")),
                        "long_name": str(ds[v].attrs.get("long_name", v)),
                    }
                    for v in self.variables
                ]
            else:
                var_configs = [
                    {
                        "base_var": "patch",
                        "vars": list(self.variables),
                        "units": "",
                        "long_name": "DIVE rain-cell multi-band patch",
                    }
                ]

            cache_key = self._build_cache_key(self.variables, nc_path=nc_path)
            pbar = tqdm(
                total=len(selected_indices) * len(var_configs),
                desc="Exporting DIVE rain-cell GeoTIFFs",
                disable=not show_progress,
            )

            try:
                for p_idx in selected_indices:
                    ds_patch = ds.isel(patch=int(p_idx))
                    acq_time = pd.Timestamp(ds_patch["time"].values).to_pydatetime()
                    ts_str = acq_time.strftime("%Y%m%d_%H%M%S")
                    cell_id = (
                        int(ds_patch["cell_id"].values.item())
                        if "cell_id" in ds_patch
                        else int(p_idx)
                    )
                    lon0 = float(ds_patch["centroid_lon"].values.item())
                    lat0 = float(ds_patch["centroid_lat"].values.item())
                    wind_dir = (
                        float(ds_patch["ambient_wind_to_dir"].values.item())
                        if "ambient_wind_to_dir" in ds_patch
                        else 90.0
                    )

                    crs, transform, patch_bbox = self._build_patch_georeferencing(
                        centroid_lon=lon0,
                        centroid_lat=lat0,
                        wind_to_dir_deg=wind_dir,
                        x_km=x_km,
                        y_km=y_km,
                    )
                    patch_meta = self._extract_patch_metadata(ds_patch, patch_index=int(p_idx))
                    valid_mask = (
                        np.flip(np.asarray(ds_patch["valid"].values, dtype=np.uint8), axis=0) == 1
                        if self.mask_invalid and "valid" in ds_patch
                        else None
                    )

                    for cfg in var_configs:
                        base_var = cfg["base_var"]
                        report_var = f"{base_var}_c{cell_id}"
                        basename = f"{self.data_source_name}_{base_var}_{ts_str}_c{cell_id}_{cache_key}"
                        tif_path = self._get_filepaths(output_dir, basename)[0]

                        if self._validate_geotiff(output_dir, basename).get(tif_path, False):
                            reports.append(
                                ItemDownloadReport(
                                    data_source=self.data_source_name,
                                    variable_name=report_var,
                                    acquisition_time=acq_time,
                                    polygon=polygon,
                                    bbox=patch_bbox,
                                    path=tif_path,
                                    download_successful=True,
                                    metadata={
                                        "cached": True,
                                        "base_variable": base_var,
                                        "units": cfg["units"],
                                        "bands": len(cfg["vars"]),
                                        "band_names": list(cfg["vars"]),
                                        **patch_meta,
                                    },
                                )
                            )
                            pbar.update(1)
                            continue

                        tmp_tif_path = tif_path.with_suffix(".tif.tmp")
                        try:
                            bands = []
                            for v_name in cfg["vars"]:
                                arr2d = np.asarray(
                                    ds_patch[v_name].transpose("y", "x").values,
                                    dtype=np.float32,
                                )
                                # Flip y so row 0 is +15.5 km (top of patch) and row -1 is -15.5 km
                                arr2d = np.flip(arr2d, axis=0).copy()
                                if valid_mask is not None and v_name != "valid":
                                    arr2d[~valid_mask] = np.nan
                                bands.append(arr2d)
                            stack = np.stack(bands, axis=0)

                            profile = {
                                "driver": "GTiff",
                                "height": height,
                                "width": width,
                                "count": stack.shape[0],
                                "dtype": "float32",
                                "crs": crs,
                                "transform": transform,
                                "nodata": np.nan,
                                "compress": "deflate",
                            }

                            tags = {
                                "variable": report_var,
                                "base_variable": base_var,
                                "long_name": cfg["long_name"],
                                "units": cfg["units"],
                                "acquisition_time": acq_time.isoformat(),
                                "source_doi": self.SOURCE_DOI,
                                "mask_invalid": str(self.mask_invalid),
                            }
                            for k, v in patch_meta.items():
                                if v is not None:
                                    tags[k] = str(v)

                            with rasterio.open(tmp_tif_path, "w", **profile) as dst:
                                dst.write(stack)
                                for b_idx, b_name in enumerate(cfg["vars"], start=1):
                                    dst.set_band_description(b_idx, b_name)
                                dst.update_tags(**tags)

                            tmp_tif_path.replace(tif_path)

                            is_valid = self._validate_geotiff(output_dir, basename).get(
                                tif_path, False
                            )
                            reports.append(
                                ItemDownloadReport(
                                    data_source=self.data_source_name,
                                    variable_name=report_var,
                                    acquisition_time=acq_time,
                                    polygon=polygon,
                                    bbox=patch_bbox,
                                    path=tif_path,
                                    download_successful=is_valid,
                                    error=None
                                    if is_valid
                                    else "GeoTIFF validation failed after write.",
                                    metadata={
                                        "cached": False,
                                        "base_variable": base_var,
                                        "units": cfg["units"],
                                        "bands": stack.shape[0],
                                        "band_names": list(cfg["vars"]),
                                        **patch_meta,
                                    },
                                )
                            )
                        except Exception as exc:
                            tmp_tif_path.unlink(missing_ok=True)
                            error = (
                                f"Failed to write {report_var} for {ts_str} "
                                f"to {tif_path}: {exc}"
                            )
                            logger.exception(error)
                            reports.append(
                                ItemDownloadReport(
                                    data_source=self.data_source_name,
                                    variable_name=report_var,
                                    acquisition_time=acq_time,
                                    polygon=polygon,
                                    bbox=patch_bbox,
                                    path=tif_path,
                                    download_successful=False,
                                    error=error,
                                )
                            )
                        finally:
                            pbar.update(1)
            finally:
                pbar.close()

        return reports
