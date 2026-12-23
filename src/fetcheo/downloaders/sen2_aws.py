from __future__ import annotations

import concurrent.futures
import datetime
import hashlib
import json
import logging
import uuid
from pathlib import Path
from typing import List, Optional, Sequence, Union

import numpy as np
import pyproj
import rasterio
import requests
from affine import Affine
from pystac_client import Client
from rasterio.enums import Resampling
from rasterio.errors import RasterioIOError
from rasterio.mask import mask
from requests.adapters import HTTPAdapter
from shapely.geometry import shape
from shapely.ops import transform as shapely_transform
from tqdm import tqdm
from urllib3.util.retry import Retry

from fetcheo.downloaders._downloader import BaseDownloader, ItemDownloadReport

logger = logging.getLogger(__name__)


class Sen2AWSDownloader(BaseDownloader):
    """
    Downloader for Sentinel-2 Cloud Optimized GeoTIFFs via the Element84
    Earth Search STAC API on AWS (no authentication required).

    Supports single- or multi-band requests (including the 3-band ``VISUAL``
    true-color asset), cloud-cover filtering, polygon cropping with automatic
    WGS84-to-UTM reprojection, optional physical resolution downsampling,
    thread-safe raw-band caching, and GeoTIFF readability validation.
    """

    DEFAULT_STAC_URL = "https://earth-search.aws.element84.com/v1"

    # Maps standard Sentinel-2 band names to Element84 STAC asset keys
    S2_BAND_MAP = {
        "B1": "coastal",
        "B01": "coastal",
        "B2": "blue",
        "B02": "blue",
        "B3": "green",
        "B03": "green",
        "B4": "red",
        "B04": "red",
        "B5": "rededge1",
        "B05": "rededge1",
        "B6": "rededge2",
        "B06": "rededge2",
        "B7": "rededge3",
        "B07": "rededge3",
        "B8": "nir",
        "B08": "nir",
        "B8A": "nir08",
        "B9": "nir09",
        "B09": "nir09",
        "B10": "cirrus",
        "B11": "swir16",
        "B12": "swir22",
        "AOT": "aot",
        "WVP": "wvp",
        "SCL": "scl",
        "VISUAL": "visual",
    }

    def __init__(
        self,
        data_type: str = "l2a",
        bands: Optional[Sequence[str]] = None,
        target_resolution_m: Optional[float] = None,
        max_cloud_cover: Optional[float] = None,
        max_workers: int = 5,
        split_bands: bool = False,
        stac_url: str = DEFAULT_STAC_URL,
        requests_timeout: int = 120,
    ) -> None:
        super().__init__()
        if not data_type or not data_type.strip():
            raise ValueError("data_type must be a non-empty string.")
        resolved_bands = list(bands) if bands is not None else ["VISUAL"]
        if not resolved_bands or any(not b or not str(b).strip() for b in resolved_bands):
            raise ValueError("bands must contain at least one non-empty band name.")
        if target_resolution_m is not None and target_resolution_m <= 0:
            raise ValueError("target_resolution_m must be positive.")
        if max_cloud_cover is not None and not (0.0 <= max_cloud_cover <= 100.0):
            raise ValueError("max_cloud_cover must be between 0 and 100.")
        if max_workers < 1:
            raise ValueError("max_workers must be at least 1.")

        self.data_type = data_type.strip()
        self.bands = [str(b).strip() for b in resolved_bands]
        self.target_resolution_m = target_resolution_m
        self.max_cloud_cover = max_cloud_cover
        self.max_workers = max_workers
        self.split_bands = bool(split_bands)
        self.stac_url = stac_url
        self.requests_timeout = requests_timeout
        self._catalog: Optional[Client] = None

    @property
    def catalog(self) -> Client:
        """Lazily open the STAC catalog client on first use."""
        if self._catalog is None:
            self._catalog = Client.open(self.stac_url)
        return self._catalog

    @catalog.setter
    def catalog(self, client: Optional[Client]) -> None:
        self._catalog = client

    @property
    def frequency(self) -> str:
        return "daily"

    def _build_session(self) -> requests.Session:
        session = requests.Session()
        retry = Retry(
            total=3,
            backoff_factor=1.0,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET",),
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session

    def fetch(
        self,
        polygon: dict,
        time_frame: tuple[datetime.datetime, datetime.datetime],
        output_dir: Path,
        cache_dir: Optional[Union[str, Path]] = None,
        show_progress: bool = True,
        data_type: Optional[str] = None,
        bands: Optional[Sequence[str]] = None,
        target_resolution_m: Optional[float] = None,
        max_cloud_cover: Optional[float] = None,
        max_workers: Optional[int] = None,
        split_bands: Optional[bool] = None,
    ) -> List[ItemDownloadReport]:
        """
        Search Element84 Earth Search STAC and download matching Sentinel-2 scenes
        as validated, cropped, and optionally downsampled GeoTIFFs.
        """
        start_dt, end_dt = time_frame
        if start_dt > end_dt:
            raise ValueError("time_frame start must be earlier than or equal to end.")

        effective_data_type = (data_type if data_type is not None else self.data_type).strip()
        effective_bands = list(bands) if bands is not None else list(self.bands)
        effective_res = (
            target_resolution_m if target_resolution_m is not None else self.target_resolution_m
        )
        effective_cloud = (
            max_cloud_cover if max_cloud_cover is not None else self.max_cloud_cover
        )
        effective_workers = max_workers if max_workers is not None else self.max_workers
        effective_split = self.split_bands if split_bands is None else bool(split_bands)

        if not effective_bands:
            raise ValueError("bands must contain at least one non-empty band name.")
        if effective_res is not None and effective_res <= 0:
            raise ValueError("target_resolution_m must be positive.")
        if effective_cloud is not None and not (0.0 <= effective_cloud <= 100.0):
            raise ValueError("max_cloud_cover must be between 0 and 100.")
        if effective_workers < 1:
            raise ValueError("max_workers must be at least 1.")

        output_path = Path(output_dir)
        output_path.mkdir(parents=True, exist_ok=True)
        effective_cache_dir = (
            Path(cache_dir) if cache_dir is not None else output_path / "s2_cache"
        )
        effective_cache_dir.mkdir(parents=True, exist_ok=True)

        # STAC inclusive datetime range; include end-of-day if end_dt is midnight
        start_str = start_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        if (
            end_dt.hour == 0
            and end_dt.minute == 0
            and end_dt.second == 0
            and end_dt.microsecond == 0
        ):
            end_str = end_dt.strftime("%Y-%m-%dT23:59:59Z")
        else:
            end_str = end_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        time_range = f"{start_str}/{end_str}"

        collection = f"sentinel-2-{effective_data_type}"
        search_kwargs: dict = {
            "collections": [collection],
            "intersects": polygon,
            "datetime": time_range,
        }
        if effective_cloud is not None:
            search_kwargs["query"] = {"eo:cloud_cover": {"lte": effective_cloud}}

        search = self.catalog.search(**search_kwargs)
        items = list(search.items())
        if items:
            logger.info("Found %d Sentinel-2 items on AWS for %s.", len(items), time_range)
        else:
            logger.warning("No Sentinel-2 items found on AWS for %s.", time_range)
            return []

        reports: List[ItemDownloadReport] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=effective_workers) as executor:
            futures = {
                executor.submit(
                    self._download_single_image,
                    item,
                    output_path,
                    effective_cache_dir,
                    collection,
                    effective_bands,
                    polygon,
                    effective_res,
                    effective_split,
                ): item
                for item in items
            }

            iterator = tqdm(
                concurrent.futures.as_completed(futures),
                total=len(futures),
                desc="Sen2_AWS",
                unit="image",
                disable=not show_progress,
            )
            for future in iterator:
                reports.extend(future.result())

        # Deterministic ordering by acquisition_time and path
        reports.sort(key=lambda r: (r.acquisition_time, str(r.path)))
        return reports

    @staticmethod
    def _is_readable_raster(path: Path) -> bool:
        """Return True if ``path`` exists and at least its first pixel is readable via rasterio."""
        if not path.exists() or path.stat().st_size == 0:
            return False
        try:
            with rasterio.open(path) as src:
                _ = src.read(1, window=((0, 1), (0, 1)))
            return True
        except (FileNotFoundError, RasterioIOError, OSError, ValueError, PermissionError):
            return False

    @staticmethod
    def _format_resolution_tag(target_resolution_m: Optional[float]) -> str:
        """Format resolution cleanly for filenames without dots (e.g. 100.0 -> '_100m', 10.5 -> '_10p5m')."""
        if target_resolution_m is None:
            return ""
        formatted = format(float(target_resolution_m), "g").replace(".", "p")
        return f"_{formatted}m"

    def _ensure_download(
        self,
        item,
        bands: Sequence[str],
        tile_name: str,
        cache_dir: Path,
        requests_timeout: Optional[int] = None,
    ) -> list[Path]:
        """
        Ensure requested band assets for a STAC item exist in ``cache_dir``.
        Validates cached rasters before reuse (evicting corrupt files) and downloads
        missing bands atomically via temporary ``.part`` files.
        """
        cache_dir = Path(cache_dir)
        cache_dir.mkdir(parents=True, exist_ok=True)
        timeout = requests_timeout if requests_timeout is not None else self.requests_timeout

        band_files: list[Path] = []
        session: Optional[requests.Session] = None
        try:
            for band in bands:
                mapped_key = self.S2_BAND_MAP.get(band.upper(), band.lower())
                current_band_path = cache_dir / f"{tile_name}_{mapped_key}.tif"

                if current_band_path.exists():
                    if self._is_readable_raster(current_band_path):
                        band_files.append(current_band_path)
                        continue
                    logger.warning(
                        "Evicting corrupt or unreadable cached Sentinel-2 band: %s",
                        current_band_path,
                    )
                    current_band_path.unlink(missing_ok=True)

                if mapped_key not in item.assets:
                    raise ValueError(
                        f"Band {band} (mapped to '{mapped_key}') not found in STAC assets "
                        f"for item {item.id}."
                    )

                if session is None:
                    session = self._build_session()

                url = item.assets[mapped_key].href
                part_path = cache_dir / f".{tile_name}_{mapped_key}.{uuid.uuid4().hex}.part"
                try:
                    with session.get(url, stream=True, timeout=timeout) as r:
                        r.raise_for_status()
                        with open(part_path, "wb") as f:
                            for chunk in r.iter_content(chunk_size=65536):
                                if chunk:
                                    f.write(chunk)
                    if not self._is_readable_raster(part_path):
                        raise RuntimeError(
                            f"Downloaded band '{band}' from {url} is not a readable GeoTIFF."
                        )
                    part_path.replace(current_band_path)
                except Exception:
                    part_path.unlink(missing_ok=True)
                    raise

                band_files.append(current_band_path)
        finally:
            if session is not None:
                session.close()

        return band_files

    @staticmethod
    def _clean_gtiff_profile(
        base_profile: dict,
        *,
        width: int,
        height: int,
        count: Optional[int] = None,
        dtype: Optional[str] = None,
        transform: Optional[Affine] = None,
    ) -> dict:
        """Build a GDAL-safe GeoTIFF profile stripped of COG/YCbCr-specific keys."""
        profile = dict(base_profile)
        for key in ("photometric", "blockxsize", "blockysize", "interleave", "compress", "tiled"):
            profile.pop(key, None)
        profile["driver"] = "GTiff"
        profile["width"] = width
        profile["height"] = height
        if count is not None:
            profile["count"] = count
        if dtype is not None:
            profile["dtype"] = dtype
        if transform is not None:
            profile["transform"] = transform
        profile["compress"] = "deflate"
        if width >= 256 and height >= 256:
            profile["tiled"] = True
            profile["blockxsize"] = 256
            profile["blockysize"] = 256
        else:
            profile["tiled"] = False
        return profile

    def _crop_tile_to_polygon(self, tile_path: Path, polygon: dict) -> Path:
        """Crop a GeoTIFF to a WGS84 GeoJSON polygon, handling CRS reprojection."""
        with rasterio.open(tile_path) as src:
            geom_4326 = shape(polygon)
            project = pyproj.Transformer.from_crs(
                "EPSG:4326", src.crs, always_xy=True
            ).transform
            geom_native = shapely_transform(project, geom_4326)

            clipped, clipped_transform = mask(
                src, [geom_native], crop=True, all_touched=True
            )
            clipped_meta = self._clean_gtiff_profile(
                src.profile,
                width=clipped.shape[2],
                height=clipped.shape[1],
                transform=clipped_transform,
            )
            band_descriptions = tuple(src.descriptions)

        temp_path = tile_path.with_name(f"{tile_path.stem}_{uuid.uuid4().hex}_cropped.tif")
        try:
            with rasterio.open(temp_path, "w", **clipped_meta) as dst:
                dst.write(clipped)
                for i, desc in enumerate(band_descriptions, start=1):
                    if desc:
                        dst.set_band_description(i, desc)
            temp_path.replace(tile_path)
        except Exception:
            temp_path.unlink(missing_ok=True)
            raise
        return tile_path

    def _downsample_raster(self, raster_path: Path, target_resolution_m: float) -> Path:
        """Resample a multi-band raster in projected metre CRS to target resolution."""
        with rasterio.open(raster_path) as src:
            physical_width = src.bounds.right - src.bounds.left
            physical_height = src.bounds.top - src.bounds.bottom

            new_width = max(int(round(physical_width / target_resolution_m)), 1)
            new_height = max(int(round(physical_height / target_resolution_m)), 1)

            resampling_method = (
                Resampling.average
                if target_resolution_m >= max(abs(src.res[0]), abs(src.res[1]))
                else Resampling.bilinear
            )
            data = src.read(
                out_shape=(src.count, new_height, new_width),
                resampling=resampling_method,
            )

            # Match exact physical extent to avoid eastern/southern georeferencing drift
            actual_res_x = physical_width / new_width
            actual_res_y = physical_height / new_height
            new_transform = Affine(
                actual_res_x,
                0.0,
                src.bounds.left,
                0.0,
                -actual_res_y,
                src.bounds.top,
            )

            profile = self._clean_gtiff_profile(
                src.profile,
                width=new_width,
                height=new_height,
                transform=new_transform,
            )
            band_descriptions = tuple(src.descriptions)

        temp_path = raster_path.with_name(
            f"{raster_path.stem}_{uuid.uuid4().hex}_downsampled.tif"
        )
        try:
            with rasterio.open(temp_path, "w", **profile) as dst:
                dst.write(data)
                for i, desc in enumerate(band_descriptions, start=1):
                    if desc:
                        dst.set_band_description(i, desc)
            temp_path.replace(raster_path)
        except Exception:
            temp_path.unlink(missing_ok=True)
            raise
        return raster_path

    @staticmethod
    def _canonical_polygon_hash(polygon: dict) -> str:
        canonical = json.dumps(polygon, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:12]

    @staticmethod
    def _resolve_mgrs_tile(metadata: dict) -> str:
        mgrs_tile = metadata.get("s2:mgrs_tile")
        if not mgrs_tile:
            grid_code = metadata.get("grid:code", "UNKNOWN_GRID")
            mgrs_tile = (
                grid_code.replace("MGRS-", "")
                if isinstance(grid_code, str) and grid_code.startswith("MGRS-")
                else str(grid_code)
            )
        return str(mgrs_tile)

    @staticmethod
    def _expand_band_descriptions(band_label: str, count: int) -> list[str]:
        if count == 1:
            return [band_label]
        if count == 3 and band_label.upper() == "VISUAL":
            return ["VISUAL_R", "VISUAL_G", "VISUAL_B"]
        return [f"{band_label}_{i}" for i in range(1, count + 1)]

    def _export_band_group(
        self,
        *,
        item,
        output_dir: Path,
        cache_dir: Path,
        collection: str,
        bands: Sequence[str],
        polygon: dict,
        target_resolution_m: Optional[float],
        acquisition_dt: datetime.datetime,
        metadata: dict,
        mgrs_tile: str,
        tile_name: str,
        poly_hash: str,
        split_bands: bool,
    ) -> ItemDownloadReport:
        bands_tag = "-".join(b.upper() for b in bands)
        res_tag = self._format_resolution_tag(target_resolution_m)
        basename = f"{tile_name}_{bands_tag}{res_tag}_{poly_hash}"
        out_path = output_dir / f"{basename}.tif"

        # Unique variable name per tile + band selection so multi-tile same-pass
        # acquisitions do not collide on DuckDB's geotiff_unique constraint.
        variable_name = f"{collection}_{mgrs_tile}_{bands_tag}"

        report_metadata = {
            **metadata,
            "stac_item_id": item.id,
            "mgrs_tile": mgrs_tile,
            "bands": list(bands),
            "target_resolution_m": target_resolution_m,
            "split_bands": split_bands,
        }

        # Reuse valid existing output if already exported
        if out_path.exists() and self._validate_geotiff(output_dir, basename).get(out_path, False):
            return ItemDownloadReport(
                data_source="S2",
                variable_name=variable_name,
                acquisition_time=acquisition_dt,
                polygon=item.geometry,
                bbox=list(item.bbox),
                path=out_path,
                download_successful=True,
                metadata=report_metadata,
            )

        try:
            # 1. Download/reuse cached raw bands
            band_files = self._ensure_download(
                item, bands, tile_name, cache_dir=cache_dir
            )

            # 2. Inspect band assets to determine master grid, total band count, and common dtype
            master_file = band_files[0]
            max_pixels = -1
            total_bands = 0
            dtypes = []
            band_counts = []

            for band_path in band_files:
                with rasterio.open(band_path) as src:
                    total_pixels = src.height * src.width
                    if total_pixels > max_pixels:
                        max_pixels = total_pixels
                        master_file = band_path
                    total_bands += src.count
                    band_counts.append(src.count)
                    dtypes.append(np.dtype(src.dtypes[0]))

            common_dtype = np.result_type(*dtypes).name

            with rasterio.open(master_file) as src_master:
                profile = self._clean_gtiff_profile(
                    src_master.profile,
                    width=src_master.width,
                    height=src_master.height,
                    count=total_bands,
                    dtype=common_dtype,
                )
                master_shape = (src_master.height, src_master.width)

            # 3. Stack, crop, downsample, and validate on a temporary file, then atomically publish
            temp_stack_path = output_dir / f".{basename}_{uuid.uuid4().hex}_stack.tif"
            try:
                with rasterio.open(temp_stack_path, "w", **profile) as dst:
                    out_band_idx = 1
                    for band_label, band_path, count in zip(bands, band_files, band_counts):
                        descriptions = self._expand_band_descriptions(band_label, count)
                        with rasterio.open(band_path) as src:
                            if (src.height, src.width) != master_shape:
                                arr = src.read(
                                    out_shape=(src.count, master_shape[0], master_shape[1]),
                                    resampling=Resampling.bilinear,
                                )
                            else:
                                arr = src.read()

                            if arr.dtype.name != common_dtype:
                                arr = arr.astype(common_dtype)

                            for local_idx in range(src.count):
                                dst.write(arr[local_idx], out_band_idx)
                                dst.set_band_description(out_band_idx, descriptions[local_idx])
                                out_band_idx += 1

                # 4. Post-process on temp file so interrupted runs never publish unfinished outputs
                if polygon:
                    request_geom = shape(polygon)
                    tile_geom = shape(item.geometry)
                    if not request_geom.contains(tile_geom):
                        self._crop_tile_to_polygon(temp_stack_path, polygon)

                if target_resolution_m is not None:
                    self._downsample_raster(temp_stack_path, target_resolution_m)

                # 5. Validate readability BEFORE publishing to final out_path
                if not self._is_readable_raster(temp_stack_path):
                    raise RuntimeError(
                        f"Output GeoTIFF failed readability validation: {temp_stack_path}"
                    )

                temp_stack_path.replace(out_path)
            except Exception:
                temp_stack_path.unlink(missing_ok=True)
                raise

            return ItemDownloadReport(
                data_source="S2",
                variable_name=variable_name,
                acquisition_time=acquisition_dt,
                polygon=item.geometry,
                bbox=list(item.bbox),
                path=out_path,
                download_successful=True,
                metadata=report_metadata,
            )

        except Exception as e:
            logger.error("Failed to process Sentinel-2 item %s (%s): %s", item.id, bands_tag, e)
            # Do not delete shared cached raw bands (corrupt ones are evicted on next read).
            return ItemDownloadReport(
                data_source="S2",
                variable_name=variable_name,
                acquisition_time=acquisition_dt,
                polygon=item.geometry,
                bbox=list(item.bbox),
                path=out_path,
                download_successful=False,
                error=str(e),
                metadata=report_metadata,
            )

    def _download_single_image(
        self,
        item,
        output_dir: Path,
        cache_dir: Path,
        collection: str,
        bands: Sequence[str],
        polygon: dict,
        target_resolution_m: Optional[float] = None,
        split_bands: bool = False,
    ) -> List[ItemDownloadReport]:
        acq_time_str = item.properties["datetime"].replace("Z", "+00:00")
        acquisition_dt = datetime.datetime.fromisoformat(acq_time_str).replace(tzinfo=None)
        metadata = dict(item.properties)

        mgrs_tile = self._resolve_mgrs_tile(metadata)
        poly_hash = self._canonical_polygon_hash(polygon)
        tile_name = f"S2_{mgrs_tile}_{acquisition_dt.strftime('%Y%m%dT%H%M%S')}"

        band_groups: list[Sequence[str]] = [[b] for b in bands] if split_bands else [bands]
        return [
            self._export_band_group(
                item=item,
                output_dir=output_dir,
                cache_dir=cache_dir,
                collection=collection,
                bands=group,
                polygon=polygon,
                target_resolution_m=target_resolution_m,
                acquisition_dt=acquisition_dt,
                metadata=metadata,
                mgrs_tile=mgrs_tile,
                tile_name=tile_name,
                poly_hash=poly_hash,
                split_bands=split_bands,
            )
            for group in band_groups
        ]
