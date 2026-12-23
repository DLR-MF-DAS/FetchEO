from __future__ import annotations

import datetime
import json
import logging
import os
import re
import uuid
from pathlib import Path
from typing import List, Optional, Tuple, Union

import numpy as np
import openeo
import pyproj
import rasterio
from rasterio.errors import RasterioIOError
from tqdm import tqdm

from fetcheo.downloaders._downloader import BaseDownloader, ItemDownloadReport

logger = logging.getLogger(__name__)

# Standard Sentinel-3 OLCI WQSF cloud flag bits (CLOUD=8, CLOUD_AMBIGUOUS=1<<23, CLOUD_MARGIN=1<<24)
_OPENEO_CLOUD_BITS = np.uint64(8 | (1 << 23) | (1 << 24))


class Sen3WaterOpenEODownloader(BaseDownloader):
    def __init__(
        self,
        bands: Optional[list[str]] = None,
        chunk_days: Optional[int] = 14,
        emit_cloud_mask: bool = True,
    ):
        super().__init__()
        self.connection = openeo.connect("https://openeo.dataspace.copernicus.eu")
        self.connection.authenticate_oidc()

        self.bands = list(bands) if bands is not None else self._get_all_bands()
        self.chunk_days = chunk_days
        self.emit_cloud_mask = emit_cloud_mask

    @property
    def frequency(self) -> str:
        return "daily"

    def fetch(
        self,
        polygon: dict,
        time_frame: tuple[datetime.datetime, datetime.datetime],
        output_dir: Path,
        cache_dir: Optional[Union[str, Path]] = None,
        show_progress: bool = True,
    ) -> list[ItemDownloadReport]:
        start_dt, end_dt = time_frame
        if start_dt > end_dt:
            raise ValueError("time_frame start must be earlier than or equal to end.")

        reports: list[ItemDownloadReport] = []
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)

        base_temp_dir = Path(cache_dir) if cache_dir is not None else output_dir / "cache"
        base_temp_dir.mkdir(parents=True, exist_ok=True)

        bbox_deg = self._extract_bbox(polygon)
        search_extent = {
            "west": bbox_deg[0],
            "south": bbox_deg[1],
            "east": bbox_deg[2],
            "north": bbox_deg[3],
            "crs": "EPSG:4326",
        }

        chunks = self._split_time_frame(start_dt, end_dt)

        for chunk_idx, (chunk_start, chunk_end) in enumerate(chunks):
            start_str = chunk_start.strftime("%Y-%m-%d")
            end_str = chunk_end.strftime("%Y-%m-%d")

            if show_progress:
                logger.info(
                    "Submitting Sentinel-3 openEO job %d/%d for %s to %s...",
                    chunk_idx + 1,
                    len(chunks),
                    start_str,
                    end_str,
                )

            job_dir = base_temp_dir / f"job_{start_str}_{end_str}_{uuid.uuid4().hex[:8]}"
            job_dir.mkdir(parents=True, exist_ok=True)

            datacube = self.connection.load_collection(
                "SENTINEL3_OLCI_L2_WATER",
                spatial_extent=search_extent,
                temporal_extent=[start_str, end_str],
                bands=self.bands,
            )

            saved_cube = datacube.save_result(format="GTiff", options={"filename_prefix": "S3_out"})
            batch_job = saved_cube.create_job(title=f"FetchEO_S3_{start_str}_{end_str}")
            batch_job.start_and_wait()
            batch_job.get_results().download_files(str(job_dir))

            reports.extend(
                self._extract_job_outputs(
                    job_dir=job_dir,
                    output_dir=output_dir,
                    polygon=polygon,
                    bbox=bbox_deg,
                    show_progress=show_progress,
                )
            )

        return reports

    def _split_time_frame(
        self,
        start_dt: datetime.datetime,
        end_dt: datetime.datetime,
    ) -> List[Tuple[datetime.datetime, datetime.datetime]]:
        """Split ``[start_dt, end_dt]`` into contiguous half-open ``[start, end)`` chunks.

        openEO's ``temporal_extent`` is end-exclusive, so adjacent chunks share their
        boundary (``next_start == prev_end``) and an inclusive date-only ``end_dt``
        is extended by one day to avoid omitting acquisitions on the final day.
        """
        if end_dt == start_dt or (
            end_dt.hour == 0
            and end_dt.minute == 0
            and end_dt.second == 0
            and end_dt.microsecond == 0
        ):
            exclusive_end = end_dt + datetime.timedelta(days=1)
        else:
            exclusive_end = end_dt

        if not self.chunk_days or self.chunk_days <= 0:
            return [(start_dt, exclusive_end)]

        chunks: List[Tuple[datetime.datetime, datetime.datetime]] = []
        cursor = start_dt
        delta = datetime.timedelta(days=self.chunk_days)
        while cursor < exclusive_end:
            chunk_end = min(cursor + delta, exclusive_end)
            chunks.append((cursor, chunk_end))
            cursor = chunk_end
        return chunks

    def _extract_job_outputs(
        self,
        job_dir: Path,
        output_dir: Path,
        polygon: dict,
        bbox: list[float],
        show_progress: bool,
    ) -> list[ItemDownloadReport]:
        reports: list[ItemDownloadReport] = []

        json_files = sorted(job_dir.glob("*.json"))
        if not json_files:
            raise ValueError("No STAC metadata JSON found in openEO output.")

        with open(json_files[0], "r", encoding="utf-8") as f:
            stac_data = json.load(f)

        # Map YYYYMMDD -> list of acquisition timestamps parsed from derived_from SAFE links
        derived_links = [
            link["href"] for link in stac_data.get("links", []) if link.get("rel") == "derived_from"
        ]
        date_to_true_acqs: dict[str, list[str]] = {}
        ts_pattern = re.compile(r"(\d{8}T\d{6})")
        for link in derived_links:
            match = ts_pattern.search(link)
            if match:
                ts = match.group(1)
                date_to_true_acqs.setdefault(ts[:8], []).append(ts)

        assets = stac_data.get("assets", {})
        date_use_counts: dict[str, int] = {}

        for asset_filename, asset_meta in tqdm(
            assets.items(),
            desc="Splitting openEO GeoTIFFs",
            disable=not show_progress,
        ):
            if not asset_filename.endswith(".tif"):
                continue

            raw_filepath = job_dir / asset_filename
            clean_str = (
                asset_filename.replace("S3_out_", "")
                .replace("Z.tif", "")
                .replace(".tif", "")
                .replace("-", "")
            )
            date_key = clean_str[:8]
            candidates = date_to_true_acqs.get(date_key, [])
            idx = date_use_counts.get(date_key, 0)
            date_use_counts[date_key] = idx + 1
            true_acq_str = candidates[idx] if idx < len(candidates) else (candidates[-1] if candidates else None)

            try:
                if true_acq_str:
                    exact_dt = datetime.datetime.strptime(true_acq_str, "%Y%m%dT%H%M%S").replace(
                        tzinfo=datetime.timezone.utc
                    )
                elif "T" in clean_str:
                    exact_dt = datetime.datetime.strptime(clean_str[:15], "%Y%m%dT%H%M%S").replace(
                        tzinfo=datetime.timezone.utc
                    )
                else:
                    exact_dt = datetime.datetime.strptime(date_key, "%Y%m%d").replace(
                        tzinfo=datetime.timezone.utc
                    )
            except ValueError as e:
                logger.warning(
                    "Could not parse exact time for %s; defaulting to start of day: %s",
                    asset_filename,
                    e,
                )
                exact_dt = datetime.datetime.strptime(date_key, "%Y%m%d").replace(
                    tzinfo=datetime.timezone.utc
                )

            ts_tag = exact_dt.strftime("%Y%m%dT%H%M%S")

            if not raw_filepath.exists():
                for band_name in self.bands:
                    single_band_path = output_dir / f"S3_WATER_{ts_tag}_{band_name}.tif"
                    reports.append(
                        ItemDownloadReport(
                            data_source="Sentinel3Water-openeo",
                            variable_name=band_name,
                            acquisition_time=exact_dt,
                            polygon=polygon,
                            bbox=bbox,
                            path=single_band_path,
                            download_successful=False,
                            error="File missing from download stream",
                            metadata={"original_stac_href": asset_meta.get("href", "")},
                        )
                    )
                continue

            try:
                src_file = rasterio.open(raw_filepath)
            except (RasterioIOError, OSError) as e:
                logger.warning("Could not open %s: %s", asset_filename, e)
                for band_name in self.bands:
                    single_band_path = output_dir / f"S3_WATER_{ts_tag}_{band_name}.tif"
                    reports.append(
                        ItemDownloadReport(
                            data_source="Sentinel3Water-openeo",
                            variable_name=band_name,
                            acquisition_time=exact_dt,
                            polygon=polygon,
                            bbox=bbox,
                            path=single_band_path,
                            download_successful=False,
                            error=f"Could not open GeoTIFF: {e}",
                            metadata={"original_stac_href": asset_meta.get("href", "")},
                        )
                    )
                continue

            with src_file as src:
                if src.count != len(self.bands):
                    band_count_error = f"Band count mismatch: expected {len(self.bands)}, got {src.count}"
                    logger.warning("%s in %s.", band_count_error, asset_filename)
                    for band_name in self.bands:
                        single_band_path = output_dir / f"S3_WATER_{ts_tag}_{band_name}.tif"
                        reports.append(
                            ItemDownloadReport(
                                data_source="Sentinel3Water-openeo",
                                variable_name=band_name,
                                acquisition_time=exact_dt,
                                polygon=polygon,
                                bbox=bbox,
                                path=single_band_path,
                                download_successful=False,
                                error=band_count_error,
                                metadata={"original_stac_href": asset_meta.get("href", "")},
                            )
                        )
                else:
                    flags_data = None
                    flags_valid_mask = None
                    flags_profile = None

                    for i, band_name in enumerate(self.bands, start=1):
                        stem = f"S3_WATER_{ts_tag}_{band_name}"
                        single_band_path = output_dir / f"{stem}.tif"
                        try:
                            band_data = src.read(i)
                            profile = src.profile.copy()
                            profile.update(count=1)
                            tmp_path = output_dir / f".{stem}.{os.getpid()}.tmp.tif"
                            with rasterio.open(tmp_path, "w", **profile) as dst:
                                dst.write(band_data, 1)
                            tmp_path.replace(single_band_path)

                            if band_name == "FLAGS":
                                flags_data = band_data
                                flags_valid_mask = src.read_masks(i) > 0
                                if src.nodata is not None and not np.isnan(src.nodata):
                                    flags_valid_mask &= band_data != src.nodata
                                flags_profile = profile

                            is_valid = self._validate_geotiff(output_dir, stem)[single_band_path]
                            error_msg = None if is_valid else "Corrupted or unreadable GeoTIFF"
                        except (IndexError, RasterioIOError, OSError) as band_err:
                            is_valid = False
                            error_msg = f"Failed to read band {band_name}: {band_err}"

                        reports.append(
                            ItemDownloadReport(
                                data_source="Sentinel3Water-openeo",
                                variable_name=band_name,
                                acquisition_time=exact_dt,
                                polygon=polygon,
                                bbox=bbox,
                                path=single_band_path,
                                download_successful=is_valid,
                                error=error_msg,
                                metadata={"original_stac_href": asset_meta.get("href", "")},
                            )
                        )

                    # Derive a clean CLOUD_MASK GeoTIFF whenever FLAGS band was requested
                    if self.emit_cloud_mask and flags_data is not None and flags_profile is not None:
                        cm_stem = f"S3_WATER_{ts_tag}_CLOUD_MASK"
                        cm_path = output_dir / f"{cm_stem}.tif"
                        try:
                            valid_mask = np.isfinite(flags_data)
                            if flags_valid_mask is not None:
                                valid_mask &= flags_valid_mask
                            int_flags = np.where(valid_mask, np.nan_to_num(flags_data, nan=0.0), 0).astype(
                                np.uint64
                            )
                            is_cloud = (int_flags & _OPENEO_CLOUD_BITS) != 0
                            cm_arr = np.where(valid_mask, is_cloud.astype(np.uint8), np.uint8(255))
                            cm_profile = flags_profile.copy()
                            cm_profile.update(dtype="uint8", nodata=255, count=1)
                            tmp_cm = output_dir / f".{cm_stem}.{os.getpid()}.tmp.tif"
                            with rasterio.open(tmp_cm, "w", **cm_profile) as dst:
                                dst.write(cm_arr, 1)
                            tmp_cm.replace(cm_path)
                            is_valid = self._validate_geotiff(output_dir, cm_stem)[cm_path]
                            reports.append(
                                ItemDownloadReport(
                                    data_source="Sentinel3Water-openeo",
                                    variable_name="CLOUD_MASK",
                                    acquisition_time=exact_dt,
                                    polygon=polygon,
                                    bbox=bbox,
                                    path=cm_path,
                                    download_successful=is_valid,
                                    error=None if is_valid else "Corrupted CLOUD_MASK GeoTIFF",
                                    metadata={
                                        "original_stac_href": asset_meta.get("href", ""),
                                        "encoding": "0=clear, 1=cloud, 255=nodata",
                                    },
                                )
                            )
                        except Exception as cm_err:
                            reports.append(
                                ItemDownloadReport(
                                    data_source="Sentinel3Water-openeo",
                                    variable_name="CLOUD_MASK",
                                    acquisition_time=exact_dt,
                                    polygon=polygon,
                                    bbox=bbox,
                                    path=cm_path,
                                    download_successful=False,
                                    error=f"Failed to derive CLOUD_MASK: {cm_err}",
                                    metadata={"original_stac_href": asset_meta.get("href", "")},
                                )
                            )

            raw_filepath.unlink(missing_ok=True)

        return reports

    def _get_all_bands(self) -> list[str]:
        """Returns all available bands for Sentinel-3 OLCI Level-2 Water."""
        return [
            "B01", "B02", "B03", "B04", "B05", "B06", "B07", "B08", "B09",
            "B10", "B11", "B12", "B16", "B17", "B18",
            "B21", "FLAGS", "IWV", "CHL_OC4ME", "TSM_NN",
            "PAR", "KD490_M07", "A865", "T865", "CHL_NN", "ADG443_NN"
        ]

    def _calculate_utm_epsg(self, bbox: list[float]) -> int:
        """Dynamically calculates the local UTM EPSG code based on the bounding box centroid."""
        centroid_lon = (bbox[0] + bbox[2]) / 2.0
        centroid_lat = (bbox[1] + bbox[3]) / 2.0
        utm_zone = int((centroid_lon + 180) / 6) + 1
        return 32600 + utm_zone if centroid_lat >= 0 else 32700 + utm_zone

    def get_metric_bounds(self, polygon: dict, patch_size_meters: int = 10240) -> dict:
        """Calculates a perfect square metric bounding box centered on a WGS84 polygon."""
        bbox = self._extract_bbox(polygon)
        centroid_lon = (bbox[0] + bbox[2]) / 2.0
        centroid_lat = (bbox[1] + bbox[3]) / 2.0
        epsg_code = self._calculate_utm_epsg(bbox)

        transformer = pyproj.Transformer.from_crs("EPSG:4326", f"EPSG:{epsg_code}", always_xy=True)
        centroid_x, centroid_y = transformer.transform(centroid_lon, centroid_lat)
        half_size = patch_size_meters / 2.0

        return {
            "crs": f"EPSG:{epsg_code}",
            "west": centroid_x - half_size,
            "south": centroid_y - half_size,
            "east": centroid_x + half_size,
            "north": centroid_y + half_size,
        }
