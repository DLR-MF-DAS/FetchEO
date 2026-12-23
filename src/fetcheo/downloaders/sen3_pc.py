"""Microsoft Planetary Computer Sentinel-3 OLCI Level-2 downloader.

Provides zero-authentication access to Sentinel-3 OLCI Level-2 Water (WFR, 300 m)
and Land (LFR, 300 m) products via Microsoft Planetary Computer's STAC API and
free public SAS token signing, downloading only the required individual NetCDF
files from Azure Blob Storage.

Notes:
    - Requires NO API keys or user credentials.
    - Very fast parallel downloads from Azure Blob Storage.
    - Note that Planetary Computer's Sentinel-3 archive can occasionally have
      ingestion gaps in recent years compared to the official CDSE archive; use
      ``Sen3CDSEDownloader`` when 100% archive completeness or WRR (1.2 km) is
      required.
"""

from __future__ import annotations

import datetime
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

import numpy as np
from tqdm import tqdm

from fetcheo.downloaders._downloader import BaseDownloader, ItemDownloadReport
from fetcheo.downloaders._sen3_common import (
    PRODUCT_TYPE_INFO,
    VariableSpec,
    build_area_definition,
    build_output_config_hash,
    build_retry_session,
    decode_cloud_mask,
    decode_quality_mask,
    download_file_atomic,
    get_default_variables,
    get_variable_specs,
    make_short_product_id,
    normalize_product_type,
    prepare_swath_grid,
    read_sliced_variable,
    resolve_flag_asset_key,
    resolve_geo_asset_key,
    resolve_stac_asset_key,
    write_cog_atomic,
)

logger = logging.getLogger(__name__)


class _PlanetaryComputerSASManager:
    """Thread-safe public SAS token manager for Planetary Computer collections."""

    SAS_TOKEN_URL = "https://planetarycomputer.microsoft.com/api/sas/v1/token/{collection}"

    def __init__(self, collection: str, session=None) -> None:
        self._collection = collection
        self._session = session or build_retry_session()
        self._lock = threading.Lock()
        self._token: Optional[str] = None
        self._expires_at: float = 0.0

    def get_token(self, force_refresh: bool = False) -> str:
        with self._lock:
            now = time.monotonic()
            if not force_refresh and self._token and now < self._expires_at - 300.0:
                return self._token
            return self._fetch_token_locked()

    def invalidate(self) -> None:
        with self._lock:
            self._token = None
            self._expires_at = 0.0

    def sign_url(self, href: str) -> str:
        token = self.get_token()
        sep = "&" if "?" in href else "?"
        return f"{href}{sep}{token}"

    def _fetch_token_locked(self) -> str:
        url = self.SAS_TOKEN_URL.format(collection=self._collection)
        resp = self._session.get(url, timeout=(15.0, 30.0))
        resp.raise_for_status()
        payload = resp.json()
        self._token = payload["token"]

        expiry_str = payload.get("msft:expiry")
        ttl_s = 2400.0
        if expiry_str:
            try:
                exp_dt = datetime.datetime.fromisoformat(str(expiry_str).replace("Z", "+00:00"))
                ttl_s = max(
                    (exp_dt - datetime.datetime.now(datetime.timezone.utc)).total_seconds(),
                    300.0,
                )
            except ValueError:
                pass
        self._expires_at = time.monotonic() + ttl_s
        return self._token


class Sen3PlanetaryComputerDownloader(BaseDownloader):
    """Zero-auth Sentinel-3 OLCI Level-2 downloader backed by Microsoft Planetary Computer STAC.

    Supports ``OL_2_WFR`` (300 m Water) and ``OL_2_LFR`` (300 m Land) with
    per-asset NetCDF downloads, dynamic ``WQSF``/``LQSF`` cloud masking across
    Collection 3 and Collection 4 baselines, and AOI-subsetted resampling.
    """

    STAC_SEARCH_URL = "https://planetarycomputer.microsoft.com/api/stac/v1/search"

    STAC_COLLECTIONS: Dict[str, str] = {
        "OL_2_WFR": "sentinel-3-olci-wfr-l2-netcdf",
        "OL_2_LFR": "sentinel-3-olci-lfr-l2-netcdf",
    }

    def __init__(
        self,
        product_type: str = "OL_2_WFR",
        variables: Optional[Sequence[str]] = None,
        include_cloud_mask: bool = True,
        mask_clouds: bool = False,
        max_cloud_cover: Optional[float] = None,
        skip_fully_cloudy: bool = False,
        resolution_m: Optional[float] = None,
        resolution_deg: Optional[float] = None,
        edge_trim_fraction: float = 0.0,
        max_workers: int = 4,
        cache_dir: Optional[Union[str, Path]] = None,
    ) -> None:
        super().__init__()
        self.product_type = normalize_product_type(product_type)
        if self.product_type not in self.STAC_COLLECTIONS:
            raise ValueError(
                f"Planetary Computer does not host '{self.product_type}'. "
                f"Supported: {sorted(self.STAC_COLLECTIONS.keys())}. "
                "Use Sen3CDSEDownloader for WRR/LRR products."
            )

        self.collection = self.STAC_COLLECTIONS[self.product_type]
        self.domain, self.native_resolution_m, self.default_radius_m = PRODUCT_TYPE_INFO[
            self.product_type
        ]
        self.variable_specs = get_variable_specs(self.product_type)

        if variables is None:
            requested = get_default_variables(self.product_type)
        else:
            requested = list(dict.fromkeys(variables))
            unknown = [v for v in requested if v not in self.variable_specs]
            if unknown:
                raise ValueError(
                    f"Unknown variable(s) {unknown} for {self.product_type}. "
                    f"Supported: {sorted(self.variable_specs.keys())}."
                )

        if include_cloud_mask and "CLOUD_MASK" not in requested:
            requested.append("CLOUD_MASK")
        self.variables = requested

        self.include_cloud_mask = include_cloud_mask
        self.mask_clouds = mask_clouds
        self.max_cloud_cover = max_cloud_cover
        self.skip_fully_cloudy = skip_fully_cloudy
        self.resolution_m = resolution_m if resolution_m is not None else self.native_resolution_m
        self.resolution_deg = resolution_deg
        self.edge_trim_fraction = edge_trim_fraction
        self.max_workers = max(1, int(max_workers))
        self.default_cache_dir = Path(cache_dir) if cache_dir is not None else None

        self.session = build_retry_session()
        self.sas_manager = _PlanetaryComputerSASManager(self.collection, session=self.session)
        self.logger = logging.getLogger(self.__class__.__name__)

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
        max_workers: Optional[int] = None,
    ) -> list[ItemDownloadReport]:
        """Search Planetary Computer STAC and download/resample Sentinel-3 OLCI scenes to COGs."""
        start_dt, end_dt = time_frame
        if start_dt > end_dt:
            raise ValueError("time_frame start must be earlier than or equal to end.")

        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        effective_cache = (
            Path(cache_dir)
            if cache_dir is not None
            else (self.default_cache_dir or output_dir / "cache")
        )
        effective_cache.mkdir(parents=True, exist_ok=True)

        bbox = self._extract_bbox(polygon)
        area_def = build_area_definition(
            bbox,
            resolution_m=self.resolution_m if self.resolution_deg is None else None,
            resolution_deg=self.resolution_deg,
        )

        try:
            items = self._search_stac(polygon, start_dt, end_dt)
        except Exception as exc:
            self.logger.error("Planetary Computer STAC search failed: %s", exc)
            return [
                self._error_report(
                    self.product_type, start_dt, polygon, bbox, output_dir, f"STAC search failed: {exc}"
                )
            ]

        if not items:
            self.logger.info(
                "No Planetary Computer %s items found for requested AOI and time frame.",
                self.collection,
            )
            return []

        self.logger.info("Found %d Planetary Computer %s swaths.", len(items), self.product_type)

        workers = max(1, int(max_workers)) if max_workers is not None else self.max_workers
        reports: List[ItemDownloadReport] = []

        if workers == 1 or len(items) == 1:
            iterator = tqdm(
                items,
                desc=f"Sen3 PC ({self.product_type})",
                unit="swath",
                disable=not show_progress,
            )
            for item in iterator:
                reports.extend(
                    self._process_item(item, polygon, bbox, area_def, output_dir, effective_cache)
                )
        else:
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = [
                    executor.submit(
                        self._process_item,
                        item,
                        polygon,
                        bbox,
                        area_def,
                        output_dir,
                        effective_cache,
                    )
                    for item in items
                ]
                completed = tqdm(
                    as_completed(futures),
                    total=len(futures),
                    desc=f"Sen3 PC ({self.product_type})",
                    unit="swath",
                    disable=not show_progress,
                )
                for fut in completed:
                    reports.extend(fut.result())

        return reports

    # ------------------------------------------------------------------
    # STAC Search
    # ------------------------------------------------------------------

    def _search_stac(
        self,
        polygon: dict,
        start_dt: datetime.datetime,
        end_dt: datetime.datetime,
    ) -> List[Dict[str, Any]]:
        start_iso = self._format_utc(start_dt, end_of_day=False)
        end_iso = self._format_utc(end_dt, end_of_day=True)

        payload: Dict[str, Any] = {
            "collections": [self.collection],
            "intersects": polygon,
            "datetime": f"{start_iso}/{end_iso}",
            "limit": 100,
        }

        all_features: List[Dict[str, Any]] = []
        url = self.STAC_SEARCH_URL
        body: Optional[Dict[str, Any]] = payload
        method = "POST"

        while url:
            resp = self.session.request(
                method,
                url,
                json=body if method == "POST" else None,
                timeout=(20.0, 60.0),
            )
            resp.raise_for_status()
            data = resp.json()
            all_features.extend(data.get("features", []))

            next_link = next(
                (lnk for lnk in data.get("links", []) if lnk.get("rel") == "next"),
                None,
            )
            if not next_link:
                break
            url = next_link["href"]
            next_method = str(next_link.get("method", "GET")).upper()
            if next_method == "POST":
                next_body = dict(payload) if next_link.get("merge", True) else {}
                next_body.update(next_link.get("body", {}))
                body = next_body
                method = "POST"
            else:
                body = None
                method = "GET"

        filtered: List[Dict[str, Any]] = []
        for feat in all_features:
            props = feat.get("properties", {})
            if self.max_cloud_cover is not None:
                cc = props.get("eo:cloud_cover")
                if cc is not None and float(cc) > float(self.max_cloud_cover):
                    continue
            filtered.append(feat)

        filtered.sort(key=lambda f: self._parse_acq_time(f.get("properties", {})))
        return filtered

    # ------------------------------------------------------------------
    # Per-Item Download & Resampling
    # ------------------------------------------------------------------

    def _download_asset(self, item_cache_dir: Path, asset_key: str, asset: Dict[str, Any]) -> Path:
        href = str(asset.get("href", ""))
        if not href:
            raise ValueError(f"Planetary Computer asset '{asset_key}' has no href.")
        filename = Path(href.split("?", 1)[0]).name or f"{asset_key}.nc"
        dest = item_cache_dir / filename
        if dest.exists() and dest.stat().st_size > 0:
            return dest

        # Sign URL with current public SAS token; refresh and retry once on 401/403
        for attempt in range(2):
            signed_url = self.sas_manager.sign_url(href)
            try:
                return download_file_atomic(
                    session=self.session,
                    url=signed_url,
                    dest_path=dest,
                    max_attempts=3,
                )
            except Exception as exc:
                if attempt == 0 and ("401" in str(exc) or "403" in str(exc)):
                    self.sas_manager.invalidate()
                    continue
                raise
        raise RuntimeError(f"Failed to download signed asset {asset_key}")

    def _process_item(
        self,
        item: Dict[str, Any],
        polygon: dict,
        bbox: List[float],
        area_def,
        output_dir: Path,
        cache_dir: Path,
    ) -> List[ItemDownloadReport]:
        props = item.get("properties", {})
        item_id = str(item.get("id", "unknown"))
        acq_time = self._parse_acq_time(props)
        acq_str = acq_time.strftime("%Y%m%dT%H%M%S")
        short_id = make_short_product_id(item_id)
        assets = item.get("assets", {})

        base_meta = {
            "product_id": item_id,
            "platform": props.get("platform"),
            "collection": self.collection,
            "scene_cloud_cover": props.get("eo:cloud_cover"),
            "cloud_masked": self.mask_clouds,
        }

        # 1. Pre-flight check
        cfg_hash = build_output_config_hash(
            bbox,
            area_def,
            edge_trim_fraction=self.edge_trim_fraction,
            mask_clouds=self.mask_clouds,
            radius_of_influence_m=self.default_radius_m,
        )
        reports: List[ItemDownloadReport] = []
        pending_vars: List[Tuple[str, Path]] = []
        for var_name in self.variables:
            stem = f"S3_{self.product_type}_{acq_str}_{short_id}_{var_name}_{cfg_hash}"
            tif_path = output_dir / f"{stem}.tif"
            if tif_path.exists() and self._validate_geotiff(output_dir, stem).get(tif_path, False):
                reports.append(
                    self._success_report(
                        var_name,
                        acq_time,
                        polygon,
                        bbox,
                        tif_path,
                        {**base_meta, "note": "Already exists (skipped download)"},
                    )
                )
            else:
                pending_vars.append((var_name, tif_path))

        if not pending_vars:
            return reports

        item_cache_dir = cache_dir / short_id / acq_str
        item_cache_dir.mkdir(parents=True, exist_ok=True)

        # 2. Download geolocation and prepare fast AOI-subsetted KD-tree
        geo_key = resolve_geo_asset_key(assets)
        if not geo_key:
            return reports + [
                self._error_report(
                    self.product_type,
                    acq_time,
                    polygon,
                    bbox,
                    output_dir,
                    f"Missing geo-coordinates asset in {item_id}",
                    base_meta,
                )
            ]

        try:
            geo_nc = self._download_asset(item_cache_dir, geo_key, assets[geo_key])
            prepared = prepare_swath_grid(
                geo_nc_path=geo_nc,
                bbox=bbox,
                area_def=area_def,
                radius_of_influence_m=self.default_radius_m,
                edge_trim_fraction=self.edge_trim_fraction,
            )
        except Exception as exc:
            return reports + [
                self._error_report(
                    self.product_type,
                    acq_time,
                    polygon,
                    bbox,
                    output_dir,
                    f"Failed preparing swath geometry for {item_id}: {exc}",
                    base_meta,
                )
            ]

        if prepared is None:
            self.logger.debug("Swath %s has no valid pixels inside AOI; skipping.", item_id)
            return reports

        # 3. Download WQSF / LQSF flag file to decode cloud & quality masks
        flag_key = resolve_flag_asset_key(assets, self.product_type)
        gridded_cloud: Optional[np.ndarray] = None
        gridded_quality: Optional[np.ndarray] = None
        aoi_cloud_fraction: Optional[float] = None

        need_flags = (
            self.mask_clouds
            or self.skip_fully_cloudy
            or any(self.variable_specs[v].is_flag for v, _ in pending_vars)
        )
        if need_flags and flag_key:
            try:
                flag_nc = self._download_asset(item_cache_dir, flag_key, assets[flag_key])
                flag_var = "WQSF" if self.domain == "water" else "LQSF"
                _, flag_da = read_sliced_variable(
                    flag_nc, (flag_var,), prepared.row_slice, prepared.col_slice
                )
                cloud_bool = decode_cloud_mask(flag_da)
                quality_bool = decode_quality_mask(flag_da, domain=self.domain)

                gridded_cloud = prepared.resample(
                    cloud_bool.astype(np.uint8), fill_value=255
                ).astype(np.uint8)
                gridded_quality = prepared.resample(
                    quality_bool.astype(np.uint8), fill_value=255
                ).astype(np.uint8)

                valid_px = gridded_cloud != 255
                if np.any(valid_px):
                    aoi_cloud_fraction = float(np.mean(gridded_cloud[valid_px] == 1))
            except Exception as exc:
                self.logger.warning("Failed decoding cloud/quality mask for %s: %s", item_id, exc)

        item_meta = {**base_meta, "aoi_cloud_fraction": aoi_cloud_fraction}

        if self.skip_fully_cloudy and aoi_cloud_fraction is not None and aoi_cloud_fraction >= 1.0:
            self.logger.info("Swath %s is 100%% cloudy over AOI; skipping data bands.", item_id)
            return reports

        # 4. Write flag layers and download/resample requested data variables
        downloaded_assets: Dict[str, Path] = {}

        for var_name, tif_path in pending_vars:
            spec: VariableSpec = self.variable_specs[var_name]
            try:
                if spec.is_flag:
                    if spec.flag_kind == "cloud":
                        if gridded_cloud is None:
                            raise RuntimeError(f"Cloud mask unavailable for {item_id}")
                        da_out = prepared.to_dataarray(gridded_cloud, nodata=255)
                        write_cog_atomic(da_out, tif_path)
                        reports.append(
                            self._success_report(
                                var_name,
                                acq_time,
                                polygon,
                                bbox,
                                tif_path,
                                {**item_meta, "encoding": "0=clear, 1=cloud, 255=nodata"},
                            )
                        )
                    else:
                        if gridded_quality is None:
                            raise RuntimeError(f"Quality mask unavailable for {item_id}")
                        da_out = prepared.to_dataarray(gridded_quality, nodata=255)
                        write_cog_atomic(da_out, tif_path)
                        reports.append(
                            self._success_report(
                                var_name,
                                acq_time,
                                polygon,
                                bbox,
                                tif_path,
                                {**item_meta, "encoding": "1=valid, 0=masked, 255=nodata"},
                            )
                        )
                    continue

                asset_key = resolve_stac_asset_key(assets, spec.stac_asset_candidates)
                if asset_key is None:
                    raise FileNotFoundError(
                        f"No STAC asset matching {spec.stac_asset_candidates} in {item_id}"
                    )

                if asset_key not in downloaded_assets:
                    downloaded_assets[asset_key] = self._download_asset(
                        item_cache_dir, asset_key, assets[asset_key]
                    )

                nc_path = downloaded_assets[asset_key]
                var_candidates = tuple(dict.fromkeys(v for _, v in spec.nc_candidates))
                actual_var, sub_da = read_sliced_variable(
                    nc_path, var_candidates, prepared.row_slice, prepared.col_slice
                )
                gridded = prepared.resample(
                    sub_da.values.astype(np.float32), fill_value=np.nan
                ).astype(np.float32)

                if self.mask_clouds:
                    if gridded_cloud is None:
                        raise RuntimeError(
                            f"Cloud masking requested (mask_clouds=True) but cloud mask is unavailable for {item_id}"
                        )
                    gridded[gridded_cloud == 1] = np.nan

                da_out = prepared.to_dataarray(gridded, nodata=np.nan)
                write_cog_atomic(da_out, tif_path)

                reports.append(
                    self._success_report(
                        var_name,
                        acq_time,
                        polygon,
                        bbox,
                        tif_path,
                        {**item_meta, "source_variable": actual_var},
                    )
                )
            except Exception as exc:
                self.logger.error("Failed processing %s for %s: %s", var_name, item_id, exc)
                reports.append(
                    self._error_report(
                        var_name, acq_time, polygon, bbox, tif_path, str(exc), item_meta
                    )
                )

        return reports

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _format_utc(dt: datetime.datetime, end_of_day: bool = False) -> str:
        if (
            end_of_day
            and dt.hour == 0
            and dt.minute == 0
            and dt.second == 0
            and dt.microsecond == 0
        ):
            dt = dt.replace(hour=23, minute=59, second=59)
        if dt.tzinfo is not None:
            dt = dt.astimezone(datetime.timezone.utc)
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    @staticmethod
    def _parse_acq_time(props: Dict[str, Any]) -> datetime.datetime:
        raw = props.get("start_datetime") or props.get("datetime")
        if not raw:
            raise ValueError("STAC item is missing datetime/start_datetime property.")
        dt = datetime.datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return dt

    def _success_report(
        self,
        var_name: str,
        acq_time: datetime.datetime,
        polygon: dict,
        bbox: List[float],
        path: Path,
        metadata: Optional[dict] = None,
    ) -> ItemDownloadReport:
        return ItemDownloadReport(
            data_source="Sen3_PC",
            variable_name=var_name,
            acquisition_time=acq_time,
            polygon=polygon,
            bbox=bbox,
            path=path,
            download_successful=True,
            error=None,
            metadata=metadata,
        )

    def _error_report(
        self,
        var_name: str,
        acq_time: datetime.datetime,
        polygon: dict,
        bbox: List[float],
        path: Path,
        error: str,
        metadata: Optional[dict] = None,
    ) -> ItemDownloadReport:
        return ItemDownloadReport(
            data_source="Sen3_PC",
            variable_name=var_name,
            acquisition_time=acq_time,
            polygon=polygon,
            bbox=bbox,
            path=path,
            download_successful=False,
            error=error,
            metadata=metadata,
        )
