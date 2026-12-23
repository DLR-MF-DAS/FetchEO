"""Copernicus Data Space Ecosystem (CDSE) Sentinel-3 OLCI Level-2 downloader.

Uses the CDSE STAC API for fast spatial/temporal search and downloads only the
required individual NetCDF assets via CDSE OData Zipper ``Nodes`` HTTPS links
(avoiding 300-600 MB full SAFE ZIP downloads), with thread-safe automatic OAuth2
token refresh, HTTP 429/5xx retry/backoff, dynamic WQSF/LQSF cloud masking across
Collection 3 and Collection 4 baselines, and AOI-subsetted single-KD-tree resampling.
"""

from __future__ import annotations

import datetime
import logging
import os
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


class _CDSETokenManager:
    """Thread-safe CDSE OAuth2 Bearer token manager with proactive expiry refresh."""

    TOKEN_URL = (
        "https://identity.dataspace.copernicus.eu/auth/realms/CDSE"
        "/protocol/openid-connect/token"
    )

    def __init__(self, username: str, password: str, session=None) -> None:
        self._username = username
        self._password = password
        self._session = session or build_retry_session()
        self._lock = threading.Lock()
        self._token: Optional[str] = None
        self._expires_at: float = 0.0

    def get_token(self, force_refresh: bool = False) -> str:
        with self._lock:
            now = time.monotonic()
            if not force_refresh and self._token and now < self._expires_at - 60.0:
                return self._token
            return self._fetch_token_locked()

    def invalidate(self) -> None:
        with self._lock:
            self._token = None
            self._expires_at = 0.0

    def headers(self) -> Dict[str, str]:
        return {"Authorization": f"Bearer {self.get_token()}"}

    def _fetch_token_locked(self) -> str:
        resp = self._session.post(
            self.TOKEN_URL,
            data={
                "client_id": "cdse-public",
                "username": self._username,
                "password": self._password,
                "grant_type": "password",
            },
            timeout=(15.0, 30.0),
        )
        resp.raise_for_status()
        payload = resp.json()
        self._token = payload["access_token"]
        expires_in = float(payload.get("expires_in", 600))
        self._expires_at = time.monotonic() + expires_in
        return self._token


class Sen3CDSEDownloader(BaseDownloader):
    """Authoritative Sentinel-3 OLCI Level-2 downloader backed by CDSE STAC + Zipper Nodes.

    Supports ``OL_2_WFR`` (300 m Water), ``OL_2_WRR`` (1.2 km Water),
    ``OL_2_LFR`` (300 m Land), and ``OL_2_LRR`` (1.2 km Land) across both
    Collection 3 and Collection 4 baselines, with full cloud masking via
    ``CLOUD_MASK`` (decoded dynamically from ``WQSF``/``LQSF`` NetCDF flag metadata).
    """

    STAC_SEARCH_URL = "https://stac.dataspace.copernicus.eu/v1/search"

    STAC_COLLECTIONS: Dict[str, Tuple[str, str]] = {
        "OL_2_WFR": ("sentinel-3-olci-2-wfr-ntc", "sentinel-3-olci-2-wfr-nrt"),
        "OL_2_WRR": ("sentinel-3-olci-2-wrr-ntc", "sentinel-3-olci-2-wrr-nrt"),
        "OL_2_LFR": ("sentinel-3-olci-2-lfr-ntc", "sentinel-3-olci-2-lfr-nrt"),
        "OL_2_LRR": ("sentinel-3-olci-2-lrr-ntc", "sentinel-3-olci-2-lrr-nrt"),
    }

    def __init__(
        self,
        product_type: str = "OL_2_WFR",
        variables: Optional[Sequence[str]] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        include_nrt: bool = True,
        include_cloud_mask: bool = True,
        mask_clouds: bool = False,
        max_cloud_cover: Optional[float] = None,
        skip_fully_cloudy: bool = False,
        resolution_m: Optional[float] = None,
        resolution_deg: Optional[float] = None,
        edge_trim_fraction: float = 0.0,
        max_workers: int = 2,
        cache_dir: Optional[Union[str, Path]] = None,
    ) -> None:
        super().__init__()
        self.product_type = normalize_product_type(product_type)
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

        resolved_user = (
            username
            or os.environ.get("CDSE_USER")
            or os.environ.get("CDSE_USERNAME")
        )
        resolved_pass = (
            password
            or os.environ.get("CDSE_PASS")
            or os.environ.get("CDSE_PASSWORD")
        )
        if not resolved_user or not resolved_pass:
            raise ValueError(
                "CDSE credentials required: pass username/password or set "
                "CDSE_USER/CDSE_PASS (or CDSE_USERNAME/CDSE_PASSWORD)."
            )

        self.include_nrt = include_nrt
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
        self.token_manager = _CDSETokenManager(resolved_user, resolved_pass, session=self.session)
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
        """Search CDSE STAC and download/resample Sentinel-3 OLCI scenes to single-band COGs."""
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
            self.logger.error("CDSE STAC search failed: %s", exc)
            return [
                self._error_report(
                    self.product_type, start_dt, polygon, bbox, output_dir, f"STAC search failed: {exc}"
                )
            ]

        if not items:
            self.logger.info("No CDSE %s items found for requested AOI and time frame.", self.product_type)
            return []

        self.logger.info("Found %d CDSE %s swaths to process.", len(items), self.product_type)

        workers = max(1, int(max_workers)) if max_workers is not None else self.max_workers
        reports: List[ItemDownloadReport] = []

        if workers == 1 or len(items) == 1:
            iterator = tqdm(
                items,
                desc=f"Sen3 CDSE ({self.product_type})",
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
                    desc=f"Sen3 CDSE ({self.product_type})",
                    unit="swath",
                    disable=not show_progress,
                )
                for fut in completed:
                    reports.extend(fut.result())

        return reports

    # ------------------------------------------------------------------
    # STAC Search & Deduplication
    # ------------------------------------------------------------------

    def _search_stac(
        self,
        polygon: dict,
        start_dt: datetime.datetime,
        end_dt: datetime.datetime,
    ) -> List[Dict[str, Any]]:
        ntc_col, nrt_col = self.STAC_COLLECTIONS[self.product_type]
        collections = [ntc_col, nrt_col] if self.include_nrt else [ntc_col]

        start_iso = self._format_utc(start_dt, end_of_day=False)
        end_iso = self._format_utc(end_dt, end_of_day=True)

        payload: Dict[str, Any] = {
            "collections": collections,
            "intersects": polygon,
            "datetime": f"{start_iso}/{end_iso}",
            "limit": 100,
        }

        all_features: List[Dict[str, Any]] = []
        url = self.STAC_SEARCH_URL
        body: Optional[Dict[str, Any]] = payload
        method = "POST"

        while url:
            resp = self._request_with_rate_limit(method, url, json_body=body)
            data = resp.json()
            features = data.get("features", [])
            all_features.extend(features)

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

        return self._filter_and_deduplicate_items(all_features)

    def _request_with_rate_limit(
        self,
        method: str,
        url: str,
        json_body: Optional[Dict[str, Any]] = None,
        max_attempts: int = 5,
    ):
        last_exc: Optional[Exception] = None
        for attempt in range(1, max_attempts + 1):
            try:
                resp = self.session.request(
                    method,
                    url,
                    json=json_body if method == "POST" else None,
                    timeout=(20.0, 60.0),
                )
                if resp.status_code == 429 or resp.status_code >= 500:
                    retry_after = resp.headers.get("Retry-After")
                    wait_s = (
                        float(retry_after)
                        if retry_after and retry_after.replace(".", "", 1).isdigit()
                        else min(2.0 ** attempt, 30.0)
                    )
                    if attempt < max_attempts:
                        self.logger.warning(
                            "CDSE STAC HTTP %s; retrying in %.1fs (%d/%d).",
                            resp.status_code,
                            wait_s,
                            attempt,
                            max_attempts,
                        )
                        time.sleep(wait_s)
                        continue
                resp.raise_for_status()
                return resp
            except Exception as exc:
                last_exc = exc
                if attempt < max_attempts:
                    time.sleep(min(2.0 ** attempt, 20.0))
        raise RuntimeError(f"CDSE STAC request failed after {max_attempts} attempts: {last_exc}") from last_exc

    def _filter_and_deduplicate_items(
        self, features: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Filter by scene cloud cover (if configured) and prefer NTC over NRT duplicates."""
        by_key: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for feat in features:
            props = feat.get("properties", {})
            if self.max_cloud_cover is not None:
                cc = props.get("eo:cloud_cover")
                if cc is not None and float(cc) > float(self.max_cloud_cover):
                    continue

            acq_dt = self._parse_acq_time(props)
            platform = str(props.get("platform", ""))
            # Group swaths by platform + acquisition timestamp (down to minute) to prefer NTC
            dedup_key = (platform, acq_dt.strftime("%Y%m%dT%H%M"))
            is_ntc = str(feat.get("collection", "")).endswith("-ntc") or (
                str(props.get("product:timeliness_category", "")).upper() == "NT"
            )
            existing = by_key.get(dedup_key)
            if existing is None:
                by_key[dedup_key] = feat
            else:
                existing_is_ntc = str(existing.get("collection", "")).endswith("-ntc")
                if is_ntc and not existing_is_ntc:
                    by_key[dedup_key] = feat

        sorted_items = sorted(
            by_key.values(),
            key=lambda f: self._parse_acq_time(f.get("properties", {})),
        )
        return sorted_items

    # ------------------------------------------------------------------
    # Per-Item Download & Resampling
    # ------------------------------------------------------------------

    def _asset_https_url(self, asset: Dict[str, Any]) -> Optional[str]:
        alt_https = asset.get("alternate", {}).get("https", {}).get("href")
        if alt_https:
            return str(alt_https)
        href = str(asset.get("href", ""))
        if href.startswith("http://") or href.startswith("https://"):
            return href
        return None

    def _download_asset(self, item_cache_dir: Path, asset_key: str, asset: Dict[str, Any]) -> Path:
        url = self._asset_https_url(asset)
        if not url:
            raise ValueError(f"CDSE STAC asset '{asset_key}' has no HTTPS download URL.")
        filename = f"{asset_key}.nc"
        href = str(asset.get("href", ""))
        if href.endswith(".nc"):
            filename = Path(href).name
        dest = item_cache_dir / filename
        return download_file_atomic(
            session=self.session,
            url=url,
            dest_path=dest,
            headers_factory=self.token_manager.headers,
            on_unauthorized=self.token_manager.invalidate,
        )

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
            "collection": item.get("collection"),
            "scene_cloud_cover": props.get("eo:cloud_cover"),
            "cloud_masked": self.mask_clouds,
        }

        # 1. Pre-flight check: skip variables whose validated GeoTIFF already exists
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

        # 2. Download geolocation first and verify overlap with AOI before downloading bands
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

        # 3. Download WQSF / LQSF flag file next to compute cloud & quality masks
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

        # 4. Write flag layers and download/resample remaining requested data variables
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
            data_source="Sen3_CDSE",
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
            data_source="Sen3_CDSE",
            variable_name=var_name,
            acquisition_time=acq_time,
            polygon=polygon,
            bbox=bbox,
            path=path,
            download_successful=False,
            error=error,
            metadata=metadata,
        )
