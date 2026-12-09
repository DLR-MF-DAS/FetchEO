from __future__ import annotations

import datetime
import hashlib
import logging
import re
from pathlib import Path
from typing import Any, List, Optional, Sequence

import numpy as np
import pandas as pd
import rasterio
from rasterio.features import geometry_mask
from rasterio.transform import from_bounds
from shapely import intersects_xy
from shapely.geometry import shape
from shapely.geometry.base import BaseGeometry
from tqdm import tqdm

from fetcheo.downloaders._downloader import BaseDownloader, ItemDownloadReport

logger = logging.getLogger(__name__)

_ECHOGRAM_REGION_SUFFIX_RE = re.compile(r"_reg\d+$", re.IGNORECASE)


class APNAcousticSurveyDownloader(BaseDownloader):
    """
    Local CSV-to-GeoTIFF downloader for tabular acoustic survey observations.

    Expected CSV schema:
      - `survey`, `year`, `region_name`, `datetime_UTC`
      - `latitude_dd`, `longitude_dd` (WGS84 decimal degrees, EPSG:4326)
      - `layer_depth_min_m`, `layer_depth_max_m`, `layer_depth_mean_m`
      - `acoustic_density_dB`, `acoustic_biomass_m2nmi2`
      - `flag`, `note`

    Observations are aggregated in two steps by default:
      1. Within each echogram (grouping regions like `D20240516-T101450_reg1..N`):
         - `acoustic_biomass_m2nmi2` (NASC) is summed to obtain total
           water-column biomass for that echogram.
         - `acoustic_density_dB` ($S_v$) is averaged in the linear domain
           (thickness-weighted when layer depth bounds are present).
         - `layer_depth_mean_m` is averaged weighted by biomass, while
           `layer_depth_min_m` and `layer_depth_max_m` take the min/max.
      2. Across echograms falling in the same grid pixel and time bucket:
         - Aggregated using `aggregation` (default `"mean"`, linear-domain mean
           for `_dB` variables).

    Observations on the polygon boundary are included. Pixels outside the
    polygon are masked, retaining touched pixels and pixels with observations.
    Unobserved pixels default to `NaN` (with `nodata=np.nan` and `deflate`
    compression) so missing survey coverage is not confused with zero abundance.
    Layer depth summary statistics (`layer_depth_min_m`, `layer_depth_max_m`,
    `layer_depth_mean_m`) are stored in both GeoTIFF tags and
    `ItemDownloadReport.metadata`.
    """

    DATA_SOURCE_NAME = "ACOUSTIC_SURVEY"
    DEFAULT_VARIABLES = (
        "acoustic_biomass_m2nmi2",
        "acoustic_density_dB",
        "layer_depth_mean_m",
    )
    REQUIRED_COLUMNS = ("datetime_UTC", "latitude_dd", "longitude_dd")
    DEPTH_COLUMNS = ("layer_depth_min_m", "layer_depth_max_m", "layer_depth_mean_m")
    SUPPORTED_AGGREGATIONS = ("mean", "median", "sum", "max", "min")
    SUPPORTED_TEMPORAL_RESOLUTIONS = ("daily", "monthly", "all")

    VARIABLE_METADATA = {
        "acoustic_biomass_m2nmi2": {
            "units": "m2/nmi2",
            "long_name": "Nautical area scattering coefficient (acoustic biomass)",
        },
        "acoustic_density_dB": {
            "units": "dB",
            "long_name": "Mean volume backscattering strength (acoustic density)",
        },
        "layer_depth_min_m": {
            "units": "m",
            "long_name": "Minimum acoustic scattering layer depth",
        },
        "layer_depth_max_m": {
            "units": "m",
            "long_name": "Maximum acoustic scattering layer depth",
        },
        "layer_depth_mean_m": {
            "units": "m",
            "long_name": "Mean acoustic scattering layer depth",
        },
    }

    def __init__(
        self,
        local_csv_path: Optional[Path | str] = None,
        variables: Optional[Sequence[str]] = None,
        resolution_deg: float = 0.01,
        temporal_resolution: str = "daily",
        aggregation: str = "mean",
        aggregate_echogram_regions: bool = True,
        linear_db_mean: bool = True,
        valid_flags: Optional[Sequence[int]] = (0,),
        surveys: Optional[Sequence[str]] = None,
        fill_value: float = np.nan,
        compression: str = "deflate",
        data_source_name: str = DATA_SOURCE_NAME,
    ):
        """
        Args:
            local_csv_path: Path to the local acoustic survey CSV file.
            variables: Numeric CSV columns to rasterize. Defaults to
                `("acoustic_biomass_m2nmi2", "acoustic_density_dB", "layer_depth_mean_m")`.
            resolution_deg: Output pixel size in degrees (EPSG:4326). Default is
                `0.01` (~1.1 km in latitude); pass `1/12` (~0.0833) to match the
                DIVE model grid.
            temporal_resolution: How to group observations in time: `"daily"`
                (default), `"monthly"`, or `"all"` (single composite over the
                requested time frame).
            aggregation: Aggregation applied across echograms (or raw rows if
                `aggregate_echogram_regions=False`) falling into the same pixel
                and time bucket. One of `"mean"`, `"median"`, `"sum"`, `"max"`,
                `"min"`. Defaults to `"mean"`.
            aggregate_echogram_regions: When `True` (default), first combines
                multiple regions (`_reg1`, `_reg2`, ...) from the same echogram
                into one water-column observation (summing biomass, taking
                thickness-weighted linear mean of dB, and biomass-weighted mean
                of layer depth) before pixel-level averaging.
            linear_db_mean: When `aggregation == "mean"` and rasterizing a
                decibel variable (column name ending in `_dB`), average in the
                linear domain (`10 * log10(mean(10^(dB / 10)))`) before
                converting back to dB. Defaults to `True`.
            valid_flags: Allowed values for the `flag` column (default `(0,)`).
                Pass `None` to disable flag filtering.
            surveys: Optional whitelist of `survey` names to include.
            fill_value: Value written to unobserved pixels (default `np.nan`,
                also stored as GeoTIFF `nodata`).
            compression: GeoTIFF compression algorithm (e.g. `"deflate"`,
                `"lzw"`, `"zstd"`). Defaults to `"deflate"`.
            data_source_name: Identifier written into `ItemDownloadReport` and
                output filenames.
        """
        super().__init__()
        if resolution_deg <= 0:
            raise ValueError("resolution_deg must be positive.")
        if temporal_resolution not in self.SUPPORTED_TEMPORAL_RESOLUTIONS:
            raise ValueError(
                f"Unsupported temporal_resolution '{temporal_resolution}'. "
                f"Expected one of {self.SUPPORTED_TEMPORAL_RESOLUTIONS}."
            )
        if aggregation not in self.SUPPORTED_AGGREGATIONS:
            raise ValueError(
                f"Unsupported aggregation '{aggregation}'. "
                f"Expected one of {self.SUPPORTED_AGGREGATIONS}."
            )

        self.local_csv_path = Path(local_csv_path) if local_csv_path is not None else None
        self.variables = list(variables) if variables is not None else list(self.DEFAULT_VARIABLES)
        if not self.variables:
            raise ValueError("At least one variable must be specified.")
        self.resolution_deg = float(resolution_deg)
        self.temporal_resolution = temporal_resolution
        self.aggregation = aggregation
        self.aggregate_echogram_regions = bool(aggregate_echogram_regions)
        self.linear_db_mean = bool(linear_db_mean)
        self.valid_flags = tuple(valid_flags) if valid_flags is not None else None
        self.surveys = tuple(surveys) if surveys is not None else None
        self.fill_value = float(fill_value)
        self.compression = compression
        self.data_source_name = data_source_name

    @property
    def frequency(self) -> str:
        return self.temporal_resolution

    @staticmethod
    def _to_utc_timestamp(dt: datetime.datetime) -> pd.Timestamp:
        ts = pd.Timestamp(dt)
        if ts.tzinfo is None:
            return ts.tz_localize("UTC")
        return ts.tz_convert("UTC")

    @staticmethod
    def _extract_echogram_id(region_name: Any) -> Optional[str]:
        if pd.isna(region_name):
            return None
        text = str(region_name).strip()
        if not text:
            return None
        return _ECHOGRAM_REGION_SUFFIX_RE.sub("", text)

    @staticmethod
    def _compute_depth_metadata(df: pd.DataFrame) -> dict[str, Optional[float]]:
        """Compute summary layer depth statistics (min, max, biomass-weighted mean)."""
        depth_min: Optional[float] = None
        depth_max: Optional[float] = None
        depth_mean: Optional[float] = None

        if "layer_depth_min_m" in df.columns:
            vals = df["layer_depth_min_m"].dropna()
            if not vals.empty:
                depth_min = float(vals.min())

        if "layer_depth_max_m" in df.columns:
            vals = df["layer_depth_max_m"].dropna()
            if not vals.empty:
                depth_max = float(vals.max())

        if "layer_depth_mean_m" in df.columns:
            valid = df.dropna(subset=["layer_depth_mean_m"])
            if not valid.empty:
                depths = valid["layer_depth_mean_m"].to_numpy(dtype=np.float64)
                if "acoustic_biomass_m2nmi2" in valid.columns:
                    weights = valid["acoustic_biomass_m2nmi2"].to_numpy(dtype=np.float64)
                    good = np.isfinite(weights) & (weights > 0)
                    if np.any(good):
                        depth_mean = float(np.average(depths[good], weights=weights[good]))
                    else:
                        depth_mean = float(np.mean(depths))
                else:
                    depth_mean = float(np.mean(depths))

        return {
            "layer_depth_min_m": depth_min,
            "layer_depth_max_m": depth_max,
            "layer_depth_mean_m": depth_mean,
        }

    def _build_cache_key(self, grid_bbox: list[float], geometry: BaseGeometry) -> str:
        hasher = hashlib.sha256()
        fill_token = "nan" if np.isnan(self.fill_value) else f"{self.fill_value:.8f}"
        parts = [
            f"geometry={geometry.wkb_hex}",
            f"bbox={grid_bbox[0]:.8f},{grid_bbox[1]:.8f},{grid_bbox[2]:.8f},{grid_bbox[3]:.8f}",
            f"res={self.resolution_deg:.8f}",
            f"temp={self.temporal_resolution}",
            f"agg={self.aggregation}",
            f"echo={self.aggregate_echogram_regions}",
            f"lin_db={self.linear_db_mean}",
            f"fill={fill_token}",
            f"flags={self.valid_flags!r}",
            f"surveys={self.surveys!r}",
            f"comp={self.compression}",
        ]
        if self.local_csv_path is not None and self.local_csv_path.exists():
            stat = self.local_csv_path.stat()
            parts.append(f"src={self.local_csv_path.name}:{stat.st_size}:{stat.st_mtime_ns}")
        hasher.update("|".join(parts).encode("utf-8"))
        return hasher.hexdigest()[:16]

    def _load_and_filter_csv(
        self,
        csv_path: Path,
        bbox: list[float],
        geometry: BaseGeometry,
        time_frame: tuple[datetime.datetime, datetime.datetime],
    ) -> pd.DataFrame:
        df = pd.read_csv(csv_path, na_values=["NA", "NaN", ""])

        missing_required = [col for col in self.REQUIRED_COLUMNS if col not in df.columns]
        if missing_required:
            raise ValueError(f"CSV is missing required columns: {missing_required}")

        missing_vars = [col for col in self.variables if col not in df.columns]
        if missing_vars:
            raise ValueError(f"CSV is missing requested variable columns: {missing_vars}")

        df = df.copy()
        df["datetime_UTC"] = pd.to_datetime(df["datetime_UTC"], utc=True, errors="coerce")
        df["latitude_dd"] = pd.to_numeric(df["latitude_dd"], errors="coerce")
        df["longitude_dd"] = pd.to_numeric(df["longitude_dd"], errors="coerce")

        numeric_cols = set(self.variables) | set(self.DEPTH_COLUMNS) | {"acoustic_biomass_m2nmi2"}
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        df = df.dropna(subset=["datetime_UTC", "latitude_dd", "longitude_dd"])

        if self.valid_flags is not None and "flag" in df.columns:
            flag_values = pd.to_numeric(df["flag"], errors="coerce")
            df = df[flag_values.isin(self.valid_flags)]

        if self.surveys is not None:
            if "survey" not in df.columns:
                raise ValueError("CSV must contain a 'survey' column when surveys filtering is requested.")
            df = df[df["survey"].isin(self.surveys)]

        start_ts = self._to_utc_timestamp(time_frame[0])
        end_ts = self._to_utc_timestamp(time_frame[1])
        xmin, ymin, xmax, ymax = bbox

        mask = (
            (df["datetime_UTC"] >= start_ts)
            & (df["datetime_UTC"] <= end_ts)
            & (df["longitude_dd"] >= xmin)
            & (df["longitude_dd"] <= xmax)
            & (df["latitude_dd"] >= ymin)
            & (df["latitude_dd"] <= ymax)
        )
        df = df.loc[mask]
        inside = intersects_xy(
            geometry,
            df["longitude_dd"].to_numpy(),
            df["latitude_dd"].to_numpy(),
        )
        return df.loc[inside].copy()

    def _collapse_echogram_regions(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Step 1 of two-step aggregation: combine multiple regions (`_reg1.._regN`)
        belonging to the same echogram into a single water-column observation.
        """
        if df.empty or "region_name" not in df.columns:
            return df

        echogram_ids = df["region_name"].map(self._extract_echogram_id)
        # Fall back to unique row index when region_name is missing/empty.
        fallback_ids = pd.Series(
            [f"__row_{idx}" for idx in df.index], index=df.index, dtype="object"
        )
        group_keys = echogram_ids.fillna(fallback_ids)

        cols_to_aggregate = list(
            dict.fromkeys(
                [
                    *self.variables,
                    *(c for c in self.DEPTH_COLUMNS if c in df.columns),
                    *(["acoustic_biomass_m2nmi2"] if "acoustic_biomass_m2nmi2" in df.columns else []),
                ]
            )
        )

        records: list[dict[str, Any]] = []
        for _echo_id, grp in df.groupby(group_keys, sort=False):
            rec: dict[str, Any] = {
                "datetime_UTC": grp["datetime_UTC"].min(),
                "latitude_dd": float(grp["latitude_dd"].mean()),
                "longitude_dd": float(grp["longitude_dd"].mean()),
            }

            # Compute layer thicknesses once if depth bounds are available.
            thickness: Optional[np.ndarray] = None
            if "layer_depth_min_m" in grp.columns and "layer_depth_max_m" in grp.columns:
                raw_thick = (
                    grp["layer_depth_max_m"].to_numpy(dtype=np.float64)
                    - grp["layer_depth_min_m"].to_numpy(dtype=np.float64)
                )
                thickness = np.where(np.isfinite(raw_thick) & (raw_thick > 0), raw_thick, np.nan)

            biomass_arr = (
                grp["acoustic_biomass_m2nmi2"].to_numpy(dtype=np.float64)
                if "acoustic_biomass_m2nmi2" in grp.columns
                else None
            )

            for col in cols_to_aggregate:
                vals = grp[col].to_numpy(dtype=np.float64)
                finite_mask = np.isfinite(vals)
                if not np.any(finite_mask):
                    rec[col] = np.nan
                    continue

                if col == "acoustic_biomass_m2nmi2":
                    # Water-column NASC is the sum across detected regions in one echogram.
                    rec[col] = float(np.sum(vals[finite_mask]))
                elif col.endswith("_dB"):
                    if self.linear_db_mean:
                        lin = np.power(10.0, vals[finite_mask] / 10.0)
                        if thickness is not None:
                            w = thickness[finite_mask]
                            good_w = np.isfinite(w) & (w > 0)
                            if np.all(good_w):
                                rec[col] = float(10.0 * np.log10(np.average(lin, weights=w)))
                                continue
                        rec[col] = float(10.0 * np.log10(np.mean(lin)))
                    else:
                        rec[col] = float(np.mean(vals[finite_mask]))
                elif col == "layer_depth_min_m":
                    rec[col] = float(np.min(vals[finite_mask]))
                elif col == "layer_depth_max_m":
                    rec[col] = float(np.max(vals[finite_mask]))
                elif col == "layer_depth_mean_m":
                    if biomass_arr is not None:
                        w = biomass_arr[finite_mask]
                        good_w = np.isfinite(w) & (w > 0)
                        if np.any(good_w):
                            rec[col] = float(np.average(vals[finite_mask][good_w], weights=w[good_w]))
                            continue
                    rec[col] = float(np.mean(vals[finite_mask]))
                else:
                    rec[col] = float(np.mean(vals[finite_mask]))

            records.append(rec)

        return pd.DataFrame.from_records(records)

    def _assign_time_buckets(
        self,
        df: pd.DataFrame,
        start_dt: datetime.datetime,
    ) -> list[tuple[datetime.datetime, str, pd.DataFrame]]:
        if df.empty:
            return []

        if self.temporal_resolution == "daily":
            bucket_keys = df["datetime_UTC"].dt.strftime("%Y%m%d")
            buckets = []
            for date_str, group in df.groupby(bucket_keys, sort=True):
                acq_time = datetime.datetime.strptime(date_str, "%Y%m%d")
                buckets.append((acq_time, date_str, group))
            return buckets

        if self.temporal_resolution == "monthly":
            bucket_keys = df["datetime_UTC"].dt.strftime("%Y%m")
            buckets = []
            for ym_str, group in df.groupby(bucket_keys, sort=True):
                acq_time = datetime.datetime.strptime(ym_str, "%Y%m")
                buckets.append((acq_time, ym_str, group))
            return buckets

        # temporal_resolution == "all"
        acq_time = self._to_utc_timestamp(start_dt).tz_convert(None).to_pydatetime()
        date_str = acq_time.strftime("%Y%m%d")
        return [(acq_time, date_str, df)]

    def _rasterize_variable(
        self,
        group: pd.DataFrame,
        variable: str,
        west: float,
        north: float,
        width: int,
        height: int,
    ) -> tuple[np.ndarray, int]:
        valid = group.dropna(subset=[variable])
        grid = np.full((height, width), self.fill_value, dtype=np.float32)
        if valid.empty:
            return grid, 0

        lons = valid["longitude_dd"].to_numpy(dtype=np.float64)
        lats = valid["latitude_dd"].to_numpy(dtype=np.float64)
        values = valid[variable].to_numpy(dtype=np.float64)

        cols = np.clip(np.floor((lons - west) / self.resolution_deg).astype(np.int64), 0, width - 1)
        rows = np.clip(np.floor((north - lats) / self.resolution_deg).astype(np.int64), 0, height - 1)

        pixel_df = pd.DataFrame({"row": rows, "col": cols, "value": values})
        grouped = pixel_df.groupby(["row", "col"], sort=False)["value"]

        if self.aggregation == "mean":
            if self.linear_db_mean and variable.endswith("_dB"):
                pixel_df["linear"] = np.power(10.0, values / 10.0)
                lin_mean = pixel_df.groupby(["row", "col"], sort=False)["linear"].mean()
                agg_series = 10.0 * np.log10(lin_mean)
            else:
                agg_series = grouped.mean()
        elif self.aggregation == "median":
            agg_series = grouped.median()
        elif self.aggregation == "sum":
            agg_series = grouped.sum()
        elif self.aggregation == "max":
            agg_series = grouped.max()
        else:  # "min"
            agg_series = grouped.min()

        out_rows = agg_series.index.get_level_values(0).to_numpy()
        out_cols = agg_series.index.get_level_values(1).to_numpy()
        grid[out_rows, out_cols] = agg_series.to_numpy(dtype=np.float32)

        return grid, int(len(valid))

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

        bbox = self._extract_bbox(polygon)
        xmin, ymin, xmax, ymax = bbox
        start_dt, _end_dt = time_frame

        if self.local_csv_path is None or not self.local_csv_path.is_file():
            missing_path = self.local_csv_path if self.local_csv_path is not None else Path("")
            error = f"Local acoustic survey CSV not found: {missing_path}"
            logger.error(error)
            return [
                ItemDownloadReport(
                    data_source=self.data_source_name,
                    variable_name=self.variables[0],
                    acquisition_time=start_dt,
                    polygon=polygon,
                    bbox=bbox,
                    path=missing_path,
                    download_successful=False,
                    error=error,
                )
            ]

        try:
            geometry = shape(polygon)
            raw_df = self._load_and_filter_csv(
                self.local_csv_path, bbox=bbox, geometry=geometry, time_frame=time_frame
            )
            df = (
                self._collapse_echogram_regions(raw_df)
                if self.aggregate_echogram_regions
                else raw_df
            )
        except Exception as exc:
            logger.exception("Failed to load acoustic survey CSV from %s", self.local_csv_path)
            return [
                ItemDownloadReport(
                    data_source=self.data_source_name,
                    variable_name=self.variables[0],
                    acquisition_time=start_dt,
                    polygon=polygon,
                    bbox=bbox,
                    path=self.local_csv_path,
                    download_successful=False,
                    error=f"Failed to load CSV: {exc}",
                )
            ]

        buckets = self._assign_time_buckets(df, start_dt=start_dt)
        if not buckets:
            return []

        width = max(1, int(np.ceil((xmax - xmin) / self.resolution_deg)))
        height = max(1, int(np.ceil((ymax - ymin) / self.resolution_deg)))
        west = float(xmin)
        south = float(ymin)
        east = float(xmin + width * self.resolution_deg)
        north = float(ymin + height * self.resolution_deg)
        grid_bbox = [west, south, east, north]
        transform = from_bounds(west, south, east, north, width, height)
        outside_polygon = geometry_mask(
            [polygon], out_shape=(height, width), transform=transform, all_touched=True
        )
        # GDAL's all_touched rasterization can omit cells on exact grid-aligned
        # polygon boundaries even when they contain an included observation.
        df_lons = df["longitude_dd"].to_numpy()
        df_lats = df["latitude_dd"].to_numpy()
        df_inside = intersects_xy(geometry, df_lons, df_lats)
        cols = np.clip(
            np.floor((df_lons[df_inside] - west) / self.resolution_deg).astype(np.int64),
            0, width - 1,
        )
        rows = np.clip(
            np.floor((north - df_lats[df_inside]) / self.resolution_deg).astype(np.int64),
            0, height - 1,
        )
        outside_polygon[rows, cols] = False
        cache_identity = "|".join(
            [
                self._build_cache_key(grid_bbox, geometry),
                self._to_utc_timestamp(time_frame[0]).isoformat(),
                self._to_utc_timestamp(time_frame[1]).isoformat(),
            ]
        )
        cache_key = hashlib.sha256(cache_identity.encode("utf-8")).hexdigest()[:16]

        reports: List[ItemDownloadReport] = []
        pbar = tqdm(
            total=len(buckets) * len(self.variables),
            desc="Rasterizing acoustic survey GeoTIFFs",
            disable=not show_progress,
        )

        try:
            for acq_time, date_str, group in buckets:
                depth_meta = self._compute_depth_metadata(group)

                for variable in self.variables:
                    var_meta = self.VARIABLE_METADATA.get(variable, {})
                    units = var_meta.get("units", "")
                    long_name = var_meta.get("long_name", variable)
                    basename = f"{self.data_source_name}_{variable}_{date_str}_{cache_key}"
                    tif_path = self._get_filepaths(output_dir, basename)[0]

                    if self._validate_geotiff(output_dir, basename).get(tif_path, False):
                        reports.append(
                            ItemDownloadReport(
                                data_source=self.data_source_name,
                                variable_name=variable,
                                acquisition_time=acq_time,
                                polygon=polygon,
                                bbox=grid_bbox,
                                path=tif_path,
                                download_successful=True,
                                metadata={
                                    "cached": True,
                                    "units": units,
                                    "resolution_deg": self.resolution_deg,
                                    "aggregation": self.aggregation,
                                    "aggregate_echogram_regions": self.aggregate_echogram_regions,
                                    "observation_count": int(group[variable].notna().sum()),
                                    **depth_meta,
                                },
                            )
                        )
                        pbar.update(1)
                        continue

                    tmp_tif_path = tif_path.with_suffix(".tif.tmp")
                    try:
                        grid, n_obs = self._rasterize_variable(
                            group=group,
                            variable=variable,
                            west=west,
                            north=north,
                            width=width,
                            height=height,
                        )
                        if n_obs == 0:
                            continue
                        grid[outside_polygon] = self.fill_value

                        profile: dict[str, Any] = {
                            "driver": "GTiff",
                            "height": height,
                            "width": width,
                            "count": 1,
                            "dtype": "float32",
                            "crs": "EPSG:4326",
                            "transform": transform,
                            "nodata": self.fill_value,
                            "compress": self.compression,
                        }

                        tags: dict[str, str] = {
                            "variable": variable,
                            "long_name": long_name,
                            "units": units,
                            "aggregation": self.aggregation,
                            "aggregate_echogram_regions": str(self.aggregate_echogram_regions),
                            "resolution_deg": str(self.resolution_deg),
                            "observation_count": str(n_obs),
                            "acquisition_time": acq_time.isoformat(),
                            "source_file": self.local_csv_path.name,
                        }
                        for depth_key, depth_val in depth_meta.items():
                            if depth_val is not None:
                                tags[depth_key] = f"{depth_val:.4f}"

                        with rasterio.open(tmp_tif_path, "w", **profile) as dst:
                            dst.write(grid, 1)
                            dst.set_band_description(1, variable)
                            dst.update_tags(**tags)

                        tmp_tif_path.replace(tif_path)

                        is_valid = self._validate_geotiff(output_dir, basename).get(tif_path, False)
                        reports.append(
                            ItemDownloadReport(
                                data_source=self.data_source_name,
                                variable_name=variable,
                                acquisition_time=acq_time,
                                polygon=polygon,
                                bbox=grid_bbox,
                                path=tif_path,
                                download_successful=is_valid,
                                error=None if is_valid else "GeoTIFF validation failed after write.",
                                metadata={
                                    "cached": False,
                                    "units": units,
                                    "resolution_deg": self.resolution_deg,
                                    "aggregation": self.aggregation,
                                    "aggregate_echogram_regions": self.aggregate_echogram_regions,
                                    "observation_count": n_obs,
                                    **depth_meta,
                                },
                            )
                        )
                    except Exception as exc:
                        tmp_tif_path.unlink(missing_ok=True)
                        error = (
                            f"Failed to write {variable} for {date_str} "
                            f"to {tif_path}: {exc}"
                        )
                        logger.exception(error)
                        reports.append(
                            ItemDownloadReport(
                                data_source=self.data_source_name,
                                variable_name=variable,
                                acquisition_time=acq_time,
                                polygon=polygon,
                                bbox=grid_bbox,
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
