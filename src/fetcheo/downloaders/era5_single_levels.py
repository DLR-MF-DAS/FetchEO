from __future__ import annotations

import datetime
import hashlib
import json
import logging
import os
import tempfile
import zipfile
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Union

import cdsapi
import pandas as pd
import rioxarray  # noqa: F401
import xarray as xr
from rasterio.crs import CRS
from shapely.geometry import shape
from tqdm import tqdm

from fetcheo.downloaders._downloader import BaseDownloader, ItemDownloadReport

logger = logging.getLogger(__name__)


class ERA5SingleLevelsDownloader(BaseDownloader):
    """
    Downloader for ERA5 reanalysis data on single levels via the Copernicus
    Climate Data Store (CDS).

    Datasets:
      - Monthly (`frequency="monthly"`): `reanalysis-era5-single-levels-monthly-means`
      - Daily (`frequency="daily"`): `derived-era5-single-levels-daily-statistics`
        (post-processed daily statistics requested per month rather than
        downloading 24 hourly slices per day)

    Covers both land and ocean globally at 0.25° resolution, making it suitable
    for marine and atmospheric variables such as sea surface temperature, 10 m
    wind components, surface solar radiation, and precipitation.
    """

    DATA_SOURCE = "era5_single_levels"
    DEFAULT_VARIABLES: Dict[str, str] = {
        "t2m": "2m_temperature",
        "sst": "sea_surface_temperature",
        "ssrd": "surface_solar_radiation_downwards",
        "tp": "total_precipitation",
        "u10": "10m_u_component_of_wind",
        "v10": "10m_v_component_of_wind",
    }
    DAILY_STATISTIC_MAP: Dict[str, str] = {
        "mean": "daily_mean",
        "sum": "daily_sum",
        "min": "daily_minimum",
        "max": "daily_maximum",
        "daily_mean": "daily_mean",
        "daily_sum": "daily_sum",
        "daily_minimum": "daily_minimum",
        "daily_maximum": "daily_maximum",
    }
    SUPPORTED_SUBDAILY_FREQUENCIES = {"1_hourly", "3_hourly", "6_hourly"}
    _frequency: str = "monthly"

    def __init__(
        self,
        variables_dict: Optional[Dict[str, str]] = None,
        engine: str = "netcdf4",
        frequency: str = "monthly",
        product_type: Optional[str] = None,
        daily_aggregation: Union[str, Dict[str, str]] = "mean",
        time_zone: str = "utc+00:00",
        subdaily_frequency: str = "1_hourly",
    ):
        """
        Args:
            variables_dict: Mapping of output short names (e.g. `"sst"`) to CDS
                API variable names (e.g. `"sea_surface_temperature"`).
            engine: xarray backend engine for reading NetCDF files.
            frequency: Temporal frequency to fetch: `"monthly"` or `"daily"`.
            product_type: Optional override for the CDS `product_type` field.
                Defaults to `"monthly_averaged_reanalysis"` in monthly mode and
                `"reanalysis"` in daily mode.
            daily_aggregation: Statistic requested from
                `derived-era5-single-levels-daily-statistics` in daily mode.
                Accepts `"mean"`/`"daily_mean"`, `"sum"`/`"daily_sum"`,
                `"min"`/`"daily_minimum"`, or `"max"`/`"daily_maximum"`. May be
                a single string applied to all variables, or a per-variable
                dict (unlisted variables default to `"daily_mean"`). Note that
                CDS restricts `"daily_sum"` to accumulated variables such as
                `total_precipitation` and `surface_solar_radiation_downwards`.
            time_zone: Time zone offset passed to CDS daily statistics
                (default `"utc+00:00"`).
            subdaily_frequency: Sub-daily sampling frequency used by CDS when
                computing daily statistics (`"1_hourly"`, `"3_hourly"`, or
                `"6_hourly"`). Defaults to `"1_hourly"`.
        """
        super().__init__()
        if frequency not in {"monthly", "daily"}:
            raise ValueError("frequency must be either 'monthly' or 'daily'")
        if subdaily_frequency not in self.SUPPORTED_SUBDAILY_FREQUENCIES:
            raise ValueError(
                f"Unsupported subdaily_frequency '{subdaily_frequency}'. "
                f"Expected one of {sorted(self.SUPPORTED_SUBDAILY_FREQUENCIES)}."
            )

        self._validate_daily_aggregation(daily_aggregation)

        self.engine = engine
        self.variables_dict = (
            dict(variables_dict) if variables_dict is not None else dict(self.DEFAULT_VARIABLES)
        )
        if not self.variables_dict:
            raise ValueError("variables_dict must contain at least one variable.")

        self._frequency = frequency
        self.daily_aggregation = daily_aggregation
        self.time_zone = time_zone
        self.subdaily_frequency = subdaily_frequency
        if self._frequency == "monthly":
            self.product_type = (
                product_type if product_type is not None else "monthly_averaged_reanalysis"
            )
            self.dataset = "reanalysis-era5-single-levels-monthly-means"
        else:
            self.product_type = product_type if product_type is not None else "reanalysis"
            self.dataset = "derived-era5-single-levels-daily-statistics"
        self.time_key = "time"
        self.client = cdsapi.Client()

    @classmethod
    def _validate_daily_aggregation(cls, daily_aggregation: Union[str, Dict[str, str]]) -> None:
        if isinstance(daily_aggregation, str):
            if daily_aggregation not in cls.DAILY_STATISTIC_MAP:
                raise ValueError(
                    f"Unsupported daily_aggregation '{daily_aggregation}'. "
                    f"Expected one of {sorted(cls.DAILY_STATISTIC_MAP)}."
                )
        elif isinstance(daily_aggregation, dict):
            invalid = [
                (var, agg)
                for var, agg in daily_aggregation.items()
                if agg not in cls.DAILY_STATISTIC_MAP
            ]
            if invalid:
                raise ValueError(
                    f"Unsupported daily_aggregation entries: {invalid}. "
                    f"Expected values from {sorted(cls.DAILY_STATISTIC_MAP)}."
                )
        else:
            raise ValueError(
                "daily_aggregation must be a string or a dict mapping variables to aggregations."
            )

    def _variables_by_daily_statistic(self) -> Dict[str, Dict[str, str]]:
        """Group `variables_dict` entries by their canonical CDS `daily_statistic`."""
        grouped: Dict[str, Dict[str, str]] = {}
        for short_name, cds_name in self.variables_dict.items():
            if isinstance(self.daily_aggregation, str):
                stat = self.DAILY_STATISTIC_MAP[self.daily_aggregation]
            else:
                raw_agg = self.daily_aggregation.get(short_name, "mean")
                stat = self.DAILY_STATISTIC_MAP[raw_agg]
            grouped.setdefault(stat, {})[short_name] = cds_name
        return grouped

    @property
    def frequency(self) -> str:
        return self._frequency

    def fetch(
        self,
        polygon: dict,
        time_frame: tuple[datetime.datetime, datetime.datetime],
        output_dir: Path,
        cache_dir: Optional[Union[str, Path]] = None,
        show_progress: bool = True,
    ) -> list[ItemDownloadReport]:
        output_dir = Path(output_dir)
        self.cache_dir = (
            Path(cache_dir) if cache_dir is not None else Path("era5_single_levels_cache")
        )
        self.cache_dir.mkdir(parents=True, exist_ok=True)

        if self._frequency == "monthly":
            return self._fetch_monthly(polygon, time_frame, output_dir, show_progress)
        return self._fetch_daily(polygon, time_frame, output_dir, show_progress)

    def _fetch_monthly(
        self,
        polygon: dict,
        time_frame: tuple[datetime.datetime, datetime.datetime],
        output_dir: Path,
        show_progress: bool,
    ) -> list[ItemDownloadReport]:
        start_year, start_month = time_frame[0].year, time_frame[0].month
        final_year, final_month = time_frame[1].year, time_frame[1].month
        download_periods = []
        for year in range(start_year, final_year + 1):
            month_start = start_month if year == start_year else 1
            month_end = final_month if year == final_year else 12
            for month in range(month_start, month_end + 1):
                download_periods.append((year, month))

        download_report_list: List[ItemDownloadReport] = []
        iterator = tqdm(
            download_periods,
            desc="ERA5 Single Levels monthly",
            unit="month",
            disable=not show_progress,
        )
        for year, month in iterator:
            basename = f"era5_single_levels_{year}{month:02d}"
            acquisition_time = datetime.datetime(year, month, 1)
            period_string = f"{year}-{month:02d}"
            try:
                data = self._download_single_file(polygon, year, month)
                download_report_list.extend(
                    self._export_period(
                        data=data,
                        polygon=polygon,
                        output_dir=output_dir,
                        basename=basename,
                        acquisition_time=acquisition_time,
                        period_string=period_string,
                    )
                )
            except Exception as exc:
                logger.error(
                    "Error downloading ERA5 Single Levels for %s: %s", period_string, exc
                )
                download_report_list.extend(
                    self._build_failed_reports(
                        polygon=polygon,
                        output_dir=output_dir,
                        basename=basename,
                        acquisition_time=acquisition_time,
                        error=str(exc),
                    )
                )
        return download_report_list

    def _fetch_daily(
        self,
        polygon: dict,
        time_frame: tuple[datetime.datetime, datetime.datetime],
        output_dir: Path,
        show_progress: bool,
    ) -> list[ItemDownloadReport]:
        start_date = time_frame[0].date()
        end_date = time_frame[1].date()
        total_days = (end_date - start_date).days

        # Group requested dates by (year, month) so CDS fetches one compact daily-statistics
        # bundle per month (per distinct daily_statistic) instead of 1 request per day.
        days_by_month: Dict[tuple[int, int], List[int]] = {}
        for offset in range(total_days + 1):
            current = start_date + datetime.timedelta(days=offset)
            days_by_month.setdefault((current.year, current.month), []).append(current.day)

        stat_groups = self._variables_by_daily_statistic()
        download_report_list: List[ItemDownloadReport] = []
        iterator = tqdm(
            days_by_month.items(),
            desc="ERA5 Single Levels daily",
            unit="month",
            disable=not show_progress,
        )

        for (year, month), days in iterator:
            month_datasets: List[xr.Dataset] = []
            group_errors: Dict[str, str] = {}

            for daily_stat, stat_vars in stat_groups.items():
                try:
                    ds_part = self._download_single_file(
                        polygon=polygon,
                        year=year,
                        month=month,
                        days=days,
                        variables_subset=stat_vars,
                        daily_statistic=daily_stat,
                    )
                    month_datasets.append(ds_part)
                except Exception as exc:
                    logger.error(
                        "Error downloading ERA5 Single Levels (%s) for %04d-%02d: %s",
                        daily_stat,
                        year,
                        month,
                        exc,
                    )
                    for var in stat_vars:
                        group_errors[var] = str(exc)

            merged_month = (
                xr.merge(month_datasets, compat="override")
                if len(month_datasets) > 1
                else (month_datasets[0] if month_datasets else None)
            )
            available_dates: Dict[datetime.date, int] = {}
            if merged_month is not None and "time" in merged_month.coords:
                time_vals = pd.to_datetime(merged_month["time"].values)
                if getattr(time_vals, "ndim", 0) == 0:
                    available_dates[time_vals.date()] = 0
                else:
                    for idx, ts in enumerate(time_vals):
                        available_dates[ts.date()] = idx

            for day in days:
                target_date = datetime.date(year, month, day)
                acquisition_time = datetime.datetime(year, month, day)
                basename = f"era5_single_levels_{year}{month:02d}{day:02d}"
                period_string = f"{year}-{month:02d}-{day:02d}"

                if merged_month is None:
                    for var in self.variables_dict.keys():
                        download_report_list.append(
                            ItemDownloadReport(
                                data_source=self.DATA_SOURCE,
                                variable_name=var,
                                acquisition_time=acquisition_time,
                                polygon=polygon,
                                bbox=self._extract_bbox(polygon),
                                path=output_dir / f"{basename}_{var}.tif",
                                download_successful=False,
                                error=group_errors.get(var, "Download failed"),
                                metadata=None,
                            )
                        )
                    continue

                if "time" in merged_month.dims:
                    if target_date not in available_dates:
                        download_report_list.extend(
                            self._build_failed_reports(
                                polygon=polygon,
                                output_dir=output_dir,
                                basename=basename,
                                acquisition_time=acquisition_time,
                                error=f"Date {period_string} missing in downloaded daily statistics file.",
                            )
                        )
                        continue
                    day_ds = merged_month.isel(time=[available_dates[target_date]])
                else:
                    day_ds = merged_month

                download_report_list.extend(
                    self._export_period(
                        data=day_ds,
                        polygon=polygon,
                        output_dir=output_dir,
                        basename=basename,
                        acquisition_time=acquisition_time,
                        period_string=period_string,
                        var_errors=group_errors,
                    )
                )

        return download_report_list

    def _export_period(
        self,
        data: xr.Dataset,
        polygon: dict,
        output_dir: Path,
        basename: str,
        acquisition_time: datetime.datetime,
        period_string: str,
        var_errors: Optional[Dict[str, str]] = None,
    ) -> list[ItemDownloadReport]:
        var_errors = var_errors or {}
        missing_vars = [
            var for var in self.variables_dict.keys()
            if var not in data and var not in var_errors
        ]
        if missing_vars:
            logger.warning(
                "Missing ERA5 Single Levels variables for %s: %s",
                period_string,
                missing_vars,
            )

        save_paths = self._save_geotiff(data, output_dir, basename)
        validate_paths = self._validate_geotiff(output_dir, basename)

        reports: List[ItemDownloadReport] = []
        for var in self.variables_dict.keys():
            path = save_paths.get(var, output_dir / f"{basename}_{var}.tif")
            if var in var_errors:
                valid = False
                error: Optional[str] = var_errors[var]
            elif var in missing_vars:
                valid = False
                error = f"Variable '{var}' missing in downloaded file."
            else:
                valid = validate_paths.get(path, False)
                error = None if valid else "Validation failed"

            reports.append(
                ItemDownloadReport(
                    data_source=self.DATA_SOURCE,
                    variable_name=var,
                    acquisition_time=acquisition_time,
                    polygon=polygon,
                    bbox=self._extract_bbox(polygon),
                    path=path,
                    download_successful=valid,
                    error=error,
                    metadata=None,
                )
            )
        return reports

    def _build_failed_reports(
        self,
        polygon: dict,
        output_dir: Path,
        basename: str,
        acquisition_time: datetime.datetime,
        error: str,
    ) -> list[ItemDownloadReport]:
        bbox = self._extract_bbox(polygon)
        return [
            ItemDownloadReport(
                data_source=self.DATA_SOURCE,
                variable_name=var,
                acquisition_time=acquisition_time,
                polygon=polygon,
                bbox=bbox,
                path=output_dir / f"{basename}_{var}.tif",
                download_successful=False,
                error=error,
                metadata=None,
            )
            for var in self.variables_dict.keys()
        ]

    def _target_path(
        self,
        year: int,
        month: int,
        days: Optional[Sequence[int]] = None,
    ) -> Path:
        if days is not None and len(days) == 1:
            return self.cache_dir / f"ERA5_SINGLE_LEVELS_{year}{month:02d}{days[0]:02d}.nc"
        return self.cache_dir / f"ERA5_SINGLE_LEVELS_{year}{month:02d}.nc"

    def _tmp_path(
        self,
        year: int,
        month: int,
        days: Optional[Sequence[int]] = None,
    ) -> Path:
        if days is not None and len(days) == 1:
            return self.cache_dir / f"_tmp_ERA5_SINGLE_LEVELS_{year}{month:02d}{days[0]:02d}"
        return self.cache_dir / f"_tmp_ERA5_SINGLE_LEVELS_{year}{month:02d}"

    def _build_cds_request(
        self,
        polygon: dict,
        year: int,
        month: int,
        days: Optional[Sequence[int]] = None,
        variables_subset: Optional[Dict[str, str]] = None,
        daily_statistic: Optional[str] = None,
    ) -> dict:
        geom = shape(polygon)
        minx, miny, maxx, maxy = geom.bounds
        area = [maxy, minx, miny, maxx]
        active_vars = variables_subset if variables_subset is not None else self.variables_dict

        if self._frequency == "monthly":
            return {
                "data_format": "netcdf",
                "download_format": "unarchived",
                "product_type": self.product_type,
                "variable": list(active_vars.values()),
                "year": f"{year:04d}",
                "month": f"{month:02d}",
                "time": "00:00",
                "area": area,
            }

        if not days:
            raise ValueError("days must be provided for daily frequency")

        if daily_statistic is None:
            if isinstance(self.daily_aggregation, str):
                daily_statistic = self.DAILY_STATISTIC_MAP[self.daily_aggregation]
            else:
                daily_statistic = "daily_mean"
        else:
            daily_statistic = self.DAILY_STATISTIC_MAP.get(daily_statistic, daily_statistic)

        return {
            "product_type": self.product_type,
            "variable": list(active_vars.values()),
            "year": f"{year:04d}",
            "month": [f"{month:02d}"],
            "day": [f"{int(d):02d}" for d in days],
            "daily_statistic": daily_statistic,
            "time_zone": self.time_zone,
            "frequency": self.subdaily_frequency,
            "area": area,
        }

    def _extract_zip_to_netcdf(self, zip_path: Path, target: Path) -> Path:
        """
        Extract NetCDF file(s) from a CDS ZIP archive into `target`.

        CDS may split NetCDF downloads into multiple files (e.g. `stepType-instant.nc`
        and `stepType-accum.nc`); when multiple `.nc` files are present, they are
        merged into a single cached NetCDF file.
        """
        with tempfile.TemporaryDirectory(dir=self.cache_dir) as extract_dir:
            extract_root = Path(extract_dir)
            with zipfile.ZipFile(zip_path, "r") as zf:
                nc_members = [n for n in zf.namelist() if n.endswith(".nc")]
                if not nc_members:
                    raise RuntimeError("No NetCDF file found in ERA5 Single Levels ZIP archive.")
                extracted_paths = []
                for idx, member in enumerate(nc_members):
                    out_file = extract_root / f"part_{idx}.nc"
                    with zf.open(member) as src, open(out_file, "wb") as dst:
                        dst.write(src.read())
                    extracted_paths.append(out_file)

            if len(extracted_paths) == 1:
                os.replace(extracted_paths[0], target)
                return target

            datasets = []
            try:
                for path in extracted_paths:
                    with xr.open_dataset(path, engine=self.engine) as part_ds:
                        part = part_ds.load()
                    if "valid_time" in part.dims and self.time_key == "time":
                        part = part.rename({"valid_time": "time"})
                    drop_coords = [
                        c for c in ("number", "expver")
                        if c in part.coords and c not in part.dims
                    ]
                    if drop_coords:
                        part = part.drop_vars(drop_coords)
                    datasets.append(part)

                merged = xr.merge(datasets, compat="override")
                tmp_merged = target.with_suffix(".nc.tmp")
                merged.to_netcdf(tmp_merged)
                os.replace(tmp_merged, target)
            finally:
                for ds in datasets:
                    ds.close()

        return target

    def _ensure_downloaded(
        self,
        polygon: dict,
        year: int,
        month: int,
        days: Optional[Sequence[int]] = None,
        variables_subset: Optional[Dict[str, str]] = None,
        daily_statistic: Optional[str] = None,
    ) -> Path:
        request = self._build_cds_request(
            polygon=polygon,
            year=year,
            month=month,
            days=days,
            variables_subset=variables_subset,
            daily_statistic=daily_statistic,
        )
        identity = json.dumps(
            {"dataset": self.dataset, "request": request},
            sort_keys=True,
            separators=(",", ":"),
        )
        request_key = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:16]
        target = self._target_path(year, month, days)
        target = target.with_name(f"{target.stem}_{request_key}{target.suffix}")
        if target.exists() and target.stat().st_size > 0:
            return target

        tmp_path = self._tmp_path(year, month, days)
        tmp_path = tmp_path.with_name(f"{tmp_path.name}_{request_key}")
        self.client.retrieve(
            self.dataset,
            request,
            str(tmp_path),
        )

        # Detect file type (ZIP or NetCDF)
        with open(tmp_path, "rb") as f:
            header = f.read(4)

        if header.startswith(b"PK\x03\x04"):
            try:
                self._extract_zip_to_netcdf(tmp_path, target)
            finally:
                tmp_path.unlink(missing_ok=True)
            return target
        if header.startswith(b"CDF") or header.startswith(b"\x89HDF"):
            os.replace(tmp_path, target)
            return target

        with open(tmp_path, "rb") as f:
            first_bytes = f.read(200)
        raise RuntimeError(
            "CDS returned unexpected file type for ERA5 Single Levels request.\n"
            f"Header bytes: {header}\n"
            f"First 200 bytes: {first_bytes}"
        )

    def _download_single_file(
        self,
        polygon: dict,
        year: int,
        month: int,
        days: Optional[Sequence[int]] = None,
        variables_subset: Optional[Dict[str, str]] = None,
        daily_statistic: Optional[str] = None,
    ) -> xr.Dataset:
        nc_path = self._ensure_downloaded(
            polygon=polygon,
            year=year,
            month=month,
            days=days,
            variables_subset=variables_subset,
            daily_statistic=daily_statistic,
        )
        with xr.open_dataset(nc_path, engine=self.engine) as raw_ds:
            ds = raw_ds.load()

        active_vars = variables_subset if variables_subset is not None else self.variables_dict
        if active_vars:
            rename_map = {v: k for k, v in active_vars.items() if v in ds.data_vars}
            if rename_map:
                ds = ds.rename(rename_map)

        if "valid_time" in ds.dims and self.time_key == "time":
            ds = ds.rename({"valid_time": "time"})

        if "expver" in ds.dims:
            combined = ds.isel(expver=0, drop=True)
            for idx in range(1, ds.sizes["expver"]):
                combined = combined.combine_first(ds.isel(expver=idx, drop=True))
            ds = combined

        lat_name = [c for c in ds.coords if c.lower().startswith("lat")][0]
        lon_name = [c for c in ds.coords if c.lower().startswith("lon")][0]
        clipped_vars = {}
        for var in ds.data_vars:
            da = ds[var]
            extra_scalar_coords = [
                c for c in da.coords
                if c not in da.dims and c not in (lat_name, lon_name, "time", "spatial_ref")
            ]
            if extra_scalar_coords:
                da = da.drop_vars(extra_scalar_coords)
            da = (
                da
                .rio.set_spatial_dims(x_dim=lon_name, y_dim=lat_name, inplace=False)
                .rio.write_crs("EPSG:4326", inplace=False)
            )
            da_clipped = da.rio.clip(
                [polygon],
                crs=CRS.from_epsg(4326),
                drop=True,
                all_touched=True,
            )
            clipped_vars[var] = da_clipped
        return xr.Dataset(clipped_vars)

    def _save_geotiff(self, data: xr.Dataset, output_dir: Path, basename: str) -> dict:
        output_dir.mkdir(parents=True, exist_ok=True)
        paths = {}
        for var in self.variables_dict.keys():
            if var in data:
                path = output_dir / f"{basename}_{var}.tif"
                da = data[var]
                if "time" in da.dims:
                    da = da.isel(time=0)
                da.rio.to_raster(path)
                paths[var] = path
        return paths

    def _get_filepaths(self, output_dir: Path, basename: str) -> List[Path]:
        return [output_dir / f"{basename}_{var}.tif" for var in self.variables_dict.keys()]
