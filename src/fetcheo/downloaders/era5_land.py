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


class ERA5LandDownloader(BaseDownloader):
    """
    Downloader for ERA5-Land monthly and daily data via CDS API.

    Datasets:
      - Monthly (`frequency="monthly"`): `reanalysis-era5-land-monthly-means`
      - Daily (`frequency="daily"`): `derived-era5-land-daily-statistics`
        (instantaneous variables only; accumulated fields like `tp` and `ssrd`
        are omitted by CDS's ERA5-Land daily statistics endpoint)
    """

    MONTHLY_DEFAULT_VARIABLES: Dict[str, str] = {
        "t2m": "2m_temperature",
        "ssrd": "surface_solar_radiation_downwards",
        "tp": "total_precipitation",
        "swvl1": "volumetric_soil_water_layer_1",
    }
    DAILY_DEFAULT_VARIABLES: Dict[str, str] = {
        "t2m": "2m_temperature",
        "swvl1": "volumetric_soil_water_layer_1",
    }
    DAILY_UNSUPPORTED_VARIABLES = frozenset(
        {
            "tp",
            "total_precipitation",
            "ssrd",
            "surface_solar_radiation_downwards",
            "strd",
            "surface_thermal_radiation_downwards",
            "ssr",
            "surface_net_solar_radiation",
            "str",
            "surface_net_thermal_radiation",
            "slhf",
            "surface_latent_heat_flux",
            "sshf",
            "surface_sensible_heat_flux",
            "e",
            "total_evaporation",
            "pev",
            "potential_evaporation",
            "ro",
            "runoff",
            "sro",
            "surface_runoff",
            "ssro",
            "sub_surface_runoff",
            "sf",
            "snowfall",
            "smlt",
            "snowmelt",
            "es",
            "snow_evaporation",
        }
    )
    DAILY_STATISTIC_MAP: Dict[str, str] = {
        "mean": "daily_mean",
        "min": "daily_minimum",
        "max": "daily_maximum",
        "daily_mean": "daily_mean",
        "daily_minimum": "daily_minimum",
        "daily_maximum": "daily_maximum",
    }
    _frequency: str = "monthly"

    def __init__(
        self,
        variables_dict: Optional[Dict[str, str]] = None,
        engine: str = "netcdf4",
        frequency: str = "monthly",
        daily_statistic: str = "daily_mean",
    ):
        if frequency not in {"monthly", "daily"}:
            raise ValueError("frequency must be either 'monthly' or 'daily'")
        if daily_statistic not in self.DAILY_STATISTIC_MAP:
            raise ValueError(
                f"Unsupported daily_statistic '{daily_statistic}'. "
                f"Expected one of {sorted(self.DAILY_STATISTIC_MAP)}."
            )

        self.engine = engine
        self._frequency = frequency
        self.daily_statistic = self.DAILY_STATISTIC_MAP[daily_statistic]

        if self._frequency == "monthly":
            self.product_type: Optional[str] = "monthly_averaged_reanalysis"
            self.dataset = "reanalysis-era5-land-monthly-means"
            self.variables_dict = (
                dict(variables_dict)
                if variables_dict is not None
                else dict(self.MONTHLY_DEFAULT_VARIABLES)
            )
        else:
            self.product_type = None
            self.dataset = "derived-era5-land-daily-statistics"
            if variables_dict is None:
                self.variables_dict = dict(self.DAILY_DEFAULT_VARIABLES)
                excluded = [
                    k for k in self.MONTHLY_DEFAULT_VARIABLES if k not in self.DAILY_DEFAULT_VARIABLES
                ]
                logger.info(
                    "ERA5-Land daily mode uses 'derived-era5-land-daily-statistics', which "
                    "excludes accumulated variables %s. Use ERA5SingleLevelsDownloader for "
                    "daily precipitation/radiation.",
                    excluded,
                )
            else:
                supported = {}
                excluded = []
                for short_name, cds_name in variables_dict.items():
                    if (
                        short_name in self.DAILY_UNSUPPORTED_VARIABLES
                        or cds_name in self.DAILY_UNSUPPORTED_VARIABLES
                    ):
                        excluded.append(short_name)
                    else:
                        supported[short_name] = cds_name
                if excluded:
                    logger.warning(
                        "Excluding accumulated variable(s) %s from ERA5-Land daily mode "
                        "(not supported by 'derived-era5-land-daily-statistics'). Use "
                        "ERA5SingleLevelsDownloader for daily accumulated variables.",
                        excluded,
                    )
                self.variables_dict = supported

        if not self.variables_dict:
            raise ValueError("No supported variables specified for ERA5LandDownloader.")

        self.time_key = "time"
        self.client = cdsapi.Client()

    @property
    def frequency(self) -> str:
        return self._frequency

    def fetch(
        self,
        polygon: dict,
        time_frame: tuple[datetime.datetime, datetime.datetime],
        output_dir: Path,
        cache_dir: Union[str, Path] = "era5_land_cache",
        show_progress: bool = True,
    ) -> list[ItemDownloadReport]:
        output_dir = Path(output_dir)
        self.cache_dir = Path(cache_dir)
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

        reports: List[ItemDownloadReport] = []
        iterator = tqdm(
            download_periods,
            desc="ERA5-Land monthly",
            unit="month",
            disable=not show_progress,
        )
        for year, month in iterator:
            basename = f"era5_land_{year}{month:02d}"
            acquisition_time = datetime.datetime(year, month, 1)
            period_string = f"{year}-{month:02d}"
            try:
                data = self._download_single_file(polygon, year, month)
                reports.extend(
                    self._export_period(data, polygon, output_dir, basename, acquisition_time, period_string)
                )
            except Exception as exc:
                logger.error("Error downloading ERA5-Land for %s: %s", period_string, exc)
                reports.extend(
                    self._failed_reports(polygon, output_dir, basename, acquisition_time, str(exc))
                )
        return reports

    def _fetch_daily(
        self,
        polygon: dict,
        time_frame: tuple[datetime.datetime, datetime.datetime],
        output_dir: Path,
        show_progress: bool,
    ) -> list[ItemDownloadReport]:
        start_date = time_frame[0].date()
        end_date = time_frame[1].date()
        days_by_month: Dict[tuple[int, int], List[int]] = {}
        for offset in range((end_date - start_date).days + 1):
            current = start_date + datetime.timedelta(days=offset)
            days_by_month.setdefault((current.year, current.month), []).append(current.day)

        reports: List[ItemDownloadReport] = []
        iterator = tqdm(
            days_by_month.items(),
            desc="ERA5-Land daily",
            unit="month",
            disable=not show_progress,
        )
        for (year, month), days in iterator:
            try:
                month_ds = self._download_single_file(polygon, year, month, days=days)
            except Exception as exc:
                logger.error("Error downloading ERA5-Land daily for %04d-%02d: %s", year, month, exc)
                for day in days:
                    basename = f"era5_land_{year}{month:02d}{day:02d}"
                    reports.extend(
                        self._failed_reports(
                            polygon, output_dir, basename, datetime.datetime(year, month, day), str(exc)
                        )
                    )
                continue

            available_dates: Dict[datetime.date, int] = {}
            if "time" in month_ds.coords:
                time_vals = pd.to_datetime(month_ds["time"].values)
                if getattr(time_vals, "ndim", 0) == 0:
                    available_dates[time_vals.date()] = 0
                else:
                    for idx, ts in enumerate(time_vals):
                        available_dates[ts.date()] = idx

            for day in days:
                target_date = datetime.date(year, month, day)
                acquisition_time = datetime.datetime(year, month, day)
                basename = f"era5_land_{year}{month:02d}{day:02d}"
                period_string = f"{year}-{month:02d}-{day:02d}"

                if "time" in month_ds.dims:
                    if target_date not in available_dates:
                        reports.extend(
                            self._failed_reports(
                                polygon,
                                output_dir,
                                basename,
                                acquisition_time,
                                f"Date {period_string} missing in downloaded daily statistics file.",
                            )
                        )
                        continue
                    day_ds = month_ds.isel(time=[available_dates[target_date]])
                else:
                    day_ds = month_ds

                reports.extend(
                    self._export_period(day_ds, polygon, output_dir, basename, acquisition_time, period_string)
                )
        return reports

    def _export_period(
        self,
        data: xr.Dataset,
        polygon: dict,
        output_dir: Path,
        basename: str,
        acquisition_time: datetime.datetime,
        period_string: str,
    ) -> list[ItemDownloadReport]:
        missing_vars = [var for var in self.variables_dict.keys() if var not in data]
        if missing_vars:
            logger.warning("Missing ERA5-Land variables for %s: %s", period_string, missing_vars)

        save_paths = self._save_geotiff(data, output_dir, basename)
        validate_paths = self._validate_geotiff(output_dir, basename)

        reports = []
        for var in self.variables_dict.keys():
            path = save_paths.get(var, output_dir / f"{basename}_{var}.tif")
            valid = validate_paths.get(path, False)
            error = None
            if var in missing_vars:
                valid = False
                error = f"Variable '{var}' missing in downloaded file."
            elif not valid:
                error = "Validation failed"
            reports.append(
                ItemDownloadReport(
                    data_source="era5_land",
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

    def _failed_reports(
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
                data_source="era5_land",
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

    def _build_cds_request(
        self,
        polygon: dict,
        year: int,
        month: int,
        days: Optional[Sequence[int]] = None,
    ) -> dict:
        geom = shape(polygon)
        minx, miny, maxx, maxy = geom.bounds
        area = [maxy, minx, miny, maxx]

        if self._frequency == "monthly":
            return {
                "data_format": "netcdf",
                "download_format": "unarchived",
                "product_type": self.product_type,
                "variable": list(self.variables_dict.values()),
                "year": f"{year:04d}",
                "month": f"{month:02d}",
                "time": "00:00",
                "area": area,
            }

        if not days:
            raise ValueError("days must be provided for daily frequency")

        return {
            "variable": list(self.variables_dict.values()),
            "year": f"{year:04d}",
            "month": f"{month:02d}",
            "day": [f"{int(d):02d}" for d in days],
            "daily_statistic": self.daily_statistic,
            "time_zone": "utc+00:00",
            "frequency": "1_hourly",
            "area": area,
        }

    def _extract_zip_to_netcdf(self, zip_path: Path, target: Path) -> Path:
        """
        Extract NetCDF file(s) from a CDS ZIP archive into `target`.

        CDS daily statistics may split variables across multiple `.nc` files inside
        a single ZIP archive; when multiple `.nc` files are present, merge them into
        one cached NetCDF file so no requested variables are dropped.
        """
        with tempfile.TemporaryDirectory(dir=self.cache_dir) as extract_dir:
            extract_root = Path(extract_dir)
            with zipfile.ZipFile(zip_path, "r") as zf:
                nc_members = [n for n in zf.namelist() if n.endswith(".nc")]
                if not nc_members:
                    raise RuntimeError("No NetCDF file found in ERA5-Land ZIP archive.")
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
                merged.to_netcdf(tmp_merged, engine=self.engine)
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
    ) -> Path:
        request = self._build_cds_request(polygon, year, month, days=days)
        identity = json.dumps(
            {"dataset": self.dataset, "request": request},
            sort_keys=True,
            separators=(",", ":"),
        )
        request_key = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:16]

        stem = (
            f"ERA5_LAND_{year}{month:02d}{days[0]:02d}"
            if days is not None and len(days) == 1
            else f"ERA5_LAND_{year}{month:02d}"
        )
        target = self.cache_dir / f"{stem}_{request_key}.nc"
        if target.exists() and target.stat().st_size > 0:
            return target

        tmp_path = self.cache_dir / f"_tmp_{stem}_{request_key}"
        self.client.retrieve(self.dataset, request, str(tmp_path))

        with open(tmp_path, "rb") as f:
            header = f.read(4)
        if header.startswith(b"PK\x03\x04"):
            try:
                return self._extract_zip_to_netcdf(tmp_path, target)
            finally:
                tmp_path.unlink(missing_ok=True)
        if header.startswith(b"CDF") or header.startswith(b"\x89HDF"):
            os.replace(tmp_path, target)
            return target

        with open(tmp_path, "rb") as f:
            first_bytes = f.read(200)
        raise RuntimeError(
            "CDS returned unexpected file type for ERA5-Land request.\n"
            f"Header bytes: {header}\n"
            f"First 200 bytes: {first_bytes}"
        )

    def _download_single_file(
        self,
        polygon: dict,
        year: int,
        month: int,
        days: Optional[Sequence[int]] = None,
    ) -> xr.Dataset:
        nc_path = self._ensure_downloaded(polygon, year, month, days=days)
        with xr.open_dataset(nc_path, engine=self.engine) as raw_ds:
            ds = raw_ds.load()

        if self.variables_dict:
            rename_map = {v: k for k, v in self.variables_dict.items() if v in ds.data_vars}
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
        for v in ds.data_vars:
            da = ds[v]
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
            clipped_vars[v] = da.rio.clip(
                [polygon],
                crs=CRS.from_epsg(4326),
                drop=True,
                all_touched=True,
            )
        return xr.Dataset(clipped_vars)

    def _save_geotiff(self, data, output_dir: Path, basename: str) -> dict:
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
