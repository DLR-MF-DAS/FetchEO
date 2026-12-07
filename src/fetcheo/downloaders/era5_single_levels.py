from __future__ import annotations

import datetime
import logging
import os
import tempfile
import zipfile
from pathlib import Path
from typing import Dict, List, Optional, Union

import cdsapi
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
      - Daily (`frequency="daily"`): `reanalysis-era5-single-levels` (hourly slices
        aggregated daily)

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
    SUPPORTED_DAILY_AGGREGATIONS = {"mean", "sum", "min", "max"}
    _frequency: str = "monthly"

    def __init__(
        self,
        variables_dict: Optional[Dict[str, str]] = None,
        engine: str = "netcdf4",
        frequency: str = "monthly",
        product_type: Optional[str] = None,
        daily_aggregation: Union[str, Dict[str, str]] = "mean",
    ):
        """
        Args:
            variables_dict: Mapping of output short names (e.g. `"sst"`) to CDS
                API variable names (e.g. `"sea_surface_temperature"`).
            engine: xarray backend engine for reading NetCDF files.
            frequency: Temporal frequency to fetch: `"monthly"` or `"daily"`.
                In `"daily"` mode, hourly slices are downloaded and aggregated
                to one daily GeoTIFF per variable.
            product_type: Optional override for the CDS `product_type` field.
                Defaults to `"monthly_averaged_reanalysis"` in monthly mode and
                `"reanalysis"` in daily mode.
            daily_aggregation: Aggregation used when collapsing hourly data to
                daily rasters (`"mean"`, `"sum"`, `"min"`, or `"max"`). May be
                a single string applied to all variables, or a per-variable
                dict (unlisted variables default to `"mean"`).
        """
        super().__init__()
        if frequency not in {"monthly", "daily"}:
            raise ValueError("frequency must be either 'monthly' or 'daily'")

        self._validate_daily_aggregation(daily_aggregation)

        self.engine = engine
        self.variables_dict = (
            dict(variables_dict) if variables_dict is not None else dict(self.DEFAULT_VARIABLES)
        )
        if not self.variables_dict:
            raise ValueError("variables_dict must contain at least one variable.")

        self._frequency = frequency
        self.daily_aggregation = daily_aggregation
        if self._frequency == "monthly":
            self.product_type = (
                product_type if product_type is not None else "monthly_averaged_reanalysis"
            )
            self.dataset = "reanalysis-era5-single-levels-monthly-means"
        else:
            self.product_type = product_type if product_type is not None else "reanalysis"
            self.dataset = "reanalysis-era5-single-levels"
        self.time_key = "time"
        self.client = cdsapi.Client()

    @classmethod
    def _validate_daily_aggregation(cls, daily_aggregation: Union[str, Dict[str, str]]) -> None:
        if isinstance(daily_aggregation, str):
            if daily_aggregation not in cls.SUPPORTED_DAILY_AGGREGATIONS:
                raise ValueError(
                    f"Unsupported daily_aggregation '{daily_aggregation}'. "
                    f"Expected one of {sorted(cls.SUPPORTED_DAILY_AGGREGATIONS)}."
                )
        elif isinstance(daily_aggregation, dict):
            invalid = [
                (var, agg)
                for var, agg in daily_aggregation.items()
                if agg not in cls.SUPPORTED_DAILY_AGGREGATIONS
            ]
            if invalid:
                raise ValueError(
                    f"Unsupported daily_aggregation entries: {invalid}. "
                    f"Expected values from {sorted(cls.SUPPORTED_DAILY_AGGREGATIONS)}."
                )
        else:
            raise ValueError(
                "daily_aggregation must be a string or a dict mapping variables to aggregations."
            )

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

        # Build list of (year, month, day) tuples to download.
        # Day is None for monthly mode and an integer for daily mode.
        if self._frequency == "monthly":
            start_year, start_month = time_frame[0].year, time_frame[0].month
            final_year, final_month = time_frame[1].year, time_frame[1].month
            download_periods = []
            for year in range(start_year, final_year + 1):
                month_start = start_month if year == start_year else 1
                month_end = final_month if year == final_year else 12
                for month in range(month_start, month_end + 1):
                    download_periods.append((year, month, None))
        else:
            start_date = time_frame[0].date()
            end_date = time_frame[1].date()
            total_days = (end_date - start_date).days
            download_periods = []
            for offset in range(total_days + 1):
                current = start_date + datetime.timedelta(days=offset)
                download_periods.append((current.year, current.month, current.day))

        download_report_list: List[ItemDownloadReport] = []
        iterator = tqdm(
            download_periods,
            desc=f"ERA5 Single Levels {self._frequency}",
            unit="period",
            disable=not show_progress,
        )
        for year, month, day in iterator:
            basename = (
                f"era5_single_levels_{year}{month:02d}"
                if day is None
                else f"era5_single_levels_{year}{month:02d}{day:02d}"
            )
            acquisition_time = (
                datetime.datetime(year, month, 1)
                if day is None
                else datetime.datetime(year, month, day)
            )
            period_string = (
                f"{year}-{month:02d}" if day is None else f"{year}-{month:02d}-{day:02d}"
            )
            try:
                data = self._download_single_file(polygon, year, month, day)

                missing_vars = [var for var in self.variables_dict.keys() if var not in data]
                if missing_vars:
                    logger.warning(
                        "Missing ERA5 Single Levels variables for %s: %s",
                        period_string,
                        missing_vars,
                    )

                save_paths = self._save_geotiff(data, output_dir, basename)
                validate_paths = self._validate_geotiff(output_dir, basename)

                for var in self.variables_dict.keys():
                    path = save_paths.get(var, output_dir / f"{basename}_{var}.tif")
                    valid = validate_paths.get(path, False)
                    error = None
                    if var in missing_vars:
                        valid = False
                        error = f"Variable '{var}' missing in downloaded file."
                    elif not valid:
                        error = "Validation failed"
                    download_report_list.append(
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

            except Exception as exc:
                logger.error(
                    "Error downloading ERA5 Single Levels for %s: %s", period_string, exc
                )
                for var in self.variables_dict.keys():
                    fail_path = output_dir / f"{basename}_{var}.tif"
                    download_report_list.append(
                        ItemDownloadReport(
                            data_source=self.DATA_SOURCE,
                            variable_name=var,
                            acquisition_time=acquisition_time,
                            polygon=polygon,
                            bbox=self._extract_bbox(polygon),
                            path=fail_path,
                            download_successful=False,
                            error=str(exc),
                            metadata=None,
                        )
                    )
        return download_report_list

    def _target_path(self, year: int, month: int, day: Optional[int] = None) -> Path:
        if day is None:
            return self.cache_dir / f"ERA5_SINGLE_LEVELS_{year}{month:02d}.nc"
        return self.cache_dir / f"ERA5_SINGLE_LEVELS_{year}{month:02d}{day:02d}.nc"

    def _tmp_path(self, year: int, month: int, day: Optional[int] = None) -> Path:
        if day is None:
            return self.cache_dir / f"_tmp_ERA5_SINGLE_LEVELS_{year}{month:02d}"
        return self.cache_dir / f"_tmp_ERA5_SINGLE_LEVELS_{year}{month:02d}{day:02d}"

    def _build_cds_request(
        self,
        polygon: dict,
        year: int,
        month: int,
        day: Optional[int] = None,
    ) -> dict:
        geom = shape(polygon)
        minx, miny, maxx, maxy = geom.bounds
        area = [maxy, minx, miny, maxx]

        request: dict = {
            "data_format": "netcdf",
            "download_format": "unarchived",
            "product_type": self.product_type,
            "variable": list(self.variables_dict.values()),
            "year": f"{year:04d}",
            "month": f"{month:02d}",
            "area": area,
        }
        if self._frequency == "monthly":
            request["time"] = "00:00"
        else:
            if day is None:
                raise ValueError("day must be provided for daily frequency")
            request["day"] = f"{day:02d}"
            request["time"] = [f"{hour:02d}:00" for hour in range(24)]
        return request

    def _extract_zip_to_netcdf(self, zip_path: Path, target: Path) -> Path:
        """
        Extract NetCDF file(s) from a CDS ZIP archive into `target`.

        CDS splits NetCDF downloads into multiple files (e.g. `stepType-instant.nc`
        and `stepType-accum.nc`) when instantaneous and accumulated variables are
        requested together; when multiple `.nc` files are present, they are merged
        into a single cached NetCDF file.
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
        day: Optional[int] = None,
    ) -> Path:
        import hashlib
        import json

        request = self._build_cds_request(polygon, year, month, day)
        identity = json.dumps(
            {"dataset": self.dataset, "request": request},
            sort_keys=True,
            separators=(",", ":"),
        )
        request_key = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:16]
        target = self._target_path(year, month, day)
        target = target.with_name(f"{target.stem}_{request_key}{target.suffix}")
        if target.exists() and target.stat().st_size > 0:
            return target

        tmp_path = self._tmp_path(year, month, day)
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

    def _resample_daily(self, ds: xr.Dataset) -> xr.Dataset:
        if isinstance(self.daily_aggregation, str):
            resampler = ds.resample(time="1D")
            kwargs = {"keep_attrs": True}
            if self.daily_aggregation == "sum":
                kwargs["min_count"] = 1
            return getattr(resampler, self.daily_aggregation)(**kwargs)

        aggregated_vars = {}
        for var in ds.data_vars:
            agg = self.daily_aggregation.get(var, "mean")
            resampler = ds[var].resample(time="1D")
            kwargs = {"keep_attrs": True}
            if agg == "sum":
                kwargs["min_count"] = 1
            aggregated_vars[var] = getattr(resampler, agg)(**kwargs)
        return xr.Dataset(aggregated_vars, attrs=ds.attrs)

    def _download_single_file(
        self,
        polygon: dict,
        year: int,
        month: int,
        day: Optional[int] = None,
    ) -> xr.Dataset:
        nc_path = self._ensure_downloaded(polygon, year, month, day)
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

        if self._frequency == "daily" and "time" in ds.dims and ds.sizes.get("time", 0) > 1:
            ds = self._resample_daily(ds)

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
