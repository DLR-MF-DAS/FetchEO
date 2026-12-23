import datetime
import logging
import os
from pathlib import Path
from typing import Dict, Optional, Tuple

import numpy as np
import rioxarray  # noqa: F401
import xarray as xr
from eodag import EODataAccessGateway
from pyresample.geometry import create_area_def
from tqdm import tqdm

from fetcheo.downloaders._downloader import BaseDownloader, ItemDownloadReport
from fetcheo.downloaders._sen3_common import (
    PreparedSwathGrid,
    WATER_VARIABLE_SPECS,
    build_output_config_hash,
    decode_cloud_mask,
    decode_quality_mask,
    prepare_swath_grid,
    read_sliced_variable,
    write_cog_atomic,
)

logger = logging.getLogger(__name__)


class Sentinel3SynergyDownloader(BaseDownloader):

    def __init__(
        self,
        username: Optional[str] = None,
        password: Optional[str] = None,
        variables_to_files_map: Optional[dict[str, str]] = None,
        collection: str = "S3_OLCI_L2WRR",
        resolution: float = 0.01,
        edge_trim_fraction: float = 0.15,
    ):
        """
        Downloader for Sentinel-3 OLCI Level-2 Water products via EODAG (CDSE).

        Accepts CDSE credentials via arguments or ``CDSE_USERNAME``/``CDSE_PASSWORD``
        (also falling back to ``CDSE_USER``/``CDSE_PASS``). Uses dynamic NetCDF
        flag decoding for ``CLOUD_MASK`` and ``WQSF`` across Collection 3 and
        Collection 4 baselines and AOI-subsetted single-KD-tree resampling.
        """
        super().__init__()
        self.variables_to_files_map = variables_to_files_map
        if variables_to_files_map is None:
            self.variables_to_files_map = self._get_all_variables_to_files_map()

        self.collection = collection
        self.resolution = resolution
        self.edge_trim_fraction = edge_trim_fraction
        self._radius_of_influence = 4000.0 if "WRR" in collection.upper() else 1500.0
        self._prepared_grid_cache: Dict[Tuple[str, Tuple[float, ...]], Optional[PreparedSwathGrid]] = {}

        # Accept both CDSE_USERNAME/CDSE_PASSWORD and CDSE_USER/CDSE_PASS
        username = username or os.environ.get("CDSE_USERNAME") or os.environ.get("CDSE_USER")
        password = password or os.environ.get("CDSE_PASSWORD") or os.environ.get("CDSE_PASS")

        if not username or not password:
            raise ValueError(
                "CDSE credentials required: provide username and password as arguments or set "
                "CDSE_USERNAME/CDSE_PASSWORD (or CDSE_USER/CDSE_PASS) environment variables."
            )

        os.environ["EODAG__COP_DATASPACE__AUTH__CREDENTIALS__USERNAME"] = username
        os.environ["EODAG__COP_DATASPACE__AUTH__CREDENTIALS__PASSWORD"] = password

        self.dag = EODataAccessGateway()
        self.dag.set_preferred_provider("cop_dataspace")

    @property
    def frequency(self) -> str:
        return "daily"

    def fetch(self,
              polygon: dict,
              time_frame: tuple[datetime.datetime, datetime.datetime],
              output_dir: Path,
              cache_dir: Optional[Path] = None,
              show_progress: bool = True,
              ) -> list[ItemDownloadReport]:
        """
        Fetches Sentinel-3 swaths and maps them to a unified regional grid.
        Every swath is saved independently with its exact timestamp to preserve temporal integrity.
        """
        output_dir = Path(output_dir)
        cache_dir = Path(cache_dir) if cache_dir else output_dir / "cache"
        output_dir.mkdir(parents=True, exist_ok=True)
        cache_dir.mkdir(parents=True, exist_ok=True)

        os.environ["EODAG__COP_DATASPACE__DOWNLOAD__OUTPUT_DIR"] = str(cache_dir)
        # Also update EODAG's live provider config (env var alone is ignored after init in EODAG 4.x)
        try:
            if hasattr(self.dag, "providers_config") and "cop_dataspace" in self.dag.providers_config:
                self.dag.providers_config["cop_dataspace"].download.output_dir = str(cache_dir)
        except Exception:
            pass

        bbox = self._extract_bbox(polygon)
        area_def = self._create_master_grid(bbox, resolution=self.resolution)
        cfg_hash = build_output_config_hash(
            bbox,
            area_def,
            edge_trim_fraction=self.edge_trim_fraction,
            radius_of_influence_m=self._radius_of_influence,
        )

        search_criteria = {
            "collection": self.collection,
            "start": time_frame[0].strftime("%Y-%m-%dT%H:%M:%S"),
            "end": time_frame[1].strftime("%Y-%m-%dT%H:%M:%S"),
            "geom": {"lonmin": bbox[0], "latmin": bbox[1], "lonmax": bbox[2], "latmax": bbox[3]}
        }

        reports = []
        try:
            search_results = self.dag.search_all(**search_criteria)
        except Exception as e:
            return [self._create_error_report(time_frame[0], polygon, bbox, output_dir, f"Search failed: {e}")]

        for item in tqdm(search_results, desc="Processing swaths", disable=not show_progress):
            acq_time_raw = item.properties.get("datetime")
            if not acq_time_raw:
                continue

            acq_time = datetime.datetime.fromisoformat(acq_time_raw.replace("Z", "+00:00"))
            exact_time_str = acq_time.strftime('%Y%m%d_%H%M%S')
            product_id = item.properties.get("id", "unknown")

            # Pre-flight check: skip variables whose validated GeoTIFF already exists
            variables_to_process = {}
            for var_name, nc_filename in self.variables_to_files_map.items():
                final_basename = f"S3_{exact_time_str}_{product_id}_{var_name}_{cfg_hash}"
                final_tif_path = output_dir / f"{final_basename}.tif"

                if final_tif_path.exists() and self._validate_geotiff(output_dir, final_basename).get(final_tif_path, False):
                    reports.append(self._create_success_report(
                        var_name, acq_time, polygon, bbox, final_tif_path, "Already exists (Skipped Download)"
                    ))
                else:
                    variables_to_process[var_name] = (nc_filename, final_tif_path)

            if not variables_to_process:
                continue

            try:
                product_path = self.dag.download(item, extract=True, output_dir=str(cache_dir))
                sen3_dir = Path(product_path)
            except Exception as e:
                reports.append(
                    self._create_error_report(
                        acq_time, polygon, bbox, output_dir,
                        f"Download failed for swath {product_id} at {exact_time_str}: {e}"
                    )
                )
                continue

            try:
                for var_name, (nc_filename, final_tif_path) in variables_to_process.items():
                    try:
                        da_gridded = self._process_swath_to_grid(
                            cache_dir, sen3_dir, nc_filename, var_name, bbox, area_def
                        )

                        if da_gridded is not None:
                            write_cog_atomic(da_gridded, final_tif_path)
                            reports.append(self._create_success_report(
                                var_name, acq_time, polygon, bbox, final_tif_path, "Exact timestamp preserved"
                            ))
                            del da_gridded
                    except Exception as e:
                        reports.append(self._create_error_report(
                            acq_time, polygon, bbox, output_dir, f"Processing failed: {e}", var_name
                        ))
            finally:
                # Release cached KD-tree for this swath once all variables are processed
                self._prepared_grid_cache.pop((str(sen3_dir), tuple(bbox)), None)

        return reports

    # ---------------------------------------------------------
    # HELPER METHODS
    # ---------------------------------------------------------
    def _create_master_grid(self, bbox, resolution):
        """Defines the static EPSG:4326 grid for the entire region."""
        proj_dict = {"proj": "longlat", "datum": "WGS84"}
        return create_area_def(
            area_id="epsg4326_grid",
            projection=proj_dict,
            area_extent=[bbox[0], bbox[1], bbox[2], bbox[3]],
            resolution=resolution
        )

    def _resolve_sen3_dir(self, cache_dir: Path, sen3_dir: Path) -> Path:
        base = sen3_dir if sen3_dir.is_absolute() else (cache_dir / sen3_dir)
        if (base / "geo_coordinates.nc").exists():
            return base
        # EODAG sometimes returns parent folder containing <product>.SEN3
        nested = list(base.glob("*.SEN3"))
        if nested and (nested[0] / "geo_coordinates.nc").exists():
            return nested[0]
        return base

    def _resolve_nc_and_var(
        self, product_dir: Path, nc_filename: str, var_name: str
    ) -> Tuple[Path, Tuple[str, ...]]:
        direct_path = product_dir / f"{nc_filename}.nc"
        if direct_path.exists():
            if var_name in WATER_VARIABLE_SPECS:
                spec = WATER_VARIABLE_SPECS[var_name]
                matching_vars = tuple(
                    dict.fromkeys(
                        (var_name,)
                        + tuple(v for s, v in spec.nc_candidates if s == nc_filename)
                    )
                )
                return direct_path, matching_vars
            return direct_path, (var_name,)
        if var_name in WATER_VARIABLE_SPECS:
            spec = WATER_VARIABLE_SPECS[var_name]
            for stem, _candidate_var in spec.nc_candidates:
                cand_path = product_dir / f"{stem}.nc"
                if cand_path.exists():
                    var_cands = tuple(dict.fromkeys(v for s, v in spec.nc_candidates if s == stem))
                    return cand_path, var_cands
        return direct_path, (var_name,)

    def _process_swath_to_grid(self, cache_dir, sen3_dir, nc_filename, var_name, bbox, area_def):
        """Loads a single swath, trims edges, and resamples onto the master grid using a cached KD-tree."""
        product_dir = self._resolve_sen3_dir(Path(cache_dir), Path(sen3_dir))
        geo_file = product_dir / "geo_coordinates.nc"
        nc_path, var_candidates = self._resolve_nc_and_var(product_dir, nc_filename, var_name)

        if not nc_path.exists() or not geo_file.exists():
            raise FileNotFoundError(f"Missing NetCDF or Geo file in {product_dir.name}")

        cache_key = (str(sen3_dir), tuple(bbox))
        if cache_key not in self._prepared_grid_cache:
            self._prepared_grid_cache[cache_key] = prepare_swath_grid(
                geo_nc_path=geo_file,
                bbox=bbox,
                area_def=area_def,
                radius_of_influence_m=self._radius_of_influence,
                edge_trim_fraction=self.edge_trim_fraction,
            )

        prepared = self._prepared_grid_cache[cache_key]
        if prepared is None:
            return None

        _, sub_da = read_sliced_variable(
            nc_path, var_candidates, prepared.row_slice, prepared.col_slice
        )

        if var_name == "CLOUD_MASK":
            cloud_bool = decode_cloud_mask(sub_da)
            resampled = prepared.resample(cloud_bool.astype(np.uint8), fill_value=255).astype(np.uint8)
            return prepared.to_dataarray(resampled, nodata=255)

        if var_name == "WQSF":
            # Dynamically decode WQSF using NetCDF flag_masks/flag_meanings (safe for Col3 & Col4)
            is_clean = decode_quality_mask(sub_da, domain="water")
            da_processed = np.where(is_clean, 1.0, 0.0).astype(np.float32)
            resampled = prepared.resample(da_processed, fill_value=0.0).astype(np.float32)
            return prepared.to_dataarray(resampled, nodata=0.0)

        da_processed = sub_da.values.astype(np.float32)
        resampled = prepared.resample(da_processed, fill_value=np.nan).astype(np.float32)
        return prepared.to_dataarray(resampled, nodata=np.nan)

    def _create_success_report(self, var_name, time, poly, bbox, path, note):
        return ItemDownloadReport(data_source="Sentinel-3",
                                  variable_name=var_name,
                                  acquisition_time=time,
                                  polygon=poly,
                                  bbox=bbox,
                                  path=path,
                                  download_successful=True,
                                  error=None,
                                  metadata={"note": note})

    def _create_error_report(self, time, poly, bbox, path, error, var_name="Synergy_Product"):
        return ItemDownloadReport(data_source="Sentinel-3",
                                  variable_name=var_name,
                                  acquisition_time=time,
                                  polygon=poly,
                                  bbox=bbox,
                                  path=path,
                                  download_successful=False,
                                  error=error)

    def _get_all_variables_to_files_map(self):
        return {
            "Oa01_reflectance": "Oa01_reflectance",
            "Oa02_reflectance": "Oa02_reflectance",
            "Oa03_reflectance": "Oa03_reflectance",
            "Oa04_reflectance": "Oa04_reflectance",
            "Oa05_reflectance": "Oa05_reflectance",
            "Oa06_reflectance": "Oa06_reflectance",
            "Oa07_reflectance": "Oa07_reflectance",
            "Oa08_reflectance": "Oa08_reflectance",
            "Oa09_reflectance": "Oa09_reflectance",
            "Oa10_reflectance": "Oa10_reflectance",
            "Oa11_reflectance": "Oa11_reflectance",
            "Oa12_reflectance": "Oa12_reflectance",
            "Oa16_reflectance": "Oa16_reflectance",
            "Oa17_reflectance": "Oa17_reflectance",
            "Oa18_reflectance": "Oa18_reflectance",
            "Oa21_reflectance": "Oa21_reflectance",
            "CHL_NN": "chl_nn",
            "CHL_OC4ME": "chl_oc4me",
            "ADG443_NN": "iop_nn",
            "IWV": "iwv",
            "KD490_M07": "trsp",
            "TSM_NN": "tsm_nn",
            "A865": "w_aer",
            "T865": "w_aer",
            "WQSF": "wqsf",
            "CLOUD_MASK": "wqsf",
        }

    def _load_netcdf_as_array(self, cache_dir, sen3_dir, nc_filename, variable_name):
        product_dir = self._resolve_sen3_dir(Path(cache_dir), Path(sen3_dir))
        nc_path = product_dir / f"{nc_filename}.nc"
        if not nc_path.exists():
            raise FileNotFoundError(f"Missing {nc_filename} in {product_dir.name}")

        with xr.open_dataset(nc_path) as array:
            return array[variable_name].load()

    def _build_group_metadata(self, metadata_items: list[dict]) -> Optional[dict]:
        if not metadata_items:
            return None
        if len(metadata_items) == 1:
            return metadata_items[0]
        return {"source_products": metadata_items}
