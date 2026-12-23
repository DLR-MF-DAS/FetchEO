import importlib
import logging
import shutil
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

from fetcheo.duckdb_helpers import (
    connect_to_db,
    initialise_tables,
    fetch_or_create_location_id,
    upsert_file,
)


# Set up module-level logger
logger = logging.getLogger(__name__)


DOWNLOADER_DICT = {
    'cmems_gopr': 'fetcheo.downloaders.cmems_gopr.CMEMSGlobalOceanPhysicsReanalysisDownloader',
    'cmems_gobh': 'fetcheo.downloaders.cmems_gobh.CMEMSGlobalOceanBiogeochemistryHindcastDownloader',
    'era5_land': 'fetcheo.downloaders.era5_land.ERA5LandDownloader',
    'era5_single_levels': 'fetcheo.downloaders.era5_single_levels.ERA5SingleLevelsDownloader',
    'dive_chla': 'fetcheo.downloaders.dive_chla.DIVEChlADownloader',
    'dive_pa': 'fetcheo.downloaders.dive_pa.DIVEPlanktonAbundanceDownloader',
    'dive_era5': 'fetcheo.downloaders.dive_era5.DIVEERA5Downloader',
    'dive_raincell': 'fetcheo.downloaders.dive_raincell.DIVERainCellDownloader',
    'modis_ndvi': 'fetcheo.downloaders.modis_ndvi.MODISNDVIDownloader',
    'sen3_cdse': 'fetcheo.downloaders.sen3_cdse.Sen3CDSEDownloader',
    'sen3_pc': 'fetcheo.downloaders.sen3_pc.Sen3PlanetaryComputerDownloader',
    'sen2_aws': 'fetcheo.downloaders.sen2_aws.Sen2AWSDownloader',
    'sen3_openeo': 'fetcheo.downloaders.sen3_openeo.Sen3WaterOpenEODownloader',
    'sen3_eodag': 'fetcheo.downloaders.sen3_eodag.Sentinel3SynergyDownloader',
    'apn_acoustic_survey': 'fetcheo.downloaders.apn_acoustic_survey.APNAcousticSurveyDownloader',
    # Add more as needed
}


def _should_clear_cache(name: str, clear_cache: Optional[Union[bool, str, Sequence[str]]]) -> bool:
    if clear_cache is None:
        return False
    if isinstance(clear_cache, bool):
        return clear_cache
    if isinstance(clear_cache, str):
        return name == clear_cache
    return name in clear_cache


class FetchEOLoader:
    def __init__(
        self,
        downloader_config: Dict[str, bool],
        downloader_kwargs: Optional[Dict[str, dict]] = None,
        db_path: Path = Path('fetcheo_data.duckdb'),
    ):
        self.downloaders = {}
        self.downloader_kwargs = downloader_kwargs or {}
        self.db_path = db_path
        for name, enabled in downloader_config.items():
            if enabled and name in DOWNLOADER_DICT:
                module_path, class_name = DOWNLOADER_DICT[name].rsplit('.', 1)
                module = importlib.import_module(module_path)
                klass = getattr(module, class_name)
                kwargs = self.downloader_kwargs.get(name, {})
                self.downloaders[name] = klass(**kwargs)

    def fetch(
        self,
        polygon: dict,
        time_frame: Tuple,
        location_nickname: str,
        output_dir: Union[str, Path] = "data",
        cache_dir: Optional[Union[str, Path]] = None,
        show_progress: bool = True,
        use_subdirs: bool = True,
        clear_cache: Union[bool, str, Sequence[str]] = False,
    ) -> List[Any]:
        """
        Fetches data using all enabled downloaders and adds results to DuckDB after each downloader.

        Directory layout:
          - Output: `<output_dir>/<location_nickname>/<downloader_name>/` when
            `use_subdirs=True` (default), or `<output_dir>/` when `use_subdirs=False`.
          - Cache: `<output_dir>/.cache/<downloader_name>/` when `cache_dir=None`
            (shared across locations to avoid duplicating multi-GB source archives),
            or `<cache_dir>/<downloader_name>/` when `cache_dir` is provided.

        Args:
            polygon: GeoJSON polygon geometry dict.
            time_frame: `(start_datetime, end_datetime)` tuple.
            location_nickname: Human-readable location identifier stored in DuckDB
                and used for output subdirectories when `use_subdirs=True`.
            output_dir: Root directory for exported GeoTIFFs.
            cache_dir: Optional root cache directory. Defaults to `<output_dir>/.cache`.
            show_progress: Whether to display progress bars.
            use_subdirs: Organize outputs under `<output_dir>/<location_nickname>/<downloader_name>/`.
            clear_cache: Cache cleanup policy after each downloader finishes:
                - `False` (default): keep cached raw files.
                - `True`: delete each downloader's cache directory after a successful run.
                - `str` or sequence of downloader names (e.g. `["era5_single_levels"]`):
                  delete only the specified downloaders' cache directories after a
                  successful run. Cache is retained if any item in the run failed.
        """
        output_root = Path(output_dir)
        output_root.mkdir(parents=True, exist_ok=True)

        # Share cache across locations by default to avoid re-downloading large archives
        base_cache_dir = Path(cache_dir) if cache_dir is not None else output_root / ".cache"

        # Connect to DB and ensure tables are initialised
        db_connection = connect_to_db(str(self.db_path))
        try:
            initialise_tables(db_connection)

            # Get or create location ID for this polygon and nickname
            location_id = fetch_or_create_location_id(db_connection, location_nickname, polygon)

            # Loop through downloaders and fetch data, adding to DB after each downloader
            all_reports = []

            for name, downloader in self.downloaders.items():
                downloader_output_dir = (
                    output_root / location_nickname / name if use_subdirs else output_root
                )
                downloader_output_dir.mkdir(parents=True, exist_ok=True)

                downloader_cache_dir = base_cache_dir / name
                downloader_cache_dir.mkdir(parents=True, exist_ok=True)

                logger.info(f"Running downloader: {name}")
                reports = downloader.fetch(
                    polygon,
                    time_frame,
                    downloader_output_dir,
                    cache_dir=downloader_cache_dir,
                    show_progress=show_progress,
                )
                all_reports.extend(reports)

                has_failures = False
                for report in reports:
                    if not getattr(report, 'download_successful', False):
                        has_failures = True
                        logger.error(
                            "Downloader %s failed for %s at %s (%s): %s",
                            name,
                            getattr(report, 'variable_name', 'unknown variable'),
                            getattr(report, 'acquisition_time', 'unknown time'),
                            getattr(report, 'path', 'unknown path'),
                            getattr(report, 'error', None) or 'No error details provided',
                        )

                downloader_frequency = getattr(downloader, 'frequency', None)

                # Add each report to DB after each downloader
                for r in reports:
                    acq_time = getattr(r, 'acquisition_time', None)
                    year = acq_time.year if acq_time else None
                    month = acq_time.month if acq_time else None
                    frequency = getattr(r, 'frequency', None) or downloader_frequency
                    upsert_file(
                        db_connection=db_connection,
                        location_id=location_id,
                        location_nickname=location_nickname,
                        data_source=getattr(r, 'data_source', None),
                        variable_name=getattr(r, 'variable_name', None),
                        frequency=frequency,
                        acquisition_time=acq_time,
                        year=year,
                        month=month,
                        root_dir=str(Path(r.path).parent) if hasattr(r, 'path') else None,
                        file_name=str(Path(r.path).name) if hasattr(r, 'path') else None,
                        file_size_bytes=(
                            Path(r.path).stat().st_size
                            if hasattr(r, 'path') and Path(r.path).exists()
                            else None
                        ),
                        download_status=(
                            "success" if getattr(r, 'download_successful', False) else "failed"
                        ),
                        error_message=getattr(r, 'error', None),
                        metadata=getattr(r, 'metadata', None),
                    )

                if _should_clear_cache(name, clear_cache) and downloader_cache_dir.exists():
                    if has_failures:
                        logger.warning(
                            "Keeping cache directory %s because downloader %s had failures.",
                            downloader_cache_dir,
                            name,
                        )
                    elif downloader_output_dir.resolve().is_relative_to(downloader_cache_dir.resolve()):
                        logger.warning(
                            "Keeping cache directory %s because it contains output directory %s.",
                            downloader_cache_dir,
                            downloader_output_dir,
                        )
                    else:
                        shutil.rmtree(downloader_cache_dir)
                        logger.info("Cleared cache directory: %s", downloader_cache_dir)

            return all_reports
        finally:
            db_connection.close()
