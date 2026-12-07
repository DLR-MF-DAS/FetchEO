import importlib
import logging
from pathlib import Path
from typing import Dict, List, Tuple, Any

from fetcheo.duckdb_helpers import (
    connect_to_db,
    initialise_tables,
    fetch_or_create_location_id,
    upsert_file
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
    'modis_ndvi': 'fetcheo.downloaders.modis_ndvi.MODISNDVIDownloader',
    'sen3_openeo': 'fetcheo.downloaders.sen3_openeo.Sen3WaterOpenEODownloader',
    'sen3_eodag': 'fetcheo.downloaders.sen3_eodag.Sentinel3SynergyDownloader',
    'apn_acoustic_survey': 'fetcheo.downloaders.apn_acoustic_survey.APNAcousticSurveyDownloader',
    # Add more as needed
}


class FetchEOLoader:
    def __init__(self, 
                 downloader_config: Dict[str, bool], 
                 downloader_kwargs: Dict[str, dict] = None, 
                 db_path: Path = Path('fetcheo_data.duckdb')):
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

    def fetch(self, 
              polygon: dict, 
              time_frame: Tuple, 
              location_nickname: str, 
              output_dir: str = "data", 
              cache_dir: str = None,
              show_progress: bool = True) -> List[Any]:
        """
        Fetches data using all enabled downloaders and adds results to DuckDB after each downloader.
        """
        # Ensure output_dir is a Path object
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)

        # Create cache directory if not provided
        if cache_dir is None:
            base_cache_dir = output_dir / location_nickname / "cache"
        else:
            base_cache_dir = Path(cache_dir)
        
        # Connect to DB and ensure tables are initialised
        db_connection = connect_to_db(str(self.db_path))
        try:
            initialise_tables(db_connection)

            # Get or create location ID for this polygon and nickname
            location_id = fetch_or_create_location_id(db_connection, location_nickname, polygon)

            # Loop through downloaders and fetch data, adding to DB after each downloader
            all_reports = []

            for name, downloader in self.downloaders.items():
                # Set up cache directory for this downloader
                downloader_cache_dir = base_cache_dir / name
                downloader_cache_dir.mkdir(parents=True, exist_ok=True)

                # Fetch data for this downloader
                logger.info(f"Running downloader: {name}")
                reports = downloader.fetch(
                    polygon,
                    time_frame,
                    output_dir,
                    cache_dir=downloader_cache_dir,
                    show_progress=show_progress
                )
                all_reports.extend(reports)

                for report in reports:
                    if not getattr(report, 'download_successful', False):
                        logger.error(
                            "Downloader %s failed for %s at %s (%s): %s",
                            name,
                            getattr(report, 'variable_name', 'unknown variable'),
                            getattr(report, 'acquisition_time', 'unknown time'),
                            getattr(report, 'path', 'unknown path'),
                            getattr(report, 'error', None) or 'No error details provided',
                        )

                # Add each report to DB after each downloader
                for r in reports:
                    acq_time = getattr(r, 'acquisition_time', None)
                    year = acq_time.year if acq_time else None
                    month = acq_time.month if acq_time else None
                    upsert_file(
                        db_connection=db_connection,
                        location_id=location_id,
                        location_nickname=location_nickname,
                        data_source=getattr(r, 'data_source', None),
                        variable_name=getattr(r, 'variable_name', None),
                        frequency=getattr(r, 'frequency', None) if hasattr(r, 'frequency') else None,
                        acquisition_time=acq_time,
                        year=year,
                        month=month,
                        root_dir=str(Path(r.path).parent) if hasattr(r, 'path') else None,
                        file_name=str(Path(r.path).name) if hasattr(r, 'path') else None,
                        file_size_bytes=Path(r.path).stat().st_size if hasattr(r, 'path') and Path(r.path).exists() else None,
                        download_status="success" if getattr(r, 'download_successful', False) else "failed",
                        error_message=getattr(r, 'error', None),
                        metadata=getattr(r, 'metadata', None)
                    )

            return all_reports
        finally:
            db_connection.close()
