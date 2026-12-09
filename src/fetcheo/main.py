import json
import click
import logging
from pathlib import Path
from datetime import datetime
from typing import Optional
from fetcheo.loader import FetchEOLoader, DOWNLOADER_DICT

# Set up basic logging config for CLI
logging.basicConfig(level=logging.INFO)

# Map available downloaders (for validation/help)
AVAILABLE_DOWNLOADERS = list(DOWNLOADER_DICT.keys())
LOCAL_ONLY_DOWNLOADERS = {"apn_acoustic_survey"}


def validate_downloaders(downloaders, acoustic_survey_csv: Optional[str] = None):
    if not downloaders:
        if acoustic_survey_csv:
            return list(AVAILABLE_DOWNLOADERS)
        return [d for d in AVAILABLE_DOWNLOADERS if d not in LOCAL_ONLY_DOWNLOADERS]

    invalid = [d for d in downloaders if d not in AVAILABLE_DOWNLOADERS]
    if invalid:
        raise click.ClickException(
            f"Unrecognised downloaders: {invalid}. Should be from {AVAILABLE_DOWNLOADERS}."
        )
    if "apn_acoustic_survey" in downloaders and not acoustic_survey_csv:
        raise click.UsageError(
            "Downloader 'apn_acoustic_survey' requires --acoustic-survey-csv."
        )
    return list(downloaders)


def parse_and_validate_inputs(
    geojson_path: str,
    location_nickname: str,
    downloaders: tuple,
    start_date: str,
    end_date: str,
    output_folder: str,
    acoustic_survey_csv: Optional[str] = None,
):
    """
    Parse and validate input parameters.
    """
    start_date_dt = datetime.strptime(start_date, "%Y-%m-%d")
    end_date_dt = datetime.strptime(end_date, "%Y-%m-%d")
    if start_date_dt > end_date_dt:
        raise click.BadParameter("start_date must be on or before end_date.")

    downloaders = validate_downloaders(downloaders, acoustic_survey_csv=acoustic_survey_csv)

    json_path = Path(geojson_path)
    with open(json_path, 'r') as f:
        geojson_dict = json.load(f)
    polygon = geojson_dict['features'][0]['geometry']

    if not location_nickname:
        location_nickname = json_path.stem
    logging.info(f'Loaded {json_path}')

    cache_dir = Path(output_folder) / ".cache"
    return start_date_dt, end_date_dt, downloaders, geojson_dict, polygon, location_nickname, cache_dir


@click.command()
@click.option('--downloader', '-d', multiple=True, help=f"Downloader(s) to use. Available: {AVAILABLE_DOWNLOADERS}")
@click.option('--geojson_path', required=True, help='Path to GeoJSON file')
@click.option('--start-date', type=str, required=True, help='Start date (YYYY-MM-DD)')
@click.option('--end-date', type=str, required=True, help='End date (YYYY-MM-DD)')
@click.option('--location-nickname', type=str, default=None, help='Location nickname (default: polygon file name or "location")')
@click.option('--output-dir', type=str, default='data', show_default=True, help='Root output directory')
@click.option('--cache-dir', type=str, default=None, help='Optional shared cache directory (default: <output-dir>/.cache)')
@click.option('--acoustic-survey-csv', type=click.Path(exists=True, dir_okay=False), default=None, help='Path to local acoustic survey CSV file (required when using apn_acoustic_survey)')
@click.option('--clear-cache/--keep-cache', default=False, show_default=True, help='Clear downloader cache directories after successful runs')
@click.option('--show-progress/--no-show-progress', default=True, show_default=True, help='Show progress bar')
@click.option('--db-path', type=str, default='fetcheo_data.duckdb', show_default=True, help='Path to DuckDB database file')
def main(
    downloader,
    geojson_path,
    start_date,
    end_date,
    location_nickname,
    output_dir,
    cache_dir,
    acoustic_survey_csv,
    clear_cache,
    show_progress,
    db_path,
):
    """Run FetchEOLoader from the command line."""
    start_dt, end_dt, downloaders, geojson_dict, polygon, location_nickname, default_cache_dir = parse_and_validate_inputs(
        geojson_path=geojson_path,
        location_nickname=location_nickname,
        downloaders=downloader,
        start_date=start_date,
        end_date=end_date,
        output_folder=output_dir,
        acoustic_survey_csv=acoustic_survey_csv,
    )

    downloader_config = {name: True for name in downloaders}
    downloader_kwargs = (
        {"apn_acoustic_survey": {"local_csv_path": acoustic_survey_csv}}
        if acoustic_survey_csv
        else None
    )
    loader = FetchEOLoader(
        downloader_config=downloader_config,
        downloader_kwargs=downloader_kwargs,
        db_path=Path(db_path),
    )

    effective_cache_dir = cache_dir if cache_dir is not None else default_cache_dir

    loader.fetch(
        polygon=polygon,
        time_frame=(start_dt, end_dt),
        location_nickname=location_nickname,
        output_dir=output_dir,
        cache_dir=effective_cache_dir,
        show_progress=show_progress,
        clear_cache=clear_cache,
    )


if __name__ == '__main__':
    main()
