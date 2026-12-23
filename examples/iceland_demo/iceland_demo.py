"""
FetchEO IGARSS 2027 demonstration script: Southwest & South-Central Iceland.

Reads AOI, date range, and downloader configuration from ``iceland_demo_config.yaml``,
executes FetchEOLoader, and prints the resulting DuckDB catalog summary.

Usage:
    python examples/iceland_demo/iceland_demo.py [--config examples/iceland_demo/iceland_demo_config.yaml]
"""

from __future__ import annotations

import argparse
import datetime
import json
import logging
from pathlib import Path

import duckdb
import yaml

from fetcheo.loader import FetchEOLoader

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent / "iceland_demo_config.yaml"


def load_config(config_path: Path) -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def resolve_path(raw: str) -> Path:
    p = Path(raw)
    return p if p.is_absolute() else ROOT_DIR / p


def main() -> None:
    parser = argparse.ArgumentParser(description="Run FetchEO Iceland demo download.")
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help="Path to YAML configuration file.",
    )
    args = parser.parse_args()

    cfg = load_config(args.config)
    location_nickname = cfg["location_nickname"]
    output_dir = resolve_path(cfg["paths"]["output_dir"])
    geojson_path = resolve_path(cfg["paths"]["geojson"])
    db_path = resolve_path(cfg["paths"]["db_path"])

    start_dt = datetime.datetime.strptime(cfg["time_frame"]["start_date"], "%Y-%m-%d")
    end_dt = datetime.datetime.strptime(cfg["time_frame"]["end_date"], "%Y-%m-%d")

    with open(geojson_path, "r", encoding="utf-8") as f:
        geojson = json.load(f)
    polygon = geojson["features"][0]["geometry"]

    downloader_config = {}
    downloader_kwargs = {}
    for name, dl_cfg in cfg["downloaders"].items():
        enabled = bool(dl_cfg.get("enabled", True))
        downloader_config[name] = enabled
        if enabled and dl_cfg.get("kwargs"):
            downloader_kwargs[name] = dict(dl_cfg["kwargs"])

    loader = FetchEOLoader(
        downloader_config=downloader_config,
        downloader_kwargs=downloader_kwargs,
        db_path=db_path,
    )

    reports = loader.fetch(
        polygon=polygon,
        time_frame=(start_dt, end_dt),
        location_nickname=location_nickname,
        output_dir=output_dir,
        show_progress=True,
        clear_cache=cfg.get("clear_cache", False),
    )

    succeeded = sum(1 for r in reports if r.download_successful)
    failed = len(reports) - succeeded
    print(f"\nDownload complete: {succeeded} succeeded, {failed} failed (total {len(reports)}).")

    con = duckdb.connect(str(db_path))
    try:
        rows = con.execute(
            """
            SELECT data_source, variable_name, frequency, acquisition_time,
                   file_name, file_size_bytes, download_status
            FROM geotiff_catalog
            WHERE location_nickname = ?
            ORDER BY data_source, variable_name, acquisition_time
            """,
            [location_nickname],
        ).fetchall()
    finally:
        con.close()

    print(f"\nDuckDB catalog ({db_path}): {len(rows)} rows")
    for row in rows:
        print(" ", row)


if __name__ == "__main__":
    main()
