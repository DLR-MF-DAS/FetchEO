"""
Visualize FetchEO's Iceland demonstration dataset by querying the DuckDB catalog
and reading AOI/path/rendering settings from ``iceland_demo_config.yaml``.

Usage:
    uv run --with seaborn --with matplotlib python examples/iceland_demo/plot_iceland_demo.py
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import rasterio
from rasterio.transform import from_bounds
from rasterio.warp import Resampling, reproject
import seaborn as sns
import yaml

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent / "iceland_demo_config.yaml"


def load_config(config_path: Path) -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def resolve_path(raw: str) -> Path:
    p = Path(raw)
    return p if p.is_absolute() else ROOT_DIR / p


def load_aoi_bounds(geojson_path: Path) -> tuple[float, float, float, float]:
    with open(geojson_path, "r", encoding="utf-8") as f:
        geojson = json.load(f)
    coords = geojson["features"][0]["geometry"]["coordinates"][0]
    lons = [pt[0] for pt in coords]
    lats = [pt[1] for pt in coords]
    return min(lons), max(lons), min(lats), max(lats)


def load_catalog(db_path: Path, location_nickname: str) -> pd.DataFrame:
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        df = con.execute(
            """
            SELECT data_source, variable_name, frequency, acquisition_time,
                   root_dir, file_name, file_size_bytes, download_status, metadata
            FROM geotiff_catalog
            WHERE location_nickname = ? AND download_status = 'success'
            ORDER BY data_source, variable_name, acquisition_time
            """,
            [location_nickname],
        ).df()
    finally:
        con.close()

    df["full_path"] = df.apply(lambda r: Path(r["root_dir"]) / r["file_name"], axis=1)
    return df


def extract_cloud_cover(meta_val) -> float:
    if meta_val is None or (isinstance(meta_val, float) and np.isnan(meta_val)):
        return 100.0
    if isinstance(meta_val, str):
        try:
            meta_val = json.loads(meta_val)
        except Exception:
            return 100.0
    if isinstance(meta_val, dict):
        return float(meta_val.get("eo:cloud_cover", 100.0))
    return 100.0


def build_sentinel2_mosaic(
    s2_df: pd.DataFrame,
    bounds: tuple[float, float, float, float],
    width: int = 1600,
    height: int = 1300,
) -> np.ndarray:
    """
    Reproject and mosaic all Sentinel-2 4-band RGBI tiles into EPSG:4326 over the AOI.
    Paints tiles from highest to lowest cloud cover so the cleanest observations sit on top.
    """
    lon_min, lon_max, lat_min, lat_max = bounds
    s2_sorted = s2_df.copy()
    s2_sorted["cloud_cover"] = s2_sorted["metadata"].apply(extract_cloud_cover)
    s2_sorted = s2_sorted.sort_values("cloud_cover", ascending=False)

    dst_transform = from_bounds(lon_min, lat_min, lon_max, lat_max, width, height)
    mosaic = np.full((4, height, width), np.nan, dtype=np.float32)

    for _, row in s2_sorted.iterrows():
        path = row["full_path"]
        with rasterio.open(path) as src:
            tile_buf = np.zeros((4, height, width), dtype=np.float32)
            for b in range(4):
                reproject(
                    source=rasterio.band(src, b + 1),
                    destination=tile_buf[b],
                    src_transform=src.transform,
                    src_crs=src.crs,
                    src_nodata=0,
                    dst_transform=dst_transform,
                    dst_crs="EPSG:4326",
                    dst_nodata=0,
                    resampling=Resampling.bilinear,
                )
            valid = np.any(tile_buf > 0, axis=0)
            for b in range(4):
                mosaic[b, valid] = tile_buf[b, valid]

    return mosaic


def stretch_rgb(bands_3ch: np.ndarray, clip_max: float = 2500.0, gamma: float = 0.58) -> np.ndarray:
    """
    Sentinel-2 L2A (Element84 COG, scale 1e-4, offset 0) reflectance stretch -> (H, W, 3) in [0, 1].
    """
    img = np.moveaxis(bands_3ch, 0, -1).astype(np.float32)
    valid = ~np.isnan(img).any(axis=-1)
    out = np.full_like(img, 0.94, dtype=np.float32)
    if not valid.any():
        return out

    refl = np.clip(img, 0.0, clip_max) / clip_max
    scaled = np.power(refl, gamma)
    out[valid] = scaled[valid]
    return out


def load_era5_raster(path: Path) -> tuple[np.ndarray, list[float]]:
    with rasterio.open(path) as src:
        arr = src.read(1).astype(np.float32)
        b = src.bounds
        extent = [b.left, b.right, b.bottom, b.top]
    return arr, extent


def style_geo_axes(
    ax: plt.Axes,
    bounds: tuple[float, float, float, float],
    title: str,
    show_xlabel: bool = True,
    show_ylabel: bool = True,
) -> None:
    lon_min, lon_max, lat_min, lat_max = bounds
    geo_aspect = 1.0 / np.cos(np.deg2rad(0.5 * (lat_min + lat_max)))
    ax.set_xlim(lon_min, lon_max)
    ax.set_ylim(lat_min, lat_max)
    ax.set_aspect(geo_aspect)
    ax.set_title(title, fontsize=9.8, fontweight="bold", pad=6)
    ax.set_xlabel("Longitude (°E)" if show_xlabel else "", fontsize=9)
    ax.set_ylabel("Latitude (°N)" if show_ylabel else "", fontsize=9)
    ax.tick_params(labelsize=8)
    sns.despine(ax=ax, top=False, right=False)


def plot_all_layers(
    s2_mosaic: np.ndarray,
    era5_land_layers: dict[str, tuple[np.ndarray, list[float]]],
    era5_sl_layers: dict[str, tuple[np.ndarray, list[float]]],
    bounds: tuple[float, float, float, float],
    date_label: str,
    plot_cfg: dict,
    out_path: Path,
) -> None:
    sns.set_theme(style="ticks", context="paper", font_scale=1.05)

    rgb = stretch_rgb(
        s2_mosaic[[0, 1, 2]],
        clip_max=float(plot_cfg.get("rgb_clip_max", 2500.0)),
        gamma=float(plot_cfg.get("rgb_gamma", 0.58)),
    )
    false_color = stretch_rgb(
        s2_mosaic[[3, 0, 1]],
        clip_max=float(plot_cfg.get("false_color_clip_max", 3800.0)),
        gamma=float(plot_cfg.get("false_color_gamma", 0.65)),
    )

    red = s2_mosaic[0]
    nir = s2_mosaic[3]
    with np.errstate(divide="ignore", invalid="ignore"):
        ndvi = np.where((nir + red) > 0, (nir - red) / (nir + red), np.nan)

    lon_min, lon_max, lat_min, lat_max = bounds
    s2_extent = [lon_min, lon_max, lat_min, lat_max]

    has_sl = all(k in era5_sl_layers for k in ("ssrd", "tcc", "tp"))
    nrows = 3 if has_sl else 2
    fig, axes = plt.subplots(nrows, 3, figsize=(14.4, 4.15 * nrows), constrained_layout=True)

    # Row 1: Sentinel-2 L2A (100 m)
    axes[0, 0].imshow(rgb, extent=s2_extent, origin="upper")
    style_geo_axes(axes[0, 0], bounds, "(a) Sentinel-2 True-Color RGB (100 m)", show_xlabel=False)

    axes[0, 1].imshow(false_color, extent=s2_extent, origin="upper")
    style_geo_axes(
        axes[0, 1],
        bounds,
        "(b) Sentinel-2 False-Color NIR (B8/B4/B3)",
        show_xlabel=False,
        show_ylabel=False,
    )

    cmap_ndvi = sns.color_palette("YlGn", as_cmap=True).copy()
    cmap_ndvi.set_bad("#e8ecef")
    im_ndvi = axes[0, 2].imshow(ndvi, extent=s2_extent, origin="upper", cmap=cmap_ndvi, vmin=-0.1, vmax=0.8)
    style_geo_axes(axes[0, 2], bounds, "(c) Sentinel-2 NDVI (100 m)", show_xlabel=False, show_ylabel=False)
    cb_ndvi = fig.colorbar(im_ndvi, ax=axes[0, 2], fraction=0.046, pad=0.03)
    cb_ndvi.set_label("NDVI", fontsize=8.5)
    cb_ndvi.ax.tick_params(labelsize=8)

    # Row 2: ERA5-Land Daily (0.1 deg)
    row2_xlabel = not has_sl
    t2m_c = era5_land_layers["t2m"][0] - 273.15
    cmap_t2m = sns.color_palette("coolwarm", as_cmap=True).copy()
    cmap_t2m.set_bad("#e8ecef")
    im_t2m = axes[1, 0].imshow(
        t2m_c, extent=era5_land_layers["t2m"][1], origin="upper", cmap=cmap_t2m, interpolation="nearest"
    )
    style_geo_axes(axes[1, 0], bounds, "(d) ERA5-Land 2-m Temperature (0.1°)", show_xlabel=row2_xlabel)
    cb_t2m = fig.colorbar(im_t2m, ax=axes[1, 0], fraction=0.046, pad=0.03)
    cb_t2m.set_label("t2m (°C)", fontsize=8.5)
    cb_t2m.ax.tick_params(labelsize=8)

    d2m_c = era5_land_layers["d2m"][0] - 273.15
    cmap_d2m = sns.color_palette("vlag", as_cmap=True).copy()
    cmap_d2m.set_bad("#e8ecef")
    im_d2m = axes[1, 1].imshow(
        d2m_c, extent=era5_land_layers["d2m"][1], origin="upper", cmap=cmap_d2m, interpolation="nearest"
    )
    style_geo_axes(
        axes[1, 1], bounds, "(e) ERA5-Land 2-m Dewpoint (0.1°)", show_xlabel=row2_xlabel, show_ylabel=False
    )
    cb_d2m = fig.colorbar(im_d2m, ax=axes[1, 1], fraction=0.046, pad=0.03)
    cb_d2m.set_label("d2m (°C)", fontsize=8.5)
    cb_d2m.ax.tick_params(labelsize=8)

    swvl1 = era5_land_layers["swvl1"][0]
    cmap_swvl = sns.color_palette("mako_r", as_cmap=True).copy()
    cmap_swvl.set_bad("#e8ecef")
    im_swvl = axes[1, 2].imshow(
        swvl1, extent=era5_land_layers["swvl1"][1], origin="upper", cmap=cmap_swvl, interpolation="nearest"
    )
    style_geo_axes(
        axes[1, 2], bounds, "(f) ERA5-Land Topsoil Moisture (0.1°)", show_xlabel=row2_xlabel, show_ylabel=False
    )
    cb_swvl = fig.colorbar(im_swvl, ax=axes[1, 2], fraction=0.046, pad=0.03)
    cb_swvl.set_label("swvl1 (m³/m³)", fontsize=8.5)
    cb_swvl.ax.tick_params(labelsize=8)

    # Row 3: ERA5 Single Levels Daily (0.25 deg)
    if has_sl:
        ssrd_mj = era5_sl_layers["ssrd"][0] / 1e6  # J/m^2 -> MJ/m^2
        cmap_ssrd = sns.color_palette("flare_r", as_cmap=True).copy()
        im_ssrd = axes[2, 0].imshow(
            ssrd_mj, extent=era5_sl_layers["ssrd"][1], origin="upper", cmap=cmap_ssrd, interpolation="nearest"
        )
        style_geo_axes(axes[2, 0], bounds, "(g) ERA5 Surface Solar Radiation (0.25°)")
        cb_ssrd = fig.colorbar(im_ssrd, ax=axes[2, 0], fraction=0.046, pad=0.03)
        cb_ssrd.set_label("ssrd (MJ/m²)", fontsize=8.5)
        cb_ssrd.ax.tick_params(labelsize=8)

        tcc_pct = era5_sl_layers["tcc"][0] * 100.0  # 0..1 -> %
        cmap_tcc = sns.color_palette("Greys", as_cmap=True).copy()
        im_tcc = axes[2, 1].imshow(
            tcc_pct,
            extent=era5_sl_layers["tcc"][1],
            origin="upper",
            cmap=cmap_tcc,
            vmin=0.0,
            vmax=100.0,
            interpolation="nearest",
        )
        style_geo_axes(axes[2, 1], bounds, "(h) ERA5 Total Cloud Cover (0.25°)", show_ylabel=False)
        cb_tcc = fig.colorbar(im_tcc, ax=axes[2, 1], fraction=0.046, pad=0.03)
        cb_tcc.set_label("tcc (%)", fontsize=8.5)
        cb_tcc.ax.tick_params(labelsize=8)

        tp_mm = era5_sl_layers["tp"][0] * 1000.0  # m -> mm
        cmap_tp = sns.color_palette("Blues", as_cmap=True).copy()
        im_tp = axes[2, 2].imshow(
            tp_mm, extent=era5_sl_layers["tp"][1], origin="upper", cmap=cmap_tp, interpolation="nearest"
        )
        style_geo_axes(axes[2, 2], bounds, "(i) ERA5 Total Precipitation (0.25°)", show_ylabel=False)
        cb_tp = fig.colorbar(im_tp, ax=axes[2, 2], fraction=0.046, pad=0.03)
        cb_tp.set_label("tp (mm)", fontsize=8.5)
        cb_tp.ax.tick_params(labelsize=8)

    fig.suptitle(
        f"FetchEO Multi-Source Demo: Southwest & South-Central Iceland ({date_label})\n"
        "Sentinel-2 L2A RGBI (100 m), ERA5-Land (0.1°), & ERA5 Single Levels (0.25°)",
        fontsize=12.5,
        fontweight="bold",
    )

    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=int(plot_cfg.get("dpi", 300)), bbox_inches="tight", facecolor="white")
    fig.savefig(out_path.with_suffix(".pdf"), bbox_inches="tight", facecolor="white")
    plt.close(fig)


def plot_overlap_with_catalog(
    s2_mosaic: np.ndarray,
    era5_layers: dict[str, tuple[np.ndarray, list[float]]],
    catalog_df: pd.DataFrame,
    bounds: tuple[float, float, float, float],
    location_nickname: str,
    db_name: str,
    plot_cfg: dict,
    out_path: Path,
) -> None:
    """Compact 2-panel side-by-side + DuckDB catalog excerpt suitable for IGARSS Figure 2."""
    sns.set_theme(style="ticks", context="paper", font_scale=1.05)

    rgb = stretch_rgb(
        s2_mosaic[[0, 1, 2]],
        clip_max=float(plot_cfg.get("rgb_clip_max", 2500.0)),
        gamma=float(plot_cfg.get("rgb_gamma", 0.58)),
    )
    lon_min, lon_max, lat_min, lat_max = bounds
    s2_extent = [lon_min, lon_max, lat_min, lat_max]

    t2m_c = era5_layers["t2m"][0] - 273.15
    era5_extent = era5_layers["t2m"][1]

    fig = plt.figure(figsize=(11.2, 6.2), constrained_layout=True)
    gs = fig.add_gridspec(2, 2, height_ratios=[3.3, 1.35], hspace=0.14)

    ax_s2 = fig.add_subplot(gs[0, 0])
    ax_era5 = fig.add_subplot(gs[0, 1])
    ax_tbl = fig.add_subplot(gs[1, :])

    ax_s2.imshow(rgb, extent=s2_extent, origin="upper")
    for x in np.arange(lon_min, lon_max + 0.05, 0.2):
        ax_s2.axvline(x, color="white", linewidth=0.3, alpha=0.25)
    for y in np.arange(lat_min, lat_max + 0.05, 0.2):
        ax_s2.axhline(y, color="white", linewidth=0.3, alpha=0.25)
    n_s2 = int((catalog_df["data_source"] == "S2").sum())
    style_geo_axes(ax_s2, bounds, f"(a) Sentinel-2 L2A RGBI (100 m, {n_s2} MGRS tiles)")

    cmap_t2m = sns.color_palette("coolwarm", as_cmap=True).copy()
    cmap_t2m.set_bad("#e8ecef")
    im = ax_era5.imshow(t2m_c, extent=era5_extent, origin="upper", cmap=cmap_t2m, interpolation="nearest")
    style_geo_axes(ax_era5, bounds, "(b) ERA5-Land Daily 2-m Air Temperature (0.1°)", show_ylabel=False)
    cb = fig.colorbar(im, ax=ax_era5, fraction=0.046, pad=0.03)
    cb.set_label("2-m Temperature (°C)", fontsize=8.5)
    cb.ax.tick_params(labelsize=8)

    ax_tbl.axis("off")
    sample_s2 = catalog_df[catalog_df["data_source"] == "S2"].head(2)
    sample_era5 = catalog_df[catalog_df["data_source"] == "era5_land"].head(3)
    sample_df = pd.concat([sample_s2, sample_era5], ignore_index=True)

    table_rows = []
    for _, r in sample_df.iterrows():
        size_kb = (
            f"{r['file_size_bytes'] / 1024:.1f} KB"
            if r["file_size_bytes"] < 1024 * 1024
            else f"{r['file_size_bytes'] / (1024**2):.2f} MB"
        )
        table_rows.append(
            [
                r["data_source"],
                r["variable_name"],
                r["frequency"],
                str(r["acquisition_time"])[:19],
                r["file_name"],
                size_kb,
                r["download_status"],
            ]
        )

    col_labels = ["data_source", "variable_name", "freq", "acquisition_time", "file_name", "size", "status"]
    col_widths = [0.08, 0.21, 0.055, 0.135, 0.39, 0.065, 0.065]

    ax_tbl.set_title(
        f"(c) Excerpt from embedded DuckDB catalogue ({db_name} — {len(catalog_df)} rows indexed for '{location_nickname}')",
        fontsize=9.5,
        fontweight="bold",
        loc="left",
        pad=10,
    )
    tbl = ax_tbl.table(
        cellText=table_rows,
        colLabels=col_labels,
        colWidths=col_widths,
        loc="center",
        cellLoc="left",
    )
    tbl.auto_set_font_size(False)
    tbl.set_fontsize(6.8)
    tbl.scale(1.0, 1.38)

    for (r_idx, c_idx), cell in tbl.get_celld().items():
        cell.set_edgecolor("#cbd5e1")
        cell.set_linewidth(0.5)
        if r_idx == 0:
            cell.set_facecolor("#1e293b")
            cell.set_text_props(color="white", fontweight="bold")
        elif r_idx % 2 == 1:
            cell.set_facecolor("#f8fafc")
        else:
            cell.set_facecolor("white")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=int(plot_cfg.get("dpi", 300)), bbox_inches="tight", facecolor="white")
    fig.savefig(out_path.with_suffix(".pdf"), bbox_inches="tight", facecolor="white")
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description="Plot FetchEO Iceland demo dataset.")
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help="Path to YAML configuration file.",
    )
    args = parser.parse_args()

    cfg = load_config(args.config)
    location_nickname = cfg["location_nickname"]
    geojson_path = resolve_path(cfg["paths"]["geojson"])
    db_path = resolve_path(cfg["paths"]["db_path"])
    fig_dir = resolve_path(cfg["paths"]["figures_dir"])
    plot_cfg = cfg.get("plotting", {})

    bounds = load_aoi_bounds(geojson_path)
    date_label = cfg["time_frame"]["start_date"]

    catalog_df = load_catalog(db_path, location_nickname)
    start_date = pd.Timestamp(cfg["time_frame"]["start_date"])
    end_date = pd.Timestamp(cfg["time_frame"]["end_date"]) + pd.Timedelta(days=1)
    catalog_df = catalog_df[
        (catalog_df["acquisition_time"] >= start_date)
        & (catalog_df["acquisition_time"] < end_date)
    ].copy()
    print(f"Loaded {len(catalog_df)} successful records from {db_path}")

    s2_df = catalog_df[catalog_df["data_source"] == "S2"]
    era5_land_df = catalog_df[catalog_df["data_source"] == "era5_land"]
    era5_sl_df = catalog_df[catalog_df["data_source"] == "era5_single_levels"]

    print(f"Mosaicking {len(s2_df)} Sentinel-2 RGBI tiles onto EPSG:4326...")
    s2_mosaic = build_sentinel2_mosaic(
        s2_df,
        bounds=bounds,
        width=int(plot_cfg.get("mosaic_width", 1600)),
        height=int(plot_cfg.get("mosaic_height", 1300)),
    )

    era5_land_layers = {
        row["variable_name"]: load_era5_raster(row["full_path"])
        for _, row in era5_land_df.iterrows()
    }
    era5_sl_layers = {
        row["variable_name"]: load_era5_raster(row["full_path"])
        for _, row in era5_sl_df.iterrows()
    }

    all_layers_path = fig_dir / "iceland_all_layers.png"
    overlap_path = fig_dir / "iceland_overlap_figure.png"

    plot_all_layers(
        s2_mosaic, era5_land_layers, era5_sl_layers, bounds, date_label, plot_cfg, all_layers_path
    )
    print(f"Saved: {all_layers_path}")

    plot_overlap_with_catalog(
        s2_mosaic,
        era5_land_layers,
        catalog_df,
        bounds,
        location_nickname,
        db_path.name,
        plot_cfg,
        overlap_path,
    )
    print(f"Saved: {overlap_path}")


if __name__ == "__main__":
    main()
