"""
Generate Figure 1 for the IGARSS 2027 FetchEO abstract:
Left-to-right practitioner workflow with heterogeneous data sources feeding
into FetchEO from below.

Usage:
    uv run --with seaborn --with matplotlib python scripts/plot_architecture_fig1.py
"""

from __future__ import annotations

from pathlib import Path

from matplotlib.patches import Ellipse, FancyArrowPatch, FancyBboxPatch, Polygon, Rectangle
import matplotlib.pyplot as plt
import seaborn as sns

ROOT_DIR = Path(__file__).resolve().parent.parent
FIG_DIR = ROOT_DIR / "data" / "iceland_demo" / "figures"


def add_pill(
    ax: plt.Axes,
    x: float,
    y: float,
    w: float,
    h: float,
    *,
    facecolor: str,
    edgecolor: str,
    linewidth: float = 1.2,
    linestyle: str = "-",
    radius: float = 0.018,
    zorder: int = 2,
) -> None:
    ax.add_patch(
        FancyBboxPatch(
            (x, y),
            w,
            h,
            boxstyle=f"round,pad=0.0,rounding_size={radius}",
            facecolor=facecolor,
            edgecolor=edgecolor,
            linewidth=linewidth,
            linestyle=linestyle,
            zorder=zorder,
        )
    )


def add_arrow(
    ax: plt.Axes,
    start: tuple[float, float],
    end: tuple[float, float],
    *,
    color: str = "#64748b",
    lw: float = 1.6,
    linestyle: str = "-",
    rad: float = 0.0,
    zorder: int = 4,
) -> None:
    ax.add_patch(
        FancyArrowPatch(
            start,
            end,
            arrowstyle="-|>,head_length=6.0,head_width=3.6",
            connectionstyle=f"arc3,rad={rad}",
            color=color,
            linewidth=lw,
            linestyle=linestyle,
            zorder=zorder,
        )
    )


def draw_raster_stack_icon(ax: plt.Axes, cx: float, cy: float, w: float = 0.060, h: float = 0.042) -> None:
    """Draw a crisp 3-layer vertically stacked isometric raster grid icon."""
    colors = [("#bae6fd", "#0284c7"), ("#7dd3fc", "#0284c7"), ("#e0f2fe", "#0369a1")]
    offsets = [(0.0, -0.032), (0.0, -0.016), (0.0, 0.0)]
    for idx, ((dx, dy), (fc, ec)) in enumerate(zip(offsets, colors)):
        x0 = cx - w / 2 + dx
        y0 = cy - h / 2 + dy
        pts = [
            (x0, y0 + h * 0.50),
            (x0 + w * 0.50, y0 + h),
            (x0 + w, y0 + h * 0.50),
            (x0 + w * 0.50, y0),
        ]
        ax.add_patch(Polygon(pts, closed=True, facecolor=fc, edgecolor=ec, linewidth=1.1, zorder=5 + idx))
    x0 = cx - w / 2
    y0 = cy - h / 2
    p0 = (x0, y0 + h * 0.50)
    p1 = (x0 + w * 0.50, y0 + h)
    p2 = (x0 + w, y0 + h * 0.50)
    p3 = (x0 + w * 0.50, y0)
    mid_01 = ((p0[0] + p1[0]) / 2, (p0[1] + p1[1]) / 2)
    mid_32 = ((p3[0] + p2[0]) / 2, (p3[1] + p2[1]) / 2)
    mid_03 = ((p0[0] + p3[0]) / 2, (p0[1] + p3[1]) / 2)
    mid_12 = ((p1[0] + p2[0]) / 2, (p1[1] + p2[1]) / 2)
    ax.plot([mid_01[0], mid_32[0]], [mid_01[1], mid_32[1]], color="#0369a1", lw=0.75, alpha=0.7, zorder=9)
    ax.plot([mid_03[0], mid_12[0]], [mid_03[1], mid_12[1]], color="#0369a1", lw=0.75, alpha=0.7, zorder=9)


def draw_database_icon(ax: plt.Axes, cx: float, cy: float, w: float = 0.042, h: float = 0.082) -> None:
    """Draw a crisp 3D database cylinder icon for DuckDB."""
    eh = h * 0.26
    body_h = h - eh
    y_bot = cy - body_h / 2
    y_top = cy + body_h / 2

    ax.add_patch(Ellipse((cx, y_bot), w, eh, facecolor="#fde68a", edgecolor="#b45309", linewidth=1.2, zorder=5))
    ax.add_patch(Rectangle((cx - w / 2, y_bot), w, body_h, facecolor="#fef3c7", edgecolor="none", zorder=6))
    ax.plot([cx - w / 2, cx - w / 2], [y_bot, y_top], color="#b45309", lw=1.2, zorder=7)
    ax.plot([cx + w / 2, cx + w / 2], [y_bot, y_top], color="#b45309", lw=1.2, zorder=7)
    ax.add_patch(
        Ellipse((cx, cy), w, eh * 0.85, facecolor="none", edgecolor="#d97706", linewidth=0.85, zorder=7)
    )
    ax.add_patch(Ellipse((cx, y_top), w, eh, facecolor="#fbbf24", edgecolor="#b45309", linewidth=1.2, zorder=8))


def build_figure(out_stem: Path) -> None:
    sns.set_theme(style="white", context="paper")
    plt.rcParams["font.family"] = "DejaVu Sans"

    fig, ax = plt.subplots(figsize=(12.4, 4.9))
    ax.set_xlim(0.0, 1.0)
    ax.set_ylim(0.0, 1.0)
    ax.axis("off")

    # ------------------------------------------------------------------
    # MAIN LEFT-TO-RIGHT FLOW (Upper Band: y = 0.36 .. 0.94)
    # ------------------------------------------------------------------
    spine_mid_y = 0.64

    # 1. Left: Single Request
    req_x, req_w, req_h = 0.030, 0.195, 0.320
    req_y = spine_mid_y - req_h / 2
    add_pill(ax, req_x, req_y, req_w, req_h, facecolor="#1e3a8a", edgecolor="#1e3a8a", linewidth=1.0, radius=0.020, zorder=3)
    ax.text(req_x + req_w / 2, req_y + req_h - 0.055, "Single Request", ha="center", va="center", fontsize=9.4, fontweight="bold", color="white", zorder=4)
    ax.text(req_x + req_w / 2, req_y + req_h - 0.102, "(CLI / Python)", ha="center", va="center", fontsize=7.6, style="italic", color="#bfdbfe", zorder=4)
    ax.plot([req_x + 0.022, req_x + req_w - 0.022], [req_y + req_h - 0.132, req_y + req_h - 0.132], color="#60a5fa", lw=0.8, alpha=0.6, zorder=4)
    ax.text(
        req_x + req_w / 2,
        req_y + 0.092,
        "GeoJSON AOI\nTime Range\nDownloader Configuration",
        ha="center",
        va="center",
        fontsize=8.0,
        color="#eff6ff",
        linespacing=1.55,
        zorder=4,
    )

    # 2. Center: FetchEO Hub (centralised at x = 0.44)
    hub_x, hub_y, hub_w, hub_h = 0.315, 0.365, 0.250, 0.550
    add_pill(ax, hub_x, hub_y, hub_w, hub_h, facecolor="#f8fafc", edgecolor="#0f766e", linewidth=1.8, radius=0.024, zorder=2)

    add_pill(ax, hub_x + 0.022, hub_y + hub_h - 0.095, hub_w - 0.044, 0.075, facecolor="#0f766e", edgecolor="#0f766e", radius=0.014, zorder=3)
    ax.text(hub_x + hub_w / 2, hub_y + hub_h - 0.057, "FetchEO", ha="center", va="center", fontsize=11.0, fontweight="bold", color="white", zorder=4)

    ax.text(
        hub_x + hub_w / 2,
        hub_y + hub_h - 0.130,
        "FetchEOLoader",
        ha="center",
        va="center",
        fontsize=8.2,
        fontweight="bold",
        color="#115e59",
        zorder=4,
    )

    step_pills = [
        ("Fetch & Subset", "Multi-API ingestion", 0.660),
        ("Standardise", "CRS, clip, resample, GeoTIFF", 0.530),
        ("Validate & Log", "Readability + download reports", 0.400),
    ]
    for idx, (st_title, st_sub, sy) in enumerate(step_pills):
        add_pill(ax, hub_x + 0.022, sy, hub_w - 0.044, 0.090, facecolor="white", edgecolor="#99f6e4", linewidth=1.0, radius=0.012, zorder=3)
        ax.text(hub_x + hub_w / 2, sy + 0.060, st_title, ha="center", va="center", fontsize=8.4, fontweight="bold", color="#0f172a", zorder=4)
        ax.text(hub_x + hub_w / 2, sy + 0.025, st_sub, ha="center", va="center", fontsize=7.1, color="#475569", zorder=4)
        if idx < 2:
            add_arrow(ax, (hub_x + hub_w / 2, sy - 0.004), (hub_x + hub_w / 2, sy - 0.036), color="#0d9488", lw=1.35)

    # 3. Right: Two Simple Local Outputs
    out_x, out_w = 0.615, 0.205
    ax.text(out_x + out_w / 2, 0.960, "Two Simple Local Outputs", ha="center", va="center", fontsize=9.0, fontweight="bold", color="#334155")

    o1_y, o1_h = 0.665, 0.250
    add_pill(ax, out_x, o1_y, out_w, o1_h, facecolor="#f0f9ff", edgecolor="#0284c7", linewidth=1.4, radius=0.018, zorder=2)
    draw_raster_stack_icon(ax, out_x + out_w / 2, o1_y + 0.195)
    ax.text(out_x + out_w / 2, o1_y + 0.098, "Standardised GeoTIFFs", ha="center", va="center", fontsize=8.5, fontweight="bold", color="#0c4a6e", zorder=4)
    ax.text(
        out_x + out_w / 2,
        o1_y + 0.042,
        "Consistent layout,\nmetadata & nodata",
        ha="center",
        va="center",
        fontsize=7.1,
        color="#334155",
        linespacing=1.28,
        zorder=4,
    )

    o2_y, o2_h = 0.365, 0.255
    add_pill(ax, out_x, o2_y, out_w, o2_h, facecolor="#fffbeb", edgecolor="#d97706", linewidth=1.4, radius=0.018, zorder=2)
    draw_database_icon(ax, out_x + out_w / 2, o2_y + 0.190)
    ax.text(out_x + out_w / 2, o2_y + 0.098, "Local DuckDB Database", ha="center", va="center", fontsize=8.5, fontweight="bold", color="#78350f", zorder=4)
    ax.text(
        out_x + out_w / 2,
        o2_y + 0.042,
        "Zero-setup (*.duckdb)\nFast Querying via SQL/Pandas",
        ha="center",
        va="center",
        fontsize=7.1,
        color="#78350f",
        linespacing=1.28,
        zorder=4,
    )

    # 4. Far Right: Multi-Modal ML & Analysis
    ml_x, ml_w, ml_h = 0.855, 0.138, 0.295
    ml_y = spine_mid_y - ml_h / 2
    add_pill(ax, ml_x, ml_y, ml_w, ml_h, facecolor="#0f172a", edgecolor="#0f172a", linewidth=1.0, radius=0.018, zorder=2)
    ax.text(
        ml_x + ml_w / 2,
        ml_y + ml_h / 2,
        "Multi-Modal,\nTime-Series Data\nReady for\nAnalysis &\nML Pipelines",
        ha="center",
        va="center",
        fontsize=8.2,
        fontweight="bold",
        color="white",
        linespacing=1.34,
        zorder=4,
    )

    # ------------------------------------------------------------------
    # BOTTOM ROW: Heterogeneous Sources symmetrically centered under FetchEO
    # ------------------------------------------------------------------
    src_y, src_h = 0.075, 0.145
    src_w = 0.180
    gap = 0.020
    total_src_w = 4 * src_w + 3 * gap
    start_x = (hub_x + hub_w / 2) - total_src_w / 2

    sources = [
        ("Satellite EO", "STAC · EODAG · openEO", "#eff6ff", "#3b82f6"),
        ("Climate Reanalysis", "Copernicus CDS · NetCDF", "#fff7ed", "#ea580c"),
        ("Ocean & Marine", "CMEMS · 4D Grids", "#eef2ff", "#4f46e5"),
        ("In-Situ", "Zenodo · Survey Measurements", "#faf5ff", "#9333ea"),
    ]

    ax.text(
        start_x + total_src_w / 2,
        0.025,
        "Heterogeneous Data Sources and APIs Standardised into FetchEO Downloaders",
        ha="center",
        va="center",
        fontsize=8.6,
        fontweight="bold",
        color="#475569",
    )

    target_xs = [hub_x + 0.042, hub_x + 0.097, hub_x + 0.153, hub_x + 0.208]
    rads = [-0.14, -0.05, 0.05, 0.14]

    for idx, ((title, sub, bg, ec), tx, rad) in enumerate(zip(sources, target_xs, rads)):
        sx = start_x + idx * (src_w + gap)
        add_pill(ax, sx, src_y, src_w, src_h, facecolor=bg, edgecolor=ec, linewidth=1.2, radius=0.015, zorder=2)
        ax.text(sx + src_w / 2, src_y + 0.095, title, ha="center", va="center", fontsize=8.3, fontweight="bold", color="#0f172a", zorder=3)
        ax.text(sx + src_w / 2, src_y + 0.044, sub, ha="center", va="center", fontsize=6.9, color="#475569", zorder=3)
        add_arrow(
            ax,
            (sx + src_w / 2, src_y + src_h + 0.006),
            (tx, hub_y - 0.006),
            color=ec,
            lw=1.55,
            rad=rad,
        )

    # ------------------------------------------------------------------
    # MAIN HORIZONTAL ARROWS (Left -> Right)
    # ------------------------------------------------------------------
    # Single Request -> FetchEO
    add_arrow(ax, (req_x + req_w + 0.006, spine_mid_y), (hub_x - 0.006, spine_mid_y), color="#1e3a8a", lw=2.1)

    # FetchEO -> Two Local Outputs
    add_arrow(ax, (hub_x + hub_w + 0.006, 0.74), (out_x - 0.006, o1_y + o1_h / 2), color="#0284c7", lw=1.9, rad=-0.06)
    add_arrow(ax, (hub_x + hub_w + 0.006, 0.52), (out_x - 0.006, o2_y + o2_h / 2), color="#d97706", lw=1.9, rad=0.06)

    # Dashed link between GeoTIFFs and DuckDB
    add_arrow(
        ax,
        (out_x + out_w / 2, o1_y - 0.004),
        (out_x + out_w / 2, o2_y + o2_h + 0.004),
        color="#64748b",
        lw=1.2,
        linestyle="--",
    )

    # Outputs -> Downstream ML & Analysis
    add_arrow(ax, (out_x + out_w + 0.006, o1_y + o1_h / 2), (ml_x - 0.006, ml_y + ml_h * 0.68), color="#334155", lw=1.8, rad=-0.08)
    add_arrow(ax, (out_x + out_w + 0.006, o2_y + o2_h / 2), (ml_x - 0.006, ml_y + ml_h * 0.32), color="#334155", lw=1.8, rad=0.08)

    out_stem.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_stem.with_suffix(".png"), dpi=300, bbox_inches="tight", facecolor="white")
    fig.savefig(out_stem.with_suffix(".pdf"), bbox_inches="tight", facecolor="white")
    fig.savefig(out_stem.with_suffix(".svg"), bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print(f"Saved: {out_stem.with_suffix('.png')}, .pdf, .svg")


if __name__ == "__main__":
    build_figure(FIG_DIR / "fetcheo_architecture_fig1")
