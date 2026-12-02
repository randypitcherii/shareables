"""Render dataviz-compliant publication-grade PNG charts from sweep `results.json`.

Palette validated with `dataviz/scripts/validate_palette.js` on `#FFFFFF`:
  - Categorical model hues: #B45309, #BE185D, #7E22CE, #0E7490, #4D7C0F, #1E3A8A
    (all contrast >= 4.99:1, all pairwise OKLab ΔE >= 14.4)
  - Pass / Fail status: #1F7A4D (5.32:1), #B42318 (6.57:1, ΔE 26.4)

Visual encodings (never color alone):
  - Identity: validated hue + provider shape (Anthropic = circle, OpenAI = square) + direct label
  - Data layer: hollow / hatched = Raw system.* tables; filled / solid = dbt Metric View
  - Pass / Fail matrix: fill color + explicit ✓ / ✗ symbol

Usage:
    uv run --extra eval python -m evals.metric_views_spend.charts \
        --results path/to/results.json --output-dir path/to/charts
"""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402
from matplotlib.patches import Patch, Rectangle  # noqa: E402
from matplotlib.ticker import FuncFormatter  # noqa: E402

from .pricing import display_name_for_model, provider_for_model
from .sweep import annotate_pareto_flags

DPI = 220

# Validated high-contrast, OKLab-separated palette on #FFFFFF.
MODEL_PALETTE: tuple[str, ...] = (
    "#B45309",  # amber
    "#BE185D",  # magenta
    "#7E22CE",  # violet
    "#0E7490",  # teal
    "#4D7C0F",  # olive
    "#1E3A8A",  # navy
)
PASS_COLOR = "#1F7A4D"
FAIL_COLOR = "#B42318"
FAIL_BG = "#FBE4E1"
INK = "#1F2937"
MUTED = "#4B5563"
GRID = "#E5E7EB"
MODES = ("raw_system_tables", "metric_views")


def _configure_style() -> None:
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 11,
            "axes.edgecolor": "#9CA3AF",
            "axes.labelcolor": INK,
            "xtick.color": MUTED,
            "ytick.color": MUTED,
            "text.color": INK,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "figure.facecolor": "white",
            "axes.facecolor": "white",
        }
    )


def _model_meta(results: dict[str, Any]) -> tuple[list[str], dict[str, str], dict[str, str], dict[str, str]]:
    models = list(results.get("models", {}).keys())
    colors = {m: MODEL_PALETTE[i % len(MODEL_PALETTE)] for i, m in enumerate(models)}
    short = {
        m: results["models"][m].get("display_name") or display_name_for_model(m)
        for m in models
    }
    markers = {
        m: ("o" if (results["models"][m].get("provider") or provider_for_model(m)) == "anthropic" else "s")
        for m in models
    }
    return models, colors, short, markers


def _summary(results: dict[str, Any], model: str, mode: str) -> dict[str, Any]:
    return results["models"][model]["runs"][mode]["summary"]


def _header(fig: plt.Figure, title: str, subtitle: str) -> None:
    fig.text(0.035, 0.968, title, fontsize=16.5, fontweight="bold", va="top", ha="left", parse_math=False)
    fig.text(
        0.035,
        0.924,
        subtitle,
        fontsize=11.0,
        color=MUTED,
        va="top",
        ha="left",
        linespacing=1.4,
        parse_math=False,
    )


def _base_footer_text(results: dict[str, Any], *, public_safe: bool) -> str:
    window = results.get("window", {})
    n_q = results.get("question_count", 12)
    api_mode = results.get("api_mode", "responses")
    api_desc = "Databricks Unity Gateway (Responses API)" if api_mode == "responses" else "Databricks Serving Endpoints (Chat API)"
    if public_safe:
        line1 = (
            f"Source: MLflow GenAI eval via {api_desc} · {n_q} FinOps spend questions · "
            f"7-day billing window ({window.get('start', '')}..{window.get('end', '')}) · dbt metric view billing_usage_metrics."
        )
    else:
        mv = results.get("metric_view", "billing_usage_metrics")
        exp = results.get("experiment_id", "")
        exp_part = f"MLflow experiment {exp} · " if exp else ""
        line1 = (
            f"Source: {exp_part}{api_desc} · {n_q} FinOps spend questions · "
            f"window {window.get('start', '')}..{window.get('end', '')} · metric view {mv}."
        )
    line2 = (
        "Cost = exact prompt + completion tokens per trace × Databricks Standard Pay-Per-Token list price ($0.07/DBU). "
        "Models evaluated sequentially against one SQL warehouse."
    )
    return f"{line1}\n{line2}"


def _footer(fig: plt.Figure, results: dict[str, Any], *, public_safe: bool, extra: str = "") -> None:
    base = _base_footer_text(results, public_safe=public_safe)
    txt = f"{extra}\n{base}" if extra else base
    fig.text(
        0.035,
        0.018,
        txt,
        fontsize=8.3,
        color=MUTED,
        va="bottom",
        ha="left",
        linespacing=1.45,
        parse_math=False,
    )


def _pareto_points(
    results: dict[str, Any],
    models: list[str],
    xkey: str,
) -> list[tuple[float, float, str, str]]:
    flag_key = "pareto_cost" if xkey == "mean_cost_usd" else "pareto_latency"
    pts: list[tuple[float, float, str, str]] = []
    for m in models:
        for mode in MODES:
            s = _summary(results, m, mode)
            if s.get(flag_key):
                pts.append((float(s[xkey]), float(s["accuracy"]) * 100.0, m, mode))
    return sorted(pts)


def _draw_frontier(ax: plt.Axes, pts: list[tuple[float, float, str, str]], xmax: float) -> None:
    if not pts:
        return
    xs: list[float] = []
    ys: list[float] = []
    for i, (x, y, *_) in enumerate(pts):
        if i == 0:
            xs.append(x)
            ys.append(y)
        else:
            xs.extend([x, x])
            ys.extend([ys[-1], y])
    xs.append(xmax)
    ys.append(ys[-1])
    ax.plot(xs, ys, color="#6B7280", lw=1.6, ls=(0, (5, 3)), zorder=1)
    ax.fill_between(xs, ys, 0, color="#F3F4F6", zorder=0)


def _auto_label_offsets(
    points: list[tuple[str, str, float, float]],
    short: dict[str, str],
    *,
    log_x: bool,
    x_bounds: tuple[float, float],
    y_bounds: tuple[float, float],
) -> dict[tuple[str, str], tuple[int, int, str]]:
    """Compute non-overlapping label offsets using approximate text bounding boxes."""
    if not points:
        return {}
    xmin_t = math.log10(max(x_bounds[0], 1e-6)) if log_x else x_bounds[0]
    xmax_t = math.log10(max(x_bounds[1], 1e-6)) if log_x else x_bounds[1]
    x_span = max(xmax_t - xmin_t, 1e-6)
    ymin_t, ymax_t = y_bounds
    y_span = max(ymax_t - ymin_t, 1.0)

    # Convert plot data coordinate to normalized axes fraction [0..1] x [0..1].
    def _norm(x: float, y: float) -> tuple[float, float]:
        xt = math.log10(max(x, 1e-6)) if log_x else x
        return (xt - xmin_t) / x_span, (y - ymin_t) / y_span

    # Approximate plot canvas dimensions in points (13in * 0.90 * 72 ≈ 842pt, 8.2in * 0.62 * 72 ≈ 366pt).
    canvas_w_pt = 840.0
    canvas_h_pt = 365.0

    # Store point circles as small obstacle boxes so labels never sit on top of markers.
    point_boxes: list[tuple[float, float, float, float]] = []
    for _m, _mode, x, y in points:
        px, py = _norm(x, y)
        point_boxes.append((px - 0.015, py - 0.024, px + 0.015, py + 0.024))

    # Rich fan-out candidates (dx_pt, dy_pt, ha) covering tight clusters cleanly.
    candidates: list[tuple[int, int, str]] = [
        (0, 16, "center"),
        (12, 12, "left"),
        (-12, 12, "right"),
        (12, -14, "left"),
        (-12, -14, "right"),
        (0, -18, "center"),
        (16, 0, "left"),
        (-16, 0, "right"),
        (24, 24, "left"),
        (-24, 24, "right"),
        (24, -24, "left"),
        (-24, -24, "right"),
        (0, 34, "center"),
        (0, -34, "center"),
        (46, 30, "left"),
        (-46, 30, "right"),
        (46, -32, "left"),
        (-46, -32, "right"),
        (78, 20, "left"),
        (-78, 20, "right"),
        (78, -22, "left"),
        (-78, -22, "right"),
        (36, 46, "left"),
        (-36, 46, "right"),
        (36, -48, "left"),
        (-36, -48, "right"),
        (95, 38, "left"),
        (-95, 38, "right"),
        (95, -40, "left"),
        (-95, -40, "right"),
    ]

    def _box(px: float, py: float, dx: int, dy: int, ha: str, text_len: int) -> tuple[float, float, float, float]:
        w = (text_len * 6.4 + 10.0) / canvas_w_pt
        h = 16.0 / canvas_h_pt
        ax_x = px + dx / canvas_w_pt
        ax_y = py + dy / canvas_h_pt
        if ha == "left":
            x0, x1 = ax_x, ax_x + w
        elif ha == "right":
            x0, x1 = ax_x - w, ax_x
        else:
            x0, x1 = ax_x - w / 2.0, ax_x + w / 2.0
        return (x0, ax_y - h / 2.0, x1, ax_y + h / 2.0)

    def _overlap_area(a: tuple[float, float, float, float], b: tuple[float, float, float, float]) -> float:
        ox = max(0.0, min(a[2], b[2]) - max(a[0], b[0]))
        oy = max(0.0, min(a[3], b[3]) - max(a[1], b[1]))
        return ox * oy

    # Reserve lower-right corner for the legend box so labels avoid it.
    legend_box = (0.76, 0.0, 1.0, 0.34)
    placed_boxes: list[tuple[float, float, float, float]] = [legend_box]
    offsets: dict[tuple[str, str], tuple[int, int, str]] = {}

    ordered = sorted(
        points,
        key=lambda t: (0 if t[1] == "metric_views" else 1, -t[3], t[2]),
    )
    for m, mode, x, y in ordered:
        px, py = _norm(x, y)
        tlen = len(short[m])
        best = candidates[0]
        best_cost = 1e9
        for dx, dy, ha in candidates:
            bx = _box(px, py, dx, dy, ha, tlen)
            # Soft padded box to encourage clean visual whitespace between labels.
            padded = (bx[0] - 0.008, bx[1] - 0.012, bx[2] + 0.008, bx[3] + 0.012)
            cost = 0.0
            # Heavy penalty for clipping outside the axes frame.
            if bx[0] < 0.01 or bx[2] > 0.99 or bx[1] < 0.02 or bx[3] > 0.99:
                cost += 50.0
            # Heavy penalty for overlapping already-placed labels or legend.
            for other in placed_boxes:
                area = _overlap_area(padded, other)
                if area > 0:
                    cost += 200.0 + area * 5000.0
            # Penalty for overlapping any data marker.
            for pb in point_boxes:
                area = _overlap_area(bx, pb)
                if area > 0:
                    cost += 80.0 + area * 2000.0
            # Small preference for shorter leader lines and MV-above / Raw-below alignment.
            dist = math.hypot(dx, dy)
            cost += dist * 0.06
            if (mode == "metric_views" and dy < 0) or (mode == "raw_system_tables" and dy > 0):
                cost += 1.2
            if cost < best_cost:
                best_cost = cost
                best = (dx, dy, ha)
        dx, dy, ha = best
        placed_boxes.append(_box(px, py, dx, dy, ha, tlen))
        offsets[(m, mode)] = best
    return offsets


def _scatter_layers(
    ax: plt.Axes,
    results: dict[str, Any],
    models: list[str],
    colors: dict[str, str],
    short: dict[str, str],
    markers: dict[str, str],
    xkey: str,
    frontier: list[tuple[float, float, str, str]],
    *,
    log_x: bool,
    x_bounds: tuple[float, float],
    y_bounds: tuple[float, float],
) -> None:
    pts_for_labels: list[tuple[str, str, float, float]] = []
    for m in models:
        r, v = _summary(results, m, "raw_system_tables"), _summary(results, m, "metric_views")
        x0, y0 = float(r[xkey]), float(r["accuracy"]) * 100.0
        x1, y1 = float(v[xkey]), float(v["accuracy"]) * 100.0
        pts_for_labels.append((m, "raw_system_tables", x0, y0))
        pts_for_labels.append((m, "metric_views", x1, y1))

    offsets = _auto_label_offsets(
        pts_for_labels, short, log_x=log_x, x_bounds=x_bounds, y_bounds=y_bounds
    )
    for m in models:
        r, v = _summary(results, m, "raw_system_tables"), _summary(results, m, "metric_views")
        x0, y0 = float(r[xkey]), float(r["accuracy"]) * 100.0
        x1, y1 = float(v[xkey]), float(v["accuracy"]) * 100.0
        ax.annotate(
            "",
            xy=(x1, y1),
            xytext=(x0, y0),
            arrowprops=dict(
                arrowstyle="-|>",
                color=colors[m],
                lw=1.5,
                alpha=0.72,
                shrinkA=7,
                shrinkB=8,
                mutation_scale=13,
            ),
            zorder=2,
        )
        ax.scatter(
            [x0], [y0], s=95, marker=markers[m], facecolor="white", edgecolor=colors[m], lw=2.0, zorder=4
        )
        ax.scatter(
            [x1], [y1], s=105, marker=markers[m], facecolor=colors[m], edgecolor="white", lw=1.0, zorder=5
        )
        for mode, xv, yv in (("raw_system_tables", x0, y0), ("metric_views", x1, y1)):
            dx, dy, ha = offsets[(m, mode)]
            ax.annotate(
                short[m],
                xy=(xv, yv),
                xytext=(dx, dy),
                textcoords="offset points",
                ha=ha,
                va="center",
                fontsize=9.6,
                color=colors[m],
                fontweight="bold",
                bbox=dict(boxstyle="round,pad=0.14", facecolor="white", edgecolor="none", alpha=0.82),
                arrowprops=(
                    dict(arrowstyle="-", color=colors[m], lw=0.75, alpha=0.65, shrinkA=1, shrinkB=6)
                    if math.hypot(dx, dy) > 22
                    else None
                ),
                zorder=6,
            )

    for x, y, m, _mode in frontier:
        ax.scatter([x], [y], s=330, marker=markers[m], facecolor="none", edgecolor=INK, lw=1.1, zorder=3)


def _layer_legend(ax: plt.Axes, loc: str) -> None:
    handles = [
        Line2D([], [], marker="o", ls="", markersize=9, markerfacecolor="white", markeredgecolor=INK, mew=1.8,
               label="Raw system.* tables (hollow)"),
        Line2D([], [], marker="o", ls="", markersize=9, markerfacecolor=INK, markeredgecolor="white",
               label="dbt Metric View (filled)"),
        Line2D([], [], marker="o", ls="", markersize=8, color=MUTED, label="Anthropic = circle"),
        Line2D([], [], marker="s", ls="", markersize=8, color=MUTED, label="OpenAI = square"),
        Line2D([], [], marker="o", ls="", markersize=14, markerfacecolor="none", markeredgecolor=INK, mew=1.0,
               label="Pareto-optimal (ringed)"),
        Line2D([], [], color="#6B7280", lw=1.6, ls=(0, (5, 3)), label="Pareto frontier"),
    ]
    ax.legend(
        handles=handles,
        loc=loc,
        frameon=True,
        framealpha=0.95,
        edgecolor=GRID,
        fontsize=9.3,
        borderpad=0.75,
        labelspacing=0.55,
    )


def render_pareto_cost(results: dict[str, Any], out_path: Path, *, public_safe: bool) -> Path:
    models, colors, short, markers = _model_meta(results)
    fig, ax = plt.subplots(figsize=(13, 8.2))
    fig.subplots_adjust(left=0.075, right=0.975, top=0.82, bottom=0.20)

    costs = [
        max(float(_summary(results, m, mode)["mean_cost_usd"]), 1e-5)
        for m in models
        for mode in MODES
    ]
    accs = [float(_summary(results, m, mode)["accuracy"]) * 100.0 for m in models for mode in MODES]
    xmin = max(0.0004, min(costs) * 0.6)
    xmax = max(0.10, max(costs) * 1.65)
    ymin = max(0, int((min(accs) - 10) // 10) * 10)
    ymax = 112.0

    front = _pareto_points(results, models, "mean_cost_usd")
    _draw_frontier(ax, front, xmax)
    _scatter_layers(
        ax,
        results,
        models,
        colors,
        short,
        markers,
        "mean_cost_usd",
        front,
        log_x=True,
        x_bounds=(xmin, xmax),
        y_bounds=(ymin, ymax),
    )

    ax.set_xscale("log")
    ax.set_xlim(xmin, xmax)
    ax.set_ylim(ymin, ymax)
    ticks = [t for t in (0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2) if xmin <= t <= xmax]
    ax.set_xticks(ticks)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"${v:g}"))
    ax.set_yticks(range(ymin, 101, 10))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.grid(True, which="major", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    ax.set_xlabel("Mean cost per question (USD, log scale) — cheaper ←", fontsize=11.5)
    ax.set_ylabel(f"Answer accuracy (% of {results.get('question_count', 12)} questions)", fontsize=11.5)

    frontier_names = ", ".join(f"{short[m]} + {'MV' if mode == 'metric_views' else 'Raw'}" for _, _, m, mode in front)
    raw_on_front = any(mode == "raw_system_tables" for _, _, _, mode in front)
    headline = (
        "Only Metric View configurations make the cost-vs-accuracy Pareto frontier"
        if not raw_on_front
        else "Metric Views shift every model up and left on the cost-vs-accuracy frontier"
    )
    subtitle = (
        f"Cost vs. accuracy for {len(models)} Foundation Models × 2 data layers. Arrows run Raw system.* tables → dbt Metric View.\n"
        f"Pareto-optimal (non-dominated): {frontier_names}."
    )
    _layer_legend(ax, "lower right")
    _header(fig, headline, subtitle)
    _footer(fig, results, public_safe=public_safe)
    fig.savefig(out_path, dpi=DPI)
    plt.close(fig)
    return out_path


def render_accuracy_dumbbell(results: dict[str, Any], out_path: Path, *, public_safe: bool) -> Path:
    models, colors, short, markers = _model_meta(results)
    n_q = int(results.get("question_count", 12))
    order = sorted(
        models,
        key=lambda m: (
            _summary(results, m, "metric_views")["accuracy"],
            _summary(results, m, "metric_views")["accuracy"] - _summary(results, m, "raw_system_tables")["accuracy"],
            -_summary(results, m, "metric_views")["mean_cost_usd"],
        ),
    )

    fig, ax = plt.subplots(figsize=(13, 7.2))
    fig.subplots_adjust(left=0.16, right=0.86, top=0.80, bottom=0.22)
    lifts: list[float] = []
    n_perfect = 0
    for i, m in enumerate(order):
        r, v = _summary(results, m, "raw_system_tables"), _summary(results, m, "metric_views")
        x0, x1 = float(r["accuracy"]) * 100.0, float(v["accuracy"]) * 100.0
        lifts.append(x1 - x0)
        if v["n_correct"] == v["n_questions"]:
            n_perfect += 1
        ax.plot([x0, x1], [i, i], color=colors[m], lw=3.2, alpha=0.45, solid_capstyle="round", zorder=2)
        ax.scatter([x0], [i], s=150, marker=markers[m], facecolor="white", edgecolor=colors[m], lw=2.2, zorder=3)
        ax.scatter([x1], [i], s=160, marker=markers[m], facecolor=colors[m], edgecolor="white", lw=1.0, zorder=4)
        ax.text(
            x0 - 1.8, i, f"{x0:.1f}% ({r['n_correct']}/{n_q})", ha="right", va="center", fontsize=10.2, color=MUTED
        )
        ax.text(
            x1 + 1.8,
            i,
            f"{x1:.1f}% ({v['n_correct']}/{n_q})",
            ha="left",
            va="center",
            fontsize=10.2,
            color=INK,
            fontweight="bold",
        )
        sign = "+" if x1 - x0 >= 0 else ""
        ax.text(
            1.02,
            i,
            f"{sign}{x1 - x0:.1f} pp",
            transform=ax.get_yaxis_transform(),
            ha="left",
            va="center",
            fontsize=11.5,
            fontweight="bold",
            color=colors[m],
        )

    ax.text(
        1.02,
        len(order) - 0.35,
        "Lift",
        transform=ax.get_yaxis_transform(),
        ha="left",
        va="bottom",
        fontsize=10,
        color=MUTED,
        fontweight="bold",
    )
    ax.set_yticks(range(len(order)))
    ax.set_yticklabels([short[m] for m in order], fontsize=11.5)
    for tick, m in zip(ax.get_yticklabels(), order, strict=False):
        tick.set_color(colors[m])
        tick.set_fontweight("bold")

    ax.set_xlim(0, 118)
    ax.set_ylim(-0.6, len(order) - 0.4)
    ax.set_xticks(range(0, 101, 20))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.grid(True, axis="x", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    ax.spines["left"].set_visible(False)
    ax.tick_params(axis="y", length=0)
    ax.set_xlabel(f"Answer accuracy (% of {n_q} questions)", fontsize=11.5)
    ax.legend(
        handles=[
            Line2D([], [], marker="o", ls="", markersize=10, markerfacecolor="white", markeredgecolor=INK, mew=2,
                   label="Raw system.* tables"),
            Line2D([], [], marker="o", ls="", markersize=10, markerfacecolor=INK, markeredgecolor="white",
                   label="dbt Metric View"),
        ],
        loc="lower center",
        bbox_to_anchor=(0.5, 1.0),
        ncol=2,
        frameon=False,
        fontsize=10.5,
    )

    min_lift, max_lift = min(lifts), max(lifts)
    headline = f"Metric Views lift accuracy by {min_lift:.0f}–{max_lift:.0f} pp across all {len(models)} models; {n_perfect} of {len(models)} hit {n_q}/{n_q}"
    _header(
        fig,
        headline,
        "Answer accuracy per model, Raw system.* tables → dbt Metric View. Sorted by Metric View accuracy, then lift.",
    )
    _footer(fig, results, public_safe=public_safe)
    fig.savefig(out_path, dpi=DPI)
    plt.close(fig)
    return out_path


def render_efficiency_small_multiples(results: dict[str, Any], out_path: Path, *, public_safe: bool) -> Path:
    models, colors, short, _markers = _model_meta(results)
    panels = [
        ("mean_cost_usd", "(a) Mean cost / question (USD)", lambda v: f"${v:.4f}"),
        ("mean_sql_calls", "(b) Mean SQL calls / question", lambda v: f"{v:.2f}"),
        ("mean_latency_s", "(c) Mean latency / question (s)", lambda v: f"{v:.1f}s"),
    ]
    fig, axes = plt.subplots(1, 3, figsize=(15, 7.6), sharey=True)
    fig.subplots_adjust(left=0.115, right=0.985, top=0.78, bottom=0.22, wspace=0.18)

    order = models[::-1]
    h = 0.36
    cost_down = 0
    sql_down = 0
    lat_down = 0
    for m in models:
        r, v = _summary(results, m, "raw_system_tables"), _summary(results, m, "metric_views")
        if v["mean_cost_usd"] < r["mean_cost_usd"]:
            cost_down += 1
        if v["mean_sql_calls"] < r["mean_sql_calls"]:
            sql_down += 1
        if v["mean_latency_s"] < r["mean_latency_s"]:
            lat_down += 1

    for ax, (key, title, fmt) in zip(axes, panels, strict=False):
        vmax = max(float(_summary(results, m, mode)[key]) for m in models for mode in MODES)
        vmax = max(vmax, 1e-4)
        for i, m in enumerate(order):
            r = float(_summary(results, m, "raw_system_tables")[key])
            v = float(_summary(results, m, "metric_views")[key])
            ax.barh(i + h / 2, r, height=h, facecolor="white", edgecolor=colors[m], lw=1.6, hatch="////", zorder=2)
            ax.barh(i - h / 2, v, height=h, facecolor=colors[m], edgecolor=colors[m], lw=1.0, zorder=2)
            ax.text(r + vmax * 0.015, i + h / 2, fmt(r), va="center", ha="left", fontsize=9, color=MUTED, parse_math=False)
            ax.text(
                v + vmax * 0.015,
                i - h / 2,
                fmt(v),
                va="center",
                ha="left",
                fontsize=9,
                color=INK,
                fontweight="bold",
                parse_math=False,
            )
        ax.set_xlim(0, vmax * 1.32)
        ax.set_title(title, loc="left", fontsize=12, fontweight="bold", pad=10)
        ax.grid(True, axis="x", color=GRID, lw=0.8)
        ax.set_axisbelow(True)
        ax.tick_params(axis="y", length=0)
        ax.spines["left"].set_visible(False)
        if key == "mean_cost_usd":
            ax.xaxis.set_major_formatter(FuncFormatter(lambda val, _: f"${val:.2f}"))
        ax.xaxis.set_major_locator(plt.MaxNLocator(4))

    axes[0].set_yticks(range(len(order)))
    axes[0].set_yticklabels([short[m] for m in order], fontsize=11)
    for tick, m in zip(axes[0].get_yticklabels(), order, strict=False):
        tick.set_color(colors[m])
        tick.set_fontweight("bold")

    fig.legend(
        handles=[
            Patch(facecolor="white", edgecolor=INK, hatch="////", label="Raw system.* tables (hatched, upper bar)"),
            Patch(facecolor=INK, edgecolor=INK, label="dbt Metric View (solid, lower bar)"),
        ],
        loc="upper left",
        bbox_to_anchor=(0.115, 0.875),
        ncol=2,
        frameon=False,
        fontsize=10.5,
    )
    headline = (
        f"Metric Views cut SQL calls ({sql_down}/{len(models)}), cost ({cost_down}/{len(models)}), "
        f"and latency ({lat_down}/{len(models)}) across the sweep"
    )
    _header(
        fig,
        headline,
        f"Per-question means across the {results.get('question_count', 12)}-question suite. Shorter bar = better in every panel. Bars start at zero.",
    )
    _footer(fig, results, public_safe=public_safe)
    fig.savefig(out_path, dpi=DPI)
    plt.close(fig)
    return out_path


def render_question_heatmap(results: dict[str, Any], out_path: Path, *, public_safe: bool) -> Path:
    models, colors, short, _markers = _model_meta(results)
    n_models = len(models)
    cases = results["models"][models[0]]["runs"]["metric_views"]["cases"]
    cat_order = [
        "price_join",
        "product_attribution",
        "workspace_enrichment",
        "scd_join",
        "multi_hop_flake",
        "ratio_measure",
    ]
    cases = sorted(
        cases,
        key=lambda c: (cat_order.index(c["category"]) if c["category"] in cat_order else 99, c["case_id"]),
    )
    qids = [c["case_id"] for c in cases]
    cats = [c["category"] for c in cases]
    cols = [(m, mode) for m in models for mode in MODES]
    lookup = {
        (m, mode): {c["case_id"]: c for c in results["models"][m]["runs"][mode]["cases"]}
        for m, mode in cols
    }

    fig, ax = plt.subplots(figsize=(15, 10.6))
    fig.subplots_adjust(left=0.33, right=0.89, top=0.75, bottom=0.14)
    nrow, ncol = len(qids), len(cols)
    gap = lambda j: (j // 2) * 0.35  # noqa: E731

    for i, q in enumerate(qids):
        for j, col in enumerate(cols):
            c = lookup[col][q]
            ok = bool(c["answer_correct"])
            x = j + gap(j)
            ax.add_patch(
                Rectangle(
                    (x + 0.04, i + 0.06),
                    0.92,
                    0.88,
                    facecolor=PASS_COLOR if ok else FAIL_BG,
                    edgecolor="white" if ok else FAIL_COLOR,
                    lw=0.8,
                )
            )
            sym = "✓" if ok else "✗"
            ax.text(
                x + 0.5,
                i + 0.52,
                sym,
                ha="center",
                va="center",
                fontsize=15,
                fontweight="bold",
                color="white" if ok else FAIL_COLOR,
            )

    for i, q in enumerate(qids):
        raw_n = sum(1 for m in models if lookup[(m, "raw_system_tables")][q]["answer_correct"])
        mv_n = sum(1 for m in models if lookup[(m, "metric_views")][q]["answer_correct"])
        ax.text(
            ncol + gap(ncol - 1) + 0.25,
            i + 0.52,
            f"Raw {raw_n}/{n_models}  ·  MV {mv_n}/{n_models}",
            ha="left",
            va="center",
            fontsize=10,
            color=INK,
        )
    ax.text(
        ncol + gap(ncol - 1) + 0.25,
        -0.35,
        "Models passing",
        ha="left",
        va="bottom",
        fontsize=10,
        color=MUTED,
        fontweight="bold",
    )

    for j, col in enumerate(cols):
        n = sum(1 for q in qids if lookup[col][q]["answer_correct"])
        ax.text(j + gap(j) + 0.5, nrow + 0.45, f"{n}/{nrow}", ha="center", va="center", fontsize=10.5, fontweight="bold", color=INK)
    ax.text(-0.2, nrow + 0.45, "Total correct", ha="right", va="center", fontsize=10.5, fontweight="bold", color=INK)

    for k, m in enumerate(models):
        x = 2 * k + gap(2 * k)
        ax.text(
            x + 1.0,
            -1.25,
            short[m].replace(" ", "\n", 1),
            ha="center",
            va="bottom",
            fontsize=10.5,
            fontweight="bold",
            color=colors[m],
            linespacing=1.15,
        )
        ax.text(x + 0.5, -0.35, "Raw", ha="center", va="bottom", fontsize=9.5, color=MUTED)
        ax.text(x + 1.5, -0.35, "MV", ha="center", va="bottom", fontsize=9.5, color=MUTED)

    for i, q in enumerate(qids):
        ax.text(-0.2, i + 0.52, q, ha="right", va="center", fontsize=10, family="DejaVu Sans Mono", color=INK)

    start = 0
    for i in range(1, nrow + 1):
        if i == nrow or cats[i] != cats[start]:
            mid = (start + i) / 2
            ax.text(-7.3, mid, cats[start], ha="left", va="center", fontsize=10, fontweight="bold", color=MUTED)
            ax.plot([-7.4, -7.4], [start + 0.12, i - 0.12], color="#9CA3AF", lw=2, clip_on=False)
            if i < nrow:
                ax.plot([-7.4, ncol + gap(ncol - 1)], [i, i], color="#9CA3AF", lw=0.9, clip_on=False, ls=(0, (2, 2)))
            start = i

    ax.set_xlim(-0.05, ncol + gap(ncol - 1) + 0.05)
    ax.set_ylim(nrow + 0.9, -0.05)
    ax.axis("off")

    fig.legend(
        handles=[
            Patch(facecolor=PASS_COLOR, edgecolor=PASS_COLOR, label="✓  correct (number within 1% and entity exact)"),
            Patch(facecolor=FAIL_BG, edgecolor=FAIL_COLOR, label="✗  wrong or no answer"),
        ],
        loc="upper left",
        bbox_to_anchor=(0.03, 0.885),
        ncol=2,
        frameon=False,
        fontsize=10.5,
    )
    _header(
        fig,
        "Raw tables break on SCD joins and the multi-hop cluster trap; Metric Views resolve them",
        "Pass/fail per question (rows, grouped by semantic trap) × model × data layer (columns). Raw = system.* tables, MV = dbt Metric View.",
    )
    _footer(fig, results, public_safe=public_safe)
    fig.savefig(out_path, dpi=DPI)
    plt.close(fig)
    return out_path


def render_pareto_latency(results: dict[str, Any], out_path: Path, *, public_safe: bool) -> Path:
    models, colors, short, markers = _model_meta(results)
    fig, ax = plt.subplots(figsize=(13, 8.2))
    fig.subplots_adjust(left=0.075, right=0.975, top=0.82, bottom=0.20)

    lats = [float(_summary(results, m, mode)["mean_latency_s"]) for m in models for mode in MODES]
    accs = [float(_summary(results, m, mode)["accuracy"]) * 100.0 for m in models for mode in MODES]
    xmin = max(0.0, math.floor((min(lats) - 6) / 5.0) * 5.0)
    xmax = math.ceil((max(lats) + 8) / 5.0) * 5.0
    ymin = max(0, int((min(accs) - 10) // 10) * 10)
    ymax = 113.0

    front = _pareto_points(results, models, "mean_latency_s")
    _draw_frontier(ax, front, xmax)
    _scatter_layers(
        ax,
        results,
        models,
        colors,
        short,
        markers,
        "mean_latency_s",
        front,
        log_x=False,
        x_bounds=(xmin, xmax),
        y_bounds=(ymin, ymax),
    )

    ax.set_xlim(xmin, xmax)
    ax.set_ylim(ymin, ymax)
    ax.set_yticks(range(ymin, 101, 10))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}s"))
    ax.grid(True, color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    ax.set_xlabel("Mean end-to-end latency per question (seconds) — faster ←", fontsize=11.5)
    ax.set_ylabel(f"Answer accuracy (% of {results.get('question_count', 12)} questions)", fontsize=11.5)

    frontier_names = ", ".join(f"{short[m]} + {'MV' if mode == 'metric_views' else 'Raw'}" for _, _, m, mode in front)
    _layer_legend(ax, "lower right")
    _header(
        fig,
        "Speed vs. accuracy: Metric Views anchor the latency Pareto frontier",
        f"Mean sequential latency vs. accuracy for {len(models)} models × 2 data layers. Arrows run Raw → dbt Metric View.\n"
        f"Pareto-optimal (non-dominated): {frontier_names}.",
    )
    _footer(fig, results, public_safe=public_safe)
    fig.savefig(out_path, dpi=DPI)
    plt.close(fig)
    return out_path


def render_all_charts(
    results: dict[str, Any],
    output_dir: Path | str,
    *,
    public_safe: bool = False,
) -> list[Path]:
    """Render all 5 validated sweep charts into `output_dir` and return their paths."""
    _configure_style()
    annotate_pareto_flags(results)
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    return [
        render_pareto_cost(results, out / "01_pareto_cost_vs_accuracy.png", public_safe=public_safe),
        render_accuracy_dumbbell(results, out / "02_accuracy_dumbbell_by_model.png", public_safe=public_safe),
        render_efficiency_small_multiples(results, out / "03_efficiency_small_multiples.png", public_safe=public_safe),
        render_question_heatmap(results, out / "04_question_difficulty_heatmap.png", public_safe=public_safe),
        render_pareto_latency(results, out / "05_pareto_latency_vs_accuracy.png", public_safe=public_safe),
    ]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Render dataviz-compliant PNG charts from sweep results.json.")
    parser.add_argument("--results", required=True, help="Path to results.json produced by sweep.py.")
    parser.add_argument("--output-dir", required=True, help="Directory where PNG charts are written.")
    parser.add_argument("--public-safe", action="store_true", help="Omit workspace/experiment IDs from footers.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    data = json.loads(Path(args.results).read_text())
    paths = render_all_charts(data, Path(args.output_dir), public_safe=args.public_safe)
    for p in paths:
        print(f"Wrote {p}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
