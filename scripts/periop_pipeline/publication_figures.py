from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any, Callable

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.patches import FancyBboxPatch

from .common import PROJECT_ROOT, atomic_write_json
from .publication import FIGURE_ROOT, export_publication_source_data


BLUE = "#1F5A7A"
TEAL = "#2A9D8F"
LIGHT_TEAL = "#A8DADC"
GOLD = "#E9C46A"
ORANGE = "#F4A261"
RED = "#C94C4C"
GREY = "#64748B"
LIGHT_GREY = "#E8EEF2"
DARK = "#172B3A"
WHITE = "#FFFFFF"

DISPLAY_LABELS = {
    "Internal patient records": "Internal records",
    "Excluded: no encounter": "Excluded (no encounter)",
    "Controlled-release patients": "Release patients",
    "duplicate candidate": "duplicate",
    "vitals long": "vitals",
    "derived features long": "derived features",
    "medication administrations canonical": "canonical medications",
    "recovery outcomes canonical": "canonical recovery",
    "mediastinal procedure": "mediastinal",
    "pleural procedure": "pleural",
    "chest wall procedure": "chest wall",
    "diagnostic or exploratory": "diagnostic/exploratory",
    "esophageal procedure": "esophageal",
    "Monitor time series": "Monitor data",
    "Fluids and outputs": "Fluids/outputs",
    "One-lung ventilation": "OLV",
    "Post-extubation PACU stay": "Post-extubation PACU",
    "Unbiased base sample": "Base sample",
    "Validated review queue": "Validated queue",
    "Pending review queue": "Core review queue",
    "Targeted validation tasks": "Targeted tasks",
    "Neuromuscular reversal": "NMB reversal",
    "Reconstructed infusion dose": "Reconstructed dose",
    "Source-evidence OLV exposure": "OLV exposure (source)",
    "Source-evidence OLV boundary": "OLV boundary (source)",
    "Source-evidence OLV": "OLV (source)",
    "Perioperative times": "Perioperative time",
    "Unique encounters": "Unique encounters",
    "Patient foreign keys": "Patient FKs",
    "Parquet consistency": "Parquet",
    "CSV consistency": "CSV",
    "Encounters with monitor data": "Monitor-data encounters",
    "date-offset field absent from external candidate": "No date-offset field",
    "exact acquisition date removed": "Acquisition date removed",
    "identity and API-key scan": "Identity/API-key scan",
    "Machine integrity and schema validation": "Schema and integrity",
    "Controlled export privacy validation": "Controlled-export privacy",
    "Double-blind human validation": "Human validation",
    "Revised OLV rule validation": "OLV v2 validation",
    "Adjudicated corrections applied": "Adjudicated corrections",
    "Institutional portal URL": "Portal URL",
    "GitHub code repository URL": "GitHub URL",
    "medication uncertain": "Medication",
    "one lung ventilation": "OLV",
    "time conflict": "Time conflicts",
}

plt.rcParams.update({
    "font.family": "sans-serif",
    "font.sans-serif": ["Arial", "Helvetica", "DejaVu Sans"],
    "font.size": 8,
    "axes.titlesize": 9,
    "axes.labelsize": 8,
    "xtick.labelsize": 7,
    "ytick.labelsize": 7,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "svg.fonttype": "none",
    "pdf.fonttype": 42,
    "savefig.facecolor": WHITE,
})


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def _data(fig: int, panel: str) -> list[dict[str, str]]:
    path = FIGURE_ROOT / f"fig{fig:02d}" / "source_data" / f"fig{fig:02d}_{panel}_source_data.csv"
    if not path.exists():
        raise FileNotFoundError(f"Panel source data not found: {path}")
    return _read_csv(path)


def _display_label(value: Any) -> str:
    label = str(value).replace("_", " ")
    return DISPLAY_LABELS.get(label, label)


def _clean_axis(ax: plt.Axes) -> None:
    ax.set_xticks([])
    ax.set_yticks([])
    for spine in ax.spines.values():
        spine.set_visible(False)


def _box(ax: plt.Axes, xy: tuple[float, float], width: float, height: float, text: str,
         *, facecolor: str = LIGHT_GREY, edgecolor: str = BLUE, fontsize: float = 7.5) -> None:
    patch = FancyBboxPatch(
        xy, width, height, boxstyle="round,pad=0.015,rounding_size=0.025",
        linewidth=1.0, edgecolor=edgecolor, facecolor=facecolor,
        transform=ax.transAxes, clip_on=False,
    )
    ax.add_patch(patch)
    ax.text(xy[0] + width / 2, xy[1] + height / 2, text, ha="center", va="center",
            transform=ax.transAxes, fontsize=fontsize, color=DARK, wrap=True)


def _arrow(ax: plt.Axes, start: tuple[float, float], end: tuple[float, float], *, color: str = GREY) -> None:
    ax.annotate("", xy=end, xytext=start, xycoords=ax.transAxes,
                arrowprops={"arrowstyle": "-|>", "lw": 1.2, "color": color})


def draw_1a(ax: plt.Axes) -> None:
    rows = _data(1, "a")
    ax.set_title("Cohort construction", loc="left", fontweight="bold")
    labels = [_display_label(value) for value in (
        "Internal patient records", "Excluded: no encounter", "Controlled-release patients", "Surgical encounters"
    )]
    values = [int(row["count"]) for row in rows]
    colors = [BLUE, RED, TEAL, GOLD]
    y = np.arange(len(rows))
    ax.barh(y, values, color=colors)
    ax.set_yticks(y, labels)
    ax.invert_yaxis()
    ax.set_xlabel("Count")
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)
    for yy, value in zip(y, values):
        ax.text(value, yy, f" {value:,}", va="center", fontsize=6.8)


def draw_1b(ax: plt.Axes) -> None:
    rows = _data(1, "b")
    rows = sorted(rows, key=lambda row: int(row["count"]), reverse=True)
    labels = [row["modality"] for row in rows]
    values = [int(row["count"]) for row in rows]
    y = np.arange(len(rows))
    ax.barh(y, values, color=[BLUE if label in {"JPG", "PNG"} else TEAL if label in {"XLS", "XLSX"} else GOLD for label in labels])
    ax.set_yticks(y, labels)
    ax.invert_yaxis()
    ax.set_xlabel("Source files")
    ax.set_title("Source modalities", loc="left", fontweight="bold")
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)
    for yy, value in zip(y, values):
        ax.text(value, yy, f" {value:,}", va="center", fontsize=6.8, color=DARK)


def draw_1c(ax: plt.Axes) -> None:
    rows = _data(1, "c")
    years = [row["year"] for row in rows]
    values = [int(row["encounters"]) for row in rows]
    bars = ax.bar(years, values, color=[BLUE, TEAL, GOLD])
    ax.set_title("Encounters by acquisition year", loc="left", fontweight="bold")
    ax.set_ylabel("Encounters")
    ax.grid(axis="y", color=LIGHT_GREY, lw=0.7)
    ax.bar_label(bars, labels=[f"{value:,}" for value in values], padding=2, fontsize=7)


def draw_1d(ax: plt.Axes) -> None:
    rows = _data(1, "d")
    labels = [_display_label(row["disposition"]) for row in rows]
    values = [int(row["count"]) for row in rows]
    y = np.arange(len(rows))
    ax.barh(y, values, color=[TEAL, GOLD, ORANGE, RED][:len(rows)])
    ax.set_yticks(y, labels)
    ax.invert_yaxis()
    ax.set_xscale("log")
    ax.set_xlabel("Source files (log scale)")
    ax.set_title("Source-file disposition", loc="left", fontweight="bold")
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)
    for yy, value in zip(y, values):
        ax.text(value * 1.08, yy, f"{value:,}", va="center", fontsize=6.8)


def draw_2a(ax: plt.Axes) -> None:
    rows = sorted(_data(2, "a"), key=lambda row: int(row["rows"]))
    labels = [_display_label(row["table"]) for row in rows]
    values = [int(row["rows"]) for row in rows]
    y = np.arange(len(rows))
    ax.barh(y, values, color=BLUE)
    ax.set_yticks(y, labels)
    ax.set_xscale("log")
    ax.set_xlabel("Rows (log scale)")
    ax.set_title("Core table sizes", loc="left", fontweight="bold")
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)


def draw_2b(ax: plt.Axes) -> None:
    rows = _data(2, "b")
    labels = [row["evidence_type"].replace("_", " ") for row in rows]
    values = [int(row["count"]) for row in rows]
    bars = ax.bar(labels, values, color=[TEAL, BLUE, GOLD])
    ax.set_yscale("log")
    ax.set_ylabel("Evidence links (log scale)")
    ax.set_title("Field-evidence types", loc="left", fontweight="bold")
    ax.tick_params(axis="x", rotation=18)
    ax.bar_label(bars, labels=[f"{value:,}" for value in values], padding=2, fontsize=6.5)
    ax.grid(axis="y", color=LIGHT_GREY, lw=0.7)


def draw_2c(ax: plt.Axes) -> None:
    rows = _data(2, "c")
    labels = [row["observation_status"] for row in rows]
    values = [int(row["count"]) for row in rows]
    colors = [TEAL if label == "canonical" else GOLD if label == "superseded" else RED for label in labels]
    bars = ax.bar(labels, values, color=colors)
    ax.set_yscale("log")
    ax.set_ylabel("Field observations (log scale)")
    ax.set_title("Observation status", loc="left", fontweight="bold")
    ax.bar_label(bars, labels=[f"{value:,}" for value in values], padding=2, fontsize=6.5)
    ax.grid(axis="y", color=LIGHT_GREY, lw=0.7)


def draw_2d(ax: plt.Axes) -> None:
    rows = _data(2, "d")
    rows = sorted(rows, key=lambda row: int(row["rows"]))
    labels = [_display_label(row["component"]) for row in rows]
    values = [int(row["rows"]) for row in rows]
    y = np.arange(len(rows))
    ax.barh(y, values, color=[GOLD, BLUE, TEAL, TEAL, "#7A5AA6"])
    ax.set_yticks(y, labels)
    ax.set_xscale("log")
    ax.set_xlabel("Rows (log scale)")
    ax.set_title("Canonical and feature-layer scale", loc="left", fontweight="bold")
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)


def draw_3a(ax: plt.Axes) -> None:
    rows = _data(3, "a")
    ages = np.array([float(row["age_years"]) for row in rows])
    counts = np.array([int(row["count"]) for row in rows])
    expanded = np.repeat(ages, counts)
    ax.hist(expanded, bins=np.arange(max(0, expanded.min() - 2), expanded.max() + 4, 4), color=BLUE, edgecolor=WHITE)
    ax.set_title("Age distribution", loc="left", fontweight="bold")
    ax.set_xlabel("Age (years)")
    ax.set_ylabel("Encounters")
    ax.text(0.98, 0.94, "139 missing", transform=ax.transAxes, ha="right", va="top", color=GREY, fontsize=7)


def draw_3b(ax: plt.Axes) -> None:
    rows = _data(3, "b")
    sex = [row for row in rows if row["variable"] == "Sex"]
    asa = [row for row in rows if row["variable"] == "ASA"]
    labels = [f"Sex: {row['category']}" for row in sex] + [f"ASA: {row['category']}" for row in asa]
    values = [int(row["count"]) for row in sex + asa]
    y = np.arange(len(labels))
    ax.barh(y, values, color=[TEAL] * len(sex) + [BLUE] * len(asa))
    ax.set_yticks(y, labels)
    ax.invert_yaxis()
    ax.set_title("Sex and ASA class", loc="left", fontweight="bold")
    ax.set_xlabel("Encounters")
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)


def draw_3c(ax: plt.Axes) -> None:
    rows = sorted(_data(3, "c"), key=lambda row: int(row["count"]))
    labels = [_display_label(row["procedure_category"]) for row in rows]
    values = [int(row["count"]) for row in rows]
    y = np.arange(len(rows))
    ax.barh(y, values, color=TEAL)
    ax.set_yticks(y, labels)
    ax.set_xlabel("Encounters")
    ax.set_title("Procedure categories", loc="left", fontweight="bold")
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)
    ax.text(0.99, 0.02, "Categories with n<5 merged into Other", transform=ax.transAxes,
            ha="right", fontsize=6.5, color=GREY)


def draw_3d(ax: plt.Axes) -> None:
    rows = _data(3, "d")
    values = np.repeat(
        np.array([float(row["monitor_duration_minutes"]) for row in rows]),
        np.array([int(row["count"]) for row in rows]),
    )
    ax.hist(values, bins=np.arange(40, 701, 20), color=GOLD, edgecolor=WHITE)
    ax.axvline(np.median(values), color=BLUE, lw=1.4, ls="--", label=f"Median {np.median(values):.0f} min")
    ax.set_title("Monitor duration", loc="left", fontweight="bold")
    ax.set_xlabel("Minutes")
    ax.set_ylabel("Encounters")
    ax.legend(frameon=False, fontsize=6.5)


def _coverage_panel(ax: plt.Axes, fig: int, panel: str, label_column: str, title: str) -> None:
    rows = _data(fig, panel)
    labels = [_display_label(row[label_column]) for row in rows]
    values = [float(row["percent"]) for row in rows]
    y = np.arange(len(rows))
    ax.barh(y, values, color=[TEAL if value >= 90 else GOLD if value >= 75 else ORANGE for value in values])
    ax.set_yticks(y, labels)
    ax.invert_yaxis()
    ax.set_xlim(0, 105)
    ax.set_xlabel("Coverage (%)")
    ax.set_title(title, loc="left", fontweight="bold")
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)
    for yy, value in zip(y, values):
        ax.text(min(102, value + 1), yy, f"{value:.1f}", va="center", fontsize=6.3)


def draw_3e(ax: plt.Axes) -> None:
    _coverage_panel(ax, 3, "e", "domain", "Clinical-domain coverage")


def draw_3f(ax: plt.Axes) -> None:
    _coverage_panel(ax, 3, "f", "field", "Perioperative time coverage")


def _validation_title(ax: plt.Axes, title: str) -> None:
    ax.set_title(title, loc="left", fontweight="bold")


def draw_4a(ax: plt.Axes) -> None:
    rows = _data(4, "a")
    ax.set_title("Validation cohorts", loc="left", fontweight="bold")
    labels = [_display_label(row["validation_set"]) for row in rows]
    values = [int(row["planned_n"]) for row in rows]
    y = np.arange(len(rows))
    ax.hlines(y, 100, values, color=[BLUE, GOLD, TEAL], linewidth=3.5)
    ax.scatter(values, y, color=[BLUE, GOLD, TEAL], s=42, zorder=3)
    ax.set_yticks(y, labels)
    ax.invert_yaxis()
    ax.set_xscale("log")
    ax.set_xlim(100, max(values) * 1.35)
    ax.set_xlabel("Reviewed records (log scale)")
    for yy, value in zip(y, values):
        ax.text(value * 1.05, yy, f"{value:,}", va="center", fontsize=6.8)
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)


def draw_4b(ax: plt.Axes) -> None:
    rows = _data(4, "b")
    labels = [_display_label(row["field"]) for row in rows]
    exact = np.array([float(row["exact_match"]) for row in rows]) * 100
    f1 = np.array([float(row["f1"]) for row in rows]) * 100
    y = np.arange(len(rows))
    ax.barh(y - 0.16, exact, height=0.30, color=BLUE, label="Exact match")
    ax.barh(y + 0.16, f1, height=0.30, color=TEAL, label="F1")
    ax.set_yticks(y, labels)
    ax.invert_yaxis()
    ax.set_xlim(85, 100)
    ax.set_xlabel("Performance (%)")
    _validation_title(ax, "Classification")
    ax.legend(
        frameon=False,
        fontsize=6.2,
        loc="lower right",
        bbox_to_anchor=(1.0, 1.01),
        ncol=2,
        borderaxespad=0.0,
        handlelength=1.5,
        columnspacing=0.9,
    )
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)


def draw_4c(ax: plt.Axes) -> None:
    rows = _data(4, "c")
    labels = [_display_label(row["field"]) for row in rows]
    within5 = np.array([float(row["within_5_minutes"]) for row in rows]) * 100
    within30 = np.array([float(row["within_30_minutes"]) for row in rows]) * 100
    y = np.arange(len(rows))
    ax.barh(y - 0.16, within5, height=0.30, color=GOLD, label="Within 5 min")
    ax.barh(y + 0.16, within30, height=0.30, color=TEAL, label="Within 30 min")
    ax.set_yticks(y, labels)
    ax.invert_yaxis()
    ax.set_ylim(len(rows) - 0.5, -1.15)
    ax.set_xlim(80, 100)
    ax.set_xlabel("Agreement (%)")
    _validation_title(ax, "Time-field agreement")
    ax.legend(
        frameon=False,
        fontsize=6.2,
        loc="upper right",
        bbox_to_anchor=(1.0, 0.995),
        ncol=2,
        borderaxespad=0.0,
        handlelength=1.5,
        columnspacing=0.9,
    )
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)


def draw_4d(ax: plt.Axes) -> None:
    rows = _data(4, "d")
    labels = [_display_label(row["domain"]) for row in rows]
    values = np.array([float(row["value"]) for row in rows]) * 100
    y = np.arange(len(rows))
    ax.barh(y, values, color=[TEAL if row["metric"] in {"F1", "ICC"} else GOLD for row in rows])
    ax.set_yticks(y, labels)
    ax.invert_yaxis()
    ax.set_xlim(85, 100)
    ax.set_xlabel("Metric value (%)")
    _validation_title(ax, "Targeted domains")
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)
    for yy, row in zip(y, rows):
        ax.text(99.6, yy, row["metric"], va="center", ha="right", fontsize=6.1, color=DARK)


def draw_4e(ax: plt.Axes) -> None:
    rows = _data(4, "e")
    labels = [_display_label(row["field_group"]) for row in rows]
    values = np.array([float(row["value"]) for row in rows])
    y = np.arange(len(rows))
    ax.barh(y, values, color=[BLUE if row["metric"] == "ICC" else TEAL for row in rows])
    ax.set_yticks(y, labels)
    ax.invert_yaxis()
    ax.set_ylim(len(rows) - 0.5, -0.90)
    ax.set_xlim(0.75, 1.0)
    ax.axvline(0.80, color=RED, lw=1, ls="--")
    ax.set_xlabel("Agreement coefficient")
    _validation_title(ax, "Inter-reviewer agreement")
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)
    ax.text(0.99, 0.975, "minimum 0.80", transform=ax.transAxes,
            color=RED, fontsize=6.0, ha="right", va="top")
    for yy, value, row in zip(y, values, rows):
        ax.text(min(0.995, value + 0.008), yy, row["metric"], va="center", fontsize=6.0)


def _status_colors(rows: list[dict[str, str]], key: str = "status") -> list[str]:
    return [TEAL if row.get(key) == "pass" else GOLD if "pending" in row.get(key, "") else RED for row in rows]


def draw_5a(ax: plt.Axes) -> None:
    rows = _data(5, "a")
    labels = [row["check"] for row in rows]
    values = [float(row["observed"]) for row in rows]
    ax.barh(np.arange(len(rows)), values, color=_status_colors(rows))
    ax.set_yticks(np.arange(len(rows)), labels)
    ax.invert_yaxis()
    ax.set_title("Source integrity", loc="left", fontweight="bold")
    ax.set_xlabel("Files")
    for index, value in enumerate(values):
        ax.text(value, index, f" {value:,.0f}", va="center", fontsize=6.8)


def _status_matrix_panel(ax: plt.Axes, fig: int, panel: str, label: str, title: str) -> None:
    rows = _data(fig, panel)
    labels = [_display_label(row[label]) for row in rows]
    statuses = [str(row.get("status", "")) for row in rows]
    values = [1.0 if status == "pass" else 0.5 if "pending" in status else 0.0 for status in statuses]
    colors = [TEAL if status == "pass" else GOLD if "pending" in status else RED for status in statuses]
    y = np.arange(len(rows))
    ax.hlines(y, 0, values, color=colors, linewidth=4)
    ax.scatter(values, y, color=colors, s=42, zorder=3)
    ax.set_yticks(y, labels)
    ax.invert_yaxis()
    ax.set_xlim(-0.05, 1.18)
    ax.set_xticks([0.0, 0.5, 1.0], ["Fail", "Pending", "Pass"])
    ax.set_xlabel("Validation state")
    ax.set_title(title, loc="left", fontweight="bold")
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)
    for yy, value, status in zip(y, values, statuses):
        ax.text(min(1.15, value + 0.04), yy, status.replace("_", " "), va="center", fontsize=5.8)


def draw_5b(ax: plt.Axes) -> None:
    _status_matrix_panel(ax, 5, "b", "check", "Cross-format consistency")


def draw_5c(ax: plt.Axes) -> None:
    rows = _data(5, "c")
    labels = [_display_label(row["review_type"]) for row in rows]
    values = [int(row["count"]) for row in rows]
    ax.barh(np.arange(len(rows)), values, color=TEAL)
    ax.set_yticks(np.arange(len(rows)), labels)
    ax.invert_yaxis()
    ax.set_title("Cross-source clinical review", loc="left", fontweight="bold")
    ax.set_xlabel("Records")


def draw_5d(ax: plt.Axes) -> None:
    rows = _data(5, "d")
    labels = [_display_label(row["metric"]) for row in rows]
    values = [int(float(row["value"])) for row in rows]
    y = np.arange(len(rows))
    ax.hlines(y, 1, values, color=TEAL, linewidth=4)
    ax.scatter(values, y, color=TEAL, s=42, zorder=3)
    ax.set_yticks(y, labels)
    ax.invert_yaxis()
    ax.set_xscale("log")
    ax.set_xlim(1, max(values) * 2.2)
    ax.set_xlabel("Records (log)")
    ax.set_title("Monitor data integrity", loc="left", fontweight="bold")
    ax.grid(axis="x", color=LIGHT_GREY, lw=0.7)
    for yy, value in zip(y, values):
        ax.text(value * 1.07, yy, f"{value:,}", va="center", fontsize=6.5)


def draw_5e(ax: plt.Axes) -> None:
    _status_matrix_panel(ax, 5, "e", "privacy_check", "Privacy checks")


def draw_5f(ax: plt.Axes) -> None:
    rows = _data(5, "f")
    _clean_axis(ax)
    ax.set_title("Revision 5 release gate", loc="left", fontweight="bold")
    for index, row in enumerate(rows):
        y = 0.78 - index * 0.20
        status = row["status"]
        color = "#D8F1EA" if status == "pass" else "#FFF4D6"
        edge = TEAL if status == "pass" else GOLD
        _box(ax, (0.10, y), 0.80, 0.14, f"{row['gate']}  —  {status.replace('_', ' ').upper()}",
             facecolor=color, edgecolor=edge, fontsize=6.5)
        if index < len(rows) - 1:
            _arrow(ax, (0.50, y), (0.50, y - 0.06))


def draw_5f_status(ax: plt.Axes) -> None:
    _status_matrix_panel(ax, 5, "f", "gate", "Release-gate status")


DRAWERS: dict[tuple[int, str], Callable[[plt.Axes], None]] = {
    (1, "a"): draw_1a, (1, "b"): draw_1b, (1, "c"): draw_1c, (1, "d"): draw_1d,
    (2, "a"): draw_2a, (2, "b"): draw_2b, (2, "c"): draw_2c, (2, "d"): draw_2d,
    (3, "a"): draw_3a, (3, "b"): draw_3b, (3, "c"): draw_3c, (3, "d"): draw_3d,
    (3, "e"): draw_3e, (3, "f"): draw_3f,
    (4, "a"): draw_4a, (4, "b"): draw_4b, (4, "c"): draw_4c, (4, "d"): draw_4d, (4, "e"): draw_4e,
    (5, "a"): draw_5a, (5, "b"): draw_5b, (5, "c"): draw_5c, (5, "d"): draw_5d,
    (5, "e"): draw_5e, (5, "f"): draw_5f_status,
}

LAYOUTS = {
    1: (2, 2, 7.2047, 6.2),
    2: (2, 2, 7.2047, 6.2),
    3: (3, 2, 7.2047, 9.0),
    4: (3, 2, 7.2047, 8.6),
    5: (3, 2, 7.2047, 8.6),
}


def _export_panel(fig_number: int, panel: str, drawer: Callable[[plt.Axes], None]) -> list[str]:
    panel_root = FIGURE_ROOT / f"fig{fig_number:02d}" / "panels"
    panel_root.mkdir(parents=True, exist_ok=True)
    figure, axis = plt.subplots(figsize=(4.2, 3.2), constrained_layout=True)
    drawer(axis)
    stem = panel_root / f"fig{fig_number:02d}_{panel}"
    outputs = []
    for suffix, dpi in (("svg", 300), ("pdf", 300), ("png", 300)):
        path = stem.with_suffix(f".{suffix}")
        figure.savefig(path, dpi=dpi, bbox_inches="tight", facecolor=WHITE)
        outputs.append(str(path))
    plt.close(figure)
    return outputs


def _visual_qa(figure: plt.Figure, axes: list[plt.Axes], fig_number: int) -> dict[str, Any]:
    figure.canvas.draw()
    renderer = figure.canvas.get_renderer()
    figure_box = figure.bbox
    clipped: list[str] = []
    for axis_index, axis in enumerate(axes):
        for text_index, text in enumerate(axis.texts):
            if not text.get_visible() or not text.get_text().strip():
                continue
            box = text.get_window_extent(renderer=renderer)
            if box.x0 < figure_box.x0 - 2 or box.y0 < figure_box.y0 - 2 or box.x1 > figure_box.x1 + 2 or box.y1 > figure_box.y1 + 2:
                clipped.append(f"axis_{axis_index}_text_{text_index}")
    return {
        "figure": fig_number,
        "panel_count": len(axes),
        "font_family": list(plt.rcParams["font.sans-serif"]),
        "panel_labels_added_during_assembly": True,
        "editable_text_svg": plt.rcParams["svg.fonttype"] == "none",
        "white_background": True,
        "clipped_text_candidates": clipped,
        "passed": not clipped,
    }


def _assemble_figure(fig_number: int) -> dict[str, Any]:
    panels = sorted(panel for (number, panel) in DRAWERS if number == fig_number)
    rows, columns, width, height = LAYOUTS[fig_number]
    figure, axes_array = plt.subplots(rows, columns, figsize=(width, height), constrained_layout=True)
    axes = list(np.asarray(axes_array).ravel())
    for index, panel in enumerate(panels):
        DRAWERS[(fig_number, panel)](axes[index])
        axes[index].text(-0.10, 1.06, panel, transform=axes[index].transAxes,
                         fontweight="bold", fontsize=11, va="top", ha="left")
    for axis in axes[len(panels):]:
        axis.axis("off")
    final_root = FIGURE_ROOT / f"fig{fig_number:02d}" / "final"
    final_root.mkdir(parents=True, exist_ok=True)
    stem = final_root / f"fig{fig_number:02d}"
    outputs = []
    for suffix, dpi in (("svg", 300), ("pdf", 300), ("tiff", 600), ("png", 300)):
        path = stem.with_suffix(f".{suffix}")
        figure.savefig(path, dpi=dpi, facecolor=WHITE)
        outputs.append(str(path))
    qa = _visual_qa(figure, axes[:len(panels)], fig_number)
    atomic_write_json(final_root / f"fig{fig_number:02d}_visual_qa.json", qa)
    plt.close(figure)
    return {"figure": fig_number, "panels": panels, "outputs": outputs, "qa": qa}


def build_publication_figures(*, build_all: bool = True, backend: str = "python") -> dict[str, Any]:
    if backend != "python":
        raise ValueError("Publication figures are fixed to the Python backend")
    export_publication_source_data("TAPDW-1.0")
    panel_outputs = []
    for (fig_number, panel), drawer in DRAWERS.items():
        panel_outputs.extend(_export_panel(fig_number, panel, drawer))
    final = [_assemble_figure(fig_number) for fig_number in sorted(LAYOUTS)]
    return {
        "status": "completed",
        "backend": backend,
        "independent_panels": len(DRAWERS),
        "panel_files": len(panel_outputs),
        "final_figures": len(final),
        "all_visual_qa_passed": all(item["qa"]["passed"] for item in final),
        "figures": final,
    }
