from __future__ import annotations

from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

from .config import FIGURE_OUTPUT_DIR, TABLE_OUTPUT_DIR, ensure_output_directories


SELECTED_COVERAGE_COLUMNS = [
    "age_years",
    "sex",
    "asa_class",
    "procedure_category",
    "anesthesia_duration_minutes",
    "procedure_duration_minutes",
    "map_min_anesthesia_window",
    "spo2_min_anesthesia_window",
    "pacu_length_of_stay_minutes",
    "one_lung_ventilation_exposed",
]


def write_descriptive_outputs(cohort: pd.DataFrame) -> dict[str, Path]:
    ensure_output_directories()
    sns.set_theme(style="whitegrid", context="notebook")

    summary_rows = [
        {"metric": "patients", "value": int(cohort["patient_id"].nunique())},
        {"metric": "encounters", "value": int(cohort["encounter_id"].nunique())},
        {"metric": "age_mean", "value": float(cohort["age_years"].mean())},
        {"metric": "age_sd", "value": float(cohort["age_years"].std())},
        {
            "metric": "female_encounters",
            "value": int(cohort["sex"].astype("string").str.lower().isin({"female", "f"}).sum()),
        },
        {"metric": "olv_positive", "value": int((cohort["one_lung_ventilation_exposed"] == True).sum())},
        {"metric": "neuromuscular_reversal_positive", "value": int((cohort["neuromuscular_block_reversal_exposed"] == True).sum())},
    ]
    summary_path = TABLE_OUTPUT_DIR / "cohort_summary.csv"
    pd.DataFrame(summary_rows).to_csv(summary_path, index=False, encoding="utf-8-sig")

    missingness = pd.DataFrame({
        "variable": SELECTED_COVERAGE_COLUMNS,
        "missing_n": [int(cohort[column].isna().sum()) for column in SELECTED_COVERAGE_COLUMNS],
        "coverage_percent": [float(cohort[column].notna().mean() * 100) for column in SELECTED_COVERAGE_COLUMNS],
    }).sort_values("coverage_percent")
    missingness_path = TABLE_OUTPUT_DIR / "selected_variable_coverage.csv"
    missingness.to_csv(missingness_path, index=False, encoding="utf-8-sig")

    age_path = FIGURE_OUTPUT_DIR / "age_distribution.png"
    fig, ax = plt.subplots(figsize=(7.2, 4.5))
    sns.histplot(cohort["age_years"].dropna(), bins=24, color="#1f778d", ax=ax)
    ax.set(xlabel="Age (years)", ylabel="Encounters", title="Age distribution")
    fig.tight_layout()
    fig.savefig(age_path, dpi=300)
    plt.close(fig)

    procedure_path = FIGURE_OUTPUT_DIR / "procedure_categories.png"
    categories = cohort["procedure_category"].fillna("Unknown").value_counts().head(10).sort_values()
    fig, ax = plt.subplots(figsize=(7.2, 4.8))
    categories.plot.barh(color="#2a9d8f", ax=ax)
    ax.set(xlabel="Encounters", ylabel="", title="Most frequent procedure categories")
    fig.tight_layout()
    fig.savefig(procedure_path, dpi=300)
    plt.close(fig)

    coverage_path = FIGURE_OUTPUT_DIR / "selected_variable_coverage.png"
    fig, ax = plt.subplots(figsize=(7.2, 5.0))
    ax.barh(missingness["variable"], missingness["coverage_percent"], color="#e9b44c")
    ax.set(xlim=(0, 100), xlabel="Coverage (%)", ylabel="", title="Selected-variable coverage")
    fig.tight_layout()
    fig.savefig(coverage_path, dpi=300)
    plt.close(fig)

    return {
        "summary": summary_path,
        "missingness": missingness_path,
        "age_figure": age_path,
        "procedure_figure": procedure_path,
        "coverage_figure": coverage_path,
    }
