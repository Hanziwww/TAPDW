from __future__ import annotations

from pathlib import Path

import pandas as pd

from .config import SQL_DIR, TABLE_OUTPUT_DIR, ensure_output_directories
from .db import connect_database


CORE_COHORT_SQL = SQL_DIR / "01_core_cohort.sql"


def build_core_cohort() -> pd.DataFrame:
    """Return the one-row-per-encounter starter cohort."""
    sql = CORE_COHORT_SQL.read_text(encoding="utf-8")
    connection = connect_database()
    try:
        cohort = connection.execute(sql).df()
    finally:
        connection.close()
    if len(cohort) != 1_775 or not cohort["encounter_id"].is_unique:
        raise RuntimeError("Core cohort must contain 1,775 unique encounters")
    return cohort


def export_core_cohort(
    csv_path: str | Path | None = None,
    parquet_path: str | Path | None = None,
) -> tuple[Path, Path]:
    ensure_output_directories()
    csv_path = Path(csv_path or TABLE_OUTPUT_DIR / "analysis_cohort.csv")
    parquet_path = Path(parquet_path or TABLE_OUTPUT_DIR / "analysis_cohort.parquet")
    cohort = build_core_cohort()
    cohort.to_csv(csv_path, index=False, encoding="utf-8-sig")
    cohort.to_parquet(parquet_path, index=False)
    return csv_path, parquet_path
