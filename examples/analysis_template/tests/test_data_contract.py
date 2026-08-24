from __future__ import annotations

from pathlib import Path

from tapdw_analysis.cohort import build_core_cohort
from tapdw_analysis.config import SQL_DIR
from tapdw_analysis.db import connect_database, list_tables
from tapdw_analysis.validation import validate_dataset


def test_invariant_counts_and_privacy_contract() -> None:
    report = validate_dataset(check_checksum=False)
    assert report["passed"], report


def test_core_cohort_is_one_row_per_encounter() -> None:
    cohort = build_core_cohort()
    assert len(cohort) == 1_775
    assert cohort["encounter_id"].is_unique
    assert cohort["patient_id"].nunique() == 1_651


def test_required_tables_exist() -> None:
    required = {
        "patients",
        "encounters",
        "encounter_features",
        "vitals_long",
        "feature_definitions",
        "medication_administrations_canonical",
        "one_lung_ventilation",
        "recovery_outcomes_canonical",
    }
    assert required <= set(list_tables())


def test_example_sql_files_execute() -> None:
    connection = connect_database()
    try:
        for path in sorted(SQL_DIR.glob("*.sql")):
            sql = path.read_text(encoding="utf-8").rstrip().rstrip(";")
            connection.execute(f"SELECT * FROM ({sql}) AS example_query LIMIT 1").fetchall()
    finally:
        connection.close()
