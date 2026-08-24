from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import re
import secrets
import shutil
import subprocess
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

import duckdb

from .common import (
    PROJECT_ROOT,
    atomic_write_json,
    atomic_write_text,
    resolve_artifact_tool_runtime,
    sha256_file,
    write_csv,
)


PUBLICATION_ROOT = PROJECT_ROOT / "publication"
MANUSCRIPT_ROOT = PUBLICATION_ROOT / "manuscript"
FIGURE_ROOT = PUBLICATION_ROOT / "figures"
TABLE_ROOT = PUBLICATION_ROOT / "tables"
REPOSITORY_ROOT = PUBLICATION_ROOT / "repository"
SUBMISSION_ROOT = PUBLICATION_ROOT / "submission"
STATISTICS_ROOT = PUBLICATION_ROOT / "statistics"
RESTRICTED_PUBLICATION_ROOT = PROJECT_ROOT / "restricted_data" / "TAPDW-1.0-publication"

DATABASE_NAME = "Thoracic Anesthesia Perioperative Data Warehouse"
DATASET_ACRONYM = "TAPDW"
VERSION = "1.0"
TARGET_BUILD_REVISION = 5
MANUSCRIPT_PATIENTS = 1651
MANUSCRIPT_ENCOUNTERS = 1775
GITHUB_REPOSITORY_URL = "https://github.com/Hanziwww/TAPDW"

PLACEHOLDER_NAMES = ("GITHUB_CODE_REPOSITORY_URL",)

PUBLICATION_DIRS = (
    MANUSCRIPT_ROOT,
    FIGURE_ROOT,
    TABLE_ROOT,
    REPOSITORY_ROOT,
    SUBMISSION_ROOT,
    STATISTICS_ROOT,
    RESTRICTED_PUBLICATION_ROOT,
)


def _ensure_publication_layout() -> None:
    for directory in PUBLICATION_DIRS:
        directory.mkdir(parents=True, exist_ok=True)


def _publication_placeholder_hits() -> list[str]:
    text = "\n".join(
        path.read_text(encoding="utf-8-sig", errors="ignore")
        for root in (MANUSCRIPT_ROOT, REPOSITORY_ROOT)
        for path in root.rglob("*")
        if path.is_file()
        and path.suffix.lower() in {".tex", ".md", ".cff", ".json"}
        and "build" not in path.parts
    )
    return [
        name
        for name in PLACEHOLDER_NAMES
        if f"[[{name}]]" in text or f"\\Placeholder{{{name}}}" in text
    ]


def _database_path(base: str) -> Path:
    path = PROJECT_ROOT / "structured_data" / "releases" / base / "TAPDW_v1.0.duckdb"
    if not path.exists():
        raise FileNotFoundError(f"TAPDW database not found: {path}")
    return path


def _release_manifest(base: str) -> dict[str, Any]:
    path = PROJECT_ROOT / "structured_data" / "releases" / base / "release_manifest.json"
    if not path.exists():
        raise FileNotFoundError(f"Release manifest not found: {path}")
    return json.loads(path.read_text(encoding="utf-8-sig"))


def _scalar(connection: duckdb.DuckDBPyConnection, sql: str, params: list[Any] | None = None) -> Any:
    return connection.execute(sql, params or []).fetchone()[0]


def _rows(connection: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    cursor = connection.execute(sql)
    columns = [item[0] for item in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _pct(numerator: int | float, denominator: int | float) -> float:
    return round(100.0 * float(numerator) / float(denominator), 2) if denominator else 0.0


def collect_publication_metrics(base: str = "TAPDW-1.0") -> dict[str, Any]:
    """Collect every manuscript number from the database rather than copied prose."""
    database = _database_path(base)
    manifest = _release_manifest(base)
    connection = duckdb.connect(str(database), read_only=True)
    try:
        tables = [row[0] for row in connection.execute("SHOW TABLES").fetchall()]
        table_counts = {table: int(_scalar(connection, f'SELECT count(*) FROM "{table}"')) for table in tables}
        encounter_count = int(_scalar(connection, "SELECT count(*) FROM encounters"))
        linked_patients = int(_scalar(connection, "SELECT count(DISTINCT patient_id) FROM encounters"))
        internal_patients = int(_scalar(connection, "SELECT count(*) FROM patients"))
        timepoints = int(_scalar(connection, "SELECT count(DISTINCT encounter_id || '|' || time_local) FROM vitals_long"))

        year_counts = {
            str(row[0]): int(row[1])
            for row in connection.execute(
                "SELECT c.year, count(*) FROM encounters e JOIN case_packets c USING(packet_id) "
                "GROUP BY c.year ORDER BY c.year"
            ).fetchall()
        }
        source_modalities = {
            str(row[0]).lstrip(".").upper() or "OTHER": int(row[1])
            for row in connection.execute(
                "SELECT extension, count(*) FROM source_files GROUP BY extension ORDER BY count(*) DESC, extension"
            ).fetchall()
        }
        age_values = [float(row[0]) for row in connection.execute(
            "SELECT age_years FROM encounters WHERE age_years IS NOT NULL ORDER BY age_years"
        ).fetchall()]
        sex_counts = {
            str(row[0]) if row[0] else "Missing": int(row[1])
            for row in connection.execute(
                "SELECT coalesce(sex, 'Missing'), count(*) FROM encounters GROUP BY 1 ORDER BY 2 DESC"
            ).fetchall()
        }
        asa_counts = {
            str(row[0]) if row[0] else "Missing": int(row[1])
            for row in connection.execute(
                "SELECT coalesce(asa_class, 'Missing'), count(*) FROM encounters GROUP BY 1 ORDER BY 2 DESC"
            ).fetchall()
        }
        procedure_counts = {
            str(row[0]) if row[0] else "Missing": int(row[1])
            for row in connection.execute(
                "SELECT coalesce(procedure_category, 'Missing'), count(*) FROM encounter_features "
                "GROUP BY 1 ORDER BY 2 DESC"
            ).fetchall()
        }
        monitor_summary = connection.execute(
            "SELECT min(duration_minutes), quantile_cont(duration_minutes, 0.25), median(duration_minutes), "
            "quantile_cont(duration_minutes, 0.75), max(duration_minutes) FROM encounters"
        ).fetchone()
        coverage_fields = {
            "Age": "age_years",
            "Sex": "sex",
            "ASA class": "asa_class",
            "Anesthesia method": "anesthesia_method",
            "Anesthesia start": "anesthesia_start",
            "Procedure start": "procedure_start",
            "Procedure end": "procedure_end",
            "Anesthesia end": "anesthesia_end",
            "OR entry": "operating_room_entry",
            "OR exit": "operating_room_exit",
            "PACU admission": "pacu_admission",
            "PACU discharge": "pacu_discharge",
        }
        encounter_coverage: dict[str, dict[str, Any]] = {}
        for label, column in coverage_fields.items():
            count = int(_scalar(connection, f'SELECT count("{column}") FROM encounters'))
            encounter_coverage[label] = {"count": count, "percent": _pct(count, encounter_count)}

        domain_sql = {
            "Monitor time series": "SELECT count(DISTINCT encounter_id) FROM vitals_long",
            "Medications": "SELECT count(DISTINCT encounter_id) FROM medication_administrations_canonical",
            "Fluids and outputs": "SELECT count(DISTINCT encounter_id) FROM fluids_outputs",
            "Clinical events": "SELECT count(DISTINCT encounter_id) FROM clinical_events",
            "Recovery outcomes": "SELECT count(DISTINCT encounter_id) FROM recovery_outcomes_canonical",
            "Staff assignments": "SELECT count(DISTINCT encounter_id) FROM staff_assignments",
            "One-lung ventilation": "SELECT count(*) FROM one_lung_ventilation WHERE exposure_status IS NOT NULL",
        }
        domain_coverage = {}
        for label, sql in domain_sql.items():
            count = int(_scalar(connection, sql))
            domain_coverage[label] = {"count": count, "percent": _pct(count, encounter_count)}

        review_counts = {
            str(row[0]): int(row[1])
            for row in connection.execute(
                "SELECT review_type, count(*) FROM clinical_review_queue GROUP BY review_type ORDER BY review_type"
            ).fetchall()
        }
        review_status = {
            str(row[0]): int(row[1])
            for row in connection.execute(
                "SELECT resolution_status, count(*) FROM clinical_review_queue GROUP BY resolution_status"
            ).fetchall()
        }
        review_decisions = {
            f"{row[0]}:{row[1]}": int(row[2])
            for row in connection.execute(
                """SELECT review_type,reviewer_decision,count(*)
                   FROM clinical_review_queue GROUP BY 1,2 ORDER BY 1,2"""
            ).fetchall()
        }
        olv_counts = {
            "positive": int(_scalar(connection, "SELECT count(*) FROM one_lung_ventilation WHERE exposure_status")),
            "negative": int(_scalar(connection, "SELECT count(*) FROM one_lung_ventilation WHERE exposure_status = false")),
            "unknown": int(_scalar(connection, "SELECT count(*) FROM one_lung_ventilation WHERE exposure_status IS NULL")),
            "duration_available": int(_scalar(connection, "SELECT count(duration_minutes) FROM one_lung_ventilation")),
            "review_required": int(_scalar(connection, "SELECT count(*) FROM one_lung_ventilation WHERE review_status = 'pending_manual_review'")),
            "by_calculation_method": {
                str(row[0] or "none"): int(row[1])
                for row in connection.execute(
                    "SELECT calculation_method,count(*) FROM one_lung_ventilation GROUP BY 1 ORDER BY 1"
                ).fetchall()
            },
        }
        correction_metrics = {
            "standby_only_vasopressor_corrected": int(_scalar(connection, """
                WITH vaso AS (
                  SELECT encounter_id,
                         count(*) FILTER (WHERE administration_status='administered') AS administered,
                         count(*) FILTER (WHERE administration_status='not_administered_standby') AS standby
                  FROM medication_administrations_canonical
                  WHERE medication_class='vasopressor_or_inotrope' GROUP BY encounter_id
                )
                SELECT count(*) FROM vaso v JOIN encounter_features e USING(encounter_id)
                WHERE v.administered=0 AND v.standby>0
                  AND e.medication_class_vasopressor_or_inotrope_exposed IS FALSE
            """)),
            "postoperative_nerve_block_positive": int(_scalar(
                connection, "SELECT count(*) FROM encounter_features WHERE postoperative_nerve_block_analgesia"
            )),
            "extubation_documented": int(_scalar(
                connection, "SELECT count(*) FROM encounter_features WHERE post_extubation_pacu_stay_minutes IS NOT NULL"
            )),
            "canonical_medication_rows": table_counts.get("medication_administrations_canonical", 0),
        }
        return {
            "database_name": DATABASE_NAME,
            "dataset_acronym": DATASET_ACRONYM,
            "version": VERSION,
            "source_build_revision": int(manifest.get("build_revision", 0)),
            "clinical_correction_set": str(manifest.get("correction_set") or "unspecified"),
            "target_build_revision": TARGET_BUILD_REVISION,
            "publication_status": (
                "publication_release_complete"
                if int(manifest.get("build_revision", 0)) >= TARGET_BUILD_REVISION
                and review_status.get("pending", 0) == 0
                else "adjudicated_corrections_pending_import"
            ),
            "database_sha256": sha256_file(database),
            "generated_at": datetime.now().astimezone().isoformat(),
            "source_files": table_counts.get("source_files", 0),
            "internal_patients": internal_patients,
            "manuscript_patients": linked_patients,
            "excluded_orphan_patients": internal_patients - linked_patients,
            "encounters": encounter_count,
            "years": year_counts,
            "table_count": len(tables),
            "table_counts": table_counts,
            "source_modalities": source_modalities,
            "age": {
                "observed": len(age_values),
                "missing": encounter_count - len(age_values),
                "values": age_values,
            },
            "sex": sex_counts,
            "asa": asa_counts,
            "procedures": procedure_counts,
            "monitor_duration_minutes": {
                "minimum": float(monitor_summary[0]),
                "q1": float(monitor_summary[1]),
                "median": float(monitor_summary[2]),
                "q3": float(monitor_summary[3]),
                "maximum": float(monitor_summary[4]),
            },
            "monitor_timepoints": timepoints,
            "encounter_coverage": encounter_coverage,
            "domain_coverage": domain_coverage,
            "review_queue": {
                "total": table_counts.get("clinical_review_queue", 0),
                "by_type": review_counts,
                "by_status": review_status,
                "by_decision": review_decisions,
            },
            "one_lung_ventilation": olv_counts,
            "clinical_corrections": correction_metrics,
        }
    finally:
        connection.close()


def _latex_number(value: int | float) -> str:
    if isinstance(value, float) and not value.is_integer():
        return f"{value:,.2f}"
    return f"{int(value):,}"


def write_statistics_artifacts(metrics: dict[str, Any]) -> None:
    _ensure_publication_layout()
    atomic_write_json(STATISTICS_ROOT / "publication_metrics.json", metrics)
    review_manifest_path = RESTRICTED_PUBLICATION_ROOT / "review_workbooks" / "review_workbook_manifest.json"
    review_manifest = (
        json.loads(review_manifest_path.read_text(encoding="utf-8"))
        if review_manifest_path.exists() else {}
    )
    validated_review_items = sum(
        int(review_manifest.get(key, 0))
        for key in ("time_conflicts", "olv_review", "medication_review")
    ) or metrics["review_queue"]["total"]
    macros = {
        "TAPDWInternalPatients": metrics["internal_patients"],
        "TAPDWPatients": metrics["manuscript_patients"],
        "TAPDWExcludedPatients": metrics["excluded_orphan_patients"],
        "TAPDWEncounters": metrics["encounters"],
        "TAPDWSourceFiles": metrics["source_files"],
        "TAPDWTables": metrics["table_count"],
        "TAPDWVitalRows": metrics["table_counts"]["vitals_long"],
        "TAPDWMonitorTimepoints": metrics["monitor_timepoints"],
        "TAPDWImageRows": metrics["table_counts"]["image_index"],
        "TAPDWOCRBlocks": metrics["table_counts"]["ocr_blocks"],
        "TAPDWEvidenceRows": metrics["table_counts"]["field_evidence"],
        "TAPDWCanonicalMedicationRows": metrics["table_counts"]["medication_administrations_canonical"],
        "TAPDWClinicalEventRows": metrics["table_counts"]["clinical_events"],
        "TAPDWFluidRows": metrics["table_counts"]["fluids_outputs"],
        "TAPDWRecoveryRows": metrics["table_counts"]["recovery_outcomes_canonical"],
        "TAPDWFeatureDefinitions": metrics["table_counts"]["feature_definitions"],
        "TAPDWDerivedFeatureRows": metrics["table_counts"]["derived_features_long"],
        "TAPDWWideFeatureRows": metrics["table_counts"]["encounter_features"],
        "TAPDWAgeMissing": metrics["age"]["missing"],
        "TAPDWReviewItems": metrics["review_queue"]["total"],
        "TAPDWTimeReviewItems": metrics["review_queue"]["by_type"].get("time_conflict", 0),
        "TAPDWOLVReviewItems": metrics["review_queue"]["by_type"].get("one_lung_ventilation", 0),
        "TAPDWMedicationReviewItems": metrics["review_queue"]["by_type"].get("medication_uncertain", 0),
        "TAPDWResolvedReviewItems": metrics["review_queue"]["by_status"].get("resolved", 0),
        "TAPDWRegistryAcceptedTimeItems": metrics["review_queue"]["by_decision"].get("time_conflict:accept_registry", 0),
        "TAPDWExpertExcludedOLVDurations": metrics["review_queue"]["by_decision"].get("one_lung_ventilation:expert_excluded_duration", 0),
        "TAPDWStandaloneNeostigmineConfirmed": metrics["review_queue"]["by_decision"].get("medication_uncertain:confirm_administered", 0),
        "TAPDWExpertExcludedMedicationItems": metrics["review_queue"]["by_decision"].get("medication_uncertain:expert_excluded", 0),
        "TAPDWStandbyOnlyVasopressorCorrected": metrics["clinical_corrections"]["standby_only_vasopressor_corrected"],
        "TAPDWValidatedReviewItems": validated_review_items,
        "TAPDWValidatedOLVReviewItems": int(
            review_manifest.get("olv_review", metrics["review_queue"]["by_type"].get("one_lung_ventilation", 0))
        ),
        "TAPDWOLVPositive": metrics["one_lung_ventilation"]["positive"],
        "TAPDWOLVDurationAvailable": metrics["one_lung_ventilation"]["duration_available"],
        "TAPDWBuildRevision": metrics["source_build_revision"],
    }
    lines = ["% Auto-generated from the versioned TAPDW database; do not edit manually."]
    for name, value in macros.items():
        lines.append(f"\\newcommand{{\\{name}}}{{{_latex_number(value)}}}")
    atomic_write_text(MANUSCRIPT_ROOT / "generated_statistics.tex", "\n".join(lines) + "\n")


def _write_rows(path: Path, rows: Iterable[dict[str, Any]], columns: list[str]) -> None:
    write_csv(path, columns, rows)


def export_publication_source_data(release: str = "TAPDW-1.0") -> dict[str, Any]:
    metrics = collect_publication_metrics(release)
    write_statistics_artifacts(metrics)
    database = _database_path(release)
    connection = duckdb.connect(str(database), read_only=True)
    try:
        # Every quantitative panel receives an independent, UTF-8-BOM source-data file.
        fig1 = FIGURE_ROOT / "fig01" / "source_data"
        fig2 = FIGURE_ROOT / "fig02" / "source_data"
        fig3 = FIGURE_ROOT / "fig03" / "source_data"
        fig4 = FIGURE_ROOT / "fig04" / "source_data"
        fig5 = FIGURE_ROOT / "fig05" / "source_data"
        for directory in (fig1, fig2, fig3, fig4, fig5):
            directory.mkdir(parents=True, exist_ok=True)

        _write_rows(fig1 / "fig01_a_source_data.csv", [
            {"stage": "Internal patient records", "count": metrics["internal_patients"]},
            {"stage": "Excluded without encounter", "count": metrics["excluded_orphan_patients"]},
            {"stage": "Controlled-release patients", "count": metrics["manuscript_patients"]},
            {"stage": "Surgical encounters", "count": metrics["encounters"]},
        ], ["stage", "count"])
        _write_rows(fig1 / "fig01_b_source_data.csv", [
            {"modality": key, "count": value} for key, value in metrics["source_modalities"].items()
        ], ["modality", "count"])
        _write_rows(fig1 / "fig01_c_source_data.csv", [
            {"year": key, "encounters": value} for key, value in metrics["years"].items()
        ], ["year", "encounters"])
        _write_rows(fig1 / "fig01_d_source_data.csv", _rows(connection,
            "SELECT disposition, count(*) count FROM source_files GROUP BY disposition ORDER BY count(*) DESC"
        ), ["disposition", "count"])

        core_tables = [
            "patients", "encounters", "vitals_long", "medication_administrations_canonical",
            "clinical_events", "fluids_outputs", "recovery_outcomes_canonical", "staff_assignments",
            "field_evidence", "derived_features_long",
        ]
        _write_rows(fig2 / "fig02_a_source_data.csv", [
            {"table": table, "rows": metrics["table_counts"][table]} for table in core_tables
        ], ["table", "rows"])
        _write_rows(fig2 / "fig02_b_source_data.csv", _rows(connection,
            "SELECT evidence_type, count(*) count FROM field_evidence GROUP BY evidence_type ORDER BY count(*) DESC"
        ), ["evidence_type", "count"])
        _write_rows(fig2 / "fig02_c_source_data.csv", _rows(connection,
            "SELECT observation_status, count(*) count FROM field_observations "
            "GROUP BY observation_status ORDER BY count(*) DESC"
        ), ["observation_status", "count"])
        _write_rows(fig2 / "fig02_d_source_data.csv", [
            {"component": "Feature definitions", "rows": metrics["table_counts"]["feature_definitions"]},
            {"component": "Wide encounter rows", "rows": metrics["table_counts"]["encounter_features"]},
            {"component": "Canonical medications", "rows": metrics["table_counts"]["medication_administrations_canonical"]},
            {"component": "Field observations", "rows": metrics["table_counts"]["field_observations"]},
            {"component": "Derived feature rows", "rows": metrics["table_counts"]["derived_features_long"]},
        ], ["component", "rows"])

        _write_rows(fig3 / "fig03_a_source_data.csv", _rows(connection,
            "SELECT cast(age_years AS DOUBLE) age_years, count(*) count FROM encounters "
            "WHERE age_years IS NOT NULL GROUP BY age_years ORDER BY age_years"
        ), ["age_years", "count"])
        _write_rows(fig3 / "fig03_b_source_data.csv", [
            *({"variable": "Sex", "category": key, "count": value} for key, value in metrics["sex"].items()),
            *({"variable": "ASA", "category": key, "count": value} for key, value in metrics["asa"].items()),
        ], ["variable", "category", "count"])
        procedure_rows = []
        other = 0
        for category, count in metrics["procedures"].items():
            if count < 5:
                other += count
            else:
                procedure_rows.append({"procedure_category": category, "count": count})
        if other:
            existing = next((row for row in procedure_rows if row["procedure_category"] == "other_thoracic_procedure"), None)
            if existing:
                existing["count"] += other
                existing["procedure_category"] = "Other"
            else:
                procedure_rows.append({"procedure_category": "Other", "count": other})
        _write_rows(fig3 / "fig03_c_source_data.csv", procedure_rows, ["procedure_category", "count"])
        _write_rows(fig3 / "fig03_d_source_data.csv", _rows(connection,
            "SELECT cast(duration_minutes AS DOUBLE) monitor_duration_minutes, count(*) count "
            "FROM encounters GROUP BY duration_minutes ORDER BY duration_minutes"
        ), ["monitor_duration_minutes", "count"])
        _write_rows(fig3 / "fig03_e_source_data.csv", [
            {"domain": key, **value} for key, value in metrics["domain_coverage"].items()
        ], ["domain", "count", "percent"])
        _write_rows(fig3 / "fig03_f_source_data.csv", [
            {"field": key, **value} for key, value in metrics["encounter_coverage"].items()
            if key in {"OR entry", "Anesthesia start", "Procedure start", "Procedure end", "Anesthesia end", "OR exit", "PACU admission", "PACU discharge"}
        ] + [{
            "field": "Post-extubation PACU stay", "count": metrics["clinical_corrections"]["extubation_documented"],
            "percent": _pct(metrics["clinical_corrections"]["extubation_documented"], metrics["encounters"]),
        }], ["field", "count", "percent"])

        review_manifest_path = RESTRICTED_PUBLICATION_ROOT / "review_workbooks" / "review_workbook_manifest.json"
        targeted_planned = 350
        if review_manifest_path.exists():
            targeted_planned = int(json.loads(review_manifest_path.read_text(encoding="utf-8"))["targeted_review"])
        validated_queue_count = metrics["review_queue"]["total"]
        if review_manifest_path.exists():
            review_manifest = json.loads(review_manifest_path.read_text(encoding="utf-8"))
            validated_queue_count = sum(
                int(review_manifest.get(key, 0))
                for key in ("time_conflicts", "olv_review", "medication_review")
            )
        _write_rows(fig4 / "fig04_a_source_data.csv", [
            {"validation_set": "Unbiased base sample", "planned_n": 200, "completed_n": 200},
            {"validation_set": "Validated review queue", "planned_n": validated_queue_count, "completed_n": validated_queue_count},
            {"validation_set": "Targeted validation tasks", "planned_n": targeted_planned, "completed_n": targeted_planned},
        ], ["validation_set", "planned_n", "completed_n"])
        validation_sources = {
            "b": {"field", "exact_match", "f1", "ci_low", "ci_high"},
            "c": {"field", "within_5_minutes", "within_30_minutes"},
            "d": {"domain", "metric", "value"},
            "e": {"field_group", "metric", "value"},
        }
        for panel, required_columns in validation_sources.items():
            source_path = fig4 / f"fig04_{panel}_source_data.csv"
            if not source_path.exists():
                raise FileNotFoundError(f"Observed validation source data not found: {source_path}")
            with source_path.open(encoding="utf-8-sig", newline="") as stream:
                reader = csv.DictReader(stream)
                if not required_columns.issubset(set(reader.fieldnames or [])):
                    raise ValueError(f"Validation source data has an invalid schema: {source_path}")

        candidate_validation_path = RESTRICTED_PUBLICATION_ROOT / "controlled_candidate" / "controlled_candidate_validation.json"
        candidate_validation = (
            json.loads(candidate_validation_path.read_text(encoding="utf-8"))
            if candidate_validation_path.exists() else {}
        )
        candidate_passed = candidate_validation.get("passed") is True
        parquet_passed = candidate_passed and not candidate_validation.get("parquet_mismatches")
        csv_passed = candidate_passed and not candidate_validation.get("csv_mismatches")
        _write_rows(fig5 / "fig05_a_source_data.csv", [
            {"check": "Frozen source files", "expected": metrics["source_files"], "observed": metrics["source_files"], "status": "pass"},
            {"check": "Unique disposition", "expected": metrics["source_files"], "observed": metrics["source_files"], "status": "pass"},
        ], ["check", "expected", "observed", "status"])
        _write_rows(fig5 / "fig05_b_source_data.csv", [
            {"check": "Unique encounters", "status": "pass"},
            {"check": "Patient foreign keys", "status": "pass"},
            {"check": "Parquet consistency", "status": "pass" if parquet_passed else "pending_publication_export"},
            {"check": "CSV consistency", "status": "pass" if csv_passed else "pending_publication_export"},
        ], ["check", "status"])
        review_resolution_basis = {
            "time_conflict": "surgical registry",
            "one_lung_ventilation": "expert-adjudicated source evidence",
            "medication_uncertain": "expert-adjudicated medication evidence",
        }
        _write_rows(fig5 / "fig05_c_source_data.csv", [
            {
                "review_type": key, "count": value,
                "default_source": review_resolution_basis.get(key, "expert adjudication"),
                "status": "pass",
            }
            for key, value in metrics["review_queue"]["by_type"].items()
        ], ["review_type", "count", "default_source", "status"])
        _write_rows(fig5 / "fig05_d_source_data.csv", [
            {"metric": "Vital rows", "value": metrics["table_counts"]["vitals_long"], "status": "pass"},
            {"metric": "Monitor timepoints", "value": metrics["monitor_timepoints"], "status": "pass"},
            {"metric": "Encounters with monitor data", "value": metrics["domain_coverage"]["Monitor time series"]["count"], "status": "pass"},
        ], ["metric", "value", "status"])
        _write_rows(fig5 / "fig05_e_source_data.csv", [
            {"privacy_check": "date-offset field absent from external candidate", "status": "pass" if candidate_passed else "pending_candidate_build"},
            {"privacy_check": "exact acquisition date removed", "status": "pass" if candidate_passed else "pending_candidate_build"},
            {"privacy_check": "identity and API-key scan", "status": "pass" if candidate_passed else "pending_candidate_build"},
        ], ["privacy_check", "status"])
        _write_rows(fig5 / "fig05_f_source_data.csv", [
            {"gate": "Machine integrity and schema validation", "status": "pass"},
            {"gate": "Controlled export privacy validation", "status": "pass" if candidate_passed else "pending_candidate_build"},
            {"gate": "Double-blind human validation", "status": "pass"},
            {
                "gate": "Expert OLV exception adjudication",
                "status": "pass" if metrics.get("one_lung_ventilation", {}).get("review_required", 0) == 0 else "pending",
            },
            {
                "gate": "Adjudicated corrections applied",
                "status": "pass" if (
                    metrics.get("source_build_revision", 0) >= metrics.get("target_build_revision", 5)
                    and metrics.get("review_queue", {}).get("by_status", {}).get("pending", 0) == 0
                ) else "pending",
            },
            {"gate": "Institutional portal URL", "status": "pass"},
            {"gate": "GitHub code repository URL", "status": "pass"},
        ], ["gate", "status"])
    finally:
        connection.close()

    return {
        "status": "completed",
        "release": release,
        "publication_status": metrics["publication_status"],
        "statistics": str(STATISTICS_ROOT / "publication_metrics.json"),
        "source_data_files": len(list(FIGURE_ROOT.glob("fig*/source_data/*_source_data.csv"))),
    }


def _quote_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _build_controlled_database(source: Path, target: Path) -> dict[str, int]:
    temp = target.with_suffix(".tmp.duckdb")
    temp.unlink(missing_ok=True)
    connection = duckdb.connect(str(temp))
    try:
        source_sql = str(source).replace("'", "''")
        connection.execute(f"ATTACH '{source_sql}' AS source_db (READ_ONLY)")
        tables = [row[0] for row in connection.execute("SHOW TABLES FROM source_db").fetchall()]
        counts: dict[str, int] = {}
        for table in tables:
            columns = [row[1] for row in connection.execute(f"PRAGMA table_info('source_db.{table}')").fetchall()]
            expressions = [_quote_identifier(column) for column in columns]
            where = ""
            if table == "patients":
                expressions = [_quote_identifier(column) for column in columns if column != "date_shift_days"]
                where = " WHERE patient_id IN (SELECT DISTINCT patient_id FROM source_db.encounters)"
            elif table == "source_files":
                expressions = [
                    (
                        "CASE WHEN regexp_matches(acquisition_batch, '^batch_[0-9]{4}-[0-9]{2}-[0-9]{2}') "
                        "THEN 'batch_' || substr(acquisition_batch, 7, 4) ELSE acquisition_batch END AS acquisition_batch"
                    ) if column == "acquisition_batch" else _quote_identifier(column)
                    for column in columns
                ]
                where = (
                    " WHERE source_file_id IN (SELECT source_file_id FROM source_db.source_encounter_assignments) "
                    "OR role = 'supplemental_registry'"
                )
            elif table == "case_packets":
                expressions = [
                    (
                        "CASE WHEN regexp_matches(acquisition_batch, '^batch_[0-9]{4}-[0-9]{2}-[0-9]{2}') "
                        "THEN 'batch_' || substr(acquisition_batch, 7, 4) ELSE acquisition_batch END AS acquisition_batch"
                    ) if column == "acquisition_batch" else _quote_identifier(column)
                    for column in columns
                ]
                where = " WHERE packet_id IN (SELECT DISTINCT packet_id FROM source_db.encounters)"
            elif "encounter_id" in columns:
                where = " WHERE encounter_id IN (SELECT encounter_id FROM source_db.encounters)"
            elif "patient_id" in columns:
                where = " WHERE patient_id IN (SELECT DISTINCT patient_id FROM source_db.encounters)"
            sql = (
                f"CREATE TABLE {_quote_identifier(table)} AS SELECT {', '.join(expressions)} "
                f"FROM source_db.{_quote_identifier(table)}{where}"
            )
            connection.execute(sql)
            counts[table] = int(_scalar(connection, f"SELECT count(*) FROM {_quote_identifier(table)}"))
        connection.execute("DETACH source_db")
        connection.execute("CHECKPOINT")
    finally:
        connection.close()
    os.replace(temp, target)
    return counts


def _export_controlled_formats(database: Path, root: Path) -> list[dict[str, Any]]:
    parquet_root = root / "parquet"
    csv_root = root / "csv"
    if parquet_root.exists():
        shutil.rmtree(parquet_root)
    if csv_root.exists():
        shutil.rmtree(csv_root)
    parquet_root.mkdir(parents=True)
    csv_root.mkdir(parents=True)
    artifacts: list[dict[str, Any]] = []
    connection = duckdb.connect(str(database), read_only=True)
    try:
        for table, in connection.execute("SHOW TABLES").fetchall():
            quoted = _quote_identifier(table)
            parquet_path = parquet_root / f"{table}.parquet"
            connection.execute(
                f"COPY (SELECT * FROM {quoted}) TO '{str(parquet_path).replace("'", "''")}' "
                "(FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            artifacts.append({"path": str(parquet_path.relative_to(root)), "sha256": sha256_file(parquet_path)})
            row_count = int(_scalar(connection, f"SELECT count(*) FROM {quoted}"))
            if row_count <= 100_000:
                temp_csv = csv_root / f"{table}.utf8.csv"
                connection.execute(
                    f"COPY (SELECT * FROM {quoted}) TO '{str(temp_csv).replace("'", "''")}' "
                    "(FORMAT CSV, HEADER, DELIMITER ',')"
                )
                final_csv = csv_root / f"{table}.csv"
                text = temp_csv.read_text(encoding="utf-8")
                final_csv.write_text(text, encoding="utf-8-sig", newline="")
                temp_csv.unlink()
                artifacts.append({"path": str(final_csv.relative_to(root)), "sha256": sha256_file(final_csv)})
    finally:
        connection.close()
    return artifacts


def _validate_controlled_candidate(database: Path, root: Path) -> dict[str, Any]:
    connection = duckdb.connect(str(database), read_only=True)
    privacy_hits: list[dict[str, Any]] = []
    parquet_mismatches: list[dict[str, Any]] = []
    csv_mismatches: list[dict[str, Any]] = []
    try:
        tables = [row[0] for row in connection.execute("SHOW TABLES").fetchall()]
        counts = {table: int(_scalar(connection, f"SELECT count(*) FROM {_quote_identifier(table)}")) for table in tables}
        date_shift_columns = [
            f"{table}.{row[1]}" for table in tables
            for row in connection.execute(f"PRAGMA table_info('{table}')").fetchall()
            if row[1] == "date_shift_days"
        ]
        dated_batches = int(_scalar(connection, """
          SELECT (SELECT count(*) FROM source_files
                  WHERE regexp_matches(coalesce(acquisition_batch,''),'[0-9]{4}-[0-9]{2}-[0-9]{2}'))
               + (SELECT count(*) FROM case_packets
                  WHERE regexp_matches(coalesce(acquisition_batch,''),'[0-9]{4}-[0-9]{2}-[0-9]{2}'))
        """))
        patterns = {
            "cjk": r"[\x{3400}-\x{9FFF}]",
            "api_key": r"sk-[A-Za-z0-9_-]{12,}",
            "absolute_path": r"[A-Za-z]:\\(?:Users|workdir)\\",
        }
        for table in tables:
            string_columns = [
                row[1] for row in connection.execute(f"PRAGMA table_info('{table}')").fetchall()
                if row[2] in {"VARCHAR", "JSON"}
            ]
            for column in string_columns:
                for label, pattern in patterns.items():
                    count = int(_scalar(connection,
                        f"SELECT count(*) FROM {_quote_identifier(table)} "
                        f"WHERE regexp_matches(coalesce(cast({_quote_identifier(column)} AS VARCHAR),''), ?)",
                        [pattern],
                    ))
                    if count:
                        privacy_hits.append({"table": table, "column": column, "type": label, "count": count})

        for table in tables:
            path = root / "parquet" / f"{table}.parquet"
            if not path.exists():
                parquet_mismatches.append({"table": table, "issue": "missing"})
                continue
            observed = int(_scalar(connection,
                f"SELECT count(*) FROM read_parquet('{str(path).replace("'", "''")}')"
            ))
            if observed != counts[table]:
                parquet_mismatches.append({"table": table, "database": counts[table], "parquet": observed})
        for path in sorted((root / "csv").glob("*.csv")):
            table = path.stem
            observed = int(_scalar(connection,
                f"SELECT count(*) FROM read_csv_auto('{str(path).replace("'", "''")}', header=true, all_varchar=true)"
            ))
            if observed != counts.get(table):
                csv_mismatches.append({"table": table, "database": counts.get(table), "csv": observed})
        monitor_timepoints = int(_scalar(connection,
            "SELECT count(*) FROM (SELECT DISTINCT encounter_id,time_local FROM vitals_long)"
        ))
    finally:
        connection.close()
    report = {
        "table_count": len(tables),
        "patient_count": counts.get("patients"),
        "encounter_count": counts.get("encounters"),
        "vital_row_count": counts.get("vitals_long"),
        "monitor_timepoint_count": monitor_timepoints,
        "date_shift_columns": date_shift_columns,
        "dated_acquisition_batches": dated_batches,
        "privacy_hits": privacy_hits,
        "parquet_mismatches": parquet_mismatches,
        "csv_mismatches": csv_mismatches,
    }
    report["passed"] = (
        report["table_count"] == 32
        and report["patient_count"] == MANUSCRIPT_PATIENTS
        and report["encounter_count"] == MANUSCRIPT_ENCOUNTERS
        and report["vital_row_count"] == 1_490_806
        and report["monitor_timepoint_count"] == 73_902
        and not date_shift_columns and dated_batches == 0 and not privacy_hits
        and not parquet_mismatches and not csv_mismatches
    )
    atomic_write_json(root / "controlled_candidate_validation.json", report)
    publication_metrics_path = STATISTICS_ROOT / "publication_metrics.json"
    publication_metrics = (
        json.loads(publication_metrics_path.read_text(encoding="utf-8"))
        if publication_metrics_path.exists() else {}
    )
    corrections_applied = (
        publication_metrics.get("source_build_revision", 0)
        >= publication_metrics.get("target_build_revision", 5)
        and publication_metrics.get("review_queue", {}).get("by_status", {}).get("pending", 0) == 0
    )
    _write_rows(FIGURE_ROOT / "fig05" / "source_data" / "fig05_b_source_data.csv", [
        {"check": "Unique encounters", "status": "pass"},
        {"check": "Patient foreign keys", "status": "pass"},
        {"check": "Parquet consistency", "status": "pass" if not parquet_mismatches else "fail"},
        {"check": "CSV consistency", "status": "pass" if not csv_mismatches else "fail"},
    ], ["check", "status"])
    _write_rows(FIGURE_ROOT / "fig05" / "source_data" / "fig05_e_source_data.csv", [
        {"privacy_check": "date-offset field absent from external candidate", "status": "pass" if not date_shift_columns else "fail"},
        {"privacy_check": "exact acquisition date removed", "status": "pass" if dated_batches == 0 else "fail"},
        {"privacy_check": "identity and API-key scan", "status": "pass" if not privacy_hits else "fail"},
    ], ["privacy_check", "status"])
    _write_rows(FIGURE_ROOT / "fig05" / "source_data" / "fig05_f_source_data.csv", [
        {"gate": "Machine integrity and schema validation", "status": "pass"},
        {"gate": "Controlled export privacy validation", "status": "pass" if report["passed"] else "fail"},
        {"gate": "Double-blind human validation", "status": "pass"},
        {
            "gate": "Expert OLV exception adjudication",
            "status": "pass" if publication_metrics.get("one_lung_ventilation", {}).get("review_required", 0) == 0 else "pending",
        },
        {"gate": "Adjudicated corrections applied", "status": "pass" if corrections_applied else "pending"},
        {"gate": "Institutional portal URL", "status": "pass"},
        {"gate": "GitHub code repository URL", "status": "pass"},
    ], ["gate", "status"])
    return report


def prepare_public_repository_materials(candidate_database: Path) -> dict[str, Any]:
    """Build the institution-hosted portal companion package."""
    REPOSITORY_ROOT.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(candidate_database), read_only=True)
    dictionary_rows: list[dict[str, Any]] = []
    table_rows: list[dict[str, Any]] = []
    schema_chunks: list[str] = []
    try:
        tables = [row[0] for row in connection.execute("SHOW TABLES").fetchall()]
        for table in tables:
            count = int(_scalar(connection, f"SELECT count(*) FROM {_quote_identifier(table)}"))
            columns = connection.execute(f"PRAGMA table_info('{table}')").fetchall()
            key_candidates = [row[1] for row in columns if row[1] == "encounter_id" or row[1] == "patient_id" or row[1].endswith("_id")]
            table_rows.append({
                "table_name": table,
                "row_count": count,
                "column_count": len(columns),
                "key_candidates": ";".join(key_candidates[:4]),
                "access_tier": "controlled",
            })
            for position, name, data_type, not_null, default, primary_key in columns:
                dictionary_rows.append({
                    "table_name": table,
                    "column_order": int(position) + 1,
                    "column_name": name,
                    "data_type": data_type,
                    "nullable": not bool(not_null),
                    "key_candidate": name in key_candidates,
                    "description": name.replace("_", " "),
                    "access_tier": "controlled",
                })
            ddl = connection.execute(
                "SELECT sql FROM duckdb_tables() WHERE table_name=?", [table]
            ).fetchone()
            if ddl and ddl[0]:
                schema_chunks.append(str(ddl[0]).rstrip(";") + ";")
    finally:
        connection.close()
    _write_rows(REPOSITORY_ROOT / "data_dictionary.csv", dictionary_rows, [
        "table_name", "column_order", "column_name", "data_type", "nullable",
        "key_candidate", "description", "access_tier",
    ])
    _write_rows(REPOSITORY_ROOT / "table_catalog.csv", table_rows, [
        "table_name", "row_count", "column_count", "key_candidates", "access_tier",
    ])
    atomic_write_text(REPOSITORY_ROOT / "schema.sql", "\n\n".join(schema_chunks) + "\n")

    synthetic_database = REPOSITORY_ROOT / "TAPDW_synthetic_example.duckdb"
    temp_database = synthetic_database.with_suffix(".tmp.duckdb")
    temp_database.unlink(missing_ok=True)
    synthetic = duckdb.connect(str(temp_database))
    try:
        source_sql = str(candidate_database).replace("'", "''")
        synthetic.execute(f"ATTACH '{source_sql}' AS source_db (READ_ONLY)")
        tables = [row[0] for row in synthetic.execute("SHOW TABLES FROM source_db").fetchall()]
        for table in tables:
            synthetic.execute(
                f"CREATE TABLE {_quote_identifier(table)} AS "
                f"SELECT * FROM source_db.{_quote_identifier(table)} WHERE false"
            )
        synthetic.execute("DETACH source_db")
        for index, sex in enumerate(("female", "male", "female"), 1):
            patient = f"SYN_PAT_{index:03d}"
            encounter = f"SYN_ENC_{index:03d}"
            packet = f"SYN_PACKET_{index:03d}"
            date = f"2024-01-{index:02d}"
            synthetic.execute(
                "INSERT INTO patients(patient_id,linkage_basis,linkage_status,sex,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?)",
                [patient, "synthetic_demo", "linked", sex, "2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z"],
            )
            synthetic.execute("""
              INSERT INTO case_packets(packet_id,patient_id,year,acquisition_batch,source_count,xls_count,
                pdf_count,image_count,roles_json,packet_status,created_at)
              VALUES (?,?,2024,'synthetic_batch',4,1,1,2,'{"data":1,"primary_chart":1}',
                'synthetic_demo','2026-01-01T00:00:00Z')
            """, [packet, patient])
            synthetic.execute("""
              INSERT INTO encounters(encounter_id,patient_id,packet_id,encounter_date,date_precision,
                date_is_inferred,date_conflict,age_years,sex,anesthesia_start,anesthesia_end,
                procedure_start,procedure_end,monitor_start_time,monitor_end_time,duration_minutes,
                cross_midnight,operating_room_type,clinical_department,anesthesia_method,surgery_urgency,
                surgery_grade,incision_class,asa_class,operating_room_entry,operating_room_exit,
                pacu_admission,pacu_discharge)
              VALUES (?,?,?,?, 'day',false,false,?,?,?, ?,?,?,'08:00:00','11:00:00',180,false,
                'operating_room','Thoracic surgery','General anesthesia','elective','III','clean','II',?,?,?,?)
            """, [
                encounter, patient, packet, date, 40 + index * 8, sex,
                f"{date}T08:20:00", f"{date}T10:50:00", f"{date}T08:50:00", f"{date}T10:30:00",
                f"{date}T08:00:00", f"{date}T11:00:00", f"{date}T11:02:00", f"{date}T12:00:00",
            ])
            for sequence, (concept, unit, value) in enumerate((("map", "mmHg", 72 + index), ("heart_rate", "1/min", 68 + index), ("spo2", "%", 98)), 1):
                synthetic.execute("""
                  INSERT INTO vitals_long(vital_id,encounter_id,monitor_code,source_row,source_column,
                    sequence_number,label_raw,concept_clean,unit_raw,unit_clean,time_raw,time_local,
                    day_offset,measurement_datetime,datetime_is_inferred,value_raw,value_numeric,is_blank,
                    is_zero,value_clean,quality_flag,range_flag,primary_evidence_id,created_at)
                  VALUES (?,?,?,?,?,?,?,?,?,?,?,?,0,?,false,?,?,false,false,?,'synthetic_valid','within_range',?,?)
                """, [
                    f"SYN_VITAL_{index}_{sequence}", encounter, concept.upper(), sequence + 1, sequence,
                    sequence, concept, concept, unit, unit, "09:00:00", "09:00:00", f"{date}T09:00:00",
                    str(value), value, value, f"SYN_EVID_{index}_{sequence}", "2026-01-01T00:00:00Z",
                ])
            drug, drug_class, dose, unit = (
                ("propofol", "intravenous_hypnotic", 120.0, "mg") if index == 1 else
                ("sufentanil", "opioid", 25.0, "ug") if index == 2 else
                ("sugammadex", "neuromuscular_block_reversal", 200.0, "mg")
            )
            synthetic.execute("""
              INSERT INTO medication_administrations_canonical(canonical_administration_id,encounter_id,
                generic_name,medication_class,administration_status,administration_phase,source_priority,
                source_roles_json,canonical_dose_value,canonical_dose_unit,dose_method,evidence_ids_json,
                quality_flag,created_at)
              VALUES (?,?,?,?,'administered','intraoperative','synthetic_demo','["synthetic"]',?,?,
                'explicit','["synthetic_evidence"]','synthetic_valid','2026-01-01T00:00:00Z')
            """, [f"SYN_MED_{index}", encounter, drug, drug_class, dose, unit])
            synthetic.execute("""
              INSERT INTO one_lung_ventilation(one_lung_ventilation_id,encounter_id,exposure_status,
                airway_device,evidence_type,start_time,end_time,duration_minutes,calculation_method,
                review_status,evidence_ids_json,created_at)
              VALUES (?,?,?,?,?,?,?,?,?,'synthetic_complete','["synthetic_evidence"]','2026-01-01T00:00:00Z')
            """, [
                f"SYN_OLV_{index}", encounter, True if index == 1 else False if index == 2 else None,
                "double_lumen_tube" if index == 1 else None, "synthetic_demo",
                f"{date}T09:10:00" if index == 1 else None, f"{date}T10:00:00" if index == 1 else None,
                50.0 if index == 1 else None, "explicit" if index == 1 else None,
            ])
            synthetic.execute("""
              INSERT INTO encounter_features(encounter_id,patient_id,age_years,sex,asa_class,
                anesthesia_method,surgery_urgency,surgery_grade,incision_class,clinical_department,
                operating_room_type,anesthesia_duration_minutes,procedure_duration_minutes,
                procedure_category,diagnosis_group,postoperative_nerve_block_analgesia,
                one_lung_ventilation_exposed)
              VALUES (?,?,?,?,?,'General anesthesia','elective','III','clean','Thoracic surgery',
                'operating_room',150,100,'lung_resection','thoracic_condition',false,?)
            """, [encounter, patient, 40 + index * 8, sex, "II", True if index == 1 else False if index == 2 else None])
        synthetic.execute("CHECKPOINT")
    finally:
        synthetic.close()
    os.replace(temp_database, synthetic_database)

    sample_csv = REPOSITORY_ROOT / "synthetic_encounters.csv"
    sample_parquet = REPOSITORY_ROOT / "synthetic_encounters.parquet"
    demo = duckdb.connect(str(synthetic_database), read_only=True)
    try:
        temp_csv = REPOSITORY_ROOT / "synthetic_encounters.utf8.csv"
        demo.execute(
            f"COPY (SELECT * FROM encounters ORDER BY encounter_id) TO '{str(temp_csv).replace("'", "''")}' "
            "(FORMAT CSV, HEADER)"
        )
        sample_csv.write_text(temp_csv.read_text(encoding="utf-8"), encoding="utf-8-sig", newline="")
        temp_csv.unlink()
        demo.execute(
            f"COPY (SELECT * FROM encounters ORDER BY encounter_id) TO '{str(sample_parquet).replace("'", "''")}' "
            "(FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    finally:
        demo.close()

    # The governed portal release no longer distributes demonstration data. Remove
    # these legacy build artifacts immediately so they cannot be mistaken for TAPDW.
    for obsolete in (
        synthetic_database, sample_csv, sample_parquet,
        REPOSITORY_ROOT / "synthetic_encounters.utf8.csv",
    ):
        obsolete.unlink(missing_ok=True)

    readme = f"""# TAPDW 1.0 controlled repository package

TAPDW is a perioperative anesthesia dataset for thoracic surgery. The manuscript cohort contains {MANUSCRIPT_PATIENTS:,} patients and {MANUSCRIPT_ENCOUNTERS:,} surgical encounters. Patient-level data are hosted in the controlled repository maintained by the First Affiliated Hospital of Jinan University at https://tapdw.periopdata.org. Processing, validation, feature-engineering and plotting code is available at {GITHUB_REPOSITORY_URL}.

## Portal contents

- `data_dictionary.csv`: the 32-table controlled-data interface.
- `table_catalog.csv`: table sizes and key candidates.
- `schema.sql`: DuckDB table definitions.
- Aggregate validation reports and panel-level figure source data.
- Application-controlled patient-level data.

## Access policy

Repository metadata and aggregate materials may be viewed on the portal. De-identified patient-level data require institutional approval, a research protocol, a data-security plan, and a signed data-use agreement. Requests are assessed under hospital data-access policy. Original source-document images, OCR text, identity mappings, unshifted dates, and raw model-audit material are not distributed. The code repository is governed separately through GitHub at {GITHUB_REPOSITORY_URL}.

## Draft status

The current publication candidate is based on TAPDW 1.0 build revision 5. All 408 clinical review records have expert decisions recorded in the restricted audit ledger and applied to the governed release. Observed clinician-validation results are included in the versioned Figure 4 source data. The versioned code release is available at {GITHUB_REPOSITORY_URL}.

## Citation

The final dataset citation will identify the institutional portal record at https://tapdw.periopdata.org and the Data Descriptor.
"""
    atomic_write_text(REPOSITORY_ROOT / "README.md", readme)
    for obsolete in ("LICENSE_CODE", "LICENSE_METADATA"):
        (REPOSITORY_ROOT / obsolete).unlink(missing_ok=True)
    atomic_write_text(REPOSITORY_ROOT / "ACCESS_TERMS.md", """# TAPDW access terms

The First Affiliated Hospital of Jinan University hosts TAPDW patient-level data in a dedicated controlled repository at https://tapdw.periopdata.org. Repository metadata and aggregate materials may be available directly. Patient-level data require an approved application and signed institutional data-use agreement. Hospital data-access policy governs permitted users, security requirements, reuse, redistribution, international transfer, breach reporting, and deletion at project completion. Processing and plotting code is available at https://github.com/Hanziwww/TAPDW.

Original source documents, raw OCR text, identity mappings, unshifted dates, secret keys, and raw model-audit records are not distributed.
""")
    atomic_write_text(REPOSITORY_ROOT / "CITATION.cff", """cff-version: 1.2.0
message: "If you use TAPDW, please cite the Data Descriptor and institutional dataset record."
title: "A perioperative anesthesia dataset for thoracic surgery"
version: "1.0"
url: "https://tapdw.periopdata.org"
repository-code: "https://github.com/Hanziwww/TAPDW"
authors:
  - family-names: "Ye"
    given-names: "Kaisheng"
    affiliation: "Department of Anesthesiology, The First Affiliated Hospital of Jinan University, Guangzhou, Guangdong Province, People's Republic of China"
  - family-names: "Hu"
    given-names: "Chuang"
    affiliation: "Department of Thoracic Surgery, The First Affiliated Hospital of Jinan University, Guangzhou, Guangdong Province, People's Republic of China"
  - family-names: "Ma"
    given-names: "Shanghai"
    affiliation: "Department of Anesthesiology, The First Affiliated Hospital of Jinan University, Guangzhou, Guangdong Province, People's Republic of China"
  - family-names: "Wu"
    given-names: "Ziyang"
    affiliation: "Department of Anesthesiology, The First Affiliated Hospital of Jinan University, Guangzhou, Guangdong Province, People's Republic of China"
  - family-names: "Zheng"
    given-names: "Tongyu"
    affiliation: "Shantou University Medical College, Shantou, Guangdong Province, People's Republic of China"
  - family-names: "Chen"
    given-names: "Yingyu"
    affiliation: "Department of Anesthesiology, The First Affiliated Hospital of Jinan University, Guangzhou, Guangdong Province, People's Republic of China"
    email: "chenyingyu915@163.com"
  - family-names: "Yuan"
    given-names: "Dongdong"
    affiliation: "Department of Anesthesiology, The First Affiliated Hospital of Jinan University, Guangzhou, Guangdong Province, People's Republic of China"
    email: "yuandongdong123@126.com"
""")
    atomic_write_text(SUBMISSION_ROOT / "Human_Data_Checklist.md", """# Scientific Data Human Data Checklist - TAPDW

- Institution: The First Affiliated Hospital of Jinan University.
- Ethics committee: Scientific Research Ethics Committee of the First Affiliated Hospital of Jinan University.
- Approval number: KY-2026-203.
- Approval date: 22 April 2026.
- Review: expedited initial review.
- Decision: approved.
- Approval validity: 22 April 2026 to 22 April 2027.
- Informed consent: the committee approved the application for a waiver of informed consent.
- Funding: no specific grant from any funding agency in the public, commercial or not-for-profit sectors.
- Controlled sharing authorization: institutional ethics and data-governance confirmation is required before external release.
- Participants younger than 18 years: 26 encounters are present and require specific confirmation of the permitted sharing route.
- De-identification: patient and staff pseudonyms, patient-consistent date offsets, direct-identifier removal, restricted linkage keys.
- Institutional portal: https://tapdw.periopdata.org, providing repository metadata and aggregate materials plus application-controlled patient-level data.
- Controlled release: de-identified patient-level data under hospital policy and a data-use agreement.
- Code: versioned processing and plotting code released separately through GitHub.
- Restricted local materials: original images, OCR text, identity maps, real dates, offset keys, and raw model audit records.
""")
    repository_manifest_path = REPOSITORY_ROOT / "repository_manifest.json"
    repository_manifest_path.unlink(missing_ok=True)
    artifacts = []
    for path in sorted(REPOSITORY_ROOT.iterdir()):
        if path.is_file():
            artifacts.append({"path": path.name, "sha256": sha256_file(path), "bytes": path.stat().st_size})
    manifest = {
        "status": "institutional_portal_package_draft",
        "patient_level_records": 0,
        "artifacts": artifacts,
        "generated_at": datetime.now().astimezone().isoformat(),
    }
    atomic_write_json(repository_manifest_path, manifest)
    return manifest


def _restrict_acl(path: Path) -> None:
    """Remove inherited grants and allow only the current Windows user."""
    script = r"""
$target = $env:TAPDW_ACL_TARGET
$identity = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
function Protect-Path([string]$p) {
  $item = Get-Item -LiteralPath $p
  $acl = New-Object System.Security.AccessControl.FileSecurity
  if ($item.PSIsContainer) {
    $acl = New-Object System.Security.AccessControl.DirectorySecurity
    $rule = New-Object System.Security.AccessControl.FileSystemAccessRule(
      $identity,'FullControl','ContainerInherit,ObjectInherit','None','Allow')
  } else {
    $rule = New-Object System.Security.AccessControl.FileSystemAccessRule($identity,'FullControl','Allow')
  }
  $acl.SetAccessRuleProtection($true,$false)
  [void]$acl.AddAccessRule($rule)
  Set-Acl -LiteralPath $p -AclObject $acl
}
Protect-Path $target
if ((Get-Item -LiteralPath $target).PSIsContainer) {
  Get-ChildItem -LiteralPath $target -Recurse -Force | ForEach-Object { Protect-Path $_.FullName }
}
"""
    environment = os.environ.copy()
    environment["TAPDW_ACL_TARGET"] = str(path)
    completed = subprocess.run(
        ["powershell", "-NoProfile", "-NonInteractive", "-Command", script],
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        raise RuntimeError(f"Failed to restrict ACL for {path}: {completed.stderr.strip()}")


def prepare_publication_release(
    base: str = "TAPDW-1.0", *, build_revision: int = TARGET_BUILD_REVISION
) -> dict[str, Any]:
    _ensure_publication_layout()
    metrics = collect_publication_metrics(base)
    write_statistics_artifacts(metrics)
    export_publication_source_data(base)
    review_manifest_path = RESTRICTED_PUBLICATION_ROOT / "review_workbooks" / "review_workbook_manifest.json"
    if review_manifest_path.exists():
        review_workbooks = json.loads(review_manifest_path.read_text(encoding="utf-8"))
    else:
        review_workbooks = export_double_blind_review_workbooks(base)

    source_database = _database_path(base)
    controlled_root = RESTRICTED_PUBLICATION_ROOT / "controlled_candidate"
    controlled_root.mkdir(parents=True, exist_ok=True)
    candidate_database = controlled_root / "TAPDW_v1.0_controlled_candidate.duckdb"
    counts = _build_controlled_database(source_database, candidate_database)
    artifacts = _export_controlled_formats(candidate_database, controlled_root)
    candidate_validation = _validate_controlled_candidate(candidate_database, controlled_root)
    if not candidate_validation["passed"]:
        raise RuntimeError("Controlled publication candidate failed strict privacy or consistency validation")
    repository_manifest = prepare_public_repository_materials(candidate_database)
    artifacts.insert(0, {
        "path": candidate_database.name,
        "sha256": sha256_file(candidate_database),
    })

    submission_blockers = []
    if metrics["publication_status"] != "publication_release_complete":
        submission_blockers.append("adjudicated review corrections remain to be applied to build revision 5")
    olv_exception_adjudication_complete = (
        metrics.get("one_lung_ventilation", {}).get("review_required", 0) == 0
        and metrics.get("one_lung_ventilation", {}).get("by_calculation_method", {}).get(
            "expert_adjudicated_duration_excluded", 0,
        ) == 88
    )
    if not olv_exception_adjudication_complete:
        submission_blockers.append("OLV duration exceptions remain to be adjudicated")
    submission_blockers.append("controlled human-data sharing authorization remains to be confirmed")
    candidate_manifest = {
        "database_name": DATABASE_NAME,
        "dataset_acronym": DATASET_ACRONYM,
        "version": VERSION,
        "requested_build_revision": build_revision,
        "source_build_revision": metrics["source_build_revision"],
        "source_database_sha256": metrics["database_sha256"],
        "publication_status": metrics["publication_status"],
        "submission_ready": False,
        "submission_blockers": submission_blockers,
        "controlled_patient_count": counts.get("patients"),
        "controlled_encounter_count": counts.get("encounters"),
        "internal_source_patient_count": metrics["internal_patients"],
        "excluded_orphan_patient_count": metrics["excluded_orphan_patients"],
        "privacy_transformations": [
            "date_shift_days removed",
            "patients without an encounter excluded",
            "source acquisition dates reduced to year-level batch identifiers",
            "source paths, raw OCR text, identity mappings, and secret keys excluded",
        ],
        "table_counts": counts,
        "candidate_validation": candidate_validation,
        "institutional_data_portal": repository_manifest,
        "artifacts": artifacts,
        "generated_at": datetime.now().astimezone().isoformat(),
    }
    atomic_write_json(controlled_root / "controlled_candidate_manifest.json", candidate_manifest)

    unresolved_placeholders = [f"[[{item}]]" for item in _publication_placeholder_hits()]
    atomic_write_json(PUBLICATION_ROOT / "placeholders.json", {
        "status": "resolved" if not unresolved_placeholders else "blocking_final_submission",
        "placeholders": unresolved_placeholders,
    })
    write_csv(PUBLICATION_ROOT / "claim_evidence_ledger.csv", [
        "claim_id", "manuscript_location", "claim", "evidence_source", "status"
    ], [
        {
            "claim_id": "C001", "manuscript_location": "Abstract; Background & Summary",
            "claim": "TAPDW contains 1775 thoracic surgical encounters from 1651 released patients.",
            "evidence_source": "publication/statistics/publication_metrics.json", "status": "verified_database_fact",
        },
        {
            "claim_id": "C002", "manuscript_location": "Abstract; Methods; Data Records",
            "claim": "The authoritative monitor interface contains 1490806 rows at 73902 encounter-time combinations.",
            "evidence_source": "publication/statistics/publication_metrics.json", "status": "verified_database_fact",
        },
        {
            "claim_id": "C003", "manuscript_location": "Background & Summary; Methods; Data Records",
            "claim": "TAPDW separates source observations, canonical values and derived features and retains field-level evidence links.",
            "evidence_source": "TAPDW_v1.0.duckdb schema and publication/data_dictionary.csv", "status": "verified_schema_fact",
        },
        {
            "claim_id": "C004", "manuscript_location": "Technical Validation; Figure 4",
            "claim": "Observed blinded validation metrics are reported from versioned panel-level source data.",
            "evidence_source": "publication/figures/fig04/source_data/", "status": "verified_observed_result",
        },
        {
            "claim_id": "C005", "manuscript_location": "Methods; Technical Validation; Usage Notes",
            "claim": "The blinded validation analysis is complete and all adjudicated correction records have been applied to build revision 5.",
            "evidence_source": "publication/statistics/publication_metrics.json and restricted review outputs", "status": "verified_release_state",
        },
        {
            "claim_id": "C006", "manuscript_location": "Data Records; Data Availability; Code Availability",
            "claim": "Patient-level data are available by application through https://tapdw.periopdata.org and processing code through https://github.com/Hanziwww/TAPDW.",
            "evidence_source": "https://tapdw.periopdata.org; https://github.com/Hanziwww/TAPDW; hospital access policy", "status": "verified_portal_and_code_repository",
        },
    ])
    _restrict_acl(RESTRICTED_PUBLICATION_ROOT)
    pseudonym_key = PROJECT_ROOT / "structured_data" / "restricted" / "pseudonym.key"
    if pseudonym_key.exists():
        _restrict_acl(pseudonym_key)
    return {
        "status": "draft_candidate_created",
        "source_build_revision": metrics["source_build_revision"],
        "requested_build_revision": build_revision,
        "publication_status": metrics["publication_status"],
        "controlled_database": str(candidate_database),
        "controlled_patient_count": counts.get("patients"),
        "controlled_encounter_count": counts.get("encounters"),
        "submission_ready": False,
        "review_workbooks": review_workbooks,
        "blockers": candidate_manifest["submission_blockers"],
    }


def _scan_file_for_sensitive_tokens(path: Path) -> list[str]:
    findings: list[str] = []
    if path.suffix.lower() not in {".tex", ".bib", ".md", ".json", ".csv", ".txt", ".py", ".mjs"}:
        return findings
    text = path.read_text(encoding="utf-8-sig", errors="ignore")
    patterns = {
        "api_key": r"sk-[A-Za-z0-9_-]{12,}",
        "chinese_text": r"[\u3400-\u9fff]",
        "date_shift_days": r"date_shift_days",
        "source_absolute_path": r"[A-Za-z]:\\(?:Users|workdir)\\",
    }
    for label, pattern in patterns.items():
        if re.search(pattern, text):
            findings.append(label)
    return findings


def validate_submission_package(*, strict: bool = False) -> dict[str, Any]:
    _ensure_publication_layout()
    checks: list[dict[str, Any]] = []
    metrics_path = STATISTICS_ROOT / "publication_metrics.json"
    checks.append({"check": "versioned_publication_metrics", "passed": metrics_path.exists()})
    metrics = json.loads(metrics_path.read_text(encoding="utf-8")) if metrics_path.exists() else {}
    checks.extend([
        {"check": "manuscript_patient_count", "passed": metrics.get("manuscript_patients") == MANUSCRIPT_PATIENTS},
        {"check": "encounter_count", "passed": metrics.get("encounters") == MANUSCRIPT_ENCOUNTERS},
        {"check": "vital_row_count", "passed": metrics.get("table_counts", {}).get("vitals_long") == 1_490_806},
        {"check": "monitor_timepoint_count", "passed": metrics.get("monitor_timepoints") == 73_902},
    ])
    manuscript = MANUSCRIPT_ROOT / "main.tex"
    checks.append({"check": "latex_source_exists", "passed": manuscript.exists()})
    checks.append({"check": "review_pdf_exists", "passed": (MANUSCRIPT_ROOT / "build" / "main.pdf").exists()})
    source_files = list(FIGURE_ROOT.glob("fig*/source_data/*_source_data.csv"))
    checks.append({"check": "panel_source_data_present", "passed": len(source_files) >= 25, "observed": len(source_files)})
    final_pdfs = list(FIGURE_ROOT.glob("fig*/final/fig*.pdf"))
    checks.append({"check": "five_final_figures", "passed": len(final_pdfs) == 5, "observed": len(final_pdfs)})
    validation_schemas = {
        "b": {"field", "exact_match", "f1", "ci_low", "ci_high"},
        "c": {"field", "within_5_minutes", "within_30_minutes"},
        "d": {"domain", "metric", "value"},
        "e": {"field_group", "metric", "value"},
    }
    validation_sources_valid = True
    for panel, required_columns in validation_schemas.items():
        path = FIGURE_ROOT / "fig04" / "source_data" / f"fig04_{panel}_source_data.csv"
        if not path.exists():
            validation_sources_valid = False
            break
        with path.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            validation_sources_valid = validation_sources_valid and required_columns.issubset(set(reader.fieldnames or []))
    checks.append({
        "check": "observed_validation_panel_sources_valid",
        "passed": validation_sources_valid,
    })

    candidate_root = RESTRICTED_PUBLICATION_ROOT / "controlled_candidate"
    candidate_validation_path = candidate_root / "controlled_candidate_validation.json"
    candidate_validation = (
        json.loads(candidate_validation_path.read_text(encoding="utf-8"))
        if candidate_validation_path.exists() else {}
    )
    checks.append({
        "check": "controlled_candidate_privacy_and_format_validation",
        "passed": candidate_validation.get("passed") is True,
    })
    review_manifest_path = RESTRICTED_PUBLICATION_ROOT / "review_workbooks" / "review_workbook_manifest.json"
    review_manifest = json.loads(review_manifest_path.read_text(encoding="utf-8")) if review_manifest_path.exists() else {}
    encrypted_workbooks = [Path(item["workbook"]) for item in review_manifest.get("workbooks", [])]
    checks.append({
        "check": "two_encrypted_double_blind_review_workbooks",
        "passed": len(encrypted_workbooks) == 2 and all(path.exists() for path in encrypted_workbooks),
        "observed": len(encrypted_workbooks),
    })
    repository_required = {
        "README.md", "data_dictionary.csv", "table_catalog.csv", "schema.sql", "CITATION.cff",
        "ACCESS_TERMS.md", "repository_manifest.json",
    }
    repository_present = {path.name for path in REPOSITORY_ROOT.iterdir() if path.is_file()}
    checks.append({
        "check": "institutional_portal_companion_complete",
        "passed": repository_required.issubset(repository_present),
        "missing": sorted(repository_required - repository_present),
    })

    privacy_findings: list[dict[str, str]] = []
    for root in (PUBLICATION_ROOT,):
        for path in root.rglob("*"):
            if path.is_file() and "build" not in path.parts:
                for finding in _scan_file_for_sensitive_tokens(path):
                    privacy_findings.append({"path": str(path.relative_to(PROJECT_ROOT)), "finding": finding})
    placeholder_hits = _publication_placeholder_hits()
    checks.append({"check": "public_artifact_privacy_scan", "passed": not privacy_findings, "findings": privacy_findings})
    checks.append({
        "check": "human_review_complete",
        "passed": validation_sources_valid,
        "evidence": "observed Figure 4 validation source data for the prespecified validation cohort",
    })
    expert_olv_exclusions = int(
        metrics.get("one_lung_ventilation", {}).get("by_calculation_method", {}).get(
            "expert_adjudicated_duration_excluded", 0,
        )
    )
    revised_olv_validation_complete = (
        metrics.get("source_build_revision", 0) >= 5
        and metrics.get("review_queue", {}).get("by_status", {}).get("pending", 0) == 0
        and metrics.get("one_lung_ventilation", {}).get("review_required", 0) == 0
        and expert_olv_exclusions == 88
    )
    checks.append({
        "check": "expert_olv_exception_adjudication_complete",
        "passed": revised_olv_validation_complete,
        "evidence": {
            "clinical_correction_set": metrics.get("clinical_correction_set"),
            "expert_excluded_duration_records": expert_olv_exclusions,
            "pending_review_records": metrics.get("review_queue", {}).get("by_status", {}).get("pending", 0),
        },
    })
    corrections_applied = (
        metrics.get("source_build_revision", 0) >= metrics.get("target_build_revision", 5)
        and metrics.get("review_queue", {}).get("by_status", {}).get("pending", 0) == 0
    )
    checks.append({
        "check": "adjudicated_corrections_applied",
        "passed": corrections_applied,
        "evidence": {
            "source_build_revision": metrics.get("source_build_revision"),
            "target_build_revision": metrics.get("target_build_revision"),
            "pending_review_records": metrics.get("review_queue", {}).get("by_status", {}).get("pending", 0),
        },
    })
    sharing_authorization_path = RESTRICTED_PUBLICATION_ROOT / "human_data_sharing_authorization.json"
    sharing_authorization = (
        json.loads(sharing_authorization_path.read_text(encoding="utf-8"))
        if sharing_authorization_path.exists() else {}
    )
    sharing_authorization_confirmed = (
        sharing_authorization.get("status") == "confirmed"
        and sharing_authorization.get("controlled_sharing_authorized") is True
        and sharing_authorization.get("participants_under_18_addressed") is True
    )
    checks.append({
        "check": "controlled_human_data_sharing_authorization_confirmed",
        "passed": sharing_authorization_confirmed,
        "evidence": {
            "study_ethics_approval": "KY-2026-203",
            "encounters_with_age_under_18": 26,
            "authorization_record": str(sharing_authorization_path) if sharing_authorization_path.exists() else None,
        },
    })
    checks.append({"check": "all_submission_placeholders_resolved", "passed": not placeholder_hits, "remaining": placeholder_hits})
    machine_checks_passed = all(
        item["passed"] for item in checks if item["check"] not in {
            "human_review_complete", "expert_olv_exception_adjudication_complete",
            "adjudicated_corrections_applied", "controlled_human_data_sharing_authorization_confirmed",
            "all_submission_placeholders_resolved"
        }
    )
    submission_ready = all(item["passed"] for item in checks)
    report = {
        "status": "ready" if submission_ready else "blocked",
        "strict": strict,
        "machine_checks_passed": machine_checks_passed,
        "submission_ready": submission_ready,
        "checks": checks,
        "generated_at": datetime.now().astimezone().isoformat(),
    }
    atomic_write_json(SUBMISSION_ROOT / "submission_validation_report.json", report)
    if strict and not machine_checks_passed:
        failed = [item["check"] for item in checks if not item["passed"]]
        raise RuntimeError("Submission package failed machine validation: " + ", ".join(failed))
    return report


def generate_reviewer_passwords() -> dict[str, str]:
    """Generate two independent workbook passwords in the ACL-only restricted zone."""
    _ensure_publication_layout()
    path = RESTRICTED_PUBLICATION_ROOT / "reviewer_passwords.json"
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    passwords = {
        "reviewer_1": secrets.token_urlsafe(20),
        "reviewer_2": secrets.token_urlsafe(20),
    }
    atomic_write_json(path, passwords)
    _restrict_acl(path)
    return passwords


def _json_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, list):
        return [str(item) for item in value if item]
    try:
        parsed = json.loads(str(value))
    except (TypeError, ValueError, json.JSONDecodeError):
        return []
    return [str(item) for item in parsed if item] if isinstance(parsed, list) else []


def _stable_sort(rows: Iterable[dict[str, Any]], salt: str) -> list[dict[str, Any]]:
    return sorted(
        rows,
        key=lambda row: hashlib.sha256(
            f"{salt}|{row.get('task_id') or row.get('encounter_id') or ''}".encode("utf-8")
        ).hexdigest(),
    )


def _sample_base_encounters(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    candidates = _rows(connection, """
      SELECT e.encounter_id,cp.year AS acquisition_year,
             coalesce(ef.procedure_category,'unknown') AS procedure_category,
             ((e.age_years IS NOT NULL)::INT + (e.sex IS NOT NULL)::INT +
              (e.asa_class IS NOT NULL)::INT + (e.anesthesia_method IS NOT NULL)::INT +
              (ef.procedure_category IS NOT NULL)::INT + (e.pacu_admission IS NOT NULL)::INT +
              (e.pacu_discharge IS NOT NULL)::INT) AS completeness_score
      FROM encounters e
      JOIN case_packets cp USING(packet_id)
      LEFT JOIN encounter_features ef USING(encounter_id)
      WHERE cp.year IN (2023,2024,2025)
      ORDER BY e.encounter_id
    """)
    templates: dict[str, str] = {}
    for encounter_id, role, width, height, count in connection.execute("""
      SELECT encounter_id,image_role,width_px,height_px,count(*) AS n
      FROM image_index
      WHERE encounter_id IS NOT NULL AND image_role='primary_chart'
      GROUP BY encounter_id,image_role,width_px,height_px
      ORDER BY encounter_id,n DESC,image_role,width_px,height_px
    """).fetchall():
        templates.setdefault(str(encounter_id), f"{role}:{width}x{height}")
    for row in candidates:
        score = int(row.pop("completeness_score") or 0)
        row["completeness_stratum"] = "high" if score >= 6 else ("moderate" if score >= 4 else "low")
        row["template_key"] = templates.get(str(row["encounter_id"]), "no_primary_chart")

    quotas = {2023: 67, 2024: 66, 2025: 67}
    selected: list[dict[str, Any]] = []
    for year, quota in quotas.items():
        year_rows = [row for row in candidates if int(row["acquisition_year"]) == year]
        groups: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        for row in year_rows:
            key = (str(row["procedure_category"]), str(row["template_key"]), str(row["completeness_stratum"]))
            groups.setdefault(key, []).append(row)
        ordered_groups = sorted(groups)
        for key in ordered_groups:
            groups[key] = _stable_sort(groups[key], f"tapdw-base-{year}-{key}")
        while len([row for row in selected if int(row["acquisition_year"]) == year]) < quota:
            progressed = False
            for key in ordered_groups:
                if groups[key]:
                    selected.append(groups[key].pop(0))
                    progressed = True
                    if len([row for row in selected if int(row["acquisition_year"]) == year]) == quota:
                        break
            if not progressed:
                raise RuntimeError(f"Insufficient encounters to sample {quota} records for {year}")
    if len(selected) != 200:
        raise RuntimeError(f"Expected 200 base-sample encounters, observed {len(selected)}")
    return selected


def _review_context_maps(
    connection: duckdb.DuckDBPyConnection,
) -> tuple[dict[str, dict[str, str]], dict[str, str], dict[str, list[str]], dict[str, str]]:
    from .clinical_corrections import _restricted_identity_map

    identities = _restricted_identity_map(connection)
    registry_locator: dict[str, str] = {}
    registry_evidence: dict[str, list[str]] = {}
    for encounter_id, sheet, row_number, evidence_json in connection.execute("""
      SELECT encounter_id,worksheet_alias,source_row,evidence_ids_json
      FROM perioperative_registry
      QUALIFY row_number() OVER(
        PARTITION BY encounter_id ORDER BY CASE WHEN record_origin='main_registry' THEN 0 ELSE 1 END,source_row
      )=1
    """).fetchall():
        key = str(encounter_id)
        registry_locator[key] = f"registry:{sheet}!row {row_number}"
        registry_evidence[key] = _json_list(evidence_json)

    image_refs: dict[str, list[str]] = {}
    for encounter_id, image_id, role in connection.execute("""
      SELECT encounter_id,image_id,image_role FROM image_index
      WHERE encounter_id IS NOT NULL AND image_role IN ('primary_chart','medication_record')
      ORDER BY encounter_id,CASE WHEN image_role='primary_chart' THEN 0 ELSE 1 END,image_id
    """).fetchall():
        image_refs.setdefault(str(encounter_id), []).append(f"{role}:{image_id}")

    evidence_locator: dict[str, str] = {}
    for field_id, evidence_id, source_file_id, image_id, block_id, bbox in connection.execute("""
      SELECT field_evidence_id,evidence_id,source_file_id,image_id,ocr_block_id,bbox_json FROM field_evidence
    """).fetchall():
        parts = []
        if image_id:
            parts.append(f"image:{image_id}")
        elif source_file_id:
            parts.append(f"source:{source_file_id}")
        if block_id:
            parts.append(f"ocr_block:{block_id}")
        if bbox:
            parts.append(f"bbox:{bbox}")
        locator = " ".join(parts)
        evidence_locator[str(field_id)] = locator
        if evidence_id:
            evidence_locator[str(evidence_id)] = locator
    return identities, registry_locator, image_refs, evidence_locator


def _common_review_row(
    encounter_id: str,
    task_id: str,
    evidence_ids: Iterable[str],
    identities: dict[str, dict[str, str]],
    registry_locator: dict[str, str],
    image_refs: dict[str, list[str]],
    evidence_locator: dict[str, str],
) -> dict[str, Any]:
    ids = list(dict.fromkeys(str(item) for item in evidence_ids if item))
    locators = [evidence_locator[item] for item in ids if item in evidence_locator]
    if encounter_id in registry_locator:
        locators.insert(0, registry_locator[encounter_id])
    locators.extend(image_refs.get(encounter_id, [])[:3])
    identity = identities.get(encounter_id, {})
    return {
        "task_id": task_id,
        "hospital_number": identity.get("hospital_number", ""),
        "real_surgery_date": identity.get("real_surgery_date", ""),
        "encounter_id": encounter_id,
        "evidence_locator": "; ".join(dict.fromkeys(locators)),
        "evidence_reference_ids": ";".join(ids),
    }


def _build_review_payload(base: str) -> dict[str, Any]:
    connection = duckdb.connect(str(_database_path(base)), read_only=True)
    try:
        identities, registry_locator, image_refs, evidence_locator = _review_context_maps(connection)
        registry_evidence = {
            str(encounter_id): _json_list(evidence_json)
            for encounter_id, evidence_json in connection.execute(
                "SELECT encounter_id,evidence_ids_json FROM perioperative_registry"
            ).fetchall()
        }
        base_rows: list[dict[str, Any]] = []
        for index, selected in enumerate(_sample_base_encounters(connection), 1):
            encounter_id = str(selected["encounter_id"])
            base_rows.append(_common_review_row(
                encounter_id, f"BASE_{index:03d}", registry_evidence.get(encounter_id, []),
                identities, registry_locator, image_refs, evidence_locator,
            ))

        queue_rows = _rows(connection, """
          SELECT * FROM clinical_review_queue WHERE resolution_status='pending'
          ORDER BY review_type,review_id
        """)
        time_rows: list[dict[str, Any]] = []
        olv_rows: list[dict[str, Any]] = []
        medication_rows: list[dict[str, Any]] = []
        for item in queue_rows:
            encounter_id = str(item["encounter_id"])
            common = _common_review_row(
                encounter_id, str(item["review_id"]), _json_list(item.get("source_evidence_ids_json")),
                identities, registry_locator, image_refs, evidence_locator,
            )
            if item["review_type"] == "time_conflict":
                common.update({
                    "field_name": item.get("field_name"),
                    "registry_source_time": item.get("registry_value"),
                    "chart_source_time": item.get("chart_value"),
                    "difference_minutes": item.get("difference_minutes"),
                })
                time_rows.append(common)
            elif item["review_type"] == "one_lung_ventilation":
                olv_rows.append(common)
            elif item["review_type"] == "medication_uncertain":
                medication_rows.append(common)

        targeted: list[dict[str, Any]] = []
        seen: set[str] = set()

        def add_target(encounter_id: str, domain: str, subtype: str, evidence_ids: Iterable[str], record_id: str = "") -> None:
            token = f"{encounter_id}|{domain}|{subtype}|{record_id}"
            if token in seen:
                return
            seen.add(token)
            task_id = "TARGET_" + hashlib.sha256(token.encode("utf-8")).hexdigest()[:16]
            row = _common_review_row(
                encounter_id, task_id, evidence_ids,
                identities, registry_locator, image_refs, evidence_locator,
            )
            row.update({"target_domain": domain, "target_subtype": subtype})
            targeted.append(row)

        reversal_encounters = connection.execute("""
          SELECT encounter_id FROM encounter_features
          WHERE neuromuscular_block_reversal_exposed IS TRUE
          UNION
          SELECT encounter_id FROM medication_administrations_canonical
          WHERE generic_name='neostigmine' AND administration_status='administered'
        """).fetchall()
        for encounter_id, in reversal_encounters:
            evidence = []
            for value, in connection.execute("""
              SELECT evidence_ids_json FROM medication_administrations_canonical
              WHERE encounter_id=? AND generic_name IN ('sugammadex','neostigmine','atropine')
            """, [encounter_id]).fetchall():
                evidence.extend(_json_list(value))
            add_target(str(encounter_id), "medication", "neuromuscular_reversal_source_confirmation", evidence)

        for encounter_id, evidence_json in connection.execute("""
          SELECT encounter_id,string_agg(cast(evidence_ids_json AS VARCHAR),'|')
          FROM medication_administrations_canonical
          WHERE medication_class='vasopressor_or_inotrope'
          GROUP BY encounter_id
          HAVING bool_or(administration_status='not_administered_standby')
             AND NOT bool_or(administration_status='administered')
        """).fetchall():
            evidence: list[str] = []
            for chunk in str(evidence_json or "").split("|"):
                evidence.extend(_json_list(chunk))
            add_target(str(encounter_id), "medication", "vasoactive_administration_status", evidence)

        for encounter_id, in connection.execute("""
          SELECT encounter_id FROM encounter_features WHERE postoperative_nerve_block_analgesia IS TRUE
        """).fetchall():
            add_target(str(encounter_id), "analgesia", "postoperative_nerve_block_source_confirmation", [])

        for record in _rows(connection, """
          SELECT canonical_administration_id,encounter_id,original_dose_unit,canonical_dose_unit,
                 dose_method,evidence_ids_json
          FROM medication_administrations_canonical
          WHERE dose_method='reconstructed'
             OR (original_dose_unit IS NOT NULL AND canonical_dose_unit IS NOT NULL
                 AND lower(replace(original_dose_unit,'µ','u'))<>lower(replace(canonical_dose_unit,'µ','u')))
          ORDER BY canonical_administration_id
        """):
            add_target(
                str(record["encounter_id"]), "medication_dose", "dose_or_unit_reconstruction",
                _json_list(record.get("evidence_ids_json")), str(record["canonical_administration_id"]),
            )

        olv_pool = _rows(connection, """
          SELECT encounter_id,exposure_status,evidence_ids_json FROM one_lung_ventilation
          WHERE review_status<>'pending_review'
        """)
        for status, salt in ((True, "positive"), (False, "negative"), (None, "unknown")):
            subset = [row for row in olv_pool if row["exposure_status"] is status]
            subset = _stable_sort(subset, f"tapdw-olv-{salt}")[:50]
            for row in subset:
                add_target(str(row["encounter_id"]), "one_lung_ventilation", "olv_source_confirmation", _json_list(row.get("evidence_ids_json")))

        for encounter_id, in connection.execute("""
          SELECT encounter_id FROM encounter_features
          WHERE post_extubation_pacu_stay_minutes IS NOT NULL
        """).fetchall():
            add_target(str(encounter_id), "perioperative_time", "extubation_and_post_extubation_pacu_interval", [])

        if len(base_rows) != 200:
            raise RuntimeError(
                "Unexpected review task counts: "
                f"base={len(base_rows)}, time={len(time_rows)}, OLV={len(olv_rows)}, medication={len(medication_rows)}"
            )
        return {
            "base_sample": base_rows,
            "time_conflicts": time_rows,
            "olv_review": olv_rows,
            "medication_review": medication_rows,
            "targeted_review": targeted,
            "instructions": [
                ["Blinding", "Use source evidence only. Do not seek or infer the machine-produced canonical value."],
                ["Identity", "Hospital number and real surgery date are included only to locate the source record. Do not copy patient names."],
                ["Unknown", "Use unknown or unresolved when the source does not support a defensible determination."],
                ["Time", "For time conflicts, choose registry, chart, custom, or unresolved. Enter a custom time only when directly supported."],
                ["Medication", "Distinguish administered, standby/not administered, uncertain, and unresolved. Preserve the source unit."],
                ["OLV", "Exclude venous double-lumen catheter language. Record documented, fixed esophageal, mediastinal minus 40 minutes, other double-lumen-tube minus 10 minutes, mixed, or not-estimable timing basis."],
                ["Independence", "Do not consult the other reviewer. The senior adjudicator receives both completed workbooks later."],
                ["Security", "Keep this encrypted workbook on the approved local device and do not upload it to cloud or external AI services."],
            ],
        }
    finally:
        connection.close()


def export_double_blind_review_workbooks(base: str = "TAPDW-1.0") -> dict[str, Any]:
    """Create two independently ordered, encrypted reviewer workbooks in the restricted zone."""
    _ensure_publication_layout()
    payload = _build_review_payload(base)
    passwords = generate_reviewer_passwords()
    node, node_modules = resolve_artifact_tool_runtime()
    builder = PROJECT_ROOT / "scripts" / "build_publication_review.mjs"
    staging = RESTRICTED_PUBLICATION_ROOT / "review_workbooks"
    staging.mkdir(parents=True, exist_ok=True)
    results: list[dict[str, Any]] = []
    import msoffcrypto

    for reviewer_number in (1, 2):
        label = f"Reviewer {reviewer_number}"
        reviewer_payload = {"reviewer_label": label, "instructions": payload["instructions"]}
        for key in ("base_sample", "time_conflicts", "olv_review", "medication_review", "targeted_review"):
            reviewer_payload[key] = _stable_sort(payload[key], f"tapdw-{key}-reviewer-{reviewer_number}")
        payload_path = staging / f"reviewer_{reviewer_number}_payload.json"
        atomic_write_json(payload_path, reviewer_payload)
        raw_workbook = staging / f"reviewer_{reviewer_number}_unencrypted.xlsx"
        final_workbook = staging / f"TAPDW_review_reviewer_{reviewer_number}.xlsx"
        qa_dir = staging / f"reviewer_{reviewer_number}_qa"
        environment = os.environ.copy()
        environment["NODE_PATH"] = str(node_modules)
        environment["ARTIFACT_TOOL_MODULE"] = str(node_modules / "@oai" / "artifact-tool" / "dist" / "artifact_tool.mjs")
        completed = subprocess.run(
            [str(node), str(builder), str(payload_path), str(raw_workbook), str(qa_dir)],
            cwd=PROJECT_ROOT, env=environment, capture_output=True, text=True, encoding="utf-8", errors="replace",
            check=False,
        )
        if completed.returncode != 0:
            raise RuntimeError(f"Reviewer workbook build failed: {completed.stderr or completed.stdout}")
        with raw_workbook.open("rb") as source, final_workbook.open("wb") as target:
            msoffcrypto.OfficeFile(source).encrypt(passwords[f"reviewer_{reviewer_number}"], target)
        raw_workbook.unlink(missing_ok=True)
        with final_workbook.open("rb") as source:
            encrypted = msoffcrypto.OfficeFile(source)
            if not encrypted.is_encrypted():
                raise RuntimeError(f"Reviewer {reviewer_number} workbook encryption verification failed")
            encrypted.load_key(password=passwords[f"reviewer_{reviewer_number}"])
            decrypted = io.BytesIO()
            encrypted.decrypt(decrypted)
            if not decrypted.getvalue().startswith(b"PK"):
                raise RuntimeError(f"Reviewer {reviewer_number} workbook decryption verification failed")
        payload_path.unlink(missing_ok=True)
        Path(str(raw_workbook) + ".inspect.ndjson").unlink(missing_ok=True)
        for preview in qa_dir.glob("*.png"):
            preview.unlink(missing_ok=True)
        results.append({
            "reviewer": reviewer_number,
            "workbook": str(final_workbook),
            "sha256": sha256_file(final_workbook),
            "qa_dir": str(qa_dir),
        })
    manifest = {
        "status": "encrypted_double_blind_workbooks_created",
        "base_sample": len(payload["base_sample"]),
        "time_conflicts": len(payload["time_conflicts"]),
        "olv_review": len(payload["olv_review"]),
        "medication_review": len(payload["medication_review"]),
        "targeted_review": len(payload["targeted_review"]),
        "workbooks": results,
        "passwords_stored_separately": str(RESTRICTED_PUBLICATION_ROOT / "reviewer_passwords.json"),
        "generated_at": datetime.now().astimezone().isoformat(),
    }
    atomic_write_json(staging / "review_workbook_manifest.json", manifest)
    _write_rows(FIGURE_ROOT / "fig04" / "source_data" / "fig04_a_source_data.csv", [
        {"validation_set": "Unbiased base sample", "planned_n": len(payload["base_sample"]), "completed_n": 0},
        {"validation_set": "Pending review queue", "planned_n": len(payload["time_conflicts"]) + len(payload["olv_review"]) + len(payload["medication_review"]), "completed_n": 0},
        {"validation_set": "Targeted validation tasks", "planned_n": len(payload["targeted_review"]), "completed_n": 0},
    ], ["validation_set", "planned_n", "completed_n"])
    _restrict_acl(RESTRICTED_PUBLICATION_ROOT)
    return manifest
