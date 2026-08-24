from __future__ import annotations

import hashlib
import json
import re
import shutil
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping

import duckdb

from .common import (
    BRONZE_ROOT,
    DATA_ROOT,
    OUTPUT_ROOT,
    RELEASE_ROOT,
    RESTRICTED_ROOT,
    SILVER_ROOT,
    atomic_write_json,
    date_shift_days,
    pseudonym,
    read_csv,
    stable_uuid,
    write_csv,
    write_parquet,
)
from .inventory import build_inventory, load_source_map
from .llm import result_fields
from .schemas import (
    MONITOR_CODE_CANDIDATES,
    PRIMARY_KEYS,
    TABLE_SCHEMAS,
    ZERO_RANGE_RULES,
)


CORE_TABLES = (
    "source_files",
    "case_packets",
    "patients",
    "encounters",
    "source_encounter_assignments",
    "image_index",
    "ocr_blocks",
    "monitor_codebook",
    "vitals_long",
    "diagnoses",
    "procedures",
    "anesthesia_timeline",
    "medication_administrations",
    "fluids_outputs",
    "clinical_events",
    "recovery_outcomes",
    "staff_assignments",
    "field_evidence",
    "llm_runs",
    "review_decisions",
    "quality_issues",
)
CLINICAL_TABLES = {
    "diagnoses",
    "procedures",
    "anesthesia_timeline",
    "medication_administrations",
    "fluids_outputs",
    "clinical_events",
    "recovery_outcomes",
    "staff_assignments",
}
TABLE_ID_COLUMN = {
    "diagnoses": "diagnosis_id",
    "procedures": "procedure_id",
    "anesthesia_timeline": "timeline_event_id",
    "medication_administrations": "medication_administration_id",
    "fluids_outputs": "fluid_output_id",
    "clinical_events": "clinical_event_id",
    "recovery_outcomes": "recovery_outcome_id",
    "staff_assignments": "staff_assignment_id",
}
FIELD_ALIASES = {
    "encounter_date": "encounter_date_clean",
    "age_years": "age_years_clean",
    "sex": "sex_clean",
    "weight_kg": "weight_kg_clean",
    "height_cm": "height_cm_clean",
    "bmi": "bmi_clean",
    "asa_class": "asa_class_clean",
    "blood_type": "blood_type_clean",
    "location": "location_clean",
    "anesthesia_type": "anesthesia_type_clean",
    "anesthesia_start": "anesthesia_start_clean",
    "anesthesia_end": "anesthesia_end_clean",
    "procedure_start": "procedure_start_clean",
    "procedure_end": "procedure_end_clean",
    "start_datetime": "start_datetime_clean",
    "end_datetime": "end_datetime_clean",
    "amount_value": "amount_value_clean",
    "amount_unit": "amount_unit_clean",
    "value_numeric": "value_numeric_clean",
    "value_text": "value_text_clean",
    "unit": "unit_clean",
    "measurement_datetime": "measurement_datetime_clean",
}


def _now() -> str:
    return datetime.now().astimezone().isoformat()


def _hash_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _hash_tree(path: Path) -> str:
    digest = hashlib.sha256()
    for child in sorted(path.rglob("*"), key=lambda item: item.as_posix()):
        if child.is_file():
            digest.update(child.relative_to(path).as_posix().encode("utf-8"))
            digest.update(bytes.fromhex(_hash_file(child)))
    return digest.hexdigest()


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _deidentify_text(value: Any, identity_terms: Iterable[str]) -> Any:
    if not isinstance(value, str) or not value:
        return value
    result = value
    for term in sorted({item for item in identity_terms if len(item) >= 2}, key=len, reverse=True):
        result = result.replace(term, "[REDACTED]")
    return result


def _shift_temporal(value: Any, patient_id: str) -> Any:
    if not isinstance(value, str) or not value or not patient_id:
        return value
    text = value.strip()
    if not re.match(r"^\d{4}-\d{2}-\d{2}", text):
        return value
    try:
        if len(text) == 10:
            parsed: date | datetime = date.fromisoformat(text)
        else:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return value
    return (parsed + timedelta(days=date_shift_days(patient_id))).isoformat()


def _normalize_public_record(
    table: str,
    row: Mapping[str, Any],
    *,
    patient_id: str,
    identity_terms: Iterable[str],
) -> dict[str, Any]:
    result = {key: _deidentify_text(value, identity_terms) for key, value in row.items()}
    for key, value in list(result.items()):
        if ("date" in key or "datetime" in key) and key.endswith("_raw"):
            result[key] = None
        elif "date" in key or "datetime" in key:
            result[key] = _shift_temporal(value, patient_id)
    if table == "staff_assignments":
        raw_name = str(result.get("staff_name_raw") or "")
        if raw_name:
            result["staff_id"] = pseudonym("staff", raw_name)
        result["staff_name_raw"] = None
    return result


def _columns(table: str) -> list[str]:
    return list(TABLE_SCHEMAS[table])


def _coerce_release_value(table: str, column: str, value: Any) -> Any:
    """Coerce a compiled value to its declared warehouse type.

    Arrow infers a column from early rows and rejects later mixed values.  Gold
    records can legitimately contain model/source mixtures such as ``70``,
    ``70.0`` and ``"70"``.  The warehouse schema is authoritative: clean
    numeric columns use exact numeric conversion and invalid clean values become
    NULL while the raw/evidence columns remain unchanged.
    """

    if value is None:
        return None
    declared = TABLE_SCHEMAS[table][column].upper()
    if isinstance(value, (dict, list, tuple, set)):
        value = _json(value)
    if declared in {"VARCHAR", "JSON", "DATE", "TIME", "TIMESTAMP", "TIMESTAMPTZ"}:
        return str(value)
    if declared == "BOOLEAN":
        if isinstance(value, bool):
            return value
        normalized = str(value).strip().lower()
        if normalized in {"true", "1", "yes", "y"}:
            return True
        if normalized in {"false", "0", "no", "n"}:
            return False
        return None
    if declared == "DOUBLE":
        try:
            return float(value)
        except (TypeError, ValueError, OverflowError):
            return None
    if declared in {"BIGINT", "INTEGER", "SMALLINT"}:
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if not number.is_integer():
            return None
        return int(number)
    return value


def _canonical_rows(table: str, rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    columns = _columns(table)
    output: list[dict[str, Any]] = []
    for row in rows:
        item: dict[str, Any] = {}
        for column in columns:
            item[column] = _coerce_release_value(table, column, row.get(column))
        output.append(item)
    return output


def _create_table_from_rows(
    connection: duckdb.DuckDBPyConnection,
    table: str,
    rows: Iterable[Mapping[str, Any]],
) -> None:
    import pyarrow as pa

    materialized = _canonical_rows(table, rows)
    if not materialized:
        columns = ", ".join(
            f'"{name}" {TABLE_SCHEMAS[table][name]}' for name in _columns(table)
        )
        connection.execute(f'CREATE OR REPLACE TABLE "{table}" ({columns})')
        return
    arrow = pa.Table.from_pylist(materialized)
    registration = "arrow_" + re.sub(r"[^a-zA-Z0-9_]", "_", table)
    connection.register(registration, arrow)
    connection.execute(f'CREATE OR REPLACE TABLE "{table}" AS SELECT * FROM {registration}')
    connection.unregister(registration)


def _source_tables() -> dict[str, list[dict[str, Any]]]:
    now = _now()
    public_sources = read_csv(BRONZE_ROOT / "source_files.csv")
    source_rows = []
    for row in public_sources:
        source_rows.append({
            **row,
            "batch_date": None,
            "source_case_id_raw": None,
            "relative_path": None,
            "timepoint_raw": row.get("role_suffix_raw"),
            "mime_type": None,
            "parse_error": None,
            "frozen_at": row.get("created_at") or now,
        })

    packet_rows = []
    for row in read_csv(BRONZE_ROOT / "case_packets.csv"):
        packet_rows.append({
            **row,
            "source_case_id_raw": None,
            "batch_date": None,
            "date_candidates_json": "[]",
            "packet_status": "frozen",
            "created_at": now,
        })

    patient_rows = []
    for row in read_csv(BRONZE_ROOT / "patients.csv"):
        patient_rows.append({
            **row,
            "source_case_id_raw": None,
            "linkage_status": "exact_source_case_id_only",
            "date_shift_days": date_shift_days(row["patient_id"]),
            "created_at": now,
            "updated_at": now,
        })
    return {
        "source_files": source_rows,
        "case_packets": packet_rows,
        "patients": patient_rows,
    }


def _encounter_rows() -> list[dict[str, Any]]:
    now = _now()
    rows = []
    for source in read_csv(SILVER_ROOT / "encounters.csv"):
        rows.append({
            "encounter_id": source["encounter_id"],
            "patient_id": source["patient_id"],
            "packet_id": source["packet_id"],
            "candidate_xls_source_file_id": source["candidate_source_file_id"],
            "encounter_date_raw": None,
            "encounter_date_clean": None,
            "encounter_date_shifted": source.get("clinical_date_shifted") or None,
            "date_precision": source.get("date_precision") or "unknown",
            "date_is_inferred": False,
            "date_confidence": None,
            "date_alternatives_json": "[]",
            "date_inference_basis": None,
            "date_conflict": False,
            "age_raw": source.get("age_raw") or None,
            "age_years_clean": source.get("age_years") or None,
            "sex_raw": source.get("sex_raw") or None,
            "sex_clean": source.get("sex_normalized") or None,
            "weight_raw": source.get("weight_kg") or None,
            "weight_kg_clean": source.get("weight_kg") or None,
            "height_raw": source.get("height_cm") or None,
            "height_cm_clean": source.get("height_cm") or None,
            "structure_status": "candidate",
            "review_status": source.get("review_status") or "candidate",
            "created_at": now,
            "updated_at": now,
        })
    return rows


def _assignment_rows() -> list[dict[str, Any]]:
    now = _now()
    source_by_id = {row["source_file_id"]: row for row in load_source_map()}
    output = []
    for row in read_csv(SILVER_ROOT / "source_encounter_assignments.csv"):
        source = source_by_id.get(row["source_file_id"], {})
        output.append({
            "assignment_id": row["assignment_id"],
            "source_file_id": row["source_file_id"],
            "encounter_id": row.get("encounter_id") or None,
            "packet_id": source.get("packet_id") or None,
            "assignment_method": row.get("assignment_method"),
            "assignment_basis_json": _json({
                "state": row.get("assignment_state"),
                "timepoint_raw": row.get("timepoint_raw"),
                "laterality_raw": row.get("laterality_raw"),
            }),
            "assignment_confidence": row.get("confidence") or None,
            "is_primary": row.get("assignment_state") == "assigned",
            "review_status": row.get("review_status"),
            "created_at": now,
        })
    return output


def _ocr_cache_path(source_id: str) -> Path:
    digest = hashlib.sha256(source_id.encode("utf-8")).hexdigest()
    return RESTRICTED_ROOT / "ocr_cache" / digest[:2] / f"{digest}.json"


def _image_tables() -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    now = _now()
    assignments = {
        row["source_file_id"]: row.get("encounter_id") or None
        for row in read_csv(SILVER_ROOT / "source_encounter_assignments.csv")
    }
    images: list[dict[str, Any]] = []
    public_blocks: list[dict[str, Any]] = []
    restricted_blocks: list[dict[str, Any]] = []
    seen_block_ids: set[str] = set()
    for source in load_source_map():
        if source["extension"] not in {".jpg", ".jpeg", ".png"}:
            continue
        image_id = stable_uuid("image", source["source_file_id"])
        cache = _ocr_cache_path(source["source_file_id"])
        try:
            payload = json.loads(cache.read_text(encoding="utf-8")) if cache.exists() else {}
        except (OSError, json.JSONDecodeError):
            payload = {}
        blocks = payload.get("blocks", []) if isinstance(payload, dict) else []
        page = payload.get("page", {}) if isinstance(payload, dict) else {}
        processor = payload.get("processor", {}) if isinstance(payload, dict) else {}
        encounter_id = assignments.get(source["source_file_id"])
        images.append({
            "image_id": image_id,
            "source_file_id": source["source_file_id"],
            "encounter_id": encounter_id,
            "image_role_raw": source.get("role"),
            "image_role_clean": page.get("filename_role") or source.get("role"),
            "page_index": 1,
            "width_px": source.get("image_width") or None,
            "height_px": source.get("image_height") or None,
            "orientation_degrees": 0,
            "template_family": page.get("template_family"),
            "anchor_status": "filename_and_normalized_coordinates",
            "normalized_regions_json": None,
            "curve_region_json": _json({"policy": "image_evidence_only_not_digitized"}),
            "ocr_status": payload.get("status", "missing") if isinstance(payload, dict) else "missing",
            "ocr_attempts": payload.get("attempts") if isinstance(payload, dict) else None,
            "ocr_error": None,
            "created_at": now,
            "updated_at": now,
        })
        for index, block in enumerate(blocks, start=1):
            block_id = block.get("block_id") or stable_uuid("ocr-block", source["source_file_id"], index)
            # Identical image files intentionally share content-derived OCR
            # block IDs. Keep one canonical evidence row while preserving all
            # duplicate source files in source_files/image_index.
            if block_id in seen_block_ids:
                continue
            seen_block_ids.add(block_id)
            common = {
                "ocr_block_id": block_id,
                "image_id": image_id,
                "source_file_id": source["source_file_id"],
                "encounter_id": encounter_id,
                "page_index": 1,
                "block_index": index,
                "region_type": block.get("region"),
                "reading_order": block.get("reading_order", index),
                "confidence": block.get("score"),
                "bbox_json": _json(block.get("bbox") or block.get("polygon")),
                "bbox_normalized_json": _json(block.get("normalized_bbox")),
                "ocr_engine": processor.get("engine"),
                "ocr_model": processor.get("model"),
                "ocr_device": processor.get("device"),
                "ocr_version": processor.get("processor_version"),
                "created_at": now,
            }
            public_blocks.append({**common, "text_raw": None, "text_clean": None})
            restricted_blocks.append({
                **common,
                "text_raw": block.get("text"),
                "text_clean": block.get("text"),
            })
    return images, public_blocks, restricted_blocks


def _structured_payload(path: Path) -> tuple[dict[str, Any], dict[str, Any]] | None:
    try:
        wrapper = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    final = wrapper.get("final") or wrapper.get("judge") or wrapper.get("result")
    if not isinstance(final, dict):
        return None
    return wrapper, final


def _compile_structured_rows(
    base_encounters: list[dict[str, Any]],
    base_patients: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    now = _now()
    tables: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen_quality_issue_ids: set[str] = set()
    seen_review_decision_ids: set[str] = set()
    encounter_by_id = {row["encounter_id"]: row for row in base_encounters}
    patient_by_id = {row["patient_id"]: row for row in base_patients}
    identity_rows = read_csv(RESTRICTED_ROOT / "encounter_identity.csv")
    identity_by_encounter = {row["encounter_id"]: row for row in identity_rows}
    identity_terms = [row.get("patient_name", "") for row in identity_rows if row.get("patient_name")]
    identity_terms += [
        row.get("source_case_id", "")
        for row in identity_rows
        if row.get("source_case_id") and not row.get("source_case_id", "").isdigit()
    ]
    known_source_ids = {row["source_file_id"] for row in load_source_map()}
    roots = (RESTRICTED_ROOT / "llm_results", SILVER_ROOT / "structured")
    seen: set[str] = set()
    for root in roots:
        if not root.exists():
            continue
        for path in sorted(root.glob("*.json")):
            parsed = _structured_payload(path)
            if not parsed:
                continue
            wrapper, final = parsed
            encounter_id = str(final.get("encounter_id") or wrapper.get("encounter_id") or path.stem)
            if encounter_id in seen:
                continue
            seen.add(encounter_id)
            encounter = encounter_by_id.get(encounter_id)
            if not encounter:
                continue
            patient_id = encounter["patient_id"]
            grouped: dict[tuple[str, str], dict[str, Any]] = {}
            for ordinal, field in enumerate(result_fields(final), start=1):
                if not isinstance(field, dict):
                    continue
                table = str(field.get("table_name") or "").strip()
                if table == "encounter":
                    table = "encounters"
                if table == "patient":
                    table = "patients"
                if table not in {*CLINICAL_TABLES, "encounters", "patients"}:
                    continue
                record_key = str(field.get("record_id") or "")
                if not record_key:
                    record_key = encounter_id if table == "encounters" else patient_id if table == "patients" else "record-1"
                field_name = FIELD_ALIASES.get(str(field.get("field_name") or ""), str(field.get("field_name") or ""))
                value = field.get("value")
                if value is not None:
                    value = _deidentify_text(value, identity_terms)
                    if "date" in field_name or "datetime" in field_name:
                        value = _shift_temporal(value, patient_id)
                target = grouped.setdefault((table, record_key), {})
                if field_name in TABLE_SCHEMAS[table]:
                    target[field_name] = value
                evidence_ids = [str(item) for item in field.get("evidence_ids", [])]
                for evidence_id in evidence_ids:
                    file_level_source_id = evidence_id if evidence_id in known_source_ids else None
                    tables["field_evidence"].append({
                        "evidence_id": stable_uuid(
                            "field-evidence", encounter_id, table, record_key, field_name, evidence_id
                        ),
                        "encounter_id": encounter_id,
                        "table_name": table,
                        "record_id": record_key,
                        "field_name": field_name,
                        "value_raw": None,
                        "value_selected": _json(value),
                        "value_alternatives_json": "[]",
                        "source_file_id": file_level_source_id,
                        "image_id": None,
                        "ocr_block_id": None if file_level_source_id else evidence_id,
                        "source_locator_json": _json({"original_evidence_id": evidence_id}),
                        "extraction_method": "deepseek_judge",
                        "confidence": field.get("confidence"),
                        "is_inferred": False,
                        "llm_run_id": stable_uuid("llm-run", encounter_id, "judge", wrapper.get("evidence_hash", "")),
                        "review_status": field.get("resolution"),
                        "created_at": now,
                    })

            for (table, record_key), values in grouped.items():
                if table == "encounters":
                    encounter.update(values)
                    encounter["structure_status"] = "adjudicated"
                    encounter["review_status"] = "machine_three_role_validated"
                elif table == "patients":
                    patient_by_id[patient_id].update(values)
                    patient_by_id[patient_id]["updated_at"] = now
                else:
                    id_column = TABLE_ID_COLUMN[table]
                    row = {
                        id_column: record_key
                        if re.fullmatch(r"[0-9a-fA-F-]{32,36}", record_key)
                        else stable_uuid(table, encounter_id, record_key),
                        "encounter_id": encounter_id,
                        **values,
                        "review_status": "machine_three_role_validated",
                    }
                    row = _normalize_public_record(
                        table, row, patient_id=patient_id, identity_terms=identity_terms
                    )
                    tables[table].append(row)

            for issue in final.get("quality_issues", []) or []:
                if not isinstance(issue, dict):
                    continue
                issue_id = stable_uuid(
                    "quality-issue",
                    encounter_id,
                    issue.get("table_name", ""),
                    issue.get("record_id", ""),
                    issue.get("field_name", ""),
                    issue.get("issue_type", ""),
                    _json({
                        "details": issue.get("details"),
                        "evidence_ids": issue.get("evidence_ids", []),
                    }),
                )
                if issue_id in seen_quality_issue_ids:
                    continue
                seen_quality_issue_ids.add(issue_id)
                tables["quality_issues"].append({
                    "issue_id": issue_id,
                    "encounter_id": encounter_id,
                    "table_name": issue.get("table_name"),
                    "record_id": issue.get("record_id"),
                    "field_name": issue.get("field_name"),
                    "issue_type": issue.get("issue_type"),
                    "severity": "warning",
                    "details_json": _json({
                        "details": issue.get("details"),
                        "evidence_ids": issue.get("evidence_ids", []),
                    }),
                    "resolution": "unresolved",
                    "review_status": "open",
                    "created_at": now,
                })

            role_run_ids: dict[str, str] = {}
            for run in wrapper.get("llm_runs", []) or []:
                if not isinstance(run, dict):
                    continue
                role = str(run.get("role") or "")
                run_id = stable_uuid("llm-run", encounter_id, role, run.get("cache_key", ""))
                role_run_ids[role] = run_id
                usage = run.get("usage") if isinstance(run.get("usage"), dict) else {}
                role_response = wrapper.get(role) or wrapper.get("judge" if role == "judge" else role)
                tables["llm_runs"].append({
                    "llm_run_id": run_id,
                    "encounter_id": encounter_id,
                    "role": role,
                    "model": run.get("model") or wrapper.get("model"),
                    "reasoning_mode": "high" if role == "judge" else "off",
                    "prompt_version": run.get("prompt_version") or wrapper.get("prompt_version"),
                    "schema_version": final.get("schema_version"),
                    "evidence_hash": run.get("evidence_hash") or wrapper.get("evidence_hash"),
                    "cache_key": run.get("cache_key"),
                    "request_json_restricted": None,
                    "response_json_restricted": None,
                    "response_text_sha256": hashlib.sha256(_json(role_response or {}).encode("utf-8")).hexdigest(),
                    "status": "cache_hit" if run.get("cache_hit") else "completed",
                    "attempt_count": run.get("transport_attempts"),
                    "format_repair_count": run.get("repair_attempts"),
                    "prompt_tokens": usage.get("prompt_tokens"),
                    "completion_tokens": usage.get("completion_tokens"),
                    "reasoning_tokens": usage.get("reasoning_tokens"),
                    "total_tokens": usage.get("total_tokens"),
                })
            for decision in wrapper.get("review_decisions", []) or []:
                if not isinstance(decision, dict):
                    continue
                decision_id = stable_uuid(
                    "review-decision",
                    encounter_id,
                    decision.get("table_name", ""),
                    decision.get("record_id", ""),
                    decision.get("field_name", ""),
                    _json({
                        "extractor_value": decision.get("extractor_value"),
                        "blind_reviewer_value": decision.get("blind_reviewer_value"),
                        "judge_value": decision.get("judge_value"),
                        "evidence_ids": decision.get("evidence_ids", []),
                        "resolution": decision.get("resolution"),
                    }),
                )
                if decision_id in seen_review_decision_ids:
                    continue
                seen_review_decision_ids.add(decision_id)
                tables["review_decisions"].append({
                    "review_decision_id": decision_id,
                    "encounter_id": encounter_id,
                    "table_name": decision.get("table_name"),
                    "record_key": decision.get("record_id"),
                    "field_name": decision.get("field_name"),
                    "extractor_run_id": role_run_ids.get("extractor"),
                    "reviewer_run_id": role_run_ids.get("blind_reviewer"),
                    "judge_run_id": role_run_ids.get("judge"),
                    "extractor_value_json": _json(decision.get("extractor_value")),
                    "reviewer_value_json": _json(decision.get("blind_reviewer_value")),
                    "selected_value_json": _json(decision.get("judge_value")),
                    "decision": "agree" if decision.get("initial_agreement") else "adjudicated",
                    "evidence_ids_json": _json(decision.get("evidence_ids", [])),
                    "is_unresolved": decision.get("resolution") == "unresolved",
                    "created_at": now,
                })
    tables["encounters"] = list(encounter_by_id.values())
    tables["patients"] = list(patient_by_id.values())
    return tables


def _create_vitals_table(connection: duckdb.DuckDBPyConnection) -> None:
    paths = list((SILVER_ROOT / "vitals_long").glob("**/*.parquet"))
    if not paths:
        _create_table_from_rows(connection, "vitals_long", [])
        return
    glob = str(SILVER_ROOT / "vitals_long" / "**" / "*.parquet").replace("\\", "/").replace("'", "''")
    now = _now().replace("'", "''")
    connection.execute(f"""
        CREATE OR REPLACE TABLE vitals_long AS
        SELECT
            vital_id,
            encounter_id,
            source_file_id,
            measurement_code AS monitor_code,
            '' AS source_sheet,
            source_row,
            source_column,
            sequence_index AS sequence_number,
            label_raw,
            concept_normalized AS concept_clean,
            unit_normalized AS unit_raw,
            unit_normalized AS unit_clean,
            time_of_day AS time_raw,
            time_of_day AS time_local,
            day_offset,
            NULL::VARCHAR AS measurement_datetime,
            TRUE AS datetime_is_inferred,
            value_raw,
            value_numeric,
            is_blank,
            is_zero,
            value_clean,
            quality_flag,
            range_flag,
            evidence_id AS primary_evidence_id,
            'xls_authoritative' AS review_status,
            '{now}' AS created_at
        FROM read_parquet('{glob}', union_by_name=true)
    """)


def _monitor_codebook(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    now = _now()
    observed = connection.execute("""
        SELECT monitor_code, any_value(label_raw), count(DISTINCT source_file_id), count(*)
        FROM vitals_long GROUP BY monitor_code ORDER BY monitor_code
    """).fetchall()
    rows = []
    for code, label, files, values in observed:
        candidate = MONITOR_CODE_CANDIDATES.get(str(code), {})
        rule = ZERO_RANGE_RULES.get(str(code), {})
        concept = candidate.get("concept_candidate") or "unmapped_monitor_channel"
        is_unknown = (
            not candidate
            or str(concept).startswith(("unknown_", "unmapped_"))
            or float(candidate.get("mapping_confidence", 0.0)) <= 0.0
        )
        rows.append({
            "monitor_code": str(code),
            "label_raw_canonical": candidate.get("label_raw_canonical") or label,
            "concept_candidate": concept,
            "concept_label_zh": candidate.get("concept_label_zh"),
            "unit_candidate": candidate.get("unit_candidate"),
            "mapping_confidence": candidate.get("mapping_confidence", 0.0),
            "mapping_basis": candidate.get("mapping_basis", "observed_unmapped_code"),
            "expected_min": rule.get("min"),
            "expected_max": rule.get("max"),
            "zero_policy": rule.get("zero_policy", "preserve"),
            "out_of_range_policy": rule.get("out_of_range_policy", "retain_and_flag"),
            "observed_file_count": files,
            "observed_value_count": values,
            "status": "unknown_channel" if is_unknown else "candidate_mapping",
            "review_status": "requires_review" if is_unknown else "audited_header",
            "updated_at": now,
        })
    return rows


def _export_table(
    connection: duckdb.DuckDBPyConnection,
    table: str,
    release_dir: Path,
) -> dict[str, Any]:
    parquet_dir = release_dir / "parquet" / table
    parquet_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = parquet_dir / "part-0.parquet"
    csv_path = release_dir / "csv" / (f"{table}.csv.gz" if table == "vitals_long" else f"{table}.csv")
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    p = str(parquet_path).replace("'", "''")
    c = str(csv_path).replace("'", "''")
    connection.execute(f'COPY "{table}" TO \'{p}\' (FORMAT PARQUET, COMPRESSION ZSTD)')
    if table == "vitals_long":
        connection.execute(f'COPY "{table}" TO \'{c}\' (FORMAT CSV, HEADER TRUE, COMPRESSION GZIP)')
    else:
        connection.execute(f'COPY "{table}" TO \'{c}\' (FORMAT CSV, HEADER TRUE)')
    return {
        "table_name": table,
        "row_count": connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0],
        "parquet_relative_path": parquet_dir.relative_to(release_dir).as_posix(),
        "parquet_sha256": _hash_tree(parquet_dir),
        "csv_relative_path": csv_path.relative_to(release_dir).as_posix(),
        "csv_sha256": _hash_file(csv_path),
    }


def compile_release(release_id: str, *, force: bool = False) -> dict[str, Any]:
    if not re.fullmatch(r"[A-Za-z0-9._-]+", release_id):
        raise ValueError("release_id may contain only letters, numbers, dot, underscore and hyphen")
    release_dir = RELEASE_ROOT / release_id
    if release_dir.exists():
        if not force:
            raise RuntimeError(f"Release already exists: {release_dir}; use --force to rebuild")
        shutil.rmtree(release_dir)
    release_dir.mkdir(parents=True)

    base = _source_tables()
    base_encounters = _encounter_rows()
    structured = _compile_structured_rows(base_encounters, base["patients"])
    images, public_blocks, restricted_blocks = _image_tables()
    if restricted_blocks:
        write_csv(RESTRICTED_ROOT / "ocr_blocks.csv", _columns("ocr_blocks"), restricted_blocks)
        write_parquet(RESTRICTED_ROOT / "ocr_blocks.parquet", restricted_blocks, _columns("ocr_blocks"))

    db_path = release_dir / "warehouse.duckdb"
    connection = duckdb.connect(str(db_path))
    manifests: list[dict[str, Any]] = []
    try:
        _create_table_from_rows(connection, "source_files", base["source_files"])
        _create_table_from_rows(connection, "case_packets", base["case_packets"])
        _create_table_from_rows(connection, "patients", structured.get("patients", base["patients"]))
        _create_table_from_rows(connection, "encounters", structured.get("encounters", base_encounters))
        _create_table_from_rows(connection, "source_encounter_assignments", _assignment_rows())
        _create_table_from_rows(connection, "image_index", images)
        _create_table_from_rows(connection, "ocr_blocks", public_blocks)
        _create_vitals_table(connection)
        _create_table_from_rows(connection, "monitor_codebook", _monitor_codebook(connection))
        for table in CORE_TABLES:
            if table in {
                "source_files", "case_packets", "patients", "encounters",
                "source_encounter_assignments", "image_index", "ocr_blocks",
                "vitals_long", "monitor_codebook",
            }:
                continue
            _create_table_from_rows(connection, table, structured.get(table, []))
        for table in CORE_TABLES:
            manifests.append(_export_table(connection, table, release_dir))
    finally:
        connection.close()

    baseline = json.loads((RESTRICTED_ROOT / "source_baseline.json").read_text(encoding="utf-8"))
    manifest = {
        "release_id": release_id,
        "created_at": _now(),
        "source_registry_digest": baseline["registry_digest"],
        "source_file_count": baseline["file_count"],
        "contains_restricted_data": False,
        "date_policy": "consistent_patient_level_offset",
        "curve_policy": "image_evidence_only_not_digitized",
        "validation_claim": "machine_consistency_and_rule_validation_only",
        "human_gold_standard": False,
        "tables": manifests,
    }
    atomic_write_json(release_dir / "release_manifest.json", manifest)
    shutil.copy2(db_path, OUTPUT_ROOT / "warehouse.duckdb")
    return manifest


def _quality_metrics(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    def scalar(query: str) -> int | float:
        return connection.execute(query).fetchone()[0]

    decisions = scalar("SELECT COUNT(*) FROM review_decisions")
    initial_agreements = scalar("SELECT COUNT(*) FROM review_decisions WHERE decision='agree'")
    unresolved = scalar("SELECT COUNT(*) FROM review_decisions WHERE try_cast(is_unresolved AS BOOLEAN)=true")
    runs = scalar("SELECT COUNT(*) FROM llm_runs")
    retries = scalar("SELECT COALESCE(SUM(GREATEST(COALESCE(try_cast(attempt_count AS BIGINT), 1)-1, 0)), 0) FROM llm_runs")
    tokens = scalar("SELECT COALESCE(SUM(COALESCE(try_cast(total_tokens AS BIGINT), 0)), 0) FROM llm_runs")
    unknown_codes = scalar("SELECT COUNT(*) FROM monitor_codebook WHERE status='unknown_channel'")
    ocr_success = scalar("SELECT COUNT(*) FROM image_index WHERE ocr_status='success'")
    ocr_failed = scalar("SELECT COUNT(*) FROM image_index WHERE ocr_status='failed'")
    return {
        "three_role_field_count": decisions,
        "three_role_initial_agreement_rate": initial_agreements / decisions if decisions else None,
        "judge_unresolved_rate": unresolved / decisions if decisions else None,
        "api_run_count": runs,
        "api_retry_count": retries,
        "api_retry_rate": retries / runs if runs else None,
        "total_tokens": tokens,
        "unknown_monitor_code_count": unknown_codes,
        "ocr_success_images": ocr_success,
        "ocr_failed_images": ocr_failed,
    }


def validate_release(release_id: str, *, strict: bool = False) -> dict[str, Any]:
    release_dir = RELEASE_ROOT / release_id
    manifest_path = release_dir / "release_manifest.json"
    db_path = release_dir / "warehouse.duckdb"
    if not manifest_path.exists() or not db_path.exists():
        raise RuntimeError(f"Release is incomplete: {release_dir}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    baseline = json.loads((RESTRICTED_ROOT / "source_baseline.json").read_text(encoding="utf-8"))
    checks: list[dict[str, Any]] = []

    def check(name: str, passed: bool, observed: Any, expected: Any) -> None:
        checks.append({"check": name, "passed": bool(passed), "observed": observed, "expected": expected})

    if strict:
        live = build_inventory(freeze=True)
        check("source_registry_digest", live["registry_digest"] == baseline["registry_digest"], live["registry_digest"], baseline["registry_digest"])
        check("source_total_bytes", live["total_bytes"] == baseline["total_bytes"], live["total_bytes"], baseline["total_bytes"])
    check("source_file_count", baseline["file_count"] == 7612, baseline["file_count"], 7612)
    check("xls_source_count", baseline["extension_counts"].get(".xls") == 1775, baseline["extension_counts"].get(".xls"), 1775)
    check("pdf_source_count", baseline["extension_counts"].get(".pdf") == 831, baseline["extension_counts"].get(".pdf"), 831)

    meta_paths = list((SILVER_ROOT / "encounter_candidates").glob("*.json"))
    timepoints = sum(
        int(json.loads(path.read_text(encoding="utf-8"))["encounter"].get("measurement_timepoint_count") or 0)
        for path in meta_paths
    )
    check("xls_parsed", len(meta_paths) == 1775, len(meta_paths), 1775)
    check("monitor_timepoints", timepoints == 73902, timepoints, 73902)
    pdf_rows = read_csv(SILVER_ROOT / "pdf_audit.csv")
    matched = sum(row.get("audit_status") == "matched" for row in pdf_rows)
    check("pdf_audited", len(pdf_rows) == 831, len(pdf_rows), 831)
    check("pdf_matched", matched == 831, matched, 831)

    connection = duckdb.connect(str(db_path), read_only=True)
    try:
        table_names = {row[0] for row in connection.execute("SHOW TABLES").fetchall()}
        check("required_tables", set(CORE_TABLES) <= table_names, sorted(table_names), sorted(CORE_TABLES))
        source_count, distinct_source_count, dispositions = connection.execute(
            "SELECT COUNT(*), COUNT(DISTINCT source_file_id), COUNT(*) FILTER (WHERE disposition IS NULL OR disposition='') FROM source_files"
        ).fetchone()
        check("warehouse_source_count", source_count == 7612, source_count, 7612)
        check("source_file_id_unique", distinct_source_count == source_count, distinct_source_count, source_count)
        check("source_disposition_complete", dispositions == 0, dispositions, 0)
        warehouse_timepoints = connection.execute(
            "SELECT COUNT(DISTINCT (encounter_id, sequence_number)) FROM vitals_long"
        ).fetchone()[0]
        check("warehouse_monitor_timepoints", warehouse_timepoints == 73902, warehouse_timepoints, 73902)

        for table, primary_key_columns in PRIMARY_KEYS.items():
            if table not in CORE_TABLES or table not in table_names:
                continue
            primary_key = primary_key_columns[0]
            total, nonnull, distinct = connection.execute(
                f'SELECT COUNT(*), COUNT("{primary_key}"), COUNT(DISTINCT "{primary_key}") FROM "{table}"'
            ).fetchone()
            check(f"pk:{table}", total == nonnull == distinct, {"rows": total, "nonnull": nonnull, "distinct": distinct}, "all unique non-null")

        fk_checks = {
            "encounters_patient_fk": "SELECT COUNT(*) FROM encounters e LEFT JOIN patients p USING(patient_id) WHERE p.patient_id IS NULL",
            "vitals_encounter_fk": "SELECT COUNT(*) FROM vitals_long v LEFT JOIN encounters e USING(encounter_id) WHERE e.encounter_id IS NULL",
            "image_source_fk": "SELECT COUNT(*) FROM image_index i LEFT JOIN source_files s USING(source_file_id) WHERE s.source_file_id IS NULL",
            "assignment_source_fk": "SELECT COUNT(*) FROM source_encounter_assignments a LEFT JOIN source_files s USING(source_file_id) WHERE s.source_file_id IS NULL",
        }
        for name, query in fk_checks.items():
            missing = connection.execute(query).fetchone()[0]
            check(name, missing == 0, missing, 0)

        phi_columns = connection.execute("""
            SELECT
              (SELECT COUNT(*) FROM source_files WHERE source_case_id_raw IS NOT NULL OR relative_path IS NOT NULL OR batch_date IS NOT NULL)
              + (SELECT COUNT(*) FROM patients WHERE source_case_id_raw IS NOT NULL)
              + (SELECT COUNT(*) FROM ocr_blocks WHERE text_raw IS NOT NULL OR text_clean IS NOT NULL)
              + (SELECT COUNT(*) FROM staff_assignments WHERE staff_name_raw IS NOT NULL)
        """).fetchone()[0]
        check("public_identity_columns_empty", phi_columns == 0, phi_columns, 0)

        evidence_count = connection.execute("SELECT COUNT(*) FROM field_evidence").fetchone()[0]
        missing_evidence = connection.execute("""
            SELECT COUNT(*) FROM field_evidence f
            WHERE NOT EXISTS (SELECT 1 FROM source_files s WHERE s.source_file_id=f.source_file_id)
              AND NOT EXISTS (SELECT 1 FROM ocr_blocks o WHERE o.ocr_block_id=f.ocr_block_id)
              AND NOT EXISTS (SELECT 1 FROM vitals_long v WHERE v.primary_evidence_id=f.ocr_block_id)
        """).fetchone()[0]
        check("gold_evidence_resolvable", missing_evidence == 0, missing_evidence, 0)
        if evidence_count == 0:
            check("gold_stage_present", False, 0, ">0 field evidence rows")

        reversed_intervals = 0
        for table in ("procedures", "anesthesia_timeline", "medication_administrations", "fluids_outputs", "clinical_events", "staff_assignments"):
            reversed_intervals += connection.execute(
                f'''SELECT COUNT(*) FROM "{table}" WHERE try_cast(start_datetime_clean AS TIMESTAMP) IS NOT NULL
                    AND try_cast(end_datetime_clean AS TIMESTAMP) IS NOT NULL
                    AND try_cast(end_datetime_clean AS TIMESTAMP) < try_cast(start_datetime_clean AS TIMESTAMP)'''
            ).fetchone()[0]
        check("temporal_order", reversed_intervals == 0, reversed_intervals, 0)
        quality = _quality_metrics(connection)
    finally:
        connection.close()

    for table in manifest.get("tables", []):
        parquet_dir = release_dir / table["parquet_relative_path"]
        csv_path = release_dir / table["csv_relative_path"]
        check(
            f"hash:{table['table_name']}:parquet",
            parquet_dir.exists() and _hash_tree(parquet_dir) == table["parquet_sha256"],
            "verified" if parquet_dir.exists() else "missing",
            "verified",
        )
        check(
            f"hash:{table['table_name']}:csv",
            csv_path.exists() and _hash_file(csv_path) == table["csv_sha256"],
            "verified" if csv_path.exists() else "missing",
            "verified",
        )

    failed = [item for item in checks if not item["passed"]]
    report = {
        "release_id": release_id,
        "validated_at": _now(),
        "strict": strict,
        "passed": not failed,
        "checks": checks,
        "failed_checks": failed,
        "quality_metrics": quality,
        "claim_limitation": "No human gold standard; this validates completeness and machine consistency, not clinical accuracy.",
    }
    atomic_write_json(release_dir / "validation_report.json", report)
    atomic_write_json(release_dir / "quality_report.json", quality)
    if strict and failed:
        raise RuntimeError(f"Strict validation failed: {len(failed)} checks; see {release_dir / 'validation_report.json'}")
    return report
