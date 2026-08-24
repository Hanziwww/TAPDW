from __future__ import annotations

import hashlib
import codecs
import gzip
import json
import re
import shutil
import uuid
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping

import duckdb
import pyarrow as pa

from .common import OUTPUT_ROOT, RELEASE_ROOT, atomic_write_json, stable_uuid


BASE_TABLES = (
    "source_files",
    "case_packets",
    "patients",
    "source_encounter_assignments",
    "image_index",
    "ocr_blocks",
    "monitor_codebook",
    "vitals_long",
)

DOMAIN_TABLES = (
    "encounters",
    "diagnoses",
    "procedures",
    "anesthesia_timeline",
    "medication_administrations",
    "fluids_outputs",
    "clinical_events",
    "recovery_outcomes",
    "staff_assignments",
    "structured_fields",
    "quality_issues",
)

RELEASE_TABLES = (*BASE_TABLES, *DOMAIN_TABLES)

PERSON_FIELDS = {
    "name",
    "staff_name",
    "surgeon",
    "assistant_surgeon",
    "surgeon_assistant",
    "surgery_assistant",
    "assistant",
    "anesthesiologist",
    "anesthesia_physician",
    "nurse_anesthetist",
    "anesthesia_assistant",
    "anesthesia_nurse",
    "circulating_nurse",
    "nurse_circulating",
    "scrub_nurse",
    "nurse_scrub",
    "nurse",
    "successor",
}

PATIENT_IDENTITY_FIELDS = {"patient_name", "name", "source_case_id", "source_case_id_raw"}

TRACE_TERMS = (
    "deepseek",
    "llm",
    "blind_reviewer",
    "extractor_run",
    "judge_run",
    "reasoning_effort",
    "prompt_version",
)


def _now() -> str:
    return datetime.now().astimezone().isoformat()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _sha256_tree(path: Path) -> str:
    digest = hashlib.sha256()
    for child in sorted(path.rglob("*"), key=lambda item: item.as_posix()):
        if child.is_file():
            digest.update(child.relative_to(path).as_posix().encode("utf-8"))
            digest.update(bytes.fromhex(_sha256_file(child)))
    return digest.hexdigest()


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sql_path(path: Path) -> str:
    return str(path.resolve()).replace("\\", "/").replace("'", "''")


def _clean_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        text = _json(value)
    else:
        text = str(value)
    text = re.sub(r"\s+", " ", text).strip()
    return text or None


def _number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip().replace(",", "")
    match = re.search(r"[-+]?\d+(?:\.\d+)?", text)
    if not match:
        return None
    try:
        return float(match.group(0))
    except ValueError:
        return None


def _boolean(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    normalized = str(value).strip().lower() if value is not None else ""
    if normalized in {"true", "yes", "y", "1"}:
        return True
    if normalized in {"false", "no", "n", "0"}:
        return False
    return None


def _value_type(value: Any) -> str:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return "text"


def _parse_json_value(value: Any) -> Any:
    if value is None:
        return None
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value


def _is_empty(value: Any) -> bool:
    return value is None or value == "" or value == [] or value == {}


def _first(fields: Mapping[str, Any], names: Iterable[str]) -> Any:
    for name in names:
        value = fields.get(name)
        if not _is_empty(value):
            return value
    return None


def _first_with_name(fields: Mapping[str, Any], names: Iterable[str]) -> tuple[str | None, Any]:
    for name in names:
        value = fields.get(name)
        if not _is_empty(value):
            return name, value
    return None, None


def _unit_from_value(value: Any) -> str | None:
    if value is None or isinstance(value, (int, float, bool)):
        return None
    text = str(value).strip()
    match = re.search(r"[-+]?\d+(?:\.\d+)?\s*(.*)$", text)
    if not match:
        return None
    unit = match.group(1).strip()
    return unit or None


def _schema(fields: list[tuple[str, pa.DataType]]) -> pa.Schema:
    return pa.schema([pa.field(name, data_type) for name, data_type in fields])


SCHEMAS: dict[str, pa.Schema] = {
    "encounters": _schema([
        ("encounter_id", pa.string()), ("patient_id", pa.string()), ("packet_id", pa.string()),
        ("candidate_xls_source_file_id", pa.string()), ("encounter_date", pa.string()),
        ("date_precision", pa.string()), ("date_is_inferred", pa.bool_()), ("date_conflict", pa.bool_()),
        ("age_years", pa.float64()), ("sex", pa.string()),
        ("anesthesia_start", pa.string()), ("anesthesia_end", pa.string()),
        ("procedure_start", pa.string()), ("procedure_end", pa.string()),
        ("monitor_start_time", pa.string()), ("monitor_end_time", pa.string()),
        ("duration_minutes", pa.float64()), ("cross_midnight", pa.bool_()),
    ]),
    "diagnoses": _schema([
        ("diagnosis_id", pa.string()), ("encounter_id", pa.string()), ("source_record_key", pa.string()),
        ("diagnosis_text", pa.string()), ("diagnosis_type", pa.string()),
        ("evidence_ids_json", pa.string()),
    ]),
    "procedures": _schema([
        ("procedure_id", pa.string()), ("encounter_id", pa.string()), ("source_record_key", pa.string()),
        ("procedure_text", pa.string()), ("procedure_type", pa.string()),
        ("surgical_position", pa.string()), ("start_time", pa.string()), ("end_time", pa.string()),
        ("evidence_ids_json", pa.string()),
    ]),
    "anesthesia_timeline": _schema([
        ("timeline_event_id", pa.string()), ("encounter_id", pa.string()),
        ("source_record_key", pa.string()), ("event_text", pa.string()), ("event_type", pa.string()),
        ("start_time", pa.string()), ("end_time", pa.string()), ("value_raw", pa.string()),
        ("value_numeric", pa.float64()), ("unit", pa.string()), ("route", pa.string()),
        ("dose_raw", pa.string()), ("dose_value", pa.float64()), ("dose_unit", pa.string()),
        ("rate_raw", pa.string()), ("rate_value", pa.float64()), ("rate_unit", pa.string()),
        ("concentration_raw", pa.string()), ("concentration_value", pa.float64()),
        ("concentration_unit", pa.string()), ("evidence_ids_json", pa.string()),
    ]),
    "medication_administrations": _schema([
        ("medication_administration_id", pa.string()), ("encounter_id", pa.string()),
        ("source_record_key", pa.string()), ("medication_name", pa.string()), ("route", pa.string()),
        ("concentration_raw", pa.string()), ("concentration_value", pa.float64()),
        ("concentration_unit", pa.string()), ("dose_raw", pa.string()), ("dose_value", pa.float64()),
        ("dose_unit", pa.string()), ("rate_raw", pa.string()), ("rate_value", pa.float64()),
        ("rate_unit", pa.string()), ("start_time", pa.string()), ("end_time", pa.string()),
        ("status", pa.string()), ("note", pa.string()), ("evidence_ids_json", pa.string()),
    ]),
    "fluids_outputs": _schema([
        ("fluid_output_id", pa.string()), ("encounter_id", pa.string()), ("source_record_key", pa.string()),
        ("category", pa.string()), ("name", pa.string()), ("amount_raw", pa.string()),
        ("amount_value", pa.float64()), ("amount_unit", pa.string()), ("start_time", pa.string()),
        ("end_time", pa.string()), ("route", pa.string()), ("evidence_ids_json", pa.string()),
    ]),
    "clinical_events": _schema([
        ("clinical_event_id", pa.string()), ("encounter_id", pa.string()), ("source_record_key", pa.string()),
        ("category", pa.string()), ("event_text", pa.string()), ("start_time", pa.string()),
        ("end_time", pa.string()), ("value_raw", pa.string()), ("value_numeric", pa.float64()),
        ("unit", pa.string()), ("route", pa.string()), ("dose_raw", pa.string()),
        ("dose_value", pa.float64()), ("dose_unit", pa.string()), ("rate_raw", pa.string()),
        ("rate_value", pa.float64()), ("rate_unit", pa.string()), ("evidence_ids_json", pa.string()),
    ]),
    "recovery_outcomes": _schema([
        ("recovery_outcome_id", pa.string()), ("encounter_id", pa.string()),
        ("source_record_key", pa.string()), ("outcome_name", pa.string()),
        ("value_raw", pa.string()), ("value_numeric", pa.float64()), ("value_text", pa.string()),
        ("unit", pa.string()), ("measurement_time", pa.string()), ("location", pa.string()),
        ("evidence_ids_json", pa.string()),
    ]),
    "staff_assignments": _schema([
        ("staff_assignment_id", pa.string()), ("encounter_id", pa.string()),
        ("source_record_key", pa.string()), ("staff_id", pa.string()), ("role", pa.string()),
        ("start_time", pa.string()), ("evidence_ids_json", pa.string()),
    ]),
    "structured_fields": _schema([
        ("structured_field_id", pa.string()), ("encounter_id", pa.string()), ("entity_type", pa.string()),
        ("source_record_key", pa.string()), ("field_name", pa.string()), ("value_type", pa.string()),
        ("value_json", pa.string()), ("value_text", pa.string()), ("value_numeric", pa.float64()),
        ("value_boolean", pa.bool_()), ("source_file_ids_json", pa.string()),
        ("ocr_block_ids_json", pa.string()), ("evidence_ids_json", pa.string()),
    ]),
    "quality_issues": _schema([
        ("issue_id", pa.string()), ("encounter_id", pa.string()), ("table_name", pa.string()),
        ("source_record_key", pa.string()), ("issue_type", pa.string()), ("severity", pa.string()),
        ("details", pa.string()),
    ]),
}


BASE_SELECTS = {
    "source_files": """
        SELECT source_file_id, year, acquisition_batch, packet_id, patient_id, role,
               role_suffix_raw AS role_suffix, sequence_raw AS sequence_label,
               laterality_raw AS laterality_label, timepoint_raw AS timepoint_label,
               extension, size_bytes, sha256, duplicate_group_id, duplicate_count,
               disposition, clinical_state, image_width, image_height, pdf_pages,
               parse_status, frozen_at
        FROM input.source_files
    """,
    "case_packets": """
        SELECT packet_id, patient_id, year, acquisition_batch, source_count, xls_count,
               pdf_count, image_count, roles_json, packet_status, created_at
        FROM input.case_packets
    """,
    "patients": """
        SELECT patient_id, linkage_basis, linkage_status, sex_clean AS sex,
               date_shift_days, created_at, updated_at
        FROM input.patients
    """,
    "source_encounter_assignments": """
        SELECT assignment_id, source_file_id, encounter_id, packet_id, assignment_method,
               assignment_basis_json, assignment_confidence, is_primary, created_at
        FROM input.source_encounter_assignments
    """,
    "image_index": """
        SELECT image_id, source_file_id, encounter_id, image_role_raw AS image_role,
               page_index, width_px, height_px, orientation_degrees, anchor_status,
               curve_region_json, ocr_status, created_at, updated_at
        FROM input.image_index
    """,
    "ocr_blocks": """
        SELECT ocr_block_id, image_id, source_file_id, encounter_id, page_index,
               block_index, region_type, reading_order, confidence, bbox_json,
               bbox_normalized_json, ocr_engine, ocr_model, ocr_device, ocr_version, created_at
        FROM input.ocr_blocks
    """,
    "monitor_codebook": """
        SELECT monitor_code, label_raw_canonical, concept_candidate, concept_label_zh,
               unit_candidate, mapping_confidence, mapping_basis, expected_min, expected_max,
               zero_policy, out_of_range_policy, observed_file_count, observed_value_count,
               status, updated_at
        FROM input.monitor_codebook
    """,
    "vitals_long": """
        SELECT vital_id, encounter_id, source_file_id, monitor_code, source_row, source_column,
               sequence_number, label_raw, concept_clean, unit_raw, unit_clean, time_raw,
               time_local, day_offset, NULL::VARCHAR AS measurement_datetime,
               datetime_is_inferred, value_raw, value_numeric,
               is_blank, is_zero, value_clean, quality_flag, range_flag, primary_evidence_id, created_at
        FROM input.vitals_long
    """,
}


def _register_rows(
    connection: duckdb.DuckDBPyConnection,
    table_name: str,
    rows: list[dict[str, Any]],
) -> None:
    schema = SCHEMAS[table_name]
    arrow = pa.Table.from_pylist(rows, schema=schema)
    registration = f"rows_{table_name}"
    connection.register(registration, arrow)
    connection.execute(f'CREATE TABLE "{table_name}" AS SELECT * FROM {registration}')
    connection.unregister(registration)


def _field_records(connection: duckdb.DuckDBPyConnection) -> dict[str, dict[tuple[str, str], dict[str, Any]]]:
    query = """
        SELECT encounter_id, table_name, record_id, field_name,
               any_value(value_selected) AS value_selected,
               list(DISTINCT source_file_id) FILTER (WHERE source_file_id IS NOT NULL) AS source_ids,
               list(DISTINCT ocr_block_id) FILTER (WHERE ocr_block_id IS NOT NULL) AS block_ids
        FROM input.field_evidence
        WHERE value_selected IS NOT NULL
          AND trim(CAST(value_selected AS VARCHAR)) NOT IN ('', 'null', 'NULL', '[]', '{}')
        GROUP BY encounter_id, table_name, record_id, field_name
        ORDER BY table_name, encounter_id, record_id, field_name
    """
    output: dict[str, dict[tuple[str, str], dict[str, Any]]] = defaultdict(dict)
    for encounter_id, table_name, record_id, field_name, raw_value, source_ids, block_ids in connection.execute(query).fetchall():
        key = (str(encounter_id), str(record_id))
        record = output[str(table_name)].setdefault(key, {"_meta": {}})
        value = _parse_json_value(raw_value)
        record[str(field_name)] = value
        evidence_ids = sorted({str(item) for item in [*(source_ids or []), *(block_ids or [])]})
        record["_meta"][str(field_name)] = {
            "source_file_ids": sorted({str(item) for item in source_ids or []}),
            "ocr_block_ids": sorted({str(item) for item in block_ids or []}),
            "evidence_ids": evidence_ids,
        }
    return output


def _encounter_context(connection: duckdb.DuckDBPyConnection) -> dict[str, dict[str, Any]]:
    rows = connection.execute("""
        SELECT e.encounter_id, e.patient_id, p.date_shift_days, try_cast(c.year AS INTEGER)
        FROM input.encounters e
        JOIN input.patients p USING(patient_id)
        LEFT JOIN input.case_packets c USING(packet_id)
    """).fetchall()
    return {
        str(encounter_id): {
            "patient_id": str(patient_id),
            "date_shift_days": int(offset or 0),
            "source_year": int(year) if year else None,
        }
        for encounter_id, patient_id, offset, year in rows
    }


def _is_temporal_field(field_name: str) -> bool:
    name = field_name.lower()
    return any(token in name for token in (
        "date", "time", "datetime", "timestamp", "occurred_at", "occurrence_time",
        "event_start", "event_end", "procedure_start", "procedure_end",
        "anesthesia_start", "anesthesia_end",
    )) and "timepoint_count" not in name


def _shift_partial_temporal(value: Any, field_name: str, context: Mapping[str, Any]) -> Any:
    if isinstance(value, list):
        return [_shift_partial_temporal(item, field_name, context) for item in value]
    if not isinstance(value, str) or not _is_temporal_field(field_name):
        return value
    text = value.strip()
    offset = int(context.get("date_shift_days") or 0)
    full = re.match(r"^(\d{4})-(\d{1,2})-(\d{1,2})(.*)$", text)
    if full:
        # Fields explicitly named as dates/datetimes were already shifted in the
        # prior public compilation. Time/timestamp fields were not.
        if "date" in field_name.lower() or "datetime" in field_name.lower():
            return text
        try:
            shifted = datetime(
                int(full.group(1)), int(full.group(2)), int(full.group(3))
            ) + timedelta(days=offset)
        except ValueError:
            return value
        return shifted.strftime("%Y-%m-%d") + full.group(4)
    partial = re.match(r"^(\d{1,2})-(\d{1,2})(?:[ T](\d{1,2}):(\d{2})(?::(\d{2}))?)?$", text)
    year = context.get("source_year")
    if not partial or not year:
        return value
    try:
        shifted = datetime(
            int(year), int(partial.group(1)), int(partial.group(2)),
            int(partial.group(3) or 0), int(partial.group(4) or 0), int(partial.group(5) or 0),
        ) + timedelta(days=offset)
    except ValueError:
        return value
    if partial.group(3) is None:
        return shifted.strftime("%Y-%m-%d")
    return shifted.strftime("%Y-%m-%d %H:%M:%S")


def _normalize_temporal_records(
    records: dict[str, dict[tuple[str, str], dict[str, Any]]],
    contexts: Mapping[str, Mapping[str, Any]],
) -> None:
    for table_records in records.values():
        for (encounter_id, _), fields in table_records.items():
            context = contexts.get(encounter_id, {})
            for field_name, value in list(fields.items()):
                if field_name != "_meta":
                    fields[field_name] = _shift_partial_temporal(value, field_name, context)


def _record_evidence(fields: Mapping[str, Any], names: Iterable[str] | None = None) -> str:
    metadata = fields.get("_meta", {}) if isinstance(fields.get("_meta"), dict) else {}
    selected = set(names or metadata)
    evidence: set[str] = set()
    for name, item in metadata.items():
        if name in selected and isinstance(item, dict):
            evidence.update(str(value) for value in item.get("evidence_ids", []))
    return _json(sorted(evidence))


def _staff_pseudonym(value: Any, mapping: dict[str, str]) -> Any:
    if isinstance(value, list):
        return [_staff_pseudonym(item, mapping) for item in value]
    text = _clean_text(value)
    if not text:
        return None
    if text not in mapping:
        mapping[text] = f"STAFF_{uuid.uuid4().hex[:20]}"
    return mapping[text]


def _structured_field_rows(
    records: Mapping[str, Mapping[tuple[str, str], Mapping[str, Any]]],
    staff_ids: dict[str, str],
) -> tuple[list[dict[str, Any]], int]:
    rows: list[dict[str, Any]] = []
    omitted_identity_fields = 0
    for table_name, table_records in records.items():
        for (encounter_id, record_key), fields in table_records.items():
            metadata = fields.get("_meta", {})
            for field_name, original_value in fields.items():
                if field_name == "_meta":
                    continue
                if table_name == "patients" and field_name in PATIENT_IDENTITY_FIELDS:
                    omitted_identity_fields += 1
                    continue
                value = original_value
                if field_name in PERSON_FIELDS and table_name in {"staff_assignments", "recovery_outcomes"}:
                    value = _staff_pseudonym(value, staff_ids)
                if _is_empty(value) or value == "[REDACTED]":
                    continue
                meta = metadata.get(field_name, {}) if isinstance(metadata, dict) else {}
                text_value = _clean_text(value)
                number_value = _number(value) if isinstance(value, (int, float)) else None
                boolean_value = value if isinstance(value, bool) else None
                rows.append({
                    "structured_field_id": stable_uuid(
                        "structured-field", encounter_id, table_name, record_key, field_name
                    ),
                    "encounter_id": encounter_id,
                    "entity_type": table_name,
                    "source_record_key": record_key,
                    "field_name": field_name,
                    "value_type": _value_type(value),
                    "value_json": _json(value),
                    "value_text": text_value,
                    "value_numeric": number_value,
                    "value_boolean": boolean_value,
                    "source_file_ids_json": _json(meta.get("source_file_ids", [])),
                    "ocr_block_ids_json": _json(meta.get("ocr_block_ids", [])),
                    "evidence_ids_json": _json(meta.get("evidence_ids", [])),
                })
    return rows, omitted_identity_fields


def _encounter_rows(
    connection: duckdb.DuckDBPyConnection,
    records: Mapping[str, Mapping[tuple[str, str], Mapping[str, Any]]],
) -> list[dict[str, Any]]:
    base_rows = connection.execute("""
        SELECT encounter_id, patient_id, packet_id, candidate_xls_source_file_id,
               age_years_clean, sex_clean, date_precision, date_is_inferred, date_conflict
        FROM input.encounters ORDER BY encounter_id
    """).fetchall()
    by_encounter: dict[str, dict[str, Any]] = defaultdict(dict)
    for (encounter_id, _), fields in records.get("encounters", {}).items():
        by_encounter[encounter_id].update({k: v for k, v in fields.items() if k != "_meta"})
    date_candidates: dict[str, list[str]] = defaultdict(list)
    for table_records in records.values():
        for (encounter_id, _), fields in table_records.items():
            for field_name, value in fields.items():
                if field_name == "_meta" or not _is_temporal_field(field_name):
                    continue
                values = value if isinstance(value, list) else [value]
                for item in values:
                    text = _clean_text(item)
                    if text and re.match(r"^\d{4}-\d{2}-\d{2}", text):
                        date_candidates[encounter_id].append(text[:10])
    rows: list[dict[str, Any]] = []
    for encounter_id, patient_id, packet_id, xls_id, base_age, base_sex, precision, inferred, conflict in base_rows:
        fields = by_encounter.get(str(encounter_id), {})
        selected_date = _clean_text(_first(fields, (
            "encounter_date_clean", "date", "date_of_service", "clinical_date_shifted",
            "date_of_care", "admission_date", "date_raw",
        )))
        inferred_from_timeline = False
        if not selected_date and date_candidates.get(str(encounter_id)):
            selected_date = sorted(date_candidates[str(encounter_id)])[0]
            inferred_from_timeline = True
        rows.append({
            "encounter_id": str(encounter_id),
            "patient_id": str(patient_id),
            "packet_id": packet_id,
            "candidate_xls_source_file_id": xls_id,
            "encounter_date": selected_date,
            "date_precision": _clean_text(_first(fields, ("date_precision",))) or ("day" if selected_date else precision),
            "date_is_inferred": True if inferred_from_timeline else (_boolean(_first(fields, ("date_is_inferred",))) if "date_is_inferred" in fields else inferred),
            "date_conflict": _boolean(_first(fields, ("date_conflict",))) if "date_conflict" in fields else conflict,
            "age_years": _number(_first(fields, ("age_years_clean", "age", "age_raw"))) or base_age,
            "sex": _clean_text(_first(fields, ("sex_clean", "sex_normalized", "sex_raw"))) or base_sex,
            "weight_kg": _number(_first(fields, ("weight_kg_clean", "weight_kg", "weight"))),
            "height_cm": _number(_first(fields, ("height_cm_clean", "height_cm", "height"))),
            "bmi": _number(_first(fields, ("bmi_clean", "bmi"))),
            "asa_class": _clean_text(_first(fields, ("asa_class_clean", "asa_class", "asa"))),
            "blood_type": _clean_text(_first(fields, ("blood_type_clean", "blood_type"))),
            "location": _clean_text(_first(fields, ("location_clean", "location"))),
            "anesthesia_type": _clean_text(_first(fields, ("anesthesia_type_clean", "anesthesia_type"))),
            "anesthesia_start": _clean_text(_first(fields, ("anesthesia_start_clean", "anesthesia_start_time"))),
            "anesthesia_end": _clean_text(_first(fields, ("anesthesia_end_clean", "anesthesia_end_time"))),
            "procedure_start": _clean_text(_first(fields, ("procedure_start_clean", "surgery_start_time", "procedure_start_time"))),
            "procedure_end": _clean_text(_first(fields, ("procedure_end_clean", "surgery_end_time", "procedure_end_time"))),
            "monitor_start_time": _clean_text(_first(fields, ("monitor_start_time", "start_time"))),
            "monitor_end_time": _clean_text(_first(fields, ("monitor_end_time", "end_time"))),
            "duration_minutes": _number(_first(fields, ("duration_minutes",))),
            "cross_midnight": _boolean(_first(fields, ("cross_midnight_flag",))),
        })
    return rows


def _clinical_rows(
    records: Mapping[str, Mapping[tuple[str, str], Mapping[str, Any]]],
    staff_ids: dict[str, str],
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    output: dict[str, list[dict[str, Any]]] = {name: [] for name in DOMAIN_TABLES if name not in {"encounters", "structured_fields", "quality_issues"}}
    issues: list[dict[str, Any]] = []

    def issue(table: str, encounter_id: str, record_key: str, issue_type: str, details: str) -> None:
        issues.append({
            "issue_id": stable_uuid("repair-issue", table, encounter_id, record_key, issue_type),
            "encounter_id": encounter_id,
            "table_name": table,
            "source_record_key": record_key,
            "issue_type": issue_type,
            "severity": "warning",
            "details": details,
        })

    for (encounter_id, record_key), fields in records.get("diagnoses", {}).items():
        text = _clean_text(_first(fields, ("diagnosis_name", "diagnosis", "diagnosis_description", "text_clean")))
        if not text:
            issue("diagnoses", encounter_id, record_key, "missing_diagnosis_text", "No non-empty diagnosis text was available")
        output["diagnoses"].append({
            "diagnosis_id": stable_uuid("diagnoses", encounter_id, record_key),
            "encounter_id": encounter_id, "source_record_key": record_key,
            "diagnosis_text": text,
            "diagnosis_type": _clean_text(_first(fields, ("diagnosis_type", "diagnosis_type_clean"))),
            "icd10_candidate": _clean_text(_first(fields, ("icd10_candidate",))),
            "negation_status": _clean_text(_first(fields, ("negation_status",))),
            "uncertainty_status": _clean_text(_first(fields, ("uncertainty_status",))),
            "evidence_ids_json": _record_evidence(fields),
        })

    for (encounter_id, record_key), fields in records.get("procedures", {}).items():
        text = _clean_text(_first(fields, ("procedure_name", "procedure", "procedure_description", "text_clean")))
        if not text:
            issue("procedures", encounter_id, record_key, "missing_procedure_text", "No non-empty procedure text was available")
        output["procedures"].append({
            "procedure_id": stable_uuid("procedures", encounter_id, record_key),
            "encounter_id": encounter_id, "source_record_key": record_key,
            "procedure_text": text,
            "procedure_type": _clean_text(_first(fields, ("procedure_type",))),
            "laterality": _clean_text(_first(fields, ("laterality",))),
            "surgical_position": _clean_text(_first(fields, ("surgical_position",))),
            "start_time": _clean_text(_first(fields, ("start_datetime_clean", "procedure_start_time", "start_time", "procedure_time", "procedure_datetime"))),
            "end_time": _clean_text(_first(fields, ("end_datetime_clean", "procedure_end_time", "end_time"))),
            "evidence_ids_json": _record_evidence(fields),
        })

    for (encounter_id, record_key), fields in records.get("anesthesia_timeline", {}).items():
        text = _clean_text(_first(fields, ("event_name", "event", "event_detail", "detail", "event_type")))
        if not text:
            issue("anesthesia_timeline", encounter_id, record_key, "missing_event_text", "No non-empty event label was available")
        dose = _first(fields, ("dose", "dose_value"))
        rate = _first(fields, ("rate", "rate_value", "speed", "speed_value", "flow_rate"))
        concentration = _first(fields, ("concentration", "concentration_value"))
        value = _first(fields, ("value", "respiratory_rate"))
        output["anesthesia_timeline"].append({
            "timeline_event_id": stable_uuid("anesthesia-timeline", encounter_id, record_key),
            "encounter_id": encounter_id, "source_record_key": record_key,
            "event_text": text, "event_type": _clean_text(_first(fields, ("event_type",))),
            "start_time": _clean_text(_first(fields, ("event_time", "time", "start_time", "event_start_time", "event_start", "datetime", "timestamp", "occurred_at", "occurrence_time"))),
            "end_time": _clean_text(_first(fields, ("end_time", "event_end_time", "event_end"))),
            "value_raw": _clean_text(value), "value_numeric": _number(value),
            "unit": _clean_text(_first(fields, ("unit_clean", "value_unit", "respiratory_rate_unit"))) or _unit_from_value(value),
            "route": _clean_text(_first(fields, ("route",))),
            "dose_raw": _clean_text(dose), "dose_value": _number(dose),
            "dose_unit": _clean_text(_first(fields, ("dose_unit",))) or _unit_from_value(dose),
            "rate_raw": _clean_text(rate), "rate_value": _number(rate),
            "rate_unit": _clean_text(_first(fields, ("rate_unit", "speed_unit", "flow_rate_unit"))) or _unit_from_value(rate),
            "concentration_raw": _clean_text(concentration), "concentration_value": _number(concentration),
            "concentration_unit": _clean_text(_first(fields, ("concentration_unit",))) or _unit_from_value(concentration),
            "evidence_ids_json": _record_evidence(fields),
        })

    for (encounter_id, record_key), fields in records.get("medication_administrations", {}).items():
        name = _clean_text(_first(fields, ("medication_name", "medication", "medication_name_2", "additive", "event")))
        if not name:
            issue("medication_administrations", encounter_id, record_key, "missing_medication_name", "No non-empty medication name was available")
        dose = _first(fields, ("dose", "dose_value", "total_dose", "dose_volume", "dose_calculated"))
        rate = _first(fields, ("rate", "rate_value", "infusion_rate", "dose_rate", "infusion_rate_value", "infusion_volume_rate"))
        concentration = _first(fields, ("concentration", "concentration_value"))
        output["medication_administrations"].append({
            "medication_administration_id": stable_uuid("medication", encounter_id, record_key),
            "encounter_id": encounter_id, "source_record_key": record_key,
            "medication_name": name, "route": _clean_text(_first(fields, ("route",))),
            "concentration_raw": _clean_text(concentration), "concentration_value": _number(concentration),
            "concentration_unit": _clean_text(_first(fields, ("concentration_unit", "conc_unit"))) or _unit_from_value(concentration),
            "dose_raw": _clean_text(dose), "dose_value": _number(dose),
            "dose_unit": _clean_text(_first(fields, ("dose_unit", "total_dose_unit", "dose_volume_unit", "unit_clean"))) or _unit_from_value(dose),
            "rate_raw": _clean_text(rate), "rate_value": _number(rate),
            "rate_unit": _clean_text(_first(fields, ("rate_unit", "infusion_rate_unit", "dose_rate_unit", "infusion_volume_rate_unit"))) or _unit_from_value(rate),
            "start_time": _clean_text(_first(fields, ("start_datetime_clean", "start_time", "administration_datetime", "administration_time", "start_date", "event_time"))),
            "end_time": _clean_text(_first(fields, ("end_datetime_clean", "end_time", "end_date"))),
            "status": _clean_text(_first(fields, ("status",))), "note": _clean_text(_first(fields, ("note",))),
            "evidence_ids_json": _record_evidence(fields),
        })

    metric_units = {
        "blood_loss": ("blood_loss_unit",), "blood_loss_ml": ("blood_loss_unit",),
        "urine_output": ("urine_output_unit", "urine_unit"), "urine_output_ml": ("urine_output_unit", "urine_unit"),
        "urine_ml": ("urine_unit",), "crystalloid": ("crystalloid_unit",),
        "crystalloid_ml": ("crystalloid_unit",), "crystalloid_volume": ("crystalloid_unit",),
        "colloid": ("colloid_unit",), "colloid_ml": ("colloid_unit",),
        "colloid_volume": ("colloid_unit",), "total_input": ("total_input_unit",),
        "total_input_ml": ("total_input_unit",), "total_output": ("total_output_unit",),
        "total_output_ml": ("total_output_unit",), "output_value": ("output_unit",),
        "intake_crystalloid": ("crystalloid_input_unit", "crystalloid_unit"),
        "intake_colloid": ("colloid_input_unit", "colloid_unit"),
        "intake_blood_products": ("blood_product_unit",),
        "output_blood_loss": ("blood_loss_unit",),
        "output_total": ("total_output_unit",),
        "output_urine": ("urine_output_unit", "urine_unit"),
    }
    for (encounter_id, record_key), fields in records.get("fluids_outputs", {}).items():
        primary_name = _clean_text(_first(fields, ("fluid_type", "fluid_name", "output_type", "type")))
        primary_value = _first(fields, ("volume", "amount", "volume_ml", "amount_ml"))
        made = 0
        if primary_name or not _is_empty(primary_value):
            unit = _clean_text(_first(fields, ("volume_unit", "amount_unit_clean", "unit_clean", "volume_u", "amount_u", "units"))) or _unit_from_value(primary_value)
            output["fluids_outputs"].append({
                "fluid_output_id": stable_uuid("fluid", encounter_id, record_key, "primary"),
                "encounter_id": encounter_id, "source_record_key": record_key,
                "category": _clean_text(_first(fields, ("output_type", "type"))),
                "name": primary_name or "fluid_or_output", "amount_raw": _clean_text(primary_value),
                "amount_value": _number(primary_value), "amount_unit": unit,
                "start_time": _clean_text(_first(fields, ("start_time", "administration_datetime"))),
                "end_time": _clean_text(_first(fields, ("end_time",))),
                "route": _clean_text(_first(fields, ("route",))), "evidence_ids_json": _record_evidence(fields),
            })
            made += 1
        for metric, unit_names in metric_units.items():
            value = fields.get(metric)
            if _is_empty(value):
                continue
            if primary_name and metric in {"volume", "amount", "volume_ml", "amount_ml"}:
                continue
            unit = _clean_text(_first(fields, unit_names)) or ("mL" if metric.endswith("_ml") else _unit_from_value(value))
            output["fluids_outputs"].append({
                "fluid_output_id": stable_uuid("fluid", encounter_id, record_key, metric),
                "encounter_id": encounter_id, "source_record_key": record_key,
                "category": "derived_measure", "name": metric,
                "amount_raw": _clean_text(value), "amount_value": _number(value), "amount_unit": unit,
                "start_time": _clean_text(_first(fields, ("start_time", "administration_datetime"))),
                "end_time": _clean_text(_first(fields, ("end_time",))),
                "route": _clean_text(_first(fields, ("route",))),
                "evidence_ids_json": _record_evidence(fields, (metric, *unit_names)),
            })
            made += 1
        if not made:
            issue("fluids_outputs", encounter_id, record_key, "missing_fluid_value", "No usable fluid or output value was available")

    for (encounter_id, record_key), fields in records.get("clinical_events", {}).items():
        text = _clean_text(_first(fields, ("event_name", "event", "event_detail", "description", "detail", "event_description", "details", "event_type")))
        if not text:
            metric_name, _ = _first_with_name(fields, (
                "temperature", "systolic_bp", "systolic_blood_pressure",
                "diastolic_blood_pressure", "heart_rate", "respiratory_rate", "spo2",
            ))
            text = metric_name
        if not text:
            issue("clinical_events", encounter_id, record_key, "missing_event_text", "No non-empty event label was available")
        value = _first(fields, ("event_value", "value", "respiratory_rate", "temperature", "heart_rate", "spo2", "systolic_bp", "systolic_blood_pressure", "diastolic_blood_pressure"))
        dose = _first(fields, ("dose", "dose_value"))
        rate = _first(fields, ("rate", "rate_value", "infusion_rate", "flow_rate", "event_rate", "oxygen_flow"))
        output["clinical_events"].append({
            "clinical_event_id": stable_uuid("clinical-event", encounter_id, record_key),
            "encounter_id": encounter_id, "source_record_key": record_key,
            "category": _clean_text(_first(fields, ("event_type",))), "event_text": text,
            "start_time": _clean_text(_first(fields, ("start_datetime_clean", "start_time", "event_time", "time", "timestamp", "datetime", "event_datetime", "occurred_at", "event_start", "event_start_time"))),
            "end_time": _clean_text(_first(fields, ("end_datetime_clean", "end_time", "event_end_time", "event_end", "end_timestamp"))),
            "value_raw": _clean_text(value), "value_numeric": _number(value),
            "unit": _clean_text(_first(fields, ("event_unit", "unit_clean", "event_value_unit", "value_unit", "temperature_unit"))) or _unit_from_value(value),
            "route": _clean_text(_first(fields, ("route",))),
            "dose_raw": _clean_text(dose), "dose_value": _number(dose),
            "dose_unit": _clean_text(_first(fields, ("dose_unit",))) or _unit_from_value(dose),
            "rate_raw": _clean_text(rate), "rate_value": _number(rate),
            "rate_unit": _clean_text(_first(fields, ("rate_unit", "infusion_rate_unit", "flow_rate_unit", "event_rate_unit", "oxygen_flow_unit"))) or _unit_from_value(rate),
            "evidence_ids_json": _record_evidence(fields),
        })

    recovery_metrics = {
        "steward_score", "vas_score", "temperature", "temperature_celsius",
        "temperature_pacu_in", "pacu_temperature", "temperature_pacu",
        "steward_score_pacu_out", "admission_temperature", "body_temperature",
        "blood_loss", "urine_output", "total_input", "total_output", "score",
        "pacu_admission_temperature", "pacu_temperature_celsius", "score_value",
        "admission_temperature_celsius", "out_pacu_steward_score",
        "pacu_discharge_steward_score", "pacu_discharge_vas_score",
        "pacu_entrance_temperature", "pacu_entry_temp", "pacu_entry_temperature",
        "pacu_exit_steward_score", "pacu_exit_temperature", "pacu_in_temperature_celsius",
        "pacu_out_steward_score", "pacu_steward_score", "pacu_temp",
        "recovery_room_temperature", "steward_score_pacu_exit", "temperature_in_pacu",
        "temperature_pacu_entry", "vas_score_pacu_out", "in_pacu_temperature",
        "handover_date", "handover_time", "body_position", "postop_analgesia_method",
        "postop_analgesia_medication", "postop_analgesia_regimen",
    }
    recovery_text_metrics = {
        "handover_date", "handover_time", "body_position", "postop_analgesia_method",
        "postop_analgesia_medication", "postop_analgesia_regimen",
    }
    for (encounter_id, record_key), fields in records.get("recovery_outcomes", {}).items():
        made = 0
        explicit_name = _clean_text(_first(fields, ("outcome_name", "outcome", "outcome_type", "event_name", "event", "recovery_event", "score_type")))
        explicit_value = _first(fields, ("outcome_value", "value", "score_value", "score"))
        if explicit_name:
            output["recovery_outcomes"].append({
                "recovery_outcome_id": stable_uuid("recovery", encounter_id, record_key, "explicit"),
                "encounter_id": encounter_id, "source_record_key": record_key,
                "outcome_name": explicit_name, "value_raw": _clean_text(explicit_value),
                "value_numeric": _number(explicit_value), "value_text": _clean_text(explicit_value),
                "unit": _clean_text(_first(fields, ("outcome_unit", "unit_clean", "value_unit"))) or _unit_from_value(explicit_value),
                "measurement_time": _clean_text(_first(fields, ("outcome_time", "time", "event_time", "admission_to_pacu_time", "pacu_exit_time"))),
                "location": _clean_text(_first(fields, ("recovery_location", "location_clean"))),
                "evidence_ids_json": _record_evidence(fields),
            })
            made += 1
        for metric in sorted(recovery_metrics):
            value = fields.get(metric)
            if _is_empty(value):
                continue
            unit = _clean_text(_first(fields, (
                f"{metric}_unit", "temperature_unit" if "temperature" in metric else "",
                "blood_loss_unit" if metric == "blood_loss" else "",
                "urine_unit" if metric == "urine_output" else "",
                "total_input_unit" if metric == "total_input" else "",
                "total_output_unit" if metric == "total_output" else "",
            ))) or _unit_from_value(value)
            output["recovery_outcomes"].append({
                "recovery_outcome_id": stable_uuid("recovery", encounter_id, record_key, metric),
                "encounter_id": encounter_id, "source_record_key": record_key,
                "outcome_name": metric, "value_raw": _clean_text(value),
                "value_numeric": None if metric in recovery_text_metrics else _number(value),
                "value_text": _clean_text(value), "unit": unit,
                "measurement_time": _clean_text(_first(fields, ("outcome_time", "time", "event_time", "admission_to_pacu_time", "pacu_exit_time"))),
                "location": _clean_text(_first(fields, ("recovery_location", "location_clean"))),
                "evidence_ids_json": _record_evidence(fields, (metric,)),
            })
            made += 1
        if not made:
            issue("recovery_outcomes", encounter_id, record_key, "missing_outcome_value", "No usable recovery outcome was available")

    role_aliases = {
        "surgeon": "surgeon", "assistant_surgeon": "assistant_surgeon",
        "surgeon_assistant": "assistant_surgeon", "surgery_assistant": "assistant_surgeon",
        "assistant": "assistant", "anesthesiologist": "anesthesiologist",
        "anesthesia_physician": "anesthesiologist", "nurse_anesthetist": "nurse_anesthetist",
        "anesthesia_assistant": "anesthesia_assistant", "anesthesia_nurse": "anesthesia_nurse",
        "circulating_nurse": "circulating_nurse", "nurse_circulating": "circulating_nurse",
        "scrub_nurse": "scrub_nurse", "nurse_scrub": "scrub_nurse", "nurse": "nurse",
        "successor": "successor",
    }
    for (encounter_id, record_key), fields in records.get("staff_assignments", {}).items():
        made = 0
        raw_name = _first(fields, ("name", "staff_name", "id", "value"))
        role = _clean_text(_first(fields, ("role",)))
        if not _is_empty(raw_name):
            output["staff_assignments"].append({
                "staff_assignment_id": stable_uuid("staff-assignment", encounter_id, record_key, "primary"),
                "encounter_id": encounter_id, "source_record_key": record_key,
                "staff_id": _staff_pseudonym(raw_name, staff_ids), "role": role or "staff",
                "start_time": _clean_text(_first(fields, ("time", "start_time"))),
                "end_time": _clean_text(_first(fields, ("end_time",))),
                "evidence_ids_json": _record_evidence(fields),
            })
            made += 1
        for field_name, clean_role in role_aliases.items():
            value = fields.get(field_name)
            if _is_empty(value):
                continue
            values = value if isinstance(value, list) else [value]
            for position, person in enumerate(values):
                if _is_empty(person):
                    continue
                output["staff_assignments"].append({
                    "staff_assignment_id": stable_uuid("staff-assignment", encounter_id, record_key, field_name, position),
                    "encounter_id": encounter_id, "source_record_key": record_key,
                    "staff_id": _staff_pseudonym(person, staff_ids), "role": clean_role,
                    "start_time": _clean_text(_first(fields, ("time", "start_time"))),
                    "end_time": _clean_text(_first(fields, ("end_time",))),
                    "evidence_ids_json": _record_evidence(fields, (field_name,)),
                })
                made += 1
        if not made:
            issue("staff_assignments", encounter_id, record_key, "missing_staff_identity", "No usable anonymous staff assignment could be created")

    return output, issues


def _export_table(connection: duckdb.DuckDBPyConnection, release_dir: Path, table: str) -> dict[str, Any]:
    parquet_dir = release_dir / "parquet" / table
    parquet_dir.mkdir(parents=True, exist_ok=True)
    parquet_file = parquet_dir / "part-0.parquet"
    csv_dir = release_dir / "csv"
    csv_dir.mkdir(parents=True, exist_ok=True)
    compressed_csv = table in {"vitals_long", "field_evidence"}
    csv_file = csv_dir / (f"{table}.csv.gz" if compressed_csv else f"{table}.csv")
    connection.execute(
        f"COPY (SELECT * FROM \"{table}\") TO '{_sql_path(parquet_file)}' "
        "(FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    if compressed_csv:
        connection.execute(
            f"COPY (SELECT * FROM \"{table}\") TO '{_sql_path(csv_file)}' "
            "(FORMAT CSV, HEADER, COMPRESSION GZIP)"
        )
    else:
        connection.execute(
            f"COPY (SELECT * FROM \"{table}\") TO '{_sql_path(csv_file)}' "
            "(FORMAT CSV, HEADER)"
        )
    _ensure_excel_utf8_bom(csv_file)
    return {
        "table_name": table,
        "row_count": connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0],
        "parquet_relative_path": f"parquet/{table}/part-0.parquet",
        "parquet_sha256": _sha256_tree(parquet_dir),
        "csv_relative_path": f"csv/{csv_file.name}",
        "csv_sha256": _sha256_file(csv_file),
    }


def _ensure_excel_utf8_bom(path: Path) -> None:
    """Add a UTF-8 BOM so desktop Excel detects CSV encoding correctly."""

    if path.suffix.lower() == ".gz":
        temporary = path.with_suffix(path.suffix + ".tmp")
        with gzip.open(path, "rb") as source, gzip.open(temporary, "wb") as target:
            prefix = source.read(3)
            if prefix != codecs.BOM_UTF8:
                target.write(codecs.BOM_UTF8)
            target.write(prefix)
            shutil.copyfileobj(source, target, length=1024 * 1024)
        temporary.replace(path)
        return
    with path.open("rb") as stream:
        prefix = stream.read(3)
    if prefix == codecs.BOM_UTF8:
        return
    temporary = path.with_suffix(path.suffix + ".tmp")
    with path.open("rb") as source, temporary.open("wb") as target:
        target.write(codecs.BOM_UTF8)
        shutil.copyfileobj(source, target, length=1024 * 1024)
    temporary.replace(path)


def _nonempty_rate(connection: duckdb.DuckDBPyConnection, table: str, column: str) -> tuple[int, int, float]:
    total, filled = connection.execute(f"""
        SELECT COUNT(*),
               SUM(CASE WHEN "{column}" IS NOT NULL AND trim(CAST("{column}" AS VARCHAR)) NOT IN ('', 'null', 'NULL') THEN 1 ELSE 0 END)
        FROM "{table}"
    """).fetchone()
    filled = int(filled or 0)
    return int(total), filled, (filled / total if total else 1.0)


def _trace_scan(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    findings: list[dict[str, Any]] = []
    for table in RELEASE_TABLES:
        columns = connection.execute(f"PRAGMA table_info('{table}')").fetchall()
        for _, column, data_type, *_ in columns:
            lower_name = str(column).lower()
            for term in TRACE_TERMS:
                if term in lower_name:
                    findings.append({"table": table, "column": column, "term": term, "kind": "column"})
            if str(data_type).upper() not in {"VARCHAR", "JSON"}:
                continue
            for term in TRACE_TERMS:
                count = connection.execute(
                    f'SELECT COUNT(*) FROM "{table}" WHERE lower(CAST("{column}" AS VARCHAR)) LIKE ?',
                    [f"%{term}%"],
                ).fetchone()[0]
                if count:
                    findings.append({
                        "table": table, "column": column, "term": term,
                        "kind": "value", "row_count": int(count),
                    })
    return findings


def validate_repaired_release(release_dir: Path) -> dict[str, Any]:
    warehouse = release_dir / "warehouse.duckdb"
    connection = duckdb.connect(str(warehouse), read_only=True)
    checks: list[dict[str, Any]] = []

    def check(name: str, observed: Any, expected: Any, passed: bool) -> None:
        checks.append({"check": name, "passed": bool(passed), "observed": observed, "expected": expected})

    actual_tables = {
        row[0] for row in connection.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
        ).fetchall()
    }
    check("required_tables", sorted(actual_tables), sorted(RELEASE_TABLES), actual_tables == set(RELEASE_TABLES))
    check("source_file_count", connection.execute("SELECT COUNT(*) FROM source_files").fetchone()[0], 7612,
          connection.execute("SELECT COUNT(*) FROM source_files").fetchone()[0] == 7612)
    check("encounter_count", connection.execute("SELECT COUNT(*) FROM encounters").fetchone()[0], 1775,
          connection.execute("SELECT COUNT(*) FROM encounters").fetchone()[0] == 1775)
    check("vitals_count", connection.execute("SELECT COUNT(*) FROM vitals_long").fetchone()[0], 1490806,
          connection.execute("SELECT COUNT(*) FROM vitals_long").fetchone()[0] == 1490806)
    check("image_count", connection.execute("SELECT COUNT(*) FROM image_index").fetchone()[0], 4996,
          connection.execute("SELECT COUNT(*) FROM image_index").fetchone()[0] == 4996)

    primary_keys = {
        "source_files": "source_file_id", "case_packets": "packet_id", "patients": "patient_id",
        "encounters": "encounter_id", "source_encounter_assignments": "assignment_id",
        "image_index": "image_id", "ocr_blocks": "ocr_block_id", "monitor_codebook": "monitor_code",
        "vitals_long": "vital_id", "diagnoses": "diagnosis_id", "procedures": "procedure_id",
        "anesthesia_timeline": "timeline_event_id", "medication_administrations": "medication_administration_id",
        "fluids_outputs": "fluid_output_id", "clinical_events": "clinical_event_id",
        "recovery_outcomes": "recovery_outcome_id", "staff_assignments": "staff_assignment_id",
        "structured_fields": "structured_field_id", "quality_issues": "issue_id",
    }
    for table, column in primary_keys.items():
        total, nonnull, distinct = connection.execute(
            f'SELECT COUNT(*), COUNT("{column}"), COUNT(DISTINCT "{column}") FROM "{table}"'
        ).fetchone()
        check(f"primary_key:{table}", {"rows": total, "nonnull": nonnull, "distinct": distinct},
              "all unique and non-null", total == nonnull == distinct)

    all_empty_columns: list[str] = []
    for table in RELEASE_TABLES:
        row_count = connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
        if not row_count:
            continue
        for _, column, *_ in connection.execute(f"PRAGMA table_info('{table}')").fetchall():
            nonempty = connection.execute(f"""
                SELECT COUNT(*) FROM "{table}"
                WHERE "{column}" IS NOT NULL
                  AND trim(CAST("{column}" AS VARCHAR)) NOT IN ('', 'null', 'NULL', '[]', '{{}}')
            """).fetchone()[0]
            if not nonempty:
                all_empty_columns.append(f"{table}.{column}")
    check("all_empty_columns", all_empty_columns, [], not all_empty_columns)

    fk_checks = {
        "encounters_patient": "SELECT COUNT(*) FROM encounters e LEFT JOIN patients p USING(patient_id) WHERE p.patient_id IS NULL",
        "vitals_encounter": "SELECT COUNT(*) FROM vitals_long v LEFT JOIN encounters e USING(encounter_id) WHERE e.encounter_id IS NULL",
        "image_source": "SELECT COUNT(*) FROM image_index i LEFT JOIN source_files s USING(source_file_id) WHERE s.source_file_id IS NULL",
        "structured_fields_encounter": "SELECT COUNT(*) FROM structured_fields f LEFT JOIN encounters e USING(encounter_id) WHERE e.encounter_id IS NULL",
    }
    for name, query in fk_checks.items():
        missing = connection.execute(query).fetchone()[0]
        check(f"foreign_key:{name}", missing, 0, missing == 0)

    completeness_rules = {
        ("encounters", "encounter_date"): 0.80,
        ("vitals_long", "measurement_datetime"): 0.75,
        ("diagnoses", "diagnosis_text"): 0.98,
        ("procedures", "procedure_text"): 0.98,
        ("anesthesia_timeline", "event_text"): 0.95,
        ("medication_administrations", "medication_name"): 0.98,
        ("fluids_outputs", "name"): 0.98,
        ("clinical_events", "event_text"): 0.95,
        ("recovery_outcomes", "outcome_name"): 0.99,
        ("staff_assignments", "staff_id"): 1.0,
        ("staff_assignments", "role"): 0.99,
    }
    completeness: dict[str, Any] = {}
    for (table, column), threshold in completeness_rules.items():
        total, filled, rate = _nonempty_rate(connection, table, column)
        completeness[f"{table}.{column}"] = {"rows": total, "nonempty": filled, "rate": rate}
        check(f"completeness:{table}.{column}", rate, f">={threshold}", rate >= threshold)

    trace_findings = _trace_scan(connection)
    check("provenance_trace_scan", len(trace_findings), 0, not trace_findings)
    connection.close()

    manifest = json.loads((release_dir / "release_manifest.json").read_text(encoding="utf-8"))
    hash_failures: list[str] = []
    for table in manifest["tables"]:
        parquet_path = release_dir / table["parquet_relative_path"]
        csv_path = release_dir / table["csv_relative_path"]
        if _sha256_tree(parquet_path.parent) != table["parquet_sha256"]:
            hash_failures.append(f"{table['table_name']}:parquet")
        if _sha256_file(csv_path) != table["csv_sha256"]:
            hash_failures.append(f"{table['table_name']}:csv")
    check("export_hashes", hash_failures, [], not hash_failures)

    failed = [item for item in checks if not item["passed"]]
    return {
        "release_id": manifest["release_id"],
        "validated_at": _now(),
        "passed": not failed,
        "checks": checks,
        "failed_checks": failed,
        "completeness": completeness,
        "trace_findings": trace_findings,
        "claim_limitation": "Completeness and consistency were checked automatically; clinical correctness was not compared with a human reference set.",
    }


def repair_release(
    source_release_id: str,
    release_id: str,
    *,
    force: bool = False,
) -> dict[str, Any]:
    source_dir = RELEASE_ROOT / source_release_id
    source_db = source_dir / "warehouse.duckdb"
    if not source_db.exists():
        raise RuntimeError(f"Source warehouse not found: {source_db}")
    release_dir = RELEASE_ROOT / release_id
    temp_dir = RELEASE_ROOT / f".{release_id}.building"
    if release_dir.exists() and not force:
        raise RuntimeError(f"Release already exists: {release_dir}")
    if temp_dir.exists():
        shutil.rmtree(temp_dir)
    temp_dir.mkdir(parents=True)
    warehouse = temp_dir / "warehouse.duckdb"

    connection = duckdb.connect(str(warehouse))
    connection.execute(f"ATTACH '{_sql_path(source_db)}' AS input (READ_ONLY)")
    for table, select_sql in BASE_SELECTS.items():
        connection.execute(f'CREATE TABLE "{table}" AS {select_sql}')

    records = _field_records(connection)
    contexts = _encounter_context(connection)
    _normalize_temporal_records(records, contexts)
    staff_ids: dict[str, str] = {}
    encounter_rows = _encounter_rows(connection, records)
    clinical_rows, issues = _clinical_rows(records, staff_ids)
    structured_rows, omitted_identity_fields = _structured_field_rows(records, staff_ids)
    _register_rows(connection, "encounters", encounter_rows)
    connection.execute("""
        UPDATE vitals_long AS v
        SET measurement_datetime = strftime(
            try_cast(substr(e.encounter_date, 1, 10) AS DATE) + try_cast(coalesce(v.day_offset, 0) AS INTEGER),
            '%Y-%m-%d'
        ) || ' ' || CAST(v.time_local AS VARCHAR)
        FROM encounters AS e
        WHERE v.encounter_id = e.encounter_id
          AND try_cast(substr(e.encounter_date, 1, 10) AS DATE) IS NOT NULL
          AND v.time_local IS NOT NULL
    """)
    for table in (
        "diagnoses", "procedures", "anesthesia_timeline", "medication_administrations",
        "fluids_outputs", "clinical_events", "recovery_outcomes", "staff_assignments",
    ):
        _register_rows(connection, table, clinical_rows[table])
    _register_rows(connection, "structured_fields", structured_rows)
    for encounter in encounter_rows:
        if not encounter.get("encounter_date"):
            issues.append({
                "issue_id": stable_uuid("repair-issue", "encounters", encounter["encounter_id"], "missing_encounter_date"),
                "encounter_id": encounter["encounter_id"],
                "table_name": "encounters",
                "source_record_key": encounter["encounter_id"],
                "issue_type": "missing_encounter_date",
                "severity": "warning",
                "details": "No supported date value could be derived without guessing",
            })
    _register_rows(connection, "quality_issues", issues)
    connection.execute("DETACH input")
    connection.execute("CHECKPOINT")

    table_manifest = [_export_table(connection, temp_dir, table) for table in RELEASE_TABLES]
    quality_metrics = {
        "source_file_count": connection.execute("SELECT COUNT(*) FROM source_files").fetchone()[0],
        "encounter_count": connection.execute("SELECT COUNT(*) FROM encounters").fetchone()[0],
        "structured_nonempty_field_count": connection.execute("SELECT COUNT(*) FROM structured_fields").fetchone()[0],
        "omitted_identity_field_count": omitted_identity_fields,
        "anonymous_staff_id_count": connection.execute("SELECT COUNT(DISTINCT staff_id) FROM staff_assignments").fetchone()[0],
        "quality_issue_count": connection.execute("SELECT COUNT(*) FROM quality_issues").fetchone()[0],
        "ocr_success_image_count": connection.execute("SELECT COUNT(*) FROM image_index WHERE ocr_status='success'").fetchone()[0],
        "vital_value_count": connection.execute("SELECT COUNT(*) FROM vitals_long WHERE value_numeric IS NOT NULL").fetchone()[0],
        "encounter_date_count": connection.execute("SELECT COUNT(*) FROM encounters WHERE encounter_date IS NOT NULL").fetchone()[0],
        "vital_datetime_count": connection.execute("SELECT COUNT(*) FROM vitals_long WHERE measurement_datetime IS NOT NULL").fetchone()[0],
    }
    connection.close()

    manifest = {
        "release_id": release_id,
        "created_at": _now(),
        "input_database_sha256": _sha256_file(source_db),
        "source_file_count": 7612,
        "contains_sensitive_identity_data": False,
        "identity_policy": "patient identifiers excluded and staff identifiers randomized",
        "date_policy": "consistent patient-level offsets retained and applied to partial clinical dates",
        "curve_policy": "image regions indexed without curve digitization",
        "tables": table_manifest,
    }
    atomic_write_json(temp_dir / "release_manifest.json", manifest)
    atomic_write_json(temp_dir / "quality_report.json", quality_metrics)
    validation = validate_repaired_release(temp_dir)
    atomic_write_json(temp_dir / "validation_report.json", validation)
    if not validation["passed"]:
        raise RuntimeError(
            "Repaired release failed validation: "
            + ", ".join(item["check"] for item in validation["failed_checks"])
        )

    if release_dir.exists():
        shutil.rmtree(release_dir)
    temp_dir.replace(release_dir)
    shutil.copy2(release_dir / "warehouse.duckdb", OUTPUT_ROOT / "warehouse.duckdb")
    return {
        "release_id": release_id,
        "release_dir": str(release_dir),
        "warehouse": str(release_dir / "warehouse.duckdb"),
        "table_count": len(RELEASE_TABLES),
        "structured_nonempty_field_count": quality_metrics["structured_nonempty_field_count"],
        "quality_issue_count": quality_metrics["quality_issue_count"],
        "validation_passed": True,
    }
