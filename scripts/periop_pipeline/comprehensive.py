from __future__ import annotations

import gzip
import hashlib
import json
import re
import shutil
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping

import duckdb

from .common import OUTPUT_ROOT, RELEASE_ROOT, atomic_write_json, stable_uuid
from .position_ocr import load_position_records
from .repair import (
    RELEASE_TABLES,
    TRACE_TERMS,
    _export_table,
    _now,
    _sha256_file,
    _sha256_tree,
    _sql_path,
)


COMPREHENSIVE_TABLES = (*RELEASE_TABLES, "field_evidence")

LANDMARK_FIELDS = {
    "anesthesia_start": "anesthesia_start",
    "anesthesia_end": "anesthesia_end",
    "procedure_start": "procedure_start",
    "procedure_end": "procedure_end",
}


def _norm(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "")).strip().lower()


def classify_anesthesia_event(value: Any) -> str:
    text = _norm(value)
    exact = {
        "anesthesia start": "anesthesia_start",
        "anesthesia end": "anesthesia_end",
        "anesthesia completion time": "anesthesia_end",
        "anesthesia procedure completed": "anesthesia_end",
        "surgery start": "procedure_start",
        "surgery end": "procedure_end",
        "entering induction room": "induction_room_entry",
        "entering operating room": "operating_room_entry",
        "exit operating room": "operating_room_exit",
        "pacu admission": "pacu_admission",
        "pacu discharge": "pacu_discharge",
    }
    if text in exact:
        return exact[text]
    if any(token in text for token in ("position change", "change to left lateral", "change to right lateral")):
        return "positioning"
    if any(token in text for token in ("intubation", "extubation", "endotracheal tube", "bronchial blocker")):
        return "airway"
    if any(token in text for token in ("ventilation", "breathing", "respiration", "oxygen", "recruit lung", "lung recruitment")):
        return "respiration"
    if any(token in text for token in ("puncture", "catheterization", "central venous", "arterial line")):
        return "vascular_access"
    if any(token in text for token in ("monitoring", "blood gas", "blood glucose", "eeg")):
        return "monitoring_or_test"
    if any(token in text for token in (
        "induction", "anesthetic", "medication", "infusion", "sufentanil", "propofol",
        "remifentanil", "rocuronium", "sevoflurane", "phenylephrine", "atropine",
        "epinephrine", "dexmedetomidine", "ciprofol", "ondansetron", "granisetron",
        "dexamethasone", "cisatracurium", "ropivacaine", "naropin", "bupivacaine",
        "lidocaine", "etomidate", "nalbuphine", "pentazocine", "droperidol",
        "furosemide", "isoprenaline", "esmeron", "nuoyang", "lejia", "kaifen",
    )):
        return "medication_or_anesthetic"
    if any(token in text for token in (
        "normal saline", "0.9% ns", "0.9%ns", "ringer", "plasmalyte", "gelofusine",
        "gelatin", "blood loss", "hemothorax",
    )):
        return "fluid_or_output"
    if any(token in text for token in ("transfer to ward", "recovery")):
        return "recovery_transfer"
    return "other"


def classify_clinical_event(value: Any) -> str:
    text = _norm(value)
    if any(token in text for token in ("ventilation", "breathing", "respiration", "respiratory rate")):
        return "respiration"
    if any(token in text for token in ("oxygen therapy", "oxygen inhalation", "oxygen combined", "oxygen")):
        return "oxygen_therapy"
    if any(token in text for token in ("intubation", "extubation", "endotracheal tube", "bronchial blocker")):
        return "airway"
    if any(token in text for token in ("puncture", "catheterization", "arterial line", "central venous")):
        return "vascular_access"
    if any(token in text for token in ("blood gas", "blood glucose", "laboratory")):
        return "laboratory_test"
    if any(token in text for token in ("temperature", "spo2", "etco2", "heart rate", "blood pressure", "pmean", "ppeak", "monitoring", "eeg")):
        return "monitoring"
    if any(token in text for token in ("anesthesia start", "anesthesia end", "surgery start", "surgery end", "operating room")):
        return "procedure_landmark"
    if any(token in text for token in ("pacu", "transfer to ward", "steward score", "vas score")):
        return "recovery"
    if any(token in text for token in ("position change", "lateral position", "supine", "prone")):
        return "positioning"
    if any(token in text for token in ("induction", "anesthetic", "medication", "infusion", "sufentanil", "propofol", "remifentanil", "rocuronium", "phenylephrine", "atropine", "epinephrine")):
        return "medication_or_infusion"
    return "other"


def classify_procedure(value: Any) -> str:
    text = _norm(value)
    if any(token in text for token in ("lobectomy", "segmentectomy", "wedge resection", "pneumonectomy", "lung resection")):
        return "lung_resection"
    if any(token in text for token in ("mediastin", "thymectomy", "thymoma", "mediastinal mass")):
        return "mediastinal_procedure"
    if "esophag" in text:
        return "esophageal_procedure"
    if any(token in text for token in ("pleur", "pneumothorax", "empyema", "decortication")):
        return "pleural_procedure"
    if any(token in text for token in ("trache", "bronch", "airway")):
        return "airway_procedure"
    if any(token in text for token in ("biopsy", "exploration", "diagnostic")):
        return "diagnostic_or_exploratory"
    if any(token in text for token in ("chest wall", "rib", "stern")):
        return "chest_wall_procedure"
    return "other_thoracic_procedure"


def classify_fluid(value: Any) -> str:
    text = _norm(value).replace("_", " ")
    if "crystalloid" in text or any(token in text for token in ("normal saline", "ringer", "plasmalyte")):
        return "crystalloid"
    if "colloid" in text or any(token in text for token in ("gelatin", "gelofusine")):
        return "colloid"
    if any(token in text for token in ("urine", "urinary")):
        return "urine_output"
    if any(token in text for token in ("blood loss", "bleeding")):
        return "blood_loss"
    if any(token in text for token in ("red blood", "plasma", "platelet", "blood product")):
        return "blood_product"
    if any(token in text for token in ("total input", "total intake")):
        return "total_input"
    if "total output" in text:
        return "total_output"
    if any(token in text for token in ("drain", "chest tube")):
        return "drainage"
    return "other_fluid_or_output"


def normalize_unit(value: Any) -> str | None:
    text = re.sub(r"\s+", "", str(value or "")).strip()
    if not text:
        return None
    lower = text.lower().replace("μ", "µ")
    mapping = {
        "ml": "mL", "l": "L", "mg": "mg", "g": "g", "kg": "kg",
        "ug": "µg", "µg": "µg", "mcg": "µg", "u": "U", "iu": "U",
        "ml/h": "mL/h", "ml/hr": "mL/h", "mg/h": "mg/h", "µg/h": "µg/h",
        "ug/h": "µg/h", "mg/kg/h": "mg/kg/h", "µg/kg/min": "µg/kg/min",
        "ug/kg/min": "µg/kg/min", "mmhg": "mmHg", "bpm": "beats/min",
        "times/min": "times/min", "breaths/min": "breaths/min", "degc": "°C",
        "°c": "°C", "%": "%", "points": "points",
    }
    return mapping.get(lower, text)


def normalize_route(value: Any) -> str | None:
    text = _norm(value)
    if not text:
        return None
    if text in {"ivgtt", "pump infusion", "intravenous infusion", "iv infusion", "infusion"}:
        return "intravenous_infusion"
    if text in {"iv", "intravenous", "intravenously"}:
        return "intravenous"
    if "inhal" in text:
        return "inhalation"
    if "oral" in text or text == "po":
        return "oral"
    if "intramuscular" in text or text == "im":
        return "intramuscular"
    if "subcutaneous" in text or text == "sc":
        return "subcutaneous"
    if "epidural" in text:
        return "epidural"
    if "nerve block" in text:
        return "regional_block"
    return text.replace(" ", "_")


def normalize_position(value: Any) -> str | None:
    text = _norm(value).replace("-", "_").replace(" ", "_")
    if not text:
        return None
    if "left" in text and "lateral" in text:
        return "left_lateral_decubitus"
    if "right" in text and "lateral" in text:
        return "right_lateral_decubitus"
    if "supine" in text:
        return "supine"
    if "prone" in text:
        return "prone"
    if "lateral" in text:
        return "lateral_decubitus"
    if "lithotomy" in text:
        return "lithotomy"
    if "sitting" in text:
        return "sitting"
    return text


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


def _json_ids(values: Iterable[str]) -> str:
    return json.dumps(sorted({str(value) for value in values if value}), separators=(",", ":"))


def _issue(encounter_id: str, table: str, record_key: str, issue_type: str, details: str) -> dict[str, Any]:
    return {
        "issue_id": stable_uuid("comprehensive-issue", encounter_id, table, record_key, issue_type),
        "encounter_id": encounter_id,
        "table_name": table,
        "source_record_key": record_key,
        "issue_type": issue_type,
        "severity": "warning",
        "details": details,
    }


def _derived_field(
    entity_type: str,
    encounter_id: str,
    record_key: str,
    field_name: str,
    value: Any,
    evidence_ids: Iterable[str],
    source_ids: set[str],
) -> dict[str, Any] | None:
    if value is None or value == "":
        return None
    refs = sorted({str(item) for item in evidence_ids if item})
    sources = [item for item in refs if item in source_ids]
    blocks = [item for item in refs if item not in source_ids]
    if isinstance(value, bool):
        value_type, numeric, boolean = "boolean", None, value
    elif isinstance(value, (int, float)):
        value_type, numeric, boolean = "number", float(value), None
    else:
        value_type, numeric, boolean = "text", None, None
    return {
        "structured_field_id": stable_uuid(
            "comprehensive-field", entity_type, encounter_id, record_key, field_name
        ),
        "encounter_id": encounter_id,
        "entity_type": entity_type,
        "source_record_key": record_key,
        "field_name": field_name,
        "value_type": value_type,
        "value_json": json.dumps(value, ensure_ascii=False, separators=(",", ":")),
        "value_text": str(value),
        "value_numeric": numeric,
        "value_boolean": boolean,
        "source_file_ids_json": _json_ids(sources),
        "ocr_block_ids_json": _json_ids(blocks),
        "evidence_ids_json": _json_ids(refs),
    }


def _insert_derived_fields(connection: duckdb.DuckDBPyConnection, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    columns = [
        "structured_field_id", "encounter_id", "entity_type", "source_record_key",
        "field_name", "value_type", "value_json", "value_text", "value_numeric",
        "value_boolean", "source_file_ids_json", "ocr_block_ids_json", "evidence_ids_json",
    ]
    existing = {
        str(row[0]) for row in connection.execute(
            "SELECT structured_field_id FROM structured_fields"
        ).fetchall()
    }
    unique: dict[str, dict[str, Any]] = {}
    for row in rows:
        field_id = str(row["structured_field_id"])
        if field_id not in existing:
            unique[field_id] = row
    connection.executemany(
        f"INSERT INTO structured_fields ({','.join(columns)}) VALUES ({','.join('?' for _ in columns)})",
        [[row[column] for column in columns] for row in unique.values()],
    )


def _copy_tables(connection: duckdb.DuckDBPyConnection, source_db: Path) -> None:
    connection.execute(f"ATTACH '{_sql_path(source_db)}' AS input (READ_ONLY)")
    available = {
        row[0] for row in connection.execute(
            """
            SELECT table_name FROM information_schema.tables
            WHERE table_catalog='input' AND table_schema='main'
            """
        ).fetchall()
    }
    missing = set(RELEASE_TABLES) - available
    if missing:
        raise RuntimeError(f"Source release is missing tables: {sorted(missing)}")
    for table in RELEASE_TABLES:
        connection.execute(f'CREATE TABLE "{table}" AS SELECT * FROM input."{table}"')
    connection.execute("DETACH input")


def _apply_demographic_policy(
    connection: duckdb.DuckDBPyConnection,
    issues: list[dict[str, Any]],
) -> dict[str, int]:
    ages = connection.execute(
        "SELECT count(age_years), count(DISTINCT age_years) FROM encounters WHERE age_years IS NOT NULL"
    ).fetchone()
    sexes = connection.execute(
        "SELECT count(sex), count(DISTINCT lower(sex)) FROM encounters WHERE sex IS NOT NULL"
    ).fetchone()
    noninformative = ages[0] > 0 and ages[1] <= 1 and sexes[0] > 0 and sexes[1] <= 1
    if not noninformative:
        return {"nulled_encounter_demographics": 0, "removed_structured_demographic_fields": 0}
    encounter_ids = [row[0] for row in connection.execute("SELECT encounter_id FROM encounters").fetchall()]
    for encounter_id in encounter_ids:
        issues.append(_issue(
            str(encounter_id), "encounters", str(encounter_id),
            "noninformative_source_demographics",
            "Source demographic values were constant across the full cohort and were nulled as non-informative placeholders.",
        ))
    connection.execute("UPDATE encounters SET age_years=NULL, sex=NULL")
    connection.execute("UPDATE patients SET sex=NULL")
    removed = connection.execute("""
        SELECT count(*) FROM structured_fields
        WHERE entity_type IN ('patients','encounters')
          AND lower(field_name) IN (
            'age','age_raw','age_years','age_years_clean',
            'sex','sex_raw','sex_clean','sex_normalized'
          )
    """).fetchone()[0]
    connection.execute("""
        DELETE FROM structured_fields
        WHERE entity_type IN ('patients','encounters')
          AND lower(field_name) IN (
            'age','age_raw','age_years','age_years_clean',
            'sex','sex_raw','sex_clean','sex_normalized'
          )
    """)
    return {
        "nulled_encounter_demographics": len(encounter_ids),
        "removed_structured_demographic_fields": int(removed),
    }


def _apply_classifications(
    connection: duckdb.DuckDBPyConnection,
    derived: list[dict[str, Any]],
    source_ids: set[str],
) -> dict[str, int]:
    metrics: dict[str, int] = {}
    timeline_updates = []
    for event_id, encounter_id, record_key, text, evidence in connection.execute(
        "SELECT timeline_event_id,encounter_id,source_record_key,event_text,evidence_ids_json FROM anesthesia_timeline"
    ).fetchall():
        category = classify_anesthesia_event(text)
        timeline_updates.append((category, event_id))
        row = _derived_field("anesthesia_timeline", str(encounter_id), str(record_key), "event_type_canonical", category, _json_list(evidence), source_ids)
        if row:
            derived.append(row)
    connection.executemany("UPDATE anesthesia_timeline SET event_type=? WHERE timeline_event_id=?", timeline_updates)
    metrics["timeline_events_classified"] = len(timeline_updates)

    clinical_updates = []
    for event_id, encounter_id, record_key, text, evidence in connection.execute(
        "SELECT clinical_event_id,encounter_id,source_record_key,event_text,evidence_ids_json FROM clinical_events"
    ).fetchall():
        category = classify_clinical_event(text)
        clinical_updates.append((category, event_id))
        row = _derived_field("clinical_events", str(encounter_id), str(record_key), "category_canonical", category, _json_list(evidence), source_ids)
        if row:
            derived.append(row)
    connection.executemany("UPDATE clinical_events SET category=? WHERE clinical_event_id=?", clinical_updates)
    metrics["clinical_events_classified"] = len(clinical_updates)

    diagnosis_updates = []
    for diagnosis_id, encounter_id, record_key, diagnosis_type, evidence in connection.execute(
        "SELECT diagnosis_id,encounter_id,source_record_key,diagnosis_type,evidence_ids_json FROM diagnoses"
    ).fetchall():
        text = _norm(diagnosis_type)
        if "preoperative" in text:
            clean = "preoperative"
        elif "intraoperative" in text:
            clean = "intraoperative"
        elif "comorbid" in text:
            clean = "comorbidity"
        else:
            clean = "unspecified"
        diagnosis_updates.append((clean, diagnosis_id))
        row = _derived_field("diagnoses", str(encounter_id), str(record_key), "diagnosis_type_canonical", clean, _json_list(evidence), source_ids)
        if row:
            derived.append(row)
    connection.executemany("UPDATE diagnoses SET diagnosis_type=? WHERE diagnosis_id=?", diagnosis_updates)
    metrics["diagnoses_typed"] = len(diagnosis_updates)

    procedure_updates = []
    for procedure_id, encounter_id, record_key, text, evidence in connection.execute(
        "SELECT procedure_id,encounter_id,source_record_key,procedure_text,evidence_ids_json FROM procedures"
    ).fetchall():
        category = classify_procedure(text)
        procedure_updates.append((category, procedure_id))
        row = _derived_field("procedures", str(encounter_id), str(record_key), "procedure_type_canonical", category, _json_list(evidence), source_ids)
        if row:
            derived.append(row)
    connection.executemany("UPDATE procedures SET procedure_type=? WHERE procedure_id=?", procedure_updates)
    metrics["procedures_typed"] = len(procedure_updates)

    fluid_updates = []
    for row_id, encounter_id, record_key, name, amount_unit, evidence in connection.execute(
        "SELECT fluid_output_id,encounter_id,source_record_key,name,amount_unit,evidence_ids_json FROM fluids_outputs"
    ).fetchall():
        category = classify_fluid(name)
        unit = normalize_unit(amount_unit)
        if unit is None and category in {
            "crystalloid", "colloid", "urine_output", "blood_loss",
            "total_input", "total_output", "drainage",
        }:
            unit = "mL"
        fluid_updates.append((category, unit, row_id))
        refs = _json_list(evidence)
        for field_name, value in (("category_canonical", category), ("amount_unit_canonical", unit)):
            item = _derived_field("fluids_outputs", str(encounter_id), f"{record_key}:{row_id}", field_name, value, refs, source_ids)
            if item:
                derived.append(item)
    connection.executemany("UPDATE fluids_outputs SET category=?,amount_unit=? WHERE fluid_output_id=?", fluid_updates)
    metrics["fluids_classified"] = len(fluid_updates)

    medication_updates = []
    for row in connection.execute("""
        SELECT medication_administration_id,route,dose_unit,rate_unit,concentration_unit
        FROM medication_administrations
    """).fetchall():
        medication_updates.append((
            normalize_route(row[1]), normalize_unit(row[2]), normalize_unit(row[3]),
            normalize_unit(row[4]), row[0],
        ))
    connection.executemany("""
        UPDATE medication_administrations
        SET route=?,dose_unit=?,rate_unit=?,concentration_unit=?
        WHERE medication_administration_id=?
    """, medication_updates)
    metrics["medications_normalized"] = len(medication_updates)

    connection.execute("""
        UPDATE monitor_codebook
        SET status='rule_mapped_unvalidated'
        WHERE status='candidate_mapping'
    """)
    return metrics


def _apply_monitor_summary(
    connection: duckdb.DuckDBPyConnection,
    derived: list[dict[str, Any]],
    source_ids: set[str],
) -> dict[str, int]:
    connection.execute("""
        CREATE TEMP TABLE monitor_summary AS
        WITH timed AS (
          SELECT encounter_id,time_local,
                 coalesce(day_offset,0) * 1440
                 + extract(hour FROM try_cast(time_local AS TIME)) * 60
                 + extract(minute FROM try_cast(time_local AS TIME)) AS absolute_minute,
                 coalesce(day_offset,0) AS day_offset
          FROM vitals_long
          WHERE try_cast(time_local AS TIME) IS NOT NULL
        )
        SELECT encounter_id,
               arg_min(time_local,absolute_minute) AS monitor_start_time,
               arg_max(time_local,absolute_minute) AS monitor_end_time,
               max(absolute_minute)-min(absolute_minute) AS duration_minutes,
               max(day_offset)>0 AS cross_midnight
        FROM timed GROUP BY encounter_id
    """)
    connection.execute("""
        UPDATE encounters e SET
          monitor_start_time=m.monitor_start_time,
          monitor_end_time=m.monitor_end_time,
          duration_minutes=m.duration_minutes,
          cross_midnight=m.cross_midnight
        FROM monitor_summary m WHERE e.encounter_id=m.encounter_id
    """)
    rows = connection.execute("""
        SELECT e.encounter_id,e.candidate_xls_source_file_id,m.monitor_start_time,
               m.monitor_end_time,m.duration_minutes,m.cross_midnight
        FROM encounters e JOIN monitor_summary m USING(encounter_id)
    """).fetchall()
    for encounter_id, source_id, start, end, duration, cross_midnight in rows:
        refs = [str(source_id)] if source_id else []
        for field_name, value in (
            ("monitor_start_time_canonical", start),
            ("monitor_end_time_canonical", end),
            ("duration_minutes_canonical", float(duration) if duration is not None else None),
            ("cross_midnight_canonical", bool(cross_midnight) if cross_midnight is not None else None),
        ):
            item = _derived_field("encounters", str(encounter_id), str(encounter_id), field_name, value, refs, source_ids)
            if item:
                derived.append(item)
    return {"monitor_summaries_rebuilt": len(rows)}


def _consensus(values: list[tuple[str, list[str]]]) -> tuple[str | None, list[str], bool]:
    grouped: dict[str, list[str]] = defaultdict(list)
    counts: Counter[str] = Counter()
    for value, refs in values:
        clean = str(value or "").strip()
        if not clean:
            continue
        counts[clean] += 1
        grouped[clean].extend(refs)
    if not counts:
        return None, [], False
    ranked = counts.most_common()
    conflict = len(ranked) > 1 and ranked[0][1] == ranked[1][1]
    if conflict:
        return None, sorted({ref for refs in grouped.values() for ref in refs}), True
    selected = ranked[0][0]
    return selected, sorted(set(grouped[selected])), len(ranked) > 1


def _landmark_values(connection: duckdb.DuckDBPyConnection) -> dict[tuple[str, str], tuple[str | None, list[str], bool]]:
    grouped: dict[tuple[str, str], list[tuple[str, list[str]]]] = defaultdict(list)
    for encounter_id, event_type, start_time, evidence in connection.execute("""
        SELECT encounter_id,event_type,start_time,evidence_ids_json
        FROM anesthesia_timeline
        WHERE event_type IN (
          'anesthesia_start','anesthesia_end','procedure_start','procedure_end',
          'pacu_admission','pacu_discharge'
        ) AND start_time IS NOT NULL AND trim(start_time)<>''
    """).fetchall():
        grouped[(str(encounter_id), str(event_type))].append((str(start_time), _json_list(evidence)))
    return {key: _consensus(values) for key, values in grouped.items()}


def _apply_landmarks(
    connection: duckdb.DuckDBPyConnection,
    issues: list[dict[str, Any]],
    derived: list[dict[str, Any]],
    source_ids: set[str],
) -> tuple[dict[str, int], dict[tuple[str, str], tuple[str | None, list[str], bool]]]:
    landmarks = _landmark_values(connection)
    encounters = connection.execute("""
        SELECT encounter_id,anesthesia_start,anesthesia_end,procedure_start,procedure_end
        FROM encounters
    """).fetchall()
    updates = []
    filled = Counter()
    for row in encounters:
        encounter_id = str(row[0])
        values = dict(zip(LANDMARK_FIELDS.values(), row[1:]))
        output = []
        for event_type, column in LANDMARK_FIELDS.items():
            candidate, refs, conflict = landmarks.get((encounter_id, event_type), (None, [], False))
            existing = str(values[column]).strip() if values[column] else None
            selected = existing or candidate
            if existing and candidate and existing != candidate:
                issues.append(_issue(
                    encounter_id, "encounters", encounter_id,
                    f"conflicting_{column}",
                    f"Existing {column} disagreed with repeated timeline evidence; the existing direct value was retained.",
                ))
            if conflict and not selected:
                issues.append(_issue(
                    encounter_id, "encounters", encounter_id,
                    f"conflicting_{column}",
                    f"Multiple equally supported {column} values were present; no value was selected.",
                ))
            if not selected:
                issues.append(_issue(
                    encounter_id, "encounters", encounter_id,
                    f"missing_{column}",
                    f"No explicit evidence-supported {column} value was available.",
                ))
            else:
                filled[column] += 1
                item = _derived_field("encounters", encounter_id, encounter_id, f"{column}_canonical", selected, refs, source_ids)
                if item:
                    derived.append(item)
            output.append(selected)
        updates.append((*output, encounter_id))
    connection.executemany("""
        UPDATE encounters SET anesthesia_start=?,anesthesia_end=?,procedure_start=?,procedure_end=?
        WHERE encounter_id=?
    """, updates)

    encounter_landmarks = {
        row[0]: row[1:] for row in connection.execute(
            "SELECT encounter_id,procedure_start,procedure_end FROM encounters"
        ).fetchall()
    }
    procedure_updates = []
    for procedure_id, encounter_id, record_key, start, end, evidence in connection.execute("""
        SELECT procedure_id,encounter_id,source_record_key,start_time,end_time,evidence_ids_json
        FROM procedures
    """).fetchall():
        derived_start, derived_end = encounter_landmarks.get(encounter_id, (None, None))
        new_start = start or derived_start
        new_end = end or derived_end
        refs = set(_json_list(evidence))
        if not start and derived_start:
            refs.update(landmarks.get((str(encounter_id), "procedure_start"), (None, [], False))[1])
        if not end and derived_end:
            refs.update(landmarks.get((str(encounter_id), "procedure_end"), (None, [], False))[1])
        procedure_updates.append((new_start, new_end, _json_ids(refs), procedure_id))
        for field_name, value in (("start_time_canonical", new_start), ("end_time_canonical", new_end)):
            item = _derived_field("procedures", str(encounter_id), str(record_key), field_name, value, refs, source_ids)
            if item:
                derived.append(item)
    connection.executemany("""
        UPDATE procedures SET start_time=?,end_time=?,evidence_ids_json=? WHERE procedure_id=?
    """, procedure_updates)
    return {
        "anesthesia_start_filled": filled["anesthesia_start"],
        "anesthesia_end_filled": filled["anesthesia_end"],
        "procedure_start_filled": filled["procedure_start"],
        "procedure_end_filled": filled["procedure_end"],
    }, landmarks


def _parse_temporal(value: Any) -> tuple[datetime | None, bool]:
    text = str(value or "").strip()
    if not text:
        return None, False
    try:
        parsed = datetime.fromisoformat(text)
        return parsed, any(token in text for token in ("-", "T", " "))
    except ValueError:
        pass
    for pattern in ("%H:%M:%S", "%H:%M"):
        try:
            return datetime.strptime(text, pattern), False
        except ValueError:
            continue
    return None, False


def _interval_minutes(start: Any, end: Any) -> float | None:
    start_value, start_has_date = _parse_temporal(start)
    end_value, end_has_date = _parse_temporal(end)
    if start_value is None or end_value is None:
        return None
    minutes = (end_value - start_value).total_seconds() / 60.0
    if not (start_has_date and end_has_date) and minutes < 0:
        minutes += 1440.0
    return minutes


def _apply_temporal_validation(
    connection: duckdb.DuckDBPyConnection,
    issues: list[dict[str, Any]],
    derived: list[dict[str, Any]],
) -> dict[str, int]:
    invalid_fields: set[tuple[str, str]] = set()
    encounter_updates: list[tuple[Any, Any, Any, Any, str]] = []
    procedure_invalid: set[str] = set()
    counts: Counter[str] = Counter()
    for encounter_id, anesthesia_start, anesthesia_end, procedure_start, procedure_end in connection.execute("""
        SELECT encounter_id,anesthesia_start,anesthesia_end,procedure_start,procedure_end
        FROM encounters
    """).fetchall():
        encounter_id = str(encounter_id)
        new_anesthesia_start, new_anesthesia_end = anesthesia_start, anesthesia_end
        new_procedure_start, new_procedure_end = procedure_start, procedure_end
        anesthesia_minutes = _interval_minutes(anesthesia_start, anesthesia_end)
        if anesthesia_minutes is not None and (anesthesia_minutes <= 0 or anesthesia_minutes > 960):
            # A dated end preceding the start identifies the end value as invalid; otherwise
            # the pair is ambiguous and neither endpoint is promoted to the summary table.
            start_dt, start_dated = _parse_temporal(anesthesia_start)
            end_dt, end_dated = _parse_temporal(anesthesia_end)
            if start_dated and end_dated and start_dt and end_dt and end_dt < start_dt:
                new_anesthesia_end = None
                invalid_fields.add((encounter_id, "anesthesia_end_canonical"))
            else:
                new_anesthesia_start = None
                new_anesthesia_end = None
                invalid_fields.update({
                    (encounter_id, "anesthesia_start_canonical"),
                    (encounter_id, "anesthesia_end_canonical"),
                })
            counts["implausible_anesthesia_intervals"] += 1
            issues.append(_issue(
                encounter_id, "encounters", encounter_id, "implausible_anesthesia_interval",
                "The explicit anesthesia interval was non-positive or exceeded 16 hours; the unreliable summary endpoint(s) were set to NULL while source timeline evidence was retained.",
            ))
        procedure_minutes = _interval_minutes(procedure_start, procedure_end)
        if procedure_minutes is not None and (procedure_minutes <= 0 or procedure_minutes > 720):
            new_procedure_start = None
            new_procedure_end = None
            invalid_fields.update({
                (encounter_id, "procedure_start_canonical"),
                (encounter_id, "procedure_end_canonical"),
            })
            procedure_invalid.add(encounter_id)
            counts["implausible_procedure_intervals"] += 1
            issues.append(_issue(
                encounter_id, "encounters", encounter_id, "implausible_procedure_interval",
                "The explicit procedure interval was non-positive or exceeded 12 hours; both ambiguous summary endpoints were set to NULL while source timeline evidence was retained.",
            ))
        encounter_updates.append((
            new_anesthesia_start, new_anesthesia_end,
            new_procedure_start, new_procedure_end, encounter_id,
        ))
    connection.executemany("""
        UPDATE encounters SET anesthesia_start=?,anesthesia_end=?,procedure_start=?,procedure_end=?
        WHERE encounter_id=?
    """, encounter_updates)
    if procedure_invalid:
        connection.executemany(
            "UPDATE procedures SET start_time=NULL,end_time=NULL WHERE encounter_id=?",
            [(encounter_id,) for encounter_id in sorted(procedure_invalid)],
        )
    if invalid_fields:
        derived[:] = [
            row for row in derived
            if (str(row["encounter_id"]), str(row["field_name"])) not in invalid_fields
        ]
    return dict(counts)


def _blood_pressure_findings(
    connection: duckdb.DuckDBPyConnection,
) -> list[tuple[str, str, str, str]]:
    findings: list[tuple[str, str, str, str]] = []
    groups = (
        ("49", "50", "51", "invasive_pressure_2"),
        ("65", "66", "67", "arterial_pressure"),
        ("69", "70", None, "pressure_3"),
        ("77", "78", "79", "pulmonary_artery_pressure"),
        ("89", "90", "91", "noninvasive_pressure"),
    )
    for systolic_code, diastolic_code, mean_code, label in groups:
        codes = [systolic_code, diastolic_code] + ([mean_code] if mean_code else [])
        mean_sql = (
            f",max(value_clean) FILTER (WHERE monitor_code='{mean_code}') AS mean_value"
            if mean_code else ",NULL::DOUBLE AS mean_value"
        )
        rows = connection.execute(f"""
            SELECT source_file_id,encounter_id,sequence_number,
                   max(value_clean) FILTER (WHERE monitor_code='{systolic_code}') AS systolic,
                   max(value_clean) FILTER (WHERE monitor_code='{diastolic_code}') AS diastolic
                   {mean_sql}
            FROM vitals_long
            WHERE monitor_code IN ({','.join(repr(code) for code in codes)})
            GROUP BY source_file_id,encounter_id,sequence_number
        """).fetchall()
        for source_id, encounter_id, sequence_number, systolic, diastolic, mean_value in rows:
            if systolic is None or diastolic is None:
                continue
            record_key = f"{source_id}:{sequence_number}:{label}"
            if float(systolic) < float(diastolic):
                findings.append((
                    str(encounter_id), record_key, "blood_pressure_systolic_below_diastolic",
                    "The authoritative XLS values had systolic pressure below diastolic pressure; values were retained and quality flagged.",
                ))
            if mean_value is not None and not (float(diastolic) <= float(mean_value) <= float(systolic)):
                findings.append((
                    str(encounter_id), record_key, "blood_pressure_mean_outside_range",
                    "The authoritative XLS mean pressure was outside the paired diastolic-to-systolic range; values were retained and quality flagged.",
                ))
    return findings


def _apply_blood_pressure_checks(
    connection: duckdb.DuckDBPyConnection,
    issues: list[dict[str, Any]],
) -> dict[str, int]:
    findings = _blood_pressure_findings(connection)
    for encounter_id, record_key, issue_type, details in findings:
        issues.append(_issue(encounter_id, "vitals_long", record_key, issue_type, details))
    return {"blood_pressure_relationship_issues": len(findings)}


def _apply_positions(
    connection: duckdb.DuckDBPyConnection,
    issues: list[dict[str, Any]],
    derived: list[dict[str, Any]],
    source_ids: set[str],
) -> dict[str, int]:
    assignments = {
        str(source_id): str(encounter_id)
        for source_id, encounter_id in connection.execute("""
            SELECT source_file_id,encounter_id FROM source_encounter_assignments
            WHERE encounter_id IS NOT NULL
        """).fetchall()
    }
    values: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for record in load_position_records():
        if record.get("status") != "success" or not record.get("surgical_position"):
            continue
        source_id = str(record.get("source_file_id", ""))
        encounter_id = assignments.get(source_id)
        if not encounter_id:
            continue
        values[encounter_id][str(record["surgical_position"])].add(source_id)
    consensus: dict[str, tuple[str, list[str]]] = {}
    conflicts = 0
    for encounter_id, positions in values.items():
        if len(positions) == 1:
            position, refs = next(iter(positions.items()))
            consensus[encounter_id] = (position, sorted(refs))
        else:
            conflicts += 1
            issues.append(_issue(
                encounter_id, "procedures", encounter_id, "conflicting_surgical_position",
                "Primary-chart OCR contained conflicting surgical-position values; no OCR consensus was applied.",
            ))
    updates = []
    covered_encounters: set[str] = set()
    for procedure_id, encounter_id, record_key, existing, evidence in connection.execute("""
        SELECT procedure_id,encounter_id,source_record_key,surgical_position,evidence_ids_json
        FROM procedures
    """).fetchall():
        current = normalize_position(existing)
        candidate, candidate_refs = consensus.get(str(encounter_id), (None, []))
        selected = candidate or current
        refs = set(_json_list(evidence))
        if candidate:
            refs.update(candidate_refs)
        updates.append((selected, _json_ids(refs), procedure_id))
        if selected:
            covered_encounters.add(str(encounter_id))
            item = _derived_field("procedures", str(encounter_id), str(record_key), "surgical_position_canonical", selected, refs, source_ids)
            if item:
                derived.append(item)
    connection.executemany("""
        UPDATE procedures SET surgical_position=?,evidence_ids_json=? WHERE procedure_id=?
    """, updates)
    procedure_encounters = {
        str(row[0]) for row in connection.execute("SELECT DISTINCT encounter_id FROM procedures").fetchall()
    }
    for encounter_id in sorted(procedure_encounters - covered_encounters):
        issues.append(_issue(
            encounter_id, "procedures", encounter_id, "missing_surgical_position",
            "No evidence-supported surgical position was recovered from the available primary charts.",
        ))
    return {
        "position_consensus_encounters": len(consensus),
        "position_conflict_encounters": conflicts,
        "position_covered_procedure_encounters": len(covered_encounters),
    }


def _apply_recovery(
    connection: duckdb.DuckDBPyConnection,
    landmarks: Mapping[tuple[str, str], tuple[str | None, list[str], bool]],
    derived: list[dict[str, Any]],
    source_ids: set[str],
) -> dict[str, int]:
    updates = []
    time_filled = 0
    unit_filled = 0
    for row_id, encounter_id, record_key, name, value, unit, measurement_time, evidence in connection.execute("""
        SELECT recovery_outcome_id,encounter_id,source_record_key,outcome_name,
               value_numeric,unit,measurement_time,evidence_ids_json
        FROM recovery_outcomes
    """).fetchall():
        text = _norm(name)
        clean_unit = normalize_unit(unit)
        if not clean_unit and "temperature" in text and value is not None:
            clean_unit = "°C"
            unit_filled += 1
        elif not clean_unit and any(token in text for token in ("score", "vas", "steward")):
            clean_unit = "points"
            unit_filled += 1
        refs = set(_json_list(evidence))
        clean_time = measurement_time
        landmark_type = None
        if not clean_time and "pacu" in text and "admission" in text:
            landmark_type = "pacu_admission"
        elif not clean_time and "pacu" in text and "discharge" in text:
            landmark_type = "pacu_discharge"
        if landmark_type:
            candidate, candidate_refs, conflict = landmarks.get((str(encounter_id), landmark_type), (None, [], False))
            if candidate and not conflict:
                clean_time = candidate
                refs.update(candidate_refs)
                time_filled += 1
        updates.append((clean_unit, clean_time, _json_ids(refs), row_id))
        for field_name, field_value in (("unit_canonical", clean_unit), ("measurement_time_canonical", clean_time)):
            item = _derived_field("recovery_outcomes", str(encounter_id), str(record_key), field_name, field_value, refs, source_ids)
            if item:
                derived.append(item)
    connection.executemany("""
        UPDATE recovery_outcomes SET unit=?,measurement_time=?,evidence_ids_json=?
        WHERE recovery_outcome_id=?
    """, updates)
    return {"recovery_units_filled": unit_filled, "recovery_times_filled": time_filled}


def _insert_issues(connection: duckdb.DuckDBPyConnection, issues: list[dict[str, Any]]) -> None:
    if not issues:
        return
    columns = [
        "issue_id", "encounter_id", "table_name", "source_record_key",
        "issue_type", "severity", "details",
    ]
    existing = {row[0] for row in connection.execute("SELECT issue_id FROM quality_issues").fetchall()}
    unique = [issue for issue in issues if issue["issue_id"] not in existing]
    connection.executemany(
        f"INSERT INTO quality_issues ({','.join(columns)}) VALUES ({','.join('?' for _ in columns)})",
        [[issue[column] for column in columns] for issue in unique],
    )


def _create_field_evidence(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute("""
        CREATE TABLE field_evidence AS
        WITH refs AS (
          SELECT sf.structured_field_id,sf.encounter_id,sf.entity_type,sf.source_record_key,
                 sf.field_name,trim(BOTH '"' FROM cast(j.value AS VARCHAR)) AS evidence_id
          FROM structured_fields sf,json_each(sf.evidence_ids_json) j
        )
        SELECT DISTINCT
          'FE_' || md5(refs.structured_field_id || '|' || refs.evidence_id) AS field_evidence_id,
          refs.structured_field_id,refs.encounter_id,refs.entity_type,refs.source_record_key,
          refs.field_name,refs.evidence_id,
          CASE WHEN o.ocr_block_id IS NOT NULL THEN 'ocr_block'
               WHEN s.source_file_id IS NOT NULL THEN 'source_file'
               ELSE 'unresolved' END AS evidence_type,
          coalesce(o.source_file_id,s.source_file_id) AS source_file_id,
          o.image_id,o.ocr_block_id,o.bbox_json,o.confidence AS ocr_confidence
        FROM refs
        LEFT JOIN ocr_blocks o ON refs.evidence_id=o.ocr_block_id
        LEFT JOIN source_files s ON refs.evidence_id=s.source_file_id
    """)


def _coverage(connection: duckdb.DuckDBPyConnection, table: str, column: str) -> dict[str, Any]:
    total, populated = connection.execute(f"""
        SELECT count(*),count(*) FILTER (
          WHERE "{column}" IS NOT NULL AND trim(cast("{column}" AS VARCHAR))<>''
        ) FROM "{table}"
    """).fetchone()
    return {
        "rows": int(total), "populated": int(populated),
        "rate": round(populated / total, 6) if total else 1.0,
    }


def _csv_bom_failures(release_dir: Path) -> list[str]:
    failures: list[str] = []
    for path in (release_dir / "csv").iterdir():
        if not path.is_file():
            continue
        if path.suffix == ".gz":
            with gzip.open(path, "rb") as stream:
                prefix = stream.read(3)
        else:
            with path.open("rb") as stream:
                prefix = stream.read(3)
        if prefix != b"\xef\xbb\xbf":
            failures.append(path.name)
    return failures


def _contains_han(connection: duckdb.DuckDBPyConnection) -> list[str]:
    findings: list[str] = []
    pattern = "[一-龥]"
    for table in COMPREHENSIVE_TABLES:
        for _, column, data_type, *_ in connection.execute(f"PRAGMA table_info('{table}')").fetchall():
            if str(data_type).upper() not in {"VARCHAR", "JSON"}:
                continue
            count = connection.execute(
                f'SELECT count(*) FROM "{table}" WHERE regexp_matches(cast("{column}" AS VARCHAR), ?)',
                [pattern],
            ).fetchone()[0]
            if count:
                findings.append(f"{table}.{column}:{count}")
    return findings


def _invalid_encoding_findings(connection: duckdb.DuckDBPyConnection) -> list[str]:
    findings: list[str] = []
    for table in COMPREHENSIVE_TABLES:
        for _, column, data_type, *_ in connection.execute(f"PRAGMA table_info('{table}')").fetchall():
            if str(data_type).upper() not in {"VARCHAR", "JSON"}:
                continue
            count = connection.execute(
                f'SELECT count(*) FROM "{table}" WHERE contains(cast("{column}" AS VARCHAR), ?)',
                [chr(0xFFFD)],
            ).fetchone()[0]
            if count:
                findings.append(f"{table}.{column}:{count}")
    return findings


def _trace_findings(connection: duckdb.DuckDBPyConnection) -> list[str]:
    findings: list[str] = []
    for table in COMPREHENSIVE_TABLES:
        for _, column, data_type, *_ in connection.execute(f"PRAGMA table_info('{table}')").fetchall():
            lower = str(column).lower()
            if any(term in lower for term in TRACE_TERMS):
                findings.append(f"{table}.{column}")
            if str(data_type).upper() not in {"VARCHAR", "JSON"}:
                continue
            for term in TRACE_TERMS:
                count = connection.execute(
                    f'SELECT count(*) FROM "{table}" WHERE lower(cast("{column}" AS VARCHAR)) LIKE ?',
                    [f"%{term}%"],
                ).fetchone()[0]
                if count:
                    findings.append(f"{table}.{column}:{term}:{count}")
    return findings


def validate_comprehensive_release(release_dir: Path) -> dict[str, Any]:
    manifest = json.loads((release_dir / "release_manifest.json").read_text(encoding="utf-8"))
    database_file = str(manifest.get("database_file", "warehouse.duckdb"))
    connection = duckdb.connect(str(release_dir / database_file), read_only=True)
    checks: list[dict[str, Any]] = []

    def add(name: str, observed: Any, expected: Any, passed: bool) -> None:
        checks.append({"check": name, "passed": bool(passed), "observed": observed, "expected": expected})

    tables = {row[0] for row in connection.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
    ).fetchall()}
    add("required_tables", sorted(tables), sorted(COMPREHENSIVE_TABLES), tables == set(COMPREHENSIVE_TABLES))
    for table, expected in (("source_files", 7612), ("encounters", 1775), ("vitals_long", 1490806), ("image_index", 4996)):
        count = connection.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0]
        add(f"row_count:{table}", count, expected, count == expected)
    monitor_points = connection.execute("""
        SELECT count(DISTINCT source_file_id || ':' || cast(sequence_number AS VARCHAR))
        FROM vitals_long
    """).fetchone()[0]
    add("monitor_timepoints", monitor_points, 73902, monitor_points == 73902)
    missing_disposition = connection.execute("""
        SELECT count(*) FROM source_files
        WHERE disposition IS NULL OR trim(disposition)=''
    """).fetchone()[0]
    add("source_dispositions_complete", missing_disposition, 0, missing_disposition == 0)
    demographic_count = connection.execute(
        "SELECT count(*) FROM encounters WHERE age_years IS NOT NULL OR sex IS NOT NULL"
    ).fetchone()[0]
    add("noninformative_demographics_removed", demographic_count, 0, demographic_count == 0)
    for column in LANDMARK_FIELDS.values():
        item = _coverage(connection, "encounters", column)
        add(f"coverage:encounters.{column}", item["rate"], ">=0.80", item["rate"] >= 0.80)
    for table, column in (
        ("anesthesia_timeline", "event_type"),
        ("clinical_events", "category"),
        ("diagnoses", "diagnosis_type"),
        ("procedures", "procedure_type"),
        ("fluids_outputs", "category"),
    ):
        item = _coverage(connection, table, column)
        add(f"coverage:{table}.{column}", item["rate"], 1.0, item["rate"] == 1.0)
    position = _coverage(connection, "procedures", "surgical_position")
    add("coverage:procedures.surgical_position", position["rate"], ">=0.85", position["rate"] >= 0.85)
    unresolved_evidence = connection.execute(
        "SELECT count(*) FROM field_evidence WHERE evidence_type='unresolved'"
    ).fetchone()[0]
    add("field_evidence_resolution", unresolved_evidence, 0, unresolved_evidence == 0)
    duplicate_evidence = connection.execute("""
        SELECT count(*) FROM (
          SELECT field_evidence_id,count(*) n FROM field_evidence GROUP BY 1 HAVING n>1
        )
    """).fetchone()[0]
    add("field_evidence_primary_key", duplicate_evidence, 0, duplicate_evidence == 0)
    duplicate_fields = connection.execute("""
        SELECT count(*) FROM (
          SELECT structured_field_id,count(*) n FROM structured_fields GROUP BY 1 HAVING n>1
        )
    """).fetchone()[0]
    add("structured_fields_primary_key", duplicate_fields, 0, duplicate_fields == 0)
    primary_keys = {
        "source_files": "source_file_id", "patients": "patient_id",
        "encounters": "encounter_id", "image_index": "image_id",
        "ocr_blocks": "ocr_block_id", "vitals_long": "vital_id",
        "quality_issues": "issue_id",
    }
    primary_key_failures: list[str] = []
    for table, column in primary_keys.items():
        duplicate_count = connection.execute(f"""
            SELECT count(*) FROM (
              SELECT "{column}",count(*) n FROM "{table}" GROUP BY 1 HAVING n>1
            )
        """).fetchone()[0]
        null_count = connection.execute(
            f'SELECT count(*) FROM "{table}" WHERE "{column}" IS NULL'
        ).fetchone()[0]
        if duplicate_count or null_count:
            primary_key_failures.append(f"{table}.{column}:duplicates={duplicate_count},nulls={null_count}")
    add("primary_key_integrity", primary_key_failures, [], not primary_key_failures)
    foreign_key_queries = {
        "encounters.patient_id": """
          SELECT count(*) FROM encounters c LEFT JOIN patients p USING(patient_id)
          WHERE c.patient_id IS NOT NULL AND p.patient_id IS NULL
        """,
        "assignments.source_file_id": """
          SELECT count(*) FROM source_encounter_assignments a LEFT JOIN source_files s USING(source_file_id)
          WHERE a.source_file_id IS NOT NULL AND s.source_file_id IS NULL
        """,
        "assignments.encounter_id": """
          SELECT count(*) FROM source_encounter_assignments a LEFT JOIN encounters e USING(encounter_id)
          WHERE a.encounter_id IS NOT NULL AND e.encounter_id IS NULL
        """,
        "images.source_file_id": """
          SELECT count(*) FROM image_index i LEFT JOIN source_files s USING(source_file_id)
          WHERE i.source_file_id IS NOT NULL AND s.source_file_id IS NULL
        """,
        "images.encounter_id": """
          SELECT count(*) FROM image_index i LEFT JOIN encounters e USING(encounter_id)
          WHERE i.encounter_id IS NOT NULL AND e.encounter_id IS NULL
        """,
        "ocr_blocks.image_id": """
          SELECT count(*) FROM ocr_blocks o LEFT JOIN image_index i USING(image_id)
          WHERE o.image_id IS NOT NULL AND i.image_id IS NULL
        """,
        "vitals.encounter_id": """
          SELECT count(*) FROM vitals_long v LEFT JOIN encounters e USING(encounter_id)
          WHERE v.encounter_id IS NOT NULL AND e.encounter_id IS NULL
        """,
        "vitals.source_file_id": """
          SELECT count(*) FROM vitals_long v LEFT JOIN source_files s USING(source_file_id)
          WHERE v.source_file_id IS NOT NULL AND s.source_file_id IS NULL
        """,
        "vitals.monitor_code": """
          SELECT count(*) FROM vitals_long v LEFT JOIN monitor_codebook m USING(monitor_code)
          WHERE v.monitor_code IS NOT NULL AND m.monitor_code IS NULL
        """,
        "field_evidence.structured_field_id": """
          SELECT count(*) FROM field_evidence f LEFT JOIN structured_fields s USING(structured_field_id)
          WHERE f.structured_field_id IS NOT NULL AND s.structured_field_id IS NULL
        """,
    }
    foreign_key_failures = {
        name: int(connection.execute(query).fetchone()[0])
        for name, query in foreign_key_queries.items()
        if int(connection.execute(query).fetchone()[0]) > 0
    }
    add("foreign_key_integrity", foreign_key_failures, {}, not foreign_key_failures)
    temporal_failures: list[str] = []
    for encounter_id, anesthesia_start, anesthesia_end, procedure_start, procedure_end in connection.execute("""
        SELECT encounter_id,anesthesia_start,anesthesia_end,procedure_start,procedure_end
        FROM encounters
    """).fetchall():
        anesthesia_minutes = _interval_minutes(anesthesia_start, anesthesia_end)
        procedure_minutes = _interval_minutes(procedure_start, procedure_end)
        if anesthesia_minutes is not None and (anesthesia_minutes <= 0 or anesthesia_minutes > 960):
            temporal_failures.append(f"{encounter_id}:anesthesia:{anesthesia_minutes}")
        if procedure_minutes is not None and (procedure_minutes <= 0 or procedure_minutes > 720):
            temporal_failures.append(f"{encounter_id}:procedure:{procedure_minutes}")
    add("plausible_summary_intervals", temporal_failures, [], not temporal_failures)
    pressure_findings = _blood_pressure_findings(connection)
    pressure_issue_count = connection.execute("""
        SELECT count(*) FROM quality_issues
        WHERE issue_type IN (
          'blood_pressure_systolic_below_diastolic',
          'blood_pressure_mean_outside_range'
        )
    """).fetchone()[0]
    add(
        "blood_pressure_relationships_flagged", pressure_issue_count,
        len(pressure_findings), pressure_issue_count == len(pressure_findings),
    )
    han = _contains_han(connection)
    add("english_only", han, [], not han)
    encoding = _invalid_encoding_findings(connection)
    add("valid_unicode_text", encoding, [], not encoding)
    traces = _trace_findings(connection)
    add("provenance_trace_scan", traces, [], not traces)
    connection.close()
    bom = _csv_bom_failures(release_dir)
    add("csv_utf8_bom", bom, [], not bom)

    hash_failures: list[str] = []
    for table in manifest["tables"]:
        parquet = release_dir / table["parquet_relative_path"]
        csv = release_dir / table["csv_relative_path"]
        if _sha256_tree(parquet.parent) != table["parquet_sha256"]:
            hash_failures.append(f"{table['table_name']}:parquet")
        if _sha256_file(csv) != table["csv_sha256"]:
            hash_failures.append(f"{table['table_name']}:csv")
    add("export_hashes", hash_failures, [], not hash_failures)
    failed = [check for check in checks if not check["passed"]]
    return {
        "release_id": manifest["release_id"],
        "validated_at": _now(),
        "passed": not failed,
        "checks": checks,
        "failed_checks": failed,
        "claim_limitation": "Automated evidence, completeness, and consistency checks passed; no human clinical gold standard was available.",
    }


def comprehensive_repair_release(
    source_release_id: str,
    release_id: str,
    *,
    force: bool = False,
) -> dict[str, Any]:
    source_db = RELEASE_ROOT / source_release_id / "warehouse.duckdb"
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
    _copy_tables(connection, source_db)
    source_ids = {str(row[0]) for row in connection.execute("SELECT source_file_id FROM source_files").fetchall()}
    issues: list[dict[str, Any]] = []
    derived: list[dict[str, Any]] = []
    metrics: dict[str, Any] = {}
    metrics.update(_apply_demographic_policy(connection, issues))
    metrics.update(_apply_classifications(connection, derived, source_ids))
    metrics.update(_apply_monitor_summary(connection, derived, source_ids))
    landmark_metrics, landmarks = _apply_landmarks(connection, issues, derived, source_ids)
    metrics.update(landmark_metrics)
    metrics.update(_apply_temporal_validation(connection, issues, derived))
    metrics.update(_apply_blood_pressure_checks(connection, issues))
    metrics.update(_apply_positions(connection, issues, derived, source_ids))
    metrics.update(_apply_recovery(connection, landmarks, derived, source_ids))
    _insert_derived_fields(connection, derived)
    _insert_issues(connection, issues)
    _create_field_evidence(connection)
    connection.execute("CHECKPOINT")

    table_manifest = [_export_table(connection, temp_dir, table) for table in COMPREHENSIVE_TABLES]
    coverage = {
        "encounter_date": _coverage(connection, "encounters", "encounter_date"),
        "anesthesia_start": _coverage(connection, "encounters", "anesthesia_start"),
        "anesthesia_end": _coverage(connection, "encounters", "anesthesia_end"),
        "procedure_start": _coverage(connection, "encounters", "procedure_start"),
        "procedure_end": _coverage(connection, "encounters", "procedure_end"),
        "surgical_position": _coverage(connection, "procedures", "surgical_position"),
        "vitals_numeric": _coverage(connection, "vitals_long", "value_numeric"),
        "vitals_clean": _coverage(connection, "vitals_long", "value_clean"),
    }
    quality_report = {
        **metrics,
        "table_count": len(COMPREHENSIVE_TABLES),
        "structured_field_count": connection.execute("SELECT count(*) FROM structured_fields").fetchone()[0],
        "field_evidence_count": connection.execute("SELECT count(*) FROM field_evidence").fetchone()[0],
        "quality_issue_count": connection.execute("SELECT count(*) FROM quality_issues").fetchone()[0],
        "coverage": coverage,
    }
    connection.close()

    manifest = {
        "release_id": release_id,
        "created_at": _now(),
        "source_release_id": source_release_id,
        "source_database_sha256": _sha256_file(source_db),
        "language": "English",
        "csv_encoding": "UTF-8 with BOM",
        "contains_sensitive_identity_data": False,
        "demographic_policy": "Cohort-constant source age and sex placeholders were nulled and quality flagged.",
        "time_policy": "Explicit timeline landmarks and XLS monitor time coordinates were used; conflicting values were not guessed.",
        "position_policy": "Surgical position was extracted from primary-chart footer regions with local GPU OCR and source-file evidence.",
        "classification_policy": "Deterministic English controlled vocabularies were applied to event, procedure, diagnosis, and fluid categories.",
        "curve_policy": "Image regions remain indexed without curve digitization.",
        "tables": table_manifest,
    }
    atomic_write_json(temp_dir / "release_manifest.json", manifest)
    atomic_write_json(temp_dir / "quality_report.json", quality_report)
    validation = validate_comprehensive_release(temp_dir)
    atomic_write_json(temp_dir / "validation_report.json", validation)
    if not validation["passed"]:
        raise RuntimeError(
            "Comprehensive release failed validation: "
            + ", ".join(item["check"] for item in validation["failed_checks"])
        )
    if release_dir.exists():
        shutil.rmtree(release_dir)
    temp_dir.replace(release_dir)
    shutil.copy2(release_dir / "warehouse.duckdb", OUTPUT_ROOT / "warehouse.duckdb")
    return {
        "release_id": release_id,
        "release_dir": str(release_dir),
        "table_count": len(COMPREHENSIVE_TABLES),
        "quality_issue_count": quality_report["quality_issue_count"],
        "coverage": coverage,
        "validation_passed": True,
    }
