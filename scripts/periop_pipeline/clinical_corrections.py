from __future__ import annotations

import asyncio
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import tempfile
import uuid
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import duckdb

from .common import (
    DATA_ROOT,
    OUTPUT_ROOT,
    PROJECT_ROOT,
    RELEASE_ROOT,
    atomic_write_json,
    resolve_artifact_tool_runtime,
    sha256_file,
    write_csv,
)
from .features import (
    FEATURE_SET,
    FEATURE_TABLES,
    FeatureWriter,
    _build_static_features,
    _base_table_digests,
    _database_feature_metrics,
    _deduplicate_codebook,
    _export_feature_table,
    _flush_writer,
    _insert_codebook_row,
    _insert_derived_rows,
    _insert_feature_definitions,
    _json,
    _now,
    _parse_datetime,
    _public_text_findings,
    _safe_float,
    _stable_id,
    _table_digest,
    _write_feature_reports,
)
from .repair import _export_table, _sha256_tree
from .supplement import (
    BASE_TABLES,
    DATABASE_ACRONYM,
    DATABASE_FILE,
    DATABASE_NAME,
    RELEASE_ID,
    RELEASE_TABLES as BASE_RELEASE_TABLES,
    RESTRICTED_SUPPLEMENT_ROOT,
    VERSION,
    _base_release_paths,
    _csv_has_bom,
    _read_jsonl,
    _restrict_acl,
    _safe_build_remove,
    _write_jsonl,
)


BUILD_REVISION = 4
REVIEW_BUILD_REVISION = 5
CORRECTION_SET = "tapdw-clinical-corrections-v2"
CORRECTION_TABLES = (
    "medication_administrations_canonical",
    "one_lung_ventilation",
    "clinical_review_queue",
)
RELEASE_TABLES = (*BASE_RELEASE_TABLES, *FEATURE_TABLES, *CORRECTION_TABLES)
STAGING_DIR = RELEASE_ROOT / f".{RELEASE_ID}.clinical-corrections-staging"
BUILD_DIR = RELEASE_ROOT / f".{RELEASE_ID}.clinical-corrections-building"
ROLLBACK_DIR = RELEASE_ROOT / f".{RELEASE_ID}.clinical-corrections-rollback"
CHECKPOINT_PATH = STAGING_DIR / "clinical_corrections_build.json"
RESTRICTED_REVIEW_ROOT = PROJECT_ROOT / "restricted_data" / "TAPDW-1.0-clinical-review"
REVIEW_PAYLOAD_PATH = RESTRICTED_REVIEW_ROOT / "review_payload.json"
REVIEW_WORKBOOK_PATH = RESTRICTED_REVIEW_ROOT / "TAPDW-1.0_clinical_review_revision4.xlsx"
REVIEW_DECISIONS_PATH = RESTRICTED_REVIEW_ROOT / "review_decisions.json"
SPREADSHEET_RUNTIME = OUTPUT_ROOT / "work" / "clinical_review_spreadsheet"
BUILDER_PATH = PROJECT_ROOT / "scripts" / "build_clinical_review.mjs"

_NAMESPACE = uuid.UUID("79b05c2c-3fd9-5a1c-a9b7-6f2150660f18")
_MED_SCREEN_ROLES = {
    "medication_record", "medication_data", "intraoperative_medication", "preoperative_medication",
}
_CHART_ROLES = {
    "primary_chart", "event", "intraoperative_record", "intraoperative_time", "intraoperative_event",
}
_STANDBY_RE = re.compile(
    r"\b(?:standby|reserve|reserved|backup|unused|not\s+administered|not\s+given|for\s+standby|for\s+table\s+use)\b",
    flags=re.I,
)
_ACTION_RE = re.compile(
    r"\b(?:administer(?:ed)?|given|inject(?:ed|ion)?|infus(?:ed|ion)|pump(?:ed|ing)?|bolus|started|stopped|i\.?v\.?|intravenous|intramuscular)\b",
    flags=re.I,
)
_HAN_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]")
_NERVE_BLOCK_PROCEDURE_RE = re.compile(
    r"\b(?:nerve|neural)\s+(?:block|blockade|blocking)\b",
    flags=re.I,
)


# Each entry is pattern, canonical generic name, medication class, preferred mass unit.
# A null unit means that no mass total is published for that concept.
_DRUG_RULES: tuple[tuple[str, str, str, str | None], ...] = (
    (r"sugammadex(?:\s+sodium)?|bridion", "sugammadex", "neuromuscular_block_reversal", "mg"),
    (r"neostigmine", "neostigmine", "neuromuscular_block_reversal_candidate", "mg"),
    (r"atropine", "atropine", "anticholinergic", "mg"),
    (r"remifentanil", "remifentanil", "opioid", "ug"),
    (r"sufentanil", "sufentanil", "opioid", "ug"),
    (r"(?<!remi)(?<!su)fentanyl", "fentanyl", "opioid", "ug"),
    (r"morphine", "morphine", "opioid", "mg"),
    (r"oxycodone", "oxycodone", "opioid", "mg"),
    (r"nalbuphine", "nalbuphine", "opioid", "mg"),
    (r"dezocine", "dezocine", "opioid", "mg"),
    (r"pentazocine", "pentazocine", "opioid", "mg"),
    (r"tramadol", "tramadol", "opioid", "mg"),
    (r"(?:1%\s*)?propofol|diprivan", "propofol", "intravenous_hypnotic", "mg"),
    (r"ciprofol", "ciprofol", "intravenous_hypnotic", "mg"),
    (r"remimazolam", "remimazolam", "intravenous_hypnotic", "mg"),
    (r"midazolam", "midazolam", "intravenous_hypnotic", "mg"),
    (r"etomidate", "etomidate", "intravenous_hypnotic", "mg"),
    (r"esketamine|ketamine", "esketamine", "intravenous_hypnotic", "mg"),
    (r"sevoflurane", "sevoflurane", "volatile_anesthetic", None),
    (r"desflurane", "desflurane", "volatile_anesthetic", None),
    (r"rocuronium|esmeron", "rocuronium", "neuromuscular_blocker", "mg"),
    (r"cisatracurium", "cisatracurium", "neuromuscular_blocker", "mg"),
    (r"vecuronium", "vecuronium", "neuromuscular_blocker", "mg"),
    (r"dexmedetomidine", "dexmedetomidine", "alpha2_agonist", "ug"),
    (r"phenylephrine", "phenylephrine", "vasopressor_or_inotrope", "ug"),
    (r"norepinephrine|noradrenaline", "norepinephrine", "vasopressor_or_inotrope", "ug"),
    (r"(?<!nor)epinephrine|adrenaline", "epinephrine", "vasopressor_or_inotrope", "ug"),
    (r"metaraminol", "metaraminol", "vasopressor_or_inotrope", "mg"),
    (r"isoprenaline|isoproterenol", "isoprenaline", "vasopressor_or_inotrope", "ug"),
    (r"vasopressin", "vasopressin", "vasopressor_or_inotrope", None),
    (r"dopamine", "dopamine", "vasopressor_or_inotrope", "mg"),
    (r"ephedrine", "ephedrine", "vasopressor_or_inotrope", "mg"),
    (r"granisetron", "granisetron", "antiemetic", "mg"),
    (r"ondansetron", "ondansetron", "antiemetic", "mg"),
    (r"droperidol", "droperidol", "antiemetic", "mg"),
    (r"dexamethasone", "dexamethasone", "corticosteroid", "mg"),
    (r"methylprednisolone", "methylprednisolone", "corticosteroid", "mg"),
    (r"flurbiprofen|kaifen", "flurbiprofen_axetil", "nonopioid_analgesic", "mg"),
    (r"parecoxib", "parecoxib", "nonopioid_analgesic", "mg"),
    (r"acetaminophen|paracetamol", "acetaminophen", "nonopioid_analgesic", "mg"),
    (r"lidocaine", "lidocaine", "local_anesthetic", "mg"),
    (r"levobupivacaine", "levobupivacaine", "local_anesthetic", "mg"),
    (r"bupivacaine", "bupivacaine", "local_anesthetic", "mg"),
    (r"ropivacaine|naropin", "ropivacaine", "local_anesthetic", "mg"),
    (r"mepivacaine", "mepivacaine", "local_anesthetic", "mg"),
    (r"chloroprocaine", "chloroprocaine", "local_anesthetic", "mg"),
    (r"prilocaine", "prilocaine", "local_anesthetic", "mg"),
    (r"tetracaine", "tetracaine", "local_anesthetic", "mg"),
    (r"procaine", "procaine", "local_anesthetic", "mg"),
    (r"(?:paravertebral|intercostal|erector\s+spinae|regional)\s+(?:nerve\s+)?block|\btpvb\b",
     "regional_nerve_block_record", "local_anesthetic", None),
    (r"esmolol", "esmolol", "beta_blocker", "mg"),
    (r"nitroglycerin", "nitroglycerin", "vasodilator", "mg"),
    (r"cefuroxime|zinacef", "cefuroxime", "antibiotic", "mg"),
    (r"piperacillin|tazocin", "piperacillin_tazobactam", "antibiotic", "mg"),
    (r"levofloxacin", "levofloxacin", "antibiotic", "mg"),
)

_MEDICATION_CLASSES = (
    "opioid", "intravenous_hypnotic", "volatile_anesthetic", "neuromuscular_blocker",
    "alpha2_agonist", "vasopressor_or_inotrope", "antiemetic", "corticosteroid",
    "nonopioid_analgesic", "local_anesthetic", "antibiotic", "anticholinergic",
    "neuromuscular_block_reversal", "beta_blocker", "vasodilator", "other",
)

_TIME_FIELDS = (
    "operating_room_entry", "anesthesia_start", "procedure_start", "procedure_end",
    "anesthesia_end", "operating_room_exit", "pacu_admission", "pacu_discharge",
)
_POSTOPERATIVE_NERVE_BLOCK_FEATURE = "postoperative_nerve_block_analgesia"
_POST_EXTUBATION_PACU_STAY_FEATURE = "post_extubation_pacu_stay_minutes"
_CORRECTED_EXTRA_FEATURE_NAMES = (
    _POSTOPERATIVE_NERVE_BLOCK_FEATURE,
    _POST_EXTUBATION_PACU_STAY_FEATURE,
)
_ACTUAL_EXTUBATION_RE = re.compile(
    r"\bextubat(?:e|ed|ion)\b|\b(?:endo)?tracheal\s+tube\s+(?:was\s+)?removed\b",
    flags=re.I,
)
_NONACTUAL_EXTUBATION_RE = re.compile(
    r"\b(?:order|ordered|plan|planned|prepare|prepared|request|requested)\b.{0,30}\bextubat",
    flags=re.I,
)


def _id(kind: str, *parts: Any) -> str:
    material = "|".join(str(item) for item in parts)
    return f"{kind}_{uuid.uuid5(_NAMESPACE, material).hex}"


def _safe_json_array(value: Any) -> list[str]:
    if value in (None, ""):
        return []
    if isinstance(value, list):
        return [str(item) for item in value if item not in (None, "")]
    try:
        result = json.loads(str(value))
    except (json.JSONDecodeError, TypeError):
        return []
    return [str(item) for item in result if item not in (None, "")] if isinstance(result, list) else []


def _normal_unit(value: Any) -> str:
    text = str(value or "").strip().lower().replace("μ", "u").replace("µ", "u").replace("mcg", "ug")
    return re.sub(r"\s+", "", text)


def _convert_mass(value: Any, unit: Any, target: str | None) -> float | None:
    number = _safe_float(value)
    if number is None or target not in {"mg", "ug"}:
        return None
    source = _normal_unit(unit)
    to_ug = {
        "ug": 1.0, "ug.": 1.0, "microgram": 1.0, "micrograms": 1.0,
        "mg": 1000.0, "milligram": 1000.0, "milligrams": 1000.0,
        "g": 1_000_000.0, "gram": 1_000_000.0, "grams": 1_000_000.0,
    }
    if source not in to_ug:
        return None
    amount_ug = number * to_ug[source]
    return amount_ug if target == "ug" else amount_ug / 1000.0


def _parse_concentration(value: Any, unit: Any, target: str | None) -> float | None:
    number = _safe_float(value)
    normalized = _normal_unit(unit)
    if number is None or target not in {"mg", "ug"}:
        return None
    match = re.fullmatch(r"(ug|mg|g)/(?:ml|milliliter|milliliters)", normalized)
    if not match:
        return None
    return _convert_mass(number, match.group(1), target)


def _parse_rate(value: Any, unit: Any, target: str | None) -> tuple[float, str] | None:
    number = _safe_float(value)
    normalized = _normal_unit(unit).replace("/hr", "/h").replace("/hour", "/h")
    if number is None:
        return None
    if normalized in {"ml/h", "ml/min"}:
        return number, normalized
    match = re.fullmatch(r"(ug|mg|g)/(min|h)", normalized)
    if match and target in {"mg", "ug"}:
        converted = _convert_mass(number, match.group(1), target)
        return (converted, f"{target}/{match.group(2)}") if converted is not None else None
    return None


def _context_datetime(value: Any, anchor: Any = None) -> datetime | None:
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        number = float(value)
        if 0.0 <= number < 1.0:
            base = _parse_datetime(anchor) or datetime(2000, 1, 1)
            seconds = int(round(number * 86400)) % 86400
            return datetime.combine(base.date(), time()) + timedelta(seconds=seconds)
    parsed = _parse_datetime(value)
    if parsed is not None:
        return parsed.replace(tzinfo=None)
    match = re.search(r"(?<!\d)(\d{1,2}):(\d{2})(?::(\d{2}))?", str(value))
    if not match:
        return None
    base = _parse_datetime(anchor)
    if base is None:
        try:
            base = datetime.fromisoformat(str(anchor)[:10])
        except (TypeError, ValueError):
            return None
    hour, minute, second = (int(item or 0) for item in match.groups())
    if hour > 23 or minute > 59 or second > 59:
        return None
    return datetime.combine(base.date(), time(hour, minute, second))


def _ordered_interval(start: Any, end: Any, anchor: Any = None) -> tuple[datetime | None, datetime | None, float | None]:
    left = _context_datetime(start, anchor)
    right = _context_datetime(end, anchor)
    if left is None or right is None:
        return left, right, None
    if right < left and (left - right) <= timedelta(hours=24):
        right += timedelta(days=1)
    minutes = (right - left).total_seconds() / 60.0
    if minutes < 0 or minutes > 1440:
        return left, right, None
    return left, right, minutes


def _nearest_difference(left: Any, right: Any, anchor: Any = None) -> tuple[float | None, datetime | None, datetime | None]:
    a = _context_datetime(left, anchor)
    b = _context_datetime(right, anchor)
    if a is None or b is None:
        return None, a, b
    candidates = [b - timedelta(days=1), b, b + timedelta(days=1)]
    chosen = min(candidates, key=lambda item: abs((item - a).total_seconds()))
    return abs((chosen - a).total_seconds()) / 60.0, a, chosen


def _time_text(value: Any) -> str | None:
    parsed = _context_datetime(value, "2000-01-01")
    return parsed.strftime("%H:%M:%S") if parsed else None


def _create_correction_tables(connection: duckdb.DuckDBPyConnection) -> None:
    for table in CORRECTION_TABLES:
        connection.execute(f'DROP TABLE IF EXISTS "{table}"')
    connection.execute("""
      CREATE TABLE medication_administrations_canonical (
        canonical_administration_id VARCHAR PRIMARY KEY,
        encounter_id VARCHAR NOT NULL,
        generic_name VARCHAR NOT NULL,
        medication_class VARCHAR NOT NULL,
        administration_status VARCHAR NOT NULL,
        administration_phase VARCHAR NOT NULL,
        source_priority VARCHAR NOT NULL,
        source_roles_json JSON NOT NULL,
        route VARCHAR,
        original_dose_value DOUBLE,
        original_dose_unit VARCHAR,
        canonical_dose_value DOUBLE,
        canonical_dose_unit VARCHAR,
        infusion_duration_minutes DOUBLE,
        rate_value DOUBLE,
        rate_unit VARCHAR,
        concentration_value DOUBLE,
        concentration_unit VARCHAR,
        dose_method VARCHAR NOT NULL,
        start_time VARCHAR,
        end_time VARCHAR,
        source_medication_administration_ids_json JSON NOT NULL,
        evidence_ids_json JSON NOT NULL,
        quality_flag VARCHAR NOT NULL,
        created_at VARCHAR NOT NULL
      )
    """)
    connection.execute("""
      CREATE TABLE one_lung_ventilation (
        one_lung_ventilation_id VARCHAR PRIMARY KEY,
        encounter_id VARCHAR NOT NULL,
        exposure_status BOOLEAN,
        airway_device VARCHAR,
        evidence_type VARCHAR,
        start_time VARCHAR,
        end_time VARCHAR,
        duration_minutes DOUBLE,
        calculation_method VARCHAR,
        review_status VARCHAR NOT NULL,
        review_reason VARCHAR,
        evidence_ids_json JSON NOT NULL,
        created_at VARCHAR NOT NULL
      )
    """)
    connection.execute("""
      CREATE TABLE clinical_review_queue (
        review_id VARCHAR PRIMARY KEY,
        encounter_id VARCHAR NOT NULL,
        review_type VARCHAR NOT NULL,
        field_name VARCHAR,
        canonical_administration_id VARCHAR,
        current_value VARCHAR,
        registry_value VARCHAR,
        chart_value VARCHAR,
        difference_minutes DOUBLE,
        reason_code VARCHAR NOT NULL,
        provisional_action VARCHAR NOT NULL,
        resolution_status VARCHAR NOT NULL,
        reviewer_decision VARCHAR,
        custom_value VARCHAR,
        source_evidence_ids_json JSON NOT NULL,
        created_at VARCHAR NOT NULL,
        updated_at VARCHAR NOT NULL
      )
    """)


def audit_clinical_corrections(*, dry_run: bool = False) -> dict[str, Any]:
    _, database, manifest = _base_release_paths(RELEASE_ID)
    connection = duckdb.connect(str(database), read_only=True)
    try:
        raw_medications = int(connection.execute("SELECT count(*) FROM medication_administrations").fetchone()[0])
        encounters = int(connection.execute("SELECT count(*) FROM encounters").fetchone()[0])
        patients = int(connection.execute("SELECT count(*) FROM patients").fetchone()[0])
        old_vaso = connection.execute("""
          SELECT count(*) FILTER (WHERE value_boolean IS TRUE)
          FROM derived_features_long WHERE feature_name='medication_class_vasopressor_or_inotrope_exposed'
        """).fetchone()[0]
        standby_rows = int(connection.execute("""
          SELECT count(*) FROM medication_administrations
          WHERE regexp_matches(lower(coalesce(medication_name,'')||' '||coalesce(status,'')||' '||coalesce(note,'')),
                               'standby|reserve|backup|unused|not administered|not given')
        """).fetchone()[0])
        olv_candidates = int(connection.execute("""
          SELECT count(DISTINCT encounter_id) FROM (
            SELECT encounter_id,event_text FROM clinical_events
            UNION ALL SELECT encounter_id,event_text FROM anesthesia_timeline
          )
          WHERE regexp_matches(lower(coalesce(event_text,'')),
            'one[- ]lung|single[- ]lung|double[- ]lumen.*(endotracheal|endobronchial|bronchial|intubat)|bronchial blocker')
        """).fetchone()[0])
        conflicts = int(connection.execute("""
          SELECT count(*) FROM field_observations
          WHERE conflict_type='registry_time_conflict' AND source_type='supplemental_registry'
        """).fetchone()[0])
    finally:
        connection.close()
    return {
        "status": "audited", "dry_run": bool(dry_run), "base_build_revision": manifest.get("build_revision"),
        "patients": patients, "encounters": encounters, "raw_medication_rows": raw_medications,
        "current_vasopressor_positive_encounters": int(old_vaso or 0), "explicit_standby_rows": standby_rows,
        "preliminary_olv_candidate_encounters": olv_candidates, "registry_time_conflict_observations": conflicts,
        "tapdw_modified": False,
    }


def _evidence_role_maps(connection: duckdb.DuckDBPyConnection) -> tuple[dict[str, str], dict[str, str]]:
    block_roles = {
        str(block_id): str(role or "unknown")
        for block_id, role in connection.execute("""
          SELECT b.ocr_block_id,i.image_role FROM ocr_blocks b
          JOIN image_index i USING(image_id)
        """).fetchall()
    }
    field_roles = {
        str(evidence_id): str(role or "unknown")
        for evidence_id, role in connection.execute("""
          SELECT f.evidence_id,i.image_role FROM field_evidence f
          LEFT JOIN image_index i ON i.image_id=f.image_id
          WHERE f.evidence_id IS NOT NULL
        """).fetchall()
    }
    return block_roles, field_roles


def _source_roles(evidence: Sequence[str], block_roles: Mapping[str, str], field_roles: Mapping[str, str]) -> list[str]:
    return sorted({block_roles.get(item) or field_roles.get(item) or "unresolved" for item in evidence})


def _extract_drugs(name: str) -> list[dict[str, Any]]:
    value = str(name or "")
    found: list[dict[str, Any]] = []
    seen: set[str] = set()
    for pattern, generic, drug_class, preferred_unit in _DRUG_RULES:
        match = re.search(pattern, value, flags=re.I)
        if not match or generic in seen:
            continue
        seen.add(generic)
        tail = value[match.end():match.end() + 60]
        dose_match = re.search(r"(?<!\d)(\d+(?:\.\d+)?)\s*(ug|mcg|micrograms?|mg|g)\b", tail, flags=re.I)
        inline_dose = float(dose_match.group(1)) if dose_match else None
        inline_unit = dose_match.group(2) if dose_match else None
        found.append({
            "generic": generic, "class": drug_class, "preferred_unit": preferred_unit,
            "inline_dose": inline_dose, "inline_unit": inline_unit,
        })
    if not found:
        found.append({
            "generic": "unknown", "class": "other", "preferred_unit": None,
            "inline_dose": None, "inline_unit": None,
        })
    return found


def _source_priority(roles: Sequence[str]) -> str:
    has_med = bool(set(roles) & _MED_SCREEN_ROLES)
    has_chart = bool(set(roles) & _CHART_ROLES)
    if has_med and has_chart:
        return "mixed_medication_screen_preferred_intraoperatively"
    if has_med:
        return "intraoperative_medication_screen"
    if has_chart:
        return "chart_event_supplement"
    return "source_role_unresolved"


def _administration_status(
    *, name: Any, status: Any, note: Any, roles: Sequence[str], dose: Any, rate: Any,
    start: Any, end: Any, inline_dose: Any,
) -> str:
    text = " ".join(str(item or "") for item in (name, status, note))
    if _STANDBY_RE.search(text):
        return "not_administered_standby"
    if set(roles) & _MED_SCREEN_ROLES:
        return "administered"
    has_structured_action = any(item not in (None, "") for item in (dose, rate, start, end, inline_dose))
    if (set(roles) & _CHART_ROLES) and (has_structured_action or _ACTION_RE.search(text)):
        return "administered"
    if has_structured_action or _ACTION_RE.search(text):
        return "administered"
    return "uncertain"


def _administration_phase(
    item: Mapping[str, Any], encounter: Mapping[str, Any], *, reversal: bool = False,
) -> str:
    start = _context_datetime(item.get("start_time"), encounter.get("encounter_date"))
    procedure_end = _context_datetime(encounter.get("procedure_end"), encounter.get("encounter_date"))
    pacu_in = _context_datetime(encounter.get("pacu_admission"), encounter.get("encounter_date"))
    pacu_out = _context_datetime(encounter.get("pacu_discharge"), encounter.get("encounter_date"))
    if start and pacu_in:
        if pacu_in < procedure_end if procedure_end else False:
            pacu_in += timedelta(days=1)
        if start < pacu_in - timedelta(hours=12):
            start += timedelta(days=1)
        if pacu_out and pacu_out < pacu_in:
            pacu_out += timedelta(days=1)
        if start >= pacu_in and (pacu_out is None or start <= pacu_out):
            return "pacu"
    if start and procedure_end:
        if start < procedure_end - timedelta(hours=12):
            start += timedelta(days=1)
        if start > procedure_end + timedelta(minutes=5):
            return "postoperative_phase_unknown"
        return "intraoperative"
    if set(item.get("source_roles", [])) & _MED_SCREEN_ROLES:
        return "intraoperative"
    if reversal:
        return "postoperative_phase_unknown"
    return "phase_unknown"


def _same_dose(left: Mapping[str, Any], right: Mapping[str, Any]) -> bool:
    a, b = left.get("canonical_dose_value"), right.get("canonical_dose_value")
    if a is None and b is None:
        return True
    if a is None or b is None or left.get("canonical_dose_unit") != right.get("canonical_dose_unit"):
        return False
    return math.isclose(float(a), float(b), rel_tol=1e-6, abs_tol=1e-6)


def _is_duplicate_medication(left: Mapping[str, Any], right: Mapping[str, Any]) -> bool:
    if left["encounter_id"] != right["encounter_id"] or left["generic_name"] != right["generic_name"]:
        return False
    if str(left.get("route") or "").lower() != str(right.get("route") or "").lower():
        return False
    if not _same_dose(left, right):
        return False
    if set(left["evidence_ids"]) & set(right["evidence_ids"]):
        return True
    a = _context_datetime(left.get("start_time"), left.get("encounter_date"))
    b = _context_datetime(right.get("start_time"), right.get("encounter_date"))
    return bool(a and b and abs((a - b).total_seconds()) <= 300)


def _priority_rank(value: str) -> int:
    return {
        "intraoperative_medication_screen": 4,
        "mixed_medication_screen_preferred_intraoperatively": 3,
        "chart_event_supplement": 2,
        "source_role_unresolved": 1,
    }.get(value, 0)


def _canonicalize_medications(connection: duckdb.DuckDBPyConnection) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    block_roles, field_roles = _evidence_role_maps(connection)
    encounter_rows = connection.execute("""
      SELECT encounter_id,encounter_date,procedure_end,pacu_admission,pacu_discharge
      FROM encounters
    """).fetchall()
    encounter_columns = [item[0] for item in connection.description]
    encounters = {str(row[0]): dict(zip(encounter_columns, row)) for row in encounter_rows}
    old_class_map: dict[str, str] = {}
    for term, code in connection.execute("""
      SELECT source_term,canonical_code FROM clinical_concept_codebook
      WHERE domain='medication' AND mapping_status='mapped'
    """).fetchall():
        if term and code in {*_MEDICATION_CLASSES, "unknown"}:
            old_class_map[str(term).lower()] = str(code)

    cursor = connection.execute("""
      SELECT medication_administration_id,encounter_id,source_record_key,medication_name,route,
             concentration_value,concentration_unit,dose_value,dose_unit,rate_value,rate_unit,
             start_time,end_time,status,note,evidence_ids_json
      FROM medication_administrations ORDER BY encounter_id,medication_administration_id
    """)
    columns = [item[0] for item in cursor.description]
    candidates: list[dict[str, Any]] = []
    source_counts: dict[str, int] = defaultdict(int)
    for raw in cursor.fetchall():
        row = dict(zip(columns, raw))
        encounter_id = str(row["encounter_id"])
        evidence = _safe_json_array(row["evidence_ids_json"])
        roles = _source_roles(evidence, block_roles, field_roles)
        drugs = _extract_drugs(str(row["medication_name"] or ""))
        for position, drug in enumerate(drugs, start=1):
            preferred = drug["preferred_unit"]
            raw_dose = row["dose_value"] if len(drugs) == 1 and row["dose_value"] is not None else drug["inline_dose"]
            raw_unit = row["dose_unit"] if len(drugs) == 1 and row["dose_value"] is not None else drug["inline_unit"]
            canonical_dose = _convert_mass(raw_dose, raw_unit, preferred)
            left, right, duration = _ordered_interval(row["start_time"], row["end_time"], encounters.get(encounter_id, {}).get("encounter_date"))
            rate = _parse_rate(row["rate_value"], row["rate_unit"], preferred)
            concentration = _parse_concentration(row["concentration_value"], row["concentration_unit"], preferred)
            dose_method = "explicit" if canonical_dose is not None else "not_calculable"
            if canonical_dose is None and duration is not None and rate:
                rate_value, rate_unit = rate
                if rate_unit == "ml/h" and concentration is not None:
                    canonical_dose = rate_value * concentration * duration / 60.0
                    dose_method = "reconstructed"
                elif rate_unit == "ml/min" and concentration is not None:
                    canonical_dose = rate_value * concentration * duration
                    dose_method = "reconstructed"
                elif rate_unit == f"{preferred}/h":
                    canonical_dose = rate_value * duration / 60.0
                    dose_method = "reconstructed"
                elif rate_unit == f"{preferred}/min":
                    canonical_dose = rate_value * duration
                    dose_method = "reconstructed"
            drug_class = drug["class"]
            if drug["generic"] == "unknown":
                mapped = old_class_map.get(str(row["medication_name"] or "").lower())
                drug_class = mapped if mapped in _MEDICATION_CLASSES else "other"
            status = _administration_status(
                name=row["medication_name"], status=row["status"], note=row["note"], roles=roles,
                dose=raw_dose, rate=row["rate_value"], start=row["start_time"], end=row["end_time"],
                inline_dose=drug["inline_dose"],
            )
            item = {
                "encounter_id": encounter_id,
                "encounter_date": encounters.get(encounter_id, {}).get("encounter_date"),
                "generic_name": drug["generic"], "medication_class": drug_class,
                "preferred_unit": preferred, "administration_status": status,
                "source_priority": _source_priority(roles), "source_roles": roles,
                "route": row["route"], "original_dose_value": _safe_float(raw_dose),
                "original_dose_unit": str(raw_unit) if raw_unit not in (None, "") else None,
                "canonical_dose_value": canonical_dose, "canonical_dose_unit": preferred if canonical_dose is not None else None,
                "infusion_duration_minutes": duration,
                "rate_value": rate[0] if rate else _safe_float(row["rate_value"]),
                "rate_unit": rate[1] if rate else (str(row["rate_unit"]) if row["rate_unit"] else None),
                "concentration_value": concentration if concentration is not None else _safe_float(row["concentration_value"]),
                "concentration_unit": f"{preferred}/ml" if concentration is not None else (str(row["concentration_unit"]) if row["concentration_unit"] else None),
                "dose_method": dose_method,
                "start_time": left.isoformat() if left else (str(row["start_time"]) if row["start_time"] else None),
                "end_time": right.isoformat() if right else (str(row["end_time"]) if row["end_time"] else None),
                "source_ids": [str(row["medication_administration_id"])], "evidence_ids": evidence,
                "quality_flag": "strict_unit_compatible" if canonical_dose is not None else (
                    "duration_only" if duration is not None else "dose_not_calculable"
                ),
                "source_name": str(row["medication_name"] or ""), "source_position": position,
            }
            item["administration_phase"] = _administration_phase(
                item, encounters.get(encounter_id, {}),
                reversal=drug["generic"] in {"sugammadex", "neostigmine", "atropine"},
            )
            candidates.append(item)
            source_counts[item["source_priority"]] += 1

    canonical: list[dict[str, Any]] = []
    for item in sorted(
        candidates,
        key=lambda row: (row["encounter_id"], row["generic_name"], -_priority_rank(row["source_priority"]), row["start_time"] or "", row["source_ids"][0]),
    ):
        duplicate = next((existing for existing in reversed(canonical[-30:]) if _is_duplicate_medication(existing, item)), None)
        if duplicate is None:
            canonical.append(item)
            continue
        duplicate["source_ids"] = sorted(set(duplicate["source_ids"] + item["source_ids"]))
        duplicate["evidence_ids"] = sorted(set(duplicate["evidence_ids"] + item["evidence_ids"]))
        duplicate["source_roles"] = sorted(set(duplicate["source_roles"] + item["source_roles"]))
        duplicate["source_priority"] = _source_priority(duplicate["source_roles"])
        if duplicate["administration_status"] != "administered" and item["administration_status"] == "administered":
            duplicate["administration_status"] = "administered"
        duplicate["quality_flag"] = "deduplicated_shared_evidence_or_time"

    for item in canonical:
        item["canonical_administration_id"] = _id(
            "MEDCAN", item["encounter_id"], item["generic_name"], item["source_ids"][0], item["source_position"],
        )
    return canonical, {
        "raw_medication_row_count": int(connection.execute("SELECT count(*) FROM medication_administrations").fetchone()[0]),
        "expanded_candidate_count": len(candidates), "canonical_medication_row_count": len(canonical),
        "deduplicated_record_count": len(candidates) - len(canonical), "source_priority_counts": dict(source_counts),
    }


def _insert_canonical_medications(connection: duckdb.DuckDBPyConnection, rows: Sequence[Mapping[str, Any]]) -> None:
    values = []
    for item in rows:
        values.append((
            item["canonical_administration_id"], item["encounter_id"], item["generic_name"], item["medication_class"],
            item["administration_status"], item["administration_phase"], item["source_priority"], _json(item["source_roles"]),
            item.get("route"), item.get("original_dose_value"), item.get("original_dose_unit"),
            item.get("canonical_dose_value"), item.get("canonical_dose_unit"), item.get("infusion_duration_minutes"),
            item.get("rate_value"), item.get("rate_unit"), item.get("concentration_value"), item.get("concentration_unit"),
            item["dose_method"], item.get("start_time"), item.get("end_time"), _json(item["source_ids"]),
            _json(item["evidence_ids"]), item["quality_flag"], _now(),
        ))
    if values:
        connection.executemany("INSERT INTO medication_administrations_canonical VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", values)


def _union_minutes(rows: Sequence[Mapping[str, Any]]) -> float | None:
    intervals: list[tuple[datetime, datetime]] = []
    for item in rows:
        left = _context_datetime(item.get("start_time"), item.get("encounter_date"))
        right = _context_datetime(item.get("end_time"), item.get("encounter_date"))
        if left is None or right is None:
            continue
        if right < left and left - right <= timedelta(days=1):
            right += timedelta(days=1)
        if right <= left or right - left > timedelta(days=1):
            continue
        intervals.append((left, right))
    if not intervals:
        return None
    intervals.sort()
    merged: list[list[datetime]] = []
    for left, right in intervals:
        if not merged or left > merged[-1][1]:
            merged.append([left, right])
        elif right > merged[-1][1]:
            merged[-1][1] = right
    return sum((right - left).total_seconds() / 60.0 for left, right in merged)


def _source_completeness(connection: duckdb.DuckDBPyConnection) -> tuple[set[str], dict[str, list[str]]]:
    roles: dict[str, set[str]] = defaultdict(set)
    evidence: dict[str, list[str]] = defaultdict(list)
    for encounter_id, image_id, role in connection.execute("""
      SELECT encounter_id,image_id,image_role FROM image_index
      WHERE lower(coalesce(ocr_status,''))='success'
    """).fetchall():
        if role in _MED_SCREEN_ROLES or role in _CHART_ROLES:
            roles[str(encounter_id)].add(str(role))
            evidence[str(encounter_id)].append(str(image_id))
    complete = {
        encounter_id for encounter_id, values in roles.items()
        if values & _MED_SCREEN_ROLES and values & _CHART_ROLES
    }
    return complete, evidence


def _procedure_mentions_nerve_block(text: Any) -> bool:
    """Match the normalized English equivalent of 手术名称中的“神经阻滞”."""
    return bool(_NERVE_BLOCK_PROCEDURE_RE.search(str(text or "")))


def _is_intraoperative_local_anesthetic_administration(item: Mapping[str, Any]) -> bool:
    return (
        item.get("medication_class") == "local_anesthetic"
        and item.get("administration_status") == "administered"
        and item.get("administration_phase") == "intraoperative"
    )


def _build_postoperative_nerve_block_feature(
    connection: duckdb.DuckDBPyConnection,
    writer: FeatureWriter,
    medication_rows: Sequence[Mapping[str, Any]],
) -> dict[str, int]:
    """Apply the user-confirmed deterministic postoperative block-analgesia rule.

    A positive value requires either an actually administered intraoperative local
    anesthetic or a procedure name explicitly containing the normalized equivalent
    of “nerve block”. Standby and uncertain medication mentions never trigger it.
    """
    local_evidence: dict[str, list[str]] = defaultdict(list)
    uncertain_local: set[str] = set()
    for item in medication_rows:
        encounter_id = str(item["encounter_id"])
        if _is_intraoperative_local_anesthetic_administration(item):
            local_evidence[encounter_id].append(str(item["canonical_administration_id"]))
        elif (
            item.get("medication_class") == "local_anesthetic"
            and item.get("administration_status") == "uncertain"
        ):
            uncertain_local.add(encounter_id)

    documented_procedure_evidence: dict[str, list[str]] = defaultdict(list)
    block_procedure_evidence: dict[str, list[str]] = defaultdict(list)
    for table, record_id in (("procedures", "procedure_id"), ("perioperative_registry", "registry_record_id")):
        for source_id, encounter_id, procedure_text in connection.execute(f"""
          SELECT {record_id},encounter_id,procedure_text FROM {table}
          WHERE procedure_text IS NOT NULL AND trim(procedure_text)<>''
        """).fetchall():
            encounter_id = str(encounter_id)
            source_id = str(source_id)
            documented_procedure_evidence[encounter_id].append(source_id)
            if _procedure_mentions_nerve_block(procedure_text):
                block_procedure_evidence[encounter_id].append(source_id)

    complete_medication_sources, medication_source_evidence = _source_completeness(connection)
    definition = writer.define(
        _POSTOPERATIVE_NERVE_BLOCK_FEATURE,
        domain="postoperative_analgesia",
        value_type="boolean",
        sources=("medication_administrations_canonical", "procedures", "perioperative_registry", "image_index"),
        algorithm=(
            "True when an intraoperative local-anesthetic administration is documented or the procedure name "
            "explicitly includes nerve block; standby and uncertain medication mentions do not trigger the outcome."
        ),
        eligibility=(
            "Positive trigger evidence, or both complete medication/chart source coverage and a documented procedure name."
        ),
        missingness=(
            "NULL when neither positive trigger is present and medication or procedure-name evidence is incomplete."
        ),
    )
    positive = negative = missing = 0
    medication_triggered = procedure_triggered = both_triggered = 0
    for encounter_id in writer.encounter_ids:
        medication_ids = sorted(set(local_evidence.get(encounter_id, [])))
        procedure_ids = sorted(set(block_procedure_evidence.get(encounter_id, [])))
        if medication_ids or procedure_ids:
            value: bool | None = True
            evidence = [*medication_ids, *procedure_ids]
            if medication_ids and procedure_ids:
                quality = "local_anesthetic_and_procedure_name"
                both_triggered += 1
            elif medication_ids:
                quality = "intraoperative_local_anesthetic"
                medication_triggered += 1
            else:
                quality = "procedure_name_nerve_block"
                procedure_triggered += 1
            positive += 1
        elif (
            encounter_id in complete_medication_sources
            and encounter_id in documented_procedure_evidence
            and encounter_id not in uncertain_local
        ):
            value = False
            evidence = sorted(set([
                *medication_source_evidence.get(encounter_id, [])[:2],
                *documented_procedure_evidence[encounter_id][:2],
            ]))
            quality = "complete_sources_observed_negative"
            negative += 1
        else:
            value = None
            evidence = []
            quality = "source_incomplete_or_uncertain"
            missing += 1
        writer.emit(
            encounter_id,
            definition,
            value,
            eligible=value is not None,
            missing_reason="source_incomplete_or_uncertain" if value is None else None,
            quality_flag=quality,
            evidence_ids=evidence,
        )
    return {
        "postoperative_nerve_block_analgesia_positive_count": positive,
        "postoperative_nerve_block_analgesia_negative_count": negative,
        "postoperative_nerve_block_analgesia_null_count": missing,
        "postoperative_nerve_block_medication_only_count": medication_triggered,
        "postoperative_nerve_block_procedure_only_count": procedure_triggered,
        "postoperative_nerve_block_both_sources_count": both_triggered,
    }


def _is_actual_extubation_event(text: Any) -> bool:
    value = str(text or "").strip()
    return bool(_ACTUAL_EXTUBATION_RE.search(value) and not _NONACTUAL_EXTUBATION_RE.search(value))


def _post_extubation_pacu_interval(
    extubation_time: Any,
    pacu_discharge: Any,
    encounter_date: Any,
) -> tuple[float | None, str]:
    extubation = _context_datetime(extubation_time, encounter_date)
    discharge = _context_datetime(pacu_discharge, encounter_date)
    if extubation is None:
        return None, "extubation_time_missing_or_invalid"
    if discharge is None:
        return None, "pacu_discharge_missing_or_invalid"
    if discharge < extubation:
        discharge_has_date = bool(re.search(r"\b\d{4}[-/]\d{1,2}[-/]\d{1,2}\b", str(pacu_discharge or "")))
        if not discharge_has_date and extubation.hour >= 18 and discharge.hour <= 12:
            discharge += timedelta(days=1)
        else:
            return None, "invalid_temporal_order"
    minutes = (discharge - extubation).total_seconds() / 60.0
    if minutes < 0 or minutes > 1440:
        return None, "duration_out_of_range"
    return minutes, "long_interval_over_12h" if minutes > 720 else "explicit_extubation_to_pacu_discharge"


def _build_post_extubation_pacu_feature(
    connection: duckdb.DuckDBPyConnection,
    writer: FeatureWriter,
) -> dict[str, int]:
    events: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for table, record_id in (("clinical_events", "clinical_event_id"), ("anesthesia_timeline", "timeline_event_id")):
        for event_id, encounter_id, text, start_time, evidence_json in connection.execute(f"""
          SELECT {record_id},encounter_id,event_text,start_time,evidence_ids_json FROM {table}
        """).fetchall():
            if not _is_actual_extubation_event(text):
                continue
            events[str(encounter_id)].append({
                "event_id": str(event_id),
                "start_time": start_time,
                "evidence": _safe_json_array(evidence_json),
            })

    encounters = {
        str(row[0]): {
            "encounter_date": row[1], "pacu_discharge": row[2], "registry_record_id": row[3],
        }
        for row in connection.execute("""
          SELECT encounter_id,encounter_date,pacu_discharge,registry_record_id FROM encounters
        """).fetchall()
    }
    definition = writer.define(
        _POST_EXTUBATION_PACU_STAY_FEATURE,
        domain="recovery_outcome",
        value_type="numeric",
        unit="minutes",
        sources=("clinical_events", "anesthesia_timeline", "encounters", "perioperative_registry"),
        algorithm=(
            "Canonical PACU discharge datetime minus an explicitly documented actual extubation datetime; "
            "extubation orders and anesthesia-end proxies are excluded."
        ),
        eligibility="One non-conflicting explicit actual extubation time and a canonical PACU discharge time.",
        missingness=(
            "NULL when extubation is absent, lacks time, is only ordered, has conflicting times, or the interval is invalid."
        ),
    )
    available = missing_extubation = missing_time = conflict = missing_discharge = invalid = long_interval = 0
    for encounter_id in writer.encounter_ids:
        encounter = encounters.get(encounter_id, {})
        source_events = events.get(encounter_id, [])
        parsed: list[tuple[datetime, dict[str, Any]]] = []
        for item in source_events:
            parsed_time = _context_datetime(item.get("start_time"), encounter.get("encounter_date"))
            if parsed_time is not None:
                parsed.append((parsed_time, item))
        clusters: list[list[tuple[datetime, dict[str, Any]]]] = []
        for item in sorted(parsed, key=lambda value: value[0]):
            if not clusters or abs((item[0] - clusters[-1][-1][0]).total_seconds()) > 300:
                clusters.append([item])
            else:
                clusters[-1].append(item)

        value: float | None = None
        evidence: list[str] = []
        if not source_events:
            missing_reason = "actual_extubation_not_documented"
            quality = "not_observed"
            missing_extubation += 1
        elif not parsed:
            missing_reason = "actual_extubation_time_missing_or_invalid"
            quality = "event_without_valid_time"
            missing_time += 1
        elif len(clusters) > 1:
            missing_reason = "conflicting_extubation_times"
            quality = "manual_review_required"
            conflict += 1
        else:
            selected_time = clusters[0][0][0]
            value, interval_quality = _post_extubation_pacu_interval(
                selected_time,
                encounter.get("pacu_discharge"),
                encounter.get("encounter_date"),
            )
            evidence = sorted(set(
                [item["event_id"] for _, item in clusters[0]]
                + [evidence_id for _, item in clusters[0] for evidence_id in item["evidence"]]
                + ([str(encounter["registry_record_id"])] if encounter.get("registry_record_id") else [])
            ))
            if value is not None:
                missing_reason = None
                quality = interval_quality
                available += 1
                if interval_quality == "long_interval_over_12h":
                    long_interval += 1
            elif interval_quality == "pacu_discharge_missing_or_invalid":
                missing_reason = interval_quality
                quality = "pacu_discharge_unavailable"
                missing_discharge += 1
                evidence = []
            else:
                missing_reason = interval_quality
                quality = "invalid_interval"
                invalid += 1
                evidence = []
        writer.emit(
            encounter_id,
            definition,
            value,
            eligible=value is not None,
            missing_reason=missing_reason,
            quality_flag=quality,
            evidence_ids=evidence if value is not None else (),
        )
    return {
        "post_extubation_pacu_stay_available_count": available,
        "actual_extubation_not_documented_count": missing_extubation,
        "actual_extubation_time_missing_or_invalid_count": missing_time,
        "conflicting_extubation_time_count": conflict,
        "extubation_with_missing_pacu_discharge_count": missing_discharge,
        "invalid_post_extubation_pacu_interval_count": invalid,
        "post_extubation_pacu_interval_over_12h_count": long_interval,
    }


def _reversal_combinations(rows: Sequence[Mapping[str, Any]]) -> tuple[set[str], set[str]]:
    by_encounter: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in rows:
        if row["administration_status"] == "administered":
            by_encounter[str(row["encounter_id"])].append(row)
    confirmed: set[str] = set()
    standalone: set[str] = set()
    for encounter_id, items in by_encounter.items():
        neostigmine = [item for item in items if item["generic_name"] == "neostigmine"]
        atropine = [item for item in items if item["generic_name"] == "atropine"]
        for neo in neostigmine:
            matched = False
            for atr in atropine:
                if set(neo["evidence_ids"]) & set(atr["evidence_ids"]):
                    matched = True
                else:
                    left = _context_datetime(neo.get("start_time"), neo.get("encounter_date"))
                    right = _context_datetime(atr.get("start_time"), atr.get("encounter_date"))
                    matched = bool(left and right and abs((left - right).total_seconds()) <= 600)
                if matched:
                    confirmed.add(encounter_id)
                    break
            if not matched:
                standalone.add(str(neo["canonical_administration_id"]))
    return confirmed, standalone


def _build_medication_feature_rows(
    connection: duckdb.DuckDBPyConnection,
    writer: FeatureWriter,
    rows: Sequence[Mapping[str, Any]],
    codebook_rows: list[tuple[Any, ...]],
) -> tuple[dict[str, Any], set[str]]:
    by_encounter: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for item in rows:
        by_encounter[str(item["encounter_id"])].append(item)
        _insert_codebook_row(
            codebook_rows, domain="medication", term=item["source_name"], code=item["generic_name"],
            label=item["generic_name"].replace("_", " ").title(), unit=item.get("preferred_unit"),
            method="deterministic_dictionary" if item["generic_name"] != "unknown" else "unresolved",
            confidence=1.0 if item["generic_name"] != "unknown" else None,
            status="mapped" if item["generic_name"] != "unknown" else "unresolved",
        )
    complete, source_evidence = _source_completeness(connection)
    confirmed_combo, standalone_neostigmine = _reversal_combinations(rows)

    for drug_class in _MEDICATION_CLASSES:
        definition = writer.define(
            f"medication_class_{drug_class}_exposed", domain="medication", value_type="boolean",
            sources=("medication_administrations_canonical", "image_index", "clinical_events"),
            algorithm="True requires at least one administered canonical record; explicit standby records are never exposures.",
            eligibility="Administered or standby evidence, or complete medication-screen plus chart-event source coverage.",
            missingness="NULL when only uncertain mentions exist or the relevant source evidence is incomplete.",
        )
        for encounter_id in writer.encounter_ids:
            class_rows = [item for item in by_encounter.get(encounter_id, []) if item["medication_class"] == drug_class]
            administered = [item for item in class_rows if item["administration_status"] == "administered"]
            uncertain = [item for item in class_rows if item["administration_status"] == "uncertain"]
            standby = [item for item in class_rows if item["administration_status"] == "not_administered_standby"]
            if administered:
                value: bool | None = True
                evidence_ids = [item["canonical_administration_id"] for item in administered]
                quality = "administered_evidence"
            elif uncertain:
                value = None
                evidence_ids = []
                quality = "uncertain_administration"
            elif standby:
                value = False
                evidence_ids = [item["canonical_administration_id"] for item in standby]
                quality = "standby_only_observed_negative"
            elif encounter_id in complete:
                value = False
                evidence_ids = source_evidence.get(encounter_id, [])[:2]
                quality = "complete_source_observed_negative"
            else:
                value = None
                evidence_ids = []
                quality = "source_incomplete"
            writer.emit(
                encounter_id, definition, value, eligible=value is not None,
                missing_reason="uncertain_or_source_incomplete" if value is None else None,
                quality_flag=quality, evidence_ids=evidence_ids,
            )

    generics = sorted({item["generic_name"] for item in rows if item["generic_name"] != "unknown"})
    for generic in generics:
        preferred = next((item.get("preferred_unit") for item in rows if item["generic_name"] == generic and item.get("preferred_unit")), None)
        dose_def = None
        if preferred and generic not in {"sugammadex", "neostigmine"}:
            dose_def = writer.define(
                f"{generic}_total_dose_{preferred}", domain="medication", value_type="numeric", unit=preferred,
                sources=("medication_administrations_canonical",),
                algorithm="Sum administered explicit or strictly reconstructed mass doses in the drug-specific unit after deduplication.",
                eligibility="Every administered canonical record for the drug has a compatible explicit or reconstructed mass dose.",
                missingness="NULL for absent drug, incomplete dose information, volume-only records, or incompatible units.",
            )
        duration_def = writer.define(
            f"{generic}_infusion_duration_minutes", domain="medication", value_type="numeric", unit="minutes",
            sources=("medication_administrations_canonical",),
            algorithm="Union of non-overlapping administered infusion intervals; duplicate or overlapping intervals are counted once.",
            eligibility="At least one administered record has valid start and end times.",
            missingness="NULL when timing is absent or invalid.",
        )
        for encounter_id in writer.encounter_ids:
            selected = [
                item for item in by_encounter.get(encounter_id, [])
                if item["generic_name"] == generic and item["administration_status"] == "administered"
            ]
            if dose_def:
                calculated = [item for item in selected if item.get("canonical_dose_value") is not None]
                reliable = bool(selected) and len(calculated) == len(selected)
                writer.emit(
                    encounter_id, dose_def,
                    sum(float(item["canonical_dose_value"]) for item in calculated) if reliable else None,
                    eligible=reliable, missing_reason="incomplete_or_incompatible_dose" if selected and not reliable else "not_administered",
                    quality_flag="drug_specific_unit_strict" if reliable else "dose_not_calculable",
                    evidence_ids=[item["canonical_administration_id"] for item in calculated] if reliable else (),
                )
            duration = _union_minutes(selected)
            timed = [item for item in selected if item.get("start_time") and item.get("end_time")]
            writer.emit(
                encounter_id, duration_def, duration, eligible=duration is not None,
                missing_reason="infusion_interval_unavailable", quality_flag="overlap_deduplicated" if duration is not None else "not_observed",
                evidence_ids=[item["canonical_administration_id"] for item in timed] if duration is not None else (),
            )

    reversal_definitions = {
        "neuromuscular_block_reversal_exposed": writer.define(
            "neuromuscular_block_reversal_exposed", domain="medication", value_type="boolean",
            sources=("medication_administrations_canonical",),
            algorithm="Administered sugammadex or neostigmine; atropine co-administration is retained as a separate combination feature.",
            eligibility="Reversal evidence or complete medication/chart sources.",
            missingness="NULL with uncertain sugammadex or neostigmine evidence or incomplete sources.",
        ),
        "sugammadex_exposed": writer.define(
            "sugammadex_exposed", domain="medication", value_type="boolean",
            sources=("medication_administrations_canonical",),
            algorithm="At least one administered sugammadex, sugammadex sodium, or Bridion record.",
            eligibility="Sugammadex evidence or complete medication/chart sources.",
            missingness="NULL with uncertain evidence or incomplete sources.",
        ),
        "sugammadex_total_dose_mg": writer.define(
            "sugammadex_total_dose_mg", domain="medication", value_type="numeric", unit="mg",
            sources=("medication_administrations_canonical",),
            algorithm="Sum compatible administered sugammadex doses in mg.",
            eligibility="Every administered sugammadex record has a compatible mass dose.",
            missingness="NULL when absent or any administered dose is not calculable.",
        ),
        "neostigmine_atropine_combination_exposed": writer.define(
            "neostigmine_atropine_combination_exposed", domain="medication", value_type="boolean",
            sources=("medication_administrations_canonical",),
            algorithm="Confirmed by explicit/shared evidence or administered neostigmine and atropine within 10 minutes.",
            eligibility="Combination evidence or complete medication/chart sources.",
            missingness="NULL for standalone or uncertain neostigmine and incomplete sources.",
        ),
        "neostigmine_total_dose_mg": writer.define(
            "neostigmine_total_dose_mg", domain="medication", value_type="numeric", unit="mg",
            sources=("medication_administrations_canonical",),
            algorithm="Sum compatible doses from administered neostigmine records, including expert-confirmed standalone use.",
            eligibility="Administered neostigmine with complete compatible doses.",
            missingness="NULL when neostigmine is absent or any administered dose is incomplete.",
        ),
        "atropine_reversal_total_dose_mg": writer.define(
            "atropine_reversal_total_dose_mg", domain="medication", value_type="numeric", unit="mg",
            sources=("medication_administrations_canonical",),
            algorithm="Sum compatible atropine doses linked to a confirmed neostigmine reversal combination.",
            eligibility="Confirmed combination with complete compatible atropine doses.",
            missingness="NULL when no confirmed combination or dose is incomplete.",
        ),
        "reversal_administration_phase": writer.define(
            "reversal_administration_phase", domain="medication", value_type="text",
            sources=("medication_administrations_canonical", "encounters"),
            algorithm="Documented timing relative to canonical procedure/PACU times; missing timing remains postoperative_phase_unknown.",
            eligibility="Confirmed reversal exposure.",
            missingness="NULL when reversal is not confirmed.",
        ),
    }
    for encounter_id in writer.encounter_ids:
        items = by_encounter.get(encounter_id, [])
        sug = [item for item in items if item["generic_name"] == "sugammadex" and item["administration_status"] == "administered"]
        neo = [item for item in items if item["generic_name"] == "neostigmine" and item["administration_status"] == "administered"]
        atr = [item for item in items if item["generic_name"] == "atropine" and item["administration_status"] == "administered"]
        combo = encounter_id in confirmed_combo
        evidence = [item["canonical_administration_id"] for item in [*sug, *neo, *atr]]
        uncertain = any(
            item["generic_name"] in {"sugammadex", "neostigmine", "atropine"} and item["administration_status"] == "uncertain"
            for item in items
        )
        if sug or neo:
            reversal_value: bool | None = True
        elif uncertain:
            reversal_value = None
        elif encounter_id in complete:
            reversal_value = False
        else:
            reversal_value = None
        fallback_evidence = source_evidence.get(encounter_id, [])[:2]
        writer.emit(
            encounter_id, reversal_definitions["neuromuscular_block_reversal_exposed"], reversal_value,
            eligible=reversal_value is not None, missing_reason="uncertain_or_source_incomplete",
            quality_flag="confirmed_reversal" if reversal_value else ("observed_negative" if reversal_value is False else "uncertain"),
            evidence_ids=evidence if reversal_value is True else (fallback_evidence if reversal_value is False else ()),
        )
        sug_value: bool | None = True if sug else (None if uncertain else (False if encounter_id in complete else None))
        writer.emit(
            encounter_id, reversal_definitions["sugammadex_exposed"], sug_value,
            eligible=sug_value is not None, missing_reason="uncertain_or_source_incomplete",
            quality_flag="administered_evidence" if sug_value else ("observed_negative" if sug_value is False else "uncertain"),
            evidence_ids=[item["canonical_administration_id"] for item in sug] if sug else (fallback_evidence if sug_value is False else ()),
        )
        sug_doses = [item for item in sug if item.get("canonical_dose_value") is not None]
        sug_reliable = bool(sug) and len(sug_doses) == len(sug)
        writer.emit(
            encounter_id, reversal_definitions["sugammadex_total_dose_mg"],
            sum(float(item["canonical_dose_value"]) for item in sug_doses) if sug_reliable else None,
            eligible=sug_reliable, missing_reason="absent_or_incomplete_dose",
            quality_flag="drug_specific_unit_strict" if sug_reliable else "dose_not_calculable",
            evidence_ids=[item["canonical_administration_id"] for item in sug_doses] if sug_reliable else (),
        )
        combo_value: bool | None = True if combo else (
            None if uncertain else (False if neo or encounter_id in complete else None)
        )
        writer.emit(
            encounter_id, reversal_definitions["neostigmine_atropine_combination_exposed"], combo_value,
            eligible=combo_value is not None, missing_reason="uncertain_atropine_or_source_incomplete",
            quality_flag="confirmed_combination" if combo else (
                "expert_confirmed_standalone_neostigmine" if neo and combo_value is False
                else ("observed_negative" if combo_value is False else "uncertain")
            ),
            evidence_ids=[item["canonical_administration_id"] for item in [*neo, *atr]] if combo else (
                [item["canonical_administration_id"] for item in neo]
                if neo and combo_value is False else (fallback_evidence if combo_value is False else ())
            ),
        )
        for feature_name, selected in (("neostigmine_total_dose_mg", neo), ("atropine_reversal_total_dose_mg", atr)):
            doses = [item for item in selected if item.get("canonical_dose_value") is not None]
            reliable = bool(selected) and len(doses) == len(selected) and (
                feature_name == "neostigmine_total_dose_mg" or combo
            )
            writer.emit(
                encounter_id, reversal_definitions[feature_name],
                sum(float(item["canonical_dose_value"]) for item in doses) if reliable else None,
                eligible=reliable, missing_reason=(
                    "no_administered_complete_neostigmine"
                    if feature_name == "neostigmine_total_dose_mg" else "no_confirmed_complete_combination"
                ),
                quality_flag=(
                    "administered_neostigmine_dose" if reliable and feature_name == "neostigmine_total_dose_mg"
                    else ("combination_linked_dose" if reliable else "not_calculable")
                ),
                evidence_ids=[item["canonical_administration_id"] for item in doses] if reliable else (),
            )
        reversal_rows = [*sug, *neo]
        phases = {str(item.get("administration_phase") or "postoperative_phase_unknown") for item in reversal_rows}
        phase = next(iter(phases)) if len(phases) == 1 else ("mixed" if phases else None)
        writer.emit(
            encounter_id, reversal_definitions["reversal_administration_phase"], phase,
            eligible=bool(reversal_rows), missing_reason="reversal_not_confirmed",
            quality_flag="documented_or_relative_phase" if phase and phase != "postoperative_phase_unknown" else "phase_unknown",
            evidence_ids=[item["canonical_administration_id"] for item in reversal_rows] if phase else (),
        )
    return {
        "medication_complete_source_encounter_count": len(complete),
        "confirmed_neostigmine_atropine_encounter_count": len(confirmed_combo),
        "standalone_neostigmine_record_count": len(standalone_neostigmine),
        "standby_only_vasopressor_encounter_count": len({
            encounter_id for encounter_id, items in by_encounter.items()
            if any(item["medication_class"] == "vasopressor_or_inotrope" and item["administration_status"] == "not_administered_standby" for item in items)
            and not any(item["medication_class"] == "vasopressor_or_inotrope" and item["administration_status"] == "administered" for item in items)
        }),
    }, standalone_neostigmine


def _event_records(connection: duckdb.DuckDBPyConnection) -> dict[str, list[dict[str, Any]]]:
    records: dict[str, list[dict[str, Any]]] = defaultdict(list)
    queries = (
        ("clinical_events", "clinical_event_id", "category"),
        ("anesthesia_timeline", "timeline_event_id", "event_type"),
    )
    for table, id_column, type_column in queries:
        cursor = connection.execute(f"""
          SELECT {id_column},encounter_id,{type_column},event_text,start_time,end_time,evidence_ids_json
          FROM {table} ORDER BY encounter_id,{id_column}
        """)
        for record_id, encounter_id, category, text, start, end, evidence_json in cursor.fetchall():
            records[str(encounter_id)].append({
                "id": str(record_id), "table": table, "category": str(category or ""),
                "text": str(text or ""), "start": start, "end": end,
                "evidence": _safe_json_array(evidence_json),
            })
    return records


def _is_venous_double_lumen(text: str) -> bool:
    value = text.lower()
    return bool(re.search(r"double[- ]lumen", value) and re.search(
        r"central|venous|vein|internal jugular|jugular|femoral|dialysis|catheter", value,
    ) and not re.search(r"endotracheal|endobronchial|bronchial|intubat|airway", value))


def _is_dlt(text: str) -> bool:
    value = text.lower()
    return bool(
        not _is_venous_double_lumen(value)
        and re.search(r"double[- ]lumen", value)
        and re.search(r"endotracheal|endobronchial|bronchial|intubat|airway", value)
    )


def _is_blocker(text: str) -> bool:
    return bool(re.search(r"bronch(?:ial|us)\s+blocker", text.lower()))


def _is_explicit_olv(text: str) -> bool:
    return bool(re.search(r"(?:one|single)[- ]lung\s+ventilation|one[- ]lung|single[- ]lung", text.lower()))


def _is_airway_record(text: str) -> bool:
    value = text.lower()
    return bool(re.search(r"intubat|endotracheal|endobronchial|laryngeal mask|extubat|airway", value))


def _is_placement(text: str) -> bool:
    value = text.lower()
    if re.search(r"adjust|reposition|fiberoptic.*check|confirm.*position", value):
        return False
    return bool(re.search(r"intubat|insert|placed|placement", value))


def _procedure_olv_contexts(connection: duckdb.DuckDBPyConnection) -> dict[str, dict[str, Any]]:
    texts: dict[str, list[str]] = defaultdict(list)
    evidence: dict[str, set[str]] = defaultdict(set)
    for encounter_id, value, evidence_json in connection.execute("""
      SELECT encounter_id,procedure_text,evidence_ids_json FROM procedures
      UNION ALL SELECT encounter_id,diagnosis_text,evidence_ids_json FROM diagnoses
      UNION ALL SELECT encounter_id,procedure_text,evidence_ids_json FROM perioperative_registry
      UNION ALL SELECT encounter_id,diagnosis_text,evidence_ids_json FROM perioperative_registry
    """).fetchall():
        key = str(encounter_id)
        if value:
            texts[key].append(str(value).lower())
        evidence[key].update(_safe_json_array(evidence_json))
    categories = {
        str(encounter_id): str(category or "unknown")
        for encounter_id, category in connection.execute(
            "SELECT encounter_id,procedure_category FROM encounter_features"
        ).fetchall()
    }
    output: dict[str, dict[str, Any]] = {}
    for encounter_id in set(categories) | set(texts):
        combined = " | ".join(texts.get(encounter_id, []))
        lung_context = bool(re.search(r"lung|pulmonary|lobect|segmentect|wedge|pneumon", combined))
        bilateral_word = bool(re.search(r"bilateral|both\s+(?:lungs?|sides?)", combined))
        left_right = bool(re.search(r"\bleft\b", combined) and re.search(r"\bright\b", combined))
        category = categories.get(encounter_id, "unknown")
        output[encounter_id] = {
            "procedure_category": category,
            "esophageal": category == "esophageal_procedure",
            "mediastinal": category == "mediastinal_procedure",
            "bilateral_lung": lung_context and (bilateral_word or left_right),
            "evidence_ids": sorted(evidence.get(encounter_id, set())),
        }
    return output


def _procedure_rule_olv_duration(
    procedure_duration_minutes: Any, *, procedure_category: str, has_dlt: bool,
) -> tuple[float | None, str | None, str | None]:
    if procedure_category == "esophageal_procedure":
        return 70.0, "estimated_esophageal_fixed_70min", None
    if procedure_category == "mediastinal_procedure":
        offset = 40.0
        method = "estimated_mediastinal_procedure_duration_minus_40min"
        missing_reason = "missing_procedure_duration_for_mediastinal_rule"
        invalid_reason = "invalid_mediastinal_procedure_duration_for_olv_rule"
    elif has_dlt:
        offset = 10.0
        method = "estimated_dlt_procedure_duration_minus_10min"
        missing_reason = "missing_procedure_duration_for_dlt_rule"
        invalid_reason = "invalid_dlt_procedure_duration_for_olv_rule"
    else:
        return None, None, None
    procedure_duration = _safe_float(procedure_duration_minutes)
    if procedure_duration is None:
        return None, "manual_review_required", missing_reason
    duration = procedure_duration - offset
    if duration <= 0 or duration > 1440:
        return None, "manual_review_required", invalid_reason
    return duration, method, None


def _build_olv_rows(connection: duckdb.DuckDBPyConnection) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    events = _event_records(connection)
    procedure_contexts = _procedure_olv_contexts(connection)
    block_roles, field_roles = _evidence_role_maps(connection)
    encounter_cursor = connection.execute("""
      SELECT encounter_id,encounter_date,procedure_start,procedure_end FROM encounters ORDER BY encounter_id
    """)
    encounter_rows = encounter_cursor.fetchall()
    rows: list[dict[str, Any]] = []
    metrics: dict[str, int] = defaultdict(int)
    for encounter_id_raw, encounter_date, procedure_start_raw, procedure_end_raw in encounter_rows:
        encounter_id = str(encounter_id_raw)
        source = events.get(encounter_id, [])
        explicit = [item for item in source if _is_explicit_olv(item["text"])]
        dlt = [item for item in source if _is_dlt(item["text"])]
        blocker = [item for item in source if _is_blocker(item["text"])]
        procedure_context = procedure_contexts.get(encounter_id, {})
        esophageal = bool(procedure_context.get("esophageal"))
        mediastinal = bool(procedure_context.get("mediastinal"))
        procedure_category = str(procedure_context.get("procedure_category") or "unknown")
        positive = bool(explicit or dlt or blocker or esophageal or mediastinal)
        airway = [item for item in source if _is_airway_record(item["text"]) and not _is_venous_double_lumen(item["text"])]
        recognizable_negative = False
        if not positive and airway:
            for item in airway:
                roles = _source_roles(item["evidence"], block_roles, field_roles)
                if set(roles) & _CHART_ROLES:
                    recognizable_negative = True
                    break
        exposure: bool | None = True if positive else (False if recognizable_negative else None)
        evidence_records = [*explicit, *dlt, *blocker] if positive else (airway if recognizable_negative else [])
        evidence_ids = sorted({evidence for item in evidence_records for evidence in item["evidence"]})
        if esophageal or mediastinal or dlt:
            evidence_ids = sorted(set(evidence_ids) | set(procedure_context.get("evidence_ids", [])))
        if positive and not evidence_ids:
            evidence_ids = [item["id"] for item in evidence_records]
        if esophageal:
            evidence_type = "esophageal_procedure_rule"
        elif mediastinal:
            evidence_type = "mediastinal_procedure_rule"
        elif explicit and (dlt or blocker):
            evidence_type = "explicit_olv_and_airway_device"
        elif explicit:
            evidence_type = "explicit_olv"
        elif dlt:
            evidence_type = "double_lumen_airway"
        elif blocker:
            evidence_type = "bronchial_blocker"
        elif recognizable_negative:
            evidence_type = "complete_airway_event_negative"
        else:
            evidence_type = None
        if dlt and blocker:
            device = "multiple_airway_devices"
        elif dlt:
            device = "double_lumen_endotracheal_tube"
        elif blocker:
            device = "bronchial_blocker"
        elif explicit:
            device = "device_not_specified"
        else:
            device = None

        review_reasons: list[str] = []
        start: datetime | None = None
        end: datetime | None = None
        method: str | None = None
        duration: float | None = None
        if positive:
            bilateral = bool(procedure_context.get("bilateral_lung"))
            if bilateral and not esophageal:
                review_reasons.append("bilateral_or_sequential_lung_procedure")

            explicit_intervals: list[tuple[datetime | None, datetime | None]] = []
            for item in explicit:
                explicit_intervals.append((
                    _context_datetime(item["start"], encounter_date),
                    _context_datetime(item["end"], encounter_date),
                ))
            complete_explicit = [(left, right) for left, right in explicit_intervals if left and right]
            distinct_complete = {
                (left.isoformat(), right.isoformat()) for left, right in complete_explicit
            }
            if len(distinct_complete) > 1 and not esophageal:
                review_reasons.append("multiple_explicit_olv_intervals")

            placement_rows = [item for item in [*dlt, *blocker] if _is_placement(item["text"])]
            placement_times = sorted({
                value for value in (
                    _context_datetime(item["start"], encounter_date) for item in placement_rows
                ) if value is not None
            })
            if (
                not esophageal and len(placement_times) > 1
                and (placement_times[-1] - placement_times[0]).total_seconds() > 300
            ):
                review_reasons.append("multiple_airway_placement_times_over_5min")

            explicit_start = next((left for left, _ in explicit_intervals if left), None)
            explicit_end = next((right for _, right in explicit_intervals if right), None)
            sop_start = placement_times[0] + timedelta(minutes=20) if placement_times else None
            procedure_end = _context_datetime(procedure_end_raw, encounter_date)
            sop_end = procedure_end - timedelta(minutes=30) if procedure_end else None
            _, _, procedure_duration = _ordered_interval(
                procedure_start_raw, procedure_end_raw, encounter_date,
            )
            if esophageal:
                duration, method, rule_problem = _procedure_rule_olv_duration(
                    procedure_duration, procedure_category=procedure_category, has_dlt=bool(dlt),
                )
                if rule_problem:
                    review_reasons.append(rule_problem)
            elif explicit_start and explicit_end:
                start, end, method = explicit_start, explicit_end, "explicit_interval"
            elif mediastinal or dlt:
                duration, method, rule_problem = _procedure_rule_olv_duration(
                    procedure_duration, procedure_category=procedure_category, has_dlt=bool(dlt),
                )
                if rule_problem:
                    review_reasons.append(rule_problem)
            elif explicit_start:
                start, end, method = explicit_start, sop_end, "explicit_start_sop_end"
            elif explicit_end:
                start, end, method = sop_start, explicit_end, "sop_start_explicit_end"
            else:
                start, end, method = sop_start, sop_end, "sop_estimated_interval"
            if method in {"explicit_start_sop_end", "sop_start_explicit_end", "sop_estimated_interval"}:
                if start is None:
                    review_reasons.append("missing_airway_or_explicit_start_time")
                if end is None:
                    review_reasons.append("missing_procedure_or_explicit_end_time")

        if duration is None and start and end:
            if end < start and start - end <= timedelta(days=1):
                end += timedelta(days=1)
            duration = (end - start).total_seconds() / 60.0
            if duration < 0 or duration > 1440:
                review_reasons.append("invalid_olv_interval")
                duration = None
        if review_reasons:
            start = None
            end = None
            duration = None
            method = "manual_review_required"
        review_status = "pending_manual_review" if review_reasons else "not_required"
        if exposure is None:
            review_status = "not_queued_source_incomplete"
        row = {
            "one_lung_ventilation_id": _id("OLV", encounter_id), "encounter_id": encounter_id,
            "exposure_status": exposure, "airway_device": device, "evidence_type": evidence_type,
            "start_time": start.isoformat() if start else None, "end_time": end.isoformat() if end else None,
            "duration_minutes": duration, "calculation_method": method, "review_status": review_status,
            "review_reason": ";".join(sorted(set(review_reasons))) if review_reasons else None,
            "evidence_ids": evidence_ids,
        }
        rows.append(row)
        metrics["positive" if exposure is True else "negative" if exposure is False else "null"] += 1
        if review_reasons:
            metrics["pending_review"] += 1
        if method:
            metrics[f"method_{method}"] += 1
    return rows, dict(metrics)


def _insert_olv_rows(connection: duckdb.DuckDBPyConnection, rows: Sequence[Mapping[str, Any]]) -> None:
    connection.executemany(
        "INSERT INTO one_lung_ventilation VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [(
            item["one_lung_ventilation_id"], item["encounter_id"], item["exposure_status"],
            item["airway_device"], item["evidence_type"], item["start_time"], item["end_time"],
            item["duration_minutes"], item["calculation_method"], item["review_status"],
            item["review_reason"], _json(item["evidence_ids"]), _now(),
        ) for item in rows],
    )


def _build_olv_features(writer: FeatureWriter, rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    by_encounter = {str(item["encounter_id"]): item for item in rows}
    definitions = {
        "one_lung_ventilation_exposed": writer.define(
            "one_lung_ventilation_exposed", domain="one_lung_ventilation", value_type="boolean",
            sources=("one_lung_ventilation", "clinical_events", "anesthesia_timeline"),
            algorithm="Explicit OLV, airway double-lumen tube, or bronchial blocker; venous double-lumen catheters are excluded.",
            eligibility="Positive airway/event evidence, a mediastinal or esophageal procedure category, or successful recognizable airway-event evidence supporting an observed negative.",
            missingness="NULL when chart/event evidence is incomplete.",
        ),
        "one_lung_ventilation_duration_minutes": writer.define(
            "one_lung_ventilation_duration_minutes", domain="one_lung_ventilation", value_type="numeric", unit="minutes",
            sources=("one_lung_ventilation", "encounters"),
            algorithm="Explicit complete interval preferred, except esophageal procedures fixed at 70 minutes; otherwise mediastinal duration equals procedure duration minus 40 minutes and other double-lumen-tube duration equals procedure duration minus 10 minutes. Remaining airway-only records use the documented SOP boundary rule.",
            eligibility="Positive OLV with a fixed esophageal rule, valid procedure-duration rule, or valid interval anchors.",
            missingness="NULL for bilateral cases, missing or invalid required procedure duration, invalid intervals, or no OLV.",
        ),
        "one_lung_ventilation_airway_device": writer.define(
            "one_lung_ventilation_airway_device", domain="one_lung_ventilation", value_type="text",
            sources=("one_lung_ventilation",), algorithm="Conservative airway-device classification from event evidence.",
            eligibility="Positive OLV evidence.", missingness="NULL when OLV is not supported or device is not documented.",
        ),
        "one_lung_ventilation_calculation_method": writer.define(
            "one_lung_ventilation_calculation_method", domain="one_lung_ventilation", value_type="text",
            sources=("one_lung_ventilation",), algorithm="Published provenance of documented, procedure-duration, fixed-duration, SOP, mixed, or review-required timing.",
            eligibility="Positive OLV evidence.", missingness="NULL when OLV is not supported.",
        ),
        "one_lung_ventilation_review_required": writer.define(
            "one_lung_ventilation_review_required", domain="one_lung_ventilation", value_type="boolean",
            sources=("one_lung_ventilation",), algorithm="True for bilateral procedures, conflicting evidence, or missing and invalid inputs required by an OLV timing rule.",
            eligibility="Positive OLV evidence.", missingness="NULL when OLV exposure is false or unknown.",
        ),
    }
    for encounter_id in writer.encounter_ids:
        item = by_encounter[encounter_id]
        evidence = item["evidence_ids"]
        exposure = item["exposure_status"]
        writer.emit(
            encounter_id, definitions["one_lung_ventilation_exposed"], exposure, eligible=exposure is not None,
            missing_reason="source_incomplete", quality_flag=item["review_status"], evidence_ids=evidence if exposure is not None else (),
        )
        writer.emit(
            encounter_id, definitions["one_lung_ventilation_duration_minutes"], item["duration_minutes"],
            eligible=item["duration_minutes"] is not None, missing_reason=item["review_reason"] or "not_observed",
            quality_flag=item["calculation_method"] or "not_observed", evidence_ids=evidence if item["duration_minutes"] is not None else (),
        )
        for name, key in (
            ("one_lung_ventilation_airway_device", "airway_device"),
            ("one_lung_ventilation_calculation_method", "calculation_method"),
        ):
            value = item[key] if exposure is True else None
            writer.emit(
                encounter_id, definitions[name], value, eligible=exposure is True,
                missing_reason="not_positive_or_not_documented", quality_flag=item["review_status"],
                evidence_ids=evidence if value is not None else (),
            )
        review_value = item["review_status"] == "pending_manual_review" if exposure is True else None
        writer.emit(
            encounter_id, definitions["one_lung_ventilation_review_required"], review_value,
            eligible=exposure is True, missing_reason="olv_not_positive", quality_flag=item["review_status"],
            evidence_ids=evidence if review_value is not None else (),
        )
    return {
        "olv_positive_encounter_count": sum(item["exposure_status"] is True for item in rows),
        "olv_negative_encounter_count": sum(item["exposure_status"] is False for item in rows),
        "olv_null_encounter_count": sum(item["exposure_status"] is None for item in rows),
        "olv_pending_review_count": sum(item["review_status"] == "pending_manual_review" for item in rows),
        "olv_duration_available_count": sum(item["duration_minutes"] is not None for item in rows),
    }


def _build_time_conflict_reviews(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    encounter_dates = {
        str(encounter_id): encounter_date
        for encounter_id, encounter_date in connection.execute("SELECT encounter_id,encounter_date FROM encounters").fetchall()
    }
    observations: dict[tuple[str, str], dict[str, list[tuple[Any, Any]]]] = defaultdict(lambda: defaultdict(list))
    for encounter_id, field, value, source_type, evidence_id in connection.execute("""
      SELECT encounter_id,field_name,value_text,source_type,evidence_id FROM field_observations
      WHERE field_name IN ('operating_room_entry','anesthesia_start','procedure_start','procedure_end',
                           'anesthesia_end','operating_room_exit','pacu_admission','pacu_discharge')
      ORDER BY encounter_id,field_name,observed_at
    """).fetchall():
        observations[(str(encounter_id), str(field))][str(source_type)].append((value, evidence_id))
    reviews: list[dict[str, Any]] = []
    for (encounter_id, field), sources in sorted(observations.items()):
        registry = sources.get("supplemental_registry", [])
        chart = sources.get("legacy_tapdw_1_0", [])
        if not registry or not chart:
            continue
        registry_value, registry_evidence = registry[-1]
        chart_value, chart_evidence = chart[-1]
        difference, _, _ = _nearest_difference(registry_value, chart_value, encounter_dates.get(encounter_id))
        if difference is None or difference <= 30.0:
            continue
        evidence = [item for item in (registry_evidence, chart_evidence) if item]
        reviews.append({
            "review_id": _id("REVIEW", "time_conflict", encounter_id, field), "encounter_id": encounter_id,
            "review_type": "time_conflict", "field_name": field, "canonical_administration_id": None,
            "current_value": str(registry_value), "registry_value": str(registry_value), "chart_value": str(chart_value),
            "difference_minutes": difference, "reason_code": "registry_chart_difference_over_30min",
            "provisional_action": "registry_provisional_pending_review", "resolution_status": "pending",
            "reviewer_decision": None, "custom_value": None, "source_evidence_ids": evidence,
        })
    return reviews


def _build_review_queue(
    connection: duckdb.DuckDBPyConnection,
    medications: Sequence[Mapping[str, Any]],
    olv_rows: Sequence[Mapping[str, Any]],
    standalone_neostigmine: set[str],
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    rows = _build_time_conflict_reviews(connection)
    for item in olv_rows:
        if item["review_status"] != "pending_manual_review":
            continue
        rows.append({
            "review_id": _id("REVIEW", "olv", item["encounter_id"]), "encounter_id": item["encounter_id"],
            "review_type": "one_lung_ventilation", "field_name": None, "canonical_administration_id": None,
            "current_value": _json({
                "exposure_status": item["exposure_status"], "airway_device": item["airway_device"],
                "evidence_type": item["evidence_type"], "calculation_method": item["calculation_method"],
            }),
            "registry_value": None, "chart_value": None, "difference_minutes": None,
            "reason_code": item["review_reason"], "provisional_action": "duration_null_pending_review",
            "resolution_status": "pending", "reviewer_decision": None, "custom_value": None,
            "source_evidence_ids": item["evidence_ids"],
        })
    for item in medications:
        reason = None
        if item["canonical_administration_id"] in standalone_neostigmine:
            reason = "standalone_neostigmine_not_counted_as_reversal"
        elif item["administration_status"] == "uncertain" and item["generic_name"] != "unknown":
            reason = "drug_name_without_administration_action_dose_rate_or_time"
        if reason is None:
            continue
        rows.append({
            "review_id": _id("REVIEW", "medication", item["canonical_administration_id"]),
            "encounter_id": item["encounter_id"], "review_type": "medication_uncertain", "field_name": None,
            "canonical_administration_id": item["canonical_administration_id"],
            "current_value": _json({
                "generic_name": item["generic_name"], "administration_status": item["administration_status"],
                "administration_phase": item["administration_phase"], "source_roles": item["source_roles"],
                "time": item["start_time"],
            }),
            "registry_value": None, "chart_value": None, "difference_minutes": None,
            "reason_code": reason, "provisional_action": "remain_uncertain_not_exposed",
            "resolution_status": "pending", "reviewer_decision": None, "custom_value": None,
            "source_evidence_ids": item["evidence_ids"],
        })
    counts: dict[str, int] = defaultdict(int)
    for item in rows:
        counts[item["review_type"]] += 1
    return rows, dict(counts)


def _insert_review_queue(connection: duckdb.DuckDBPyConnection, rows: Sequence[Mapping[str, Any]]) -> None:
    now = _now()
    connection.executemany(
        "INSERT INTO clinical_review_queue VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [(
            item["review_id"], item["encounter_id"], item["review_type"], item.get("field_name"),
            item.get("canonical_administration_id"), item.get("current_value"), item.get("registry_value"),
            item.get("chart_value"), item.get("difference_minutes"), item["reason_code"],
            item["provisional_action"], item["resolution_status"], item.get("reviewer_decision"),
            item.get("custom_value"), _json(item.get("source_evidence_ids", [])), now, now,
        ) for item in rows],
    )


def _replace_corrected_feature_domains(
    connection: duckdb.DuckDBPyConnection, writer: FeatureWriter, *, extra_feature_names: Sequence[str] = (),
) -> list[str]:
    selected = [
        (str(row[0]), str(row[1])) for row in connection.execute("""
          SELECT feature_definition_id,wide_column FROM feature_definitions
          WHERE domain IN ('medication','one_lung_ventilation')
        """).fetchall()
    ]
    if extra_feature_names:
        placeholders = ",".join("?" for _ in extra_feature_names)
        selected.extend((str(row[0]), str(row[1])) for row in connection.execute(
            f"SELECT feature_definition_id,wide_column FROM feature_definitions WHERE feature_name IN ({placeholders})",
            list(extra_feature_names),
        ).fetchall())
    selected = list(dict.fromkeys(selected))
    old_ids = [item[0] for item in selected]
    old_columns = [item[1] for item in selected]
    if old_ids:
        placeholders = ",".join("?" for _ in old_ids)
        connection.execute(f"DELETE FROM derived_features_long WHERE feature_definition_id IN ({placeholders})", old_ids)
        connection.execute(f"DELETE FROM feature_definitions WHERE feature_definition_id IN ({placeholders})", old_ids)
    connection.execute("DELETE FROM clinical_concept_codebook WHERE domain='medication'")
    _insert_feature_definitions(connection, writer)
    _insert_derived_rows(connection, writer)

    import pandas as pd

    new_columns = list(writer.definitions)
    frame = pd.DataFrame.from_records([
        [encounter_id, *[writer.wide[encounter_id].get(column) for column in new_columns]]
        for encounter_id in writer.encounter_ids
    ], columns=["encounter_id", *new_columns])
    for column in frame.columns:
        if str(frame[column].dtype).lower().startswith(("str", "string")):
            frame[column] = frame[column].astype(object)
    connection.register("_corrected_wide", frame)
    try:
        existing = [str(row[1]) for row in connection.execute("PRAGMA table_info('encounter_features')").fetchall()]
        keep = [column for column in existing if column not in set(old_columns) and column not in set(new_columns)]
        select_existing = ",".join(f'b."{column}"' for column in keep)
        select_new = ",".join(f'c."{column}"' for column in new_columns)
        connection.execute(f"""
          CREATE TABLE encounter_features_new AS
          SELECT {select_existing},{select_new}
          FROM encounter_features b LEFT JOIN _corrected_wide c USING(encounter_id)
          ORDER BY b.encounter_id
        """)
        connection.execute("DROP TABLE encounter_features")
        connection.execute("ALTER TABLE encounter_features_new RENAME TO encounter_features")
    finally:
        connection.unregister("_corrected_wide")
    return old_columns


def _correction_metrics(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    vaso = connection.execute("""
      SELECT count(*) FILTER (WHERE value_boolean IS TRUE),
             count(*) FILTER (WHERE value_boolean IS FALSE),
             count(*) FILTER (WHERE value_boolean IS NULL)
      FROM derived_features_long
      WHERE feature_name='medication_class_vasopressor_or_inotrope_exposed'
    """).fetchone()
    postoperative_block = connection.execute("""
      SELECT count(*) FILTER (WHERE value_boolean IS TRUE),
             count(*) FILTER (WHERE value_boolean IS FALSE),
             count(*) FILTER (WHERE value_boolean IS NULL)
      FROM derived_features_long
      WHERE feature_name='postoperative_nerve_block_analgesia'
    """).fetchone()
    post_extubation = connection.execute("""
      SELECT count(*) FILTER (WHERE value_numeric IS NOT NULL),
             count(*) FILTER (WHERE value_numeric IS NULL)
      FROM derived_features_long
      WHERE feature_name='post_extubation_pacu_stay_minutes'
    """).fetchone()
    return {
        **_database_feature_metrics(connection),
        "canonical_medication_row_count": int(connection.execute("SELECT count(*) FROM medication_administrations_canonical").fetchone()[0]),
        "medication_administered_row_count": int(connection.execute("SELECT count(*) FROM medication_administrations_canonical WHERE administration_status='administered'").fetchone()[0]),
        "medication_standby_row_count": int(connection.execute("SELECT count(*) FROM medication_administrations_canonical WHERE administration_status='not_administered_standby'").fetchone()[0]),
        "medication_uncertain_row_count": int(connection.execute("SELECT count(*) FROM medication_administrations_canonical WHERE administration_status='uncertain'").fetchone()[0]),
        "vasopressor_positive_encounter_count": int(vaso[0] or 0),
        "vasopressor_negative_encounter_count": int(vaso[1] or 0),
        "vasopressor_null_encounter_count": int(vaso[2] or 0),
        "postoperative_nerve_block_analgesia_positive_count": int(postoperative_block[0] or 0),
        "postoperative_nerve_block_analgesia_negative_count": int(postoperative_block[1] or 0),
        "postoperative_nerve_block_analgesia_null_count": int(postoperative_block[2] or 0),
        "post_extubation_pacu_stay_available_count": int(post_extubation[0] or 0),
        "post_extubation_pacu_stay_null_count": int(post_extubation[1] or 0),
        "olv_positive_encounter_count": int(connection.execute("SELECT count(*) FROM one_lung_ventilation WHERE exposure_status IS TRUE").fetchone()[0]),
        "olv_duration_available_count": int(connection.execute("SELECT count(*) FROM one_lung_ventilation WHERE duration_minutes IS NOT NULL").fetchone()[0]),
        "review_queue_count": int(connection.execute("SELECT count(*) FROM clinical_review_queue").fetchone()[0]),
        "time_conflict_review_count": int(connection.execute("SELECT count(*) FROM clinical_review_queue WHERE review_type='time_conflict'").fetchone()[0]),
        "olv_review_count": int(connection.execute("SELECT count(*) FROM clinical_review_queue WHERE review_type='one_lung_ventilation'").fetchone()[0]),
        "medication_review_count": int(connection.execute("SELECT count(*) FROM clinical_review_queue WHERE review_type='medication_uncertain'").fetchone()[0]),
    }


async def derive_clinical_corrections(
    *, base: str = RELEASE_ID, model: str = "deepseek-v4-flash", concurrency: int = 15,
    resume: bool = True,
) -> dict[str, Any]:
    if base != RELEASE_ID:
        raise RuntimeError("Clinical corrections are locked to the TAPDW-1.0 base release")
    if concurrency < 1 or concurrency > 15:
        raise RuntimeError("Clinical-correction model concurrency must be between 1 and 15")
    _, base_database, base_manifest = _base_release_paths(base)
    if int(base_manifest.get("build_revision", 0)) not in {3, 4}:
        raise RuntimeError("Clinical corrections require TAPDW 1.0 build revision 3 or 4")
    base_sha = sha256_file(base_database)
    staging_database = STAGING_DIR / DATABASE_FILE
    if resume and CHECKPOINT_PATH.exists() and staging_database.exists():
        checkpoint = json.loads(CHECKPOINT_PATH.read_text(encoding="utf-8-sig"))
        if checkpoint.get("base_database_sha256") == base_sha:
            connection = duckdb.connect(str(staging_database), read_only=True)
            try:
                metrics = _correction_metrics(connection)
            finally:
                connection.close()
            return {
                "status": "resumed", "build_revision": BUILD_REVISION, "model": model,
                "global_concurrency": concurrency, "staging_database": str(staging_database), **metrics,
            }
    _safe_build_remove(STAGING_DIR)
    STAGING_DIR.mkdir(parents=True)
    shutil.copy2(base_database, staging_database)
    connection = duckdb.connect(str(staging_database))
    try:
        base_digests = _base_table_digests(connection)
        _create_correction_tables(connection)
        medications, medication_metrics = _canonicalize_medications(connection)
        _insert_canonical_medications(connection, medications)
        olv_rows, olv_rule_metrics = _build_olv_rows(connection)
        _insert_olv_rows(connection, olv_rows)

        encounters = [
            (str(row[0]), str(row[1]) if row[1] is not None else None)
            for row in connection.execute("SELECT encounter_id,patient_id FROM encounters ORDER BY encounter_id").fetchall()
        ]
        writer = FeatureWriter(encounters)
        codebook_rows: list[tuple[Any, ...]] = []
        medication_feature_metrics, standalone_neostigmine = _build_medication_feature_rows(
            connection, writer, medications, codebook_rows,
        )
        postoperative_block_metrics = _build_postoperative_nerve_block_feature(connection, writer, medications)
        post_extubation_metrics = _build_post_extubation_pacu_feature(connection, writer)
        olv_feature_metrics = _build_olv_features(writer, olv_rows)
        old_medication_columns = _replace_corrected_feature_domains(
            connection, writer, extra_feature_names=_CORRECTED_EXTRA_FEATURE_NAMES,
        )
        codebook_rows = _deduplicate_codebook(codebook_rows)
        if codebook_rows:
            connection.executemany("INSERT INTO clinical_concept_codebook VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", codebook_rows)

        review_rows, review_counts = _build_review_queue(connection, medications, olv_rows, standalone_neostigmine)
        _insert_review_queue(connection, review_rows)
        connection.execute("CHECKPOINT")
        metrics = _correction_metrics(connection)
        final_digests = _base_table_digests(connection)
        if final_digests != base_digests:
            raise RuntimeError("One or more of the 24 source/base tables changed during clinical correction derivation")
    finally:
        connection.close()
    checkpoint = {
        "database_name": DATABASE_NAME, "version": VERSION, "build_revision": BUILD_REVISION,
        "correction_set": CORRECTION_SET, "model": model, "global_concurrency": concurrency,
        "base_database_sha256": base_sha, "base_build_revision": base_manifest.get("build_revision"),
        "base_table_digests": base_digests, "old_medication_feature_columns": old_medication_columns,
        "component_metrics": {
            **medication_metrics, **medication_feature_metrics, **postoperative_block_metrics,
            **post_extubation_metrics,
            **olv_rule_metrics, **olv_feature_metrics,
            "review_counts": review_counts,
        },
        "llm_audit": [],
        "llm_policy": "No unconstrained semantic promotion was performed. Deterministic mappings were sufficient; uncertain administrations remain pending human review.",
        "metrics": metrics, "completed_at": _now(),
    }
    atomic_write_json(CHECKPOINT_PATH, checkpoint)
    return {
        "status": "completed", "build_revision": BUILD_REVISION, "model": model,
        "global_concurrency": concurrency, "staging_database": str(staging_database),
        "component_metrics": checkpoint["component_metrics"], **metrics,
    }


def _write_correction_reports(
    connection: duckdb.DuckDBPyConnection, reports_dir: Path, checkpoint: Mapping[str, Any],
) -> list[dict[str, str]]:
    reports_dir.mkdir(parents=True, exist_ok=True)
    queries = {
        "medication_administration_status.csv": """
          SELECT administration_status,source_priority,count(*) AS canonical_rows,
                 count(DISTINCT encounter_id) AS encounter_count
          FROM medication_administrations_canonical GROUP BY 1,2 ORDER BY 1,2
        """,
        "medication_unit_and_dose_method.csv": """
          SELECT generic_name,canonical_dose_unit,dose_method,count(*) AS canonical_rows,
                 count(*) FILTER (WHERE canonical_dose_value IS NOT NULL) AS dose_available_rows
          FROM medication_administrations_canonical GROUP BY 1,2,3 ORDER BY 1,2,3
        """,
        "one_lung_ventilation_summary.csv": """
          SELECT coalesce(cast(exposure_status AS VARCHAR),'null') AS exposure_status,
                 coalesce(calculation_method,'none') AS calculation_method,review_status,
                 count(*) AS encounter_count,count(*) FILTER (WHERE duration_minutes IS NOT NULL) AS duration_available_count
          FROM one_lung_ventilation GROUP BY 1,2,3 ORDER BY 1,2,3
        """,
        "post_extubation_pacu_stay_summary.csv": """
          SELECT quality_flag,missing_reason,count(*) AS encounter_count,
                 count(value_numeric) AS duration_available_count,
                 round(min(value_numeric),3) AS minimum_minutes,
                 round(median(value_numeric),3) AS median_minutes,
                 round(max(value_numeric),3) AS maximum_minutes
          FROM derived_features_long
          WHERE feature_name='post_extubation_pacu_stay_minutes'
          GROUP BY 1,2 ORDER BY 1,2
        """,
        "clinical_review_queue_summary.csv": """
          SELECT review_type,reason_code,resolution_status,count(*) AS review_count
          FROM clinical_review_queue GROUP BY 1,2,3 ORDER BY 1,2,3
        """,
        "time_conflicts_over_30min.csv": """
          SELECT encounter_id,field_name,round(difference_minutes,3) AS difference_minutes,
                 provisional_action,resolution_status,review_id
          FROM clinical_review_queue WHERE review_type='time_conflict'
          ORDER BY difference_minutes DESC,encounter_id,field_name
        """,
    }
    for filename, query in queries.items():
        cursor = connection.execute(query)
        columns = [item[0] for item in cursor.description]
        data = [dict(zip(columns, row)) for row in cursor.fetchall()]
        write_csv(reports_dir / filename, columns, data)
    atomic_write_json(reports_dir / "clinical_corrections_audit.json", {
        "correction_set": CORRECTION_SET, "build_revision": BUILD_REVISION,
        "model": checkpoint.get("model"), "global_concurrency": checkpoint.get("global_concurrency"),
        "component_metrics": checkpoint.get("component_metrics", {}), "metrics": checkpoint.get("metrics", {}),
        "time_conflict_policy": "Supplemental registry remains canonical provisionally when the chart differs by more than 30 minutes.",
        "olv_policy": "Esophageal procedures use a fixed 70-minute estimate. Complete documented intervals otherwise take precedence; mediastinal procedures use procedure duration minus 40 minutes, other double-lumen-tube cases use procedure duration minus 10 minutes, and remaining airway-only records use the documented SOP rule.",
        "medication_policy": "Standby mentions are not administrations; mass totals require drug-specific compatible units.",
        "post_extubation_pacu_policy": "PACU discharge minus explicit actual extubation time; extubation orders and anesthesia-end proxies are excluded.",
    })
    return [
        {"relative_path": path.relative_to(reports_dir.parent).as_posix(), "sha256": sha256_file(path)}
        for path in sorted(reports_dir.glob("*")) if path.is_file()
    ]


def _correction_public_text_findings(connection: duckdb.DuckDBPyConnection, pattern: str) -> list[str]:
    findings: list[str] = []
    for table in (*FEATURE_TABLES, *CORRECTION_TABLES):
        for _, column, kind, *_ in connection.execute(f"PRAGMA table_info('{table}')").fetchall():
            if str(kind).upper() not in {"VARCHAR", "JSON"}:
                continue
            count = int(connection.execute(
                f'SELECT count(*) FROM "{table}" WHERE regexp_matches(cast("{column}" AS VARCHAR), ?)', [pattern],
            ).fetchone()[0])
            if count:
                findings.append(f"{table}.{column}:{count}")
    return findings


def validate_clinical_corrections(
    *, strict: bool = False, release_dir: Path | None = None, expected_revision: int | None = None,
) -> dict[str, Any]:
    target = release_dir or (RELEASE_ROOT / RELEASE_ID)
    checkpoint_path = target / "clinical_corrections_build.json"
    manifest_path = target / "release_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig")) if manifest_path.exists() else {}
    resolved_expected_revision = int(
        expected_revision if expected_revision is not None else manifest.get("build_revision", BUILD_REVISION)
    )
    if checkpoint_path.exists():
        checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8-sig"))
    elif manifest.get("clinical_corrections_build"):
        checkpoint = manifest["clinical_corrections_build"]
    else:
        raise RuntimeError(f"Clinical-correction checkpoint not found in {target}")
    database = target / str(manifest.get("database_file", DATABASE_FILE))
    if not database.exists():
        raise RuntimeError(f"Clinical-correction database not found: {database}")
    connection = duckdb.connect(str(database), read_only=True)
    checks: list[dict[str, Any]] = []

    def add(name: str, observed: Any, expected: Any, passed: bool) -> None:
        checks.append({"check": name, "passed": bool(passed), "observed": observed, "expected": expected})

    try:
        tables = {row[0] for row in connection.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
        ).fetchall()}
        add("required_tables", sorted(tables), sorted(RELEASE_TABLES), tables == set(RELEASE_TABLES))
        for table, expected in (
            ("source_files", 7614), ("patients", 1676), ("encounters", 1775),
            ("vitals_long", 1490806), ("encounter_features", 1775), ("one_lung_ventilation", 1775),
        ):
            observed = int(connection.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0])
            add(f"row_count:{table}", observed, expected, observed == expected)
        monitor_points = int(connection.execute(
            "SELECT count(DISTINCT source_file_id || ':' || cast(sequence_number AS VARCHAR)) FROM vitals_long"
        ).fetchone()[0])
        add("monitor_timepoints", monitor_points, 73902, monitor_points == 73902)
        changed = [
            table for table, digest in _base_table_digests(connection).items()
            if digest != checkpoint.get("base_table_digests", {}).get(table)
        ]
        add("base_24_tables_unchanged", changed, [], not changed)
        olv_unique = connection.execute("SELECT count(*),count(DISTINCT encounter_id) FROM one_lung_ventilation").fetchone()
        add("olv_one_row_per_encounter", [int(x) for x in olv_unique], [1775, 1775], olv_unique[0] == olv_unique[1] == 1775)
        med_unique = int(connection.execute("""
          SELECT count(*) FROM (
            SELECT canonical_administration_id,count(*) n FROM medication_administrations_canonical GROUP BY 1 HAVING n>1
          )
        """).fetchone()[0])
        add("canonical_medication_primary_key", med_unique, 0, med_unique == 0)
        invalid_status = int(connection.execute("""
          SELECT count(*) FROM medication_administrations_canonical
          WHERE administration_status NOT IN ('administered','not_administered_standby','uncertain')
        """).fetchone()[0])
        add("administration_status_domain", invalid_status, 0, invalid_status == 0)
        volume_mass = int(connection.execute("""
          SELECT count(*) FROM medication_administrations_canonical
          WHERE lower(coalesce(original_dose_unit,'')) IN ('ml','mls')
            AND canonical_dose_value IS NOT NULL AND dose_method='explicit'
        """).fetchone()[0])
        add("volume_not_directly_converted_to_mass", volume_mass, 0, volume_mass == 0)
        invalid_units = int(connection.execute("""
          SELECT count(*) FROM medication_administrations_canonical
          WHERE canonical_dose_value IS NOT NULL AND canonical_dose_unit NOT IN ('mg','ug')
        """).fetchone()[0])
        add("canonical_mass_units", invalid_units, 0, invalid_units == 0)
        opioid_units = int(connection.execute("""
          SELECT count(*) FROM medication_administrations_canonical
          WHERE generic_name IN ('sufentanil','fentanyl','remifentanil','dexmedetomidine')
            AND canonical_dose_value IS NOT NULL AND canonical_dose_unit<>'ug'
        """).fetchone()[0])
        add("microgram_drug_units", opioid_units, 0, opioid_units == 0)
        standby_positive = int(connection.execute("""
          WITH vaso AS (
            SELECT encounter_id,
                   count(*) FILTER (WHERE administration_status='administered') administered,
                   count(*) FILTER (WHERE administration_status='not_administered_standby') standby
            FROM medication_administrations_canonical
            WHERE medication_class='vasopressor_or_inotrope' GROUP BY 1
          )
          SELECT count(*) FROM vaso v JOIN encounter_features e USING(encounter_id)
          WHERE v.administered=0 AND v.standby>0 AND e.medication_class_vasopressor_or_inotrope_exposed IS TRUE
        """).fetchone()[0])
        add("standby_only_vasopressor_not_exposed", standby_positive, 0, standby_positive == 0)
        standby_corrected = int(connection.execute("""
          WITH vaso AS (
            SELECT encounter_id,
                   count(*) FILTER (WHERE administration_status='administered') administered,
                   count(*) FILTER (WHERE administration_status='not_administered_standby') standby
            FROM medication_administrations_canonical
            WHERE medication_class='vasopressor_or_inotrope' GROUP BY 1
          )
          SELECT count(*) FROM vaso v JOIN encounter_features e USING(encounter_id)
          WHERE v.administered=0 AND v.standby>0 AND e.medication_class_vasopressor_or_inotrope_exposed IS FALSE
        """).fetchone()[0])
        add("standby_only_vasopressor_corrections", standby_corrected, ">=26", standby_corrected >= 26)
        block_feature_columns = {
            str(row[1]) for row in connection.execute("PRAGMA table_info('encounter_features')").fetchall()
        }
        add(
            "postoperative_nerve_block_feature_present",
            _POSTOPERATIVE_NERVE_BLOCK_FEATURE in block_feature_columns,
            True,
            _POSTOPERATIVE_NERVE_BLOCK_FEATURE in block_feature_columns,
        )
        missed_block_triggers = int(connection.execute("""
          WITH triggers AS (
            SELECT encounter_id FROM medication_administrations_canonical
            WHERE medication_class='local_anesthetic' AND administration_status='administered'
              AND administration_phase='intraoperative'
            UNION
            SELECT encounter_id FROM procedures
            WHERE regexp_matches(lower(coalesce(procedure_text,'')),
              '(^|[^a-z])(nerve|neural)[ -]+(block|blockade|blocking)([^a-z]|$)')
            UNION
            SELECT encounter_id FROM perioperative_registry
            WHERE regexp_matches(lower(coalesce(procedure_text,'')),
              '(^|[^a-z])(nerve|neural)[ -]+(block|blockade|blocking)([^a-z]|$)')
          )
          SELECT count(*) FROM triggers t JOIN encounter_features e USING(encounter_id)
          WHERE e.postoperative_nerve_block_analgesia IS NOT TRUE
        """).fetchone()[0])
        add("postoperative_nerve_block_positive_triggers", missed_block_triggers, 0, missed_block_triggers == 0)
        unsupported_block_positives = int(connection.execute("""
          SELECT count(*) FROM encounter_features e
          WHERE e.postoperative_nerve_block_analgesia IS TRUE
            AND NOT EXISTS (
              SELECT 1 FROM medication_administrations_canonical m
              WHERE m.encounter_id=e.encounter_id AND m.medication_class='local_anesthetic'
                AND m.administration_status='administered' AND m.administration_phase='intraoperative'
            )
            AND NOT EXISTS (
              SELECT 1 FROM procedures p WHERE p.encounter_id=e.encounter_id
                AND regexp_matches(lower(coalesce(p.procedure_text,'')),
                  '(^|[^a-z])(nerve|neural)[ -]+(block|blockade|blocking)([^a-z]|$)')
            )
            AND NOT EXISTS (
              SELECT 1 FROM perioperative_registry p WHERE p.encounter_id=e.encounter_id
                AND regexp_matches(lower(coalesce(p.procedure_text,'')),
                  '(^|[^a-z])(nerve|neural)[ -]+(block|blockade|blocking)([^a-z]|$)')
            )
        """).fetchone()[0])
        add("postoperative_nerve_block_no_unsupported_positive", unsupported_block_positives, 0, unsupported_block_positives == 0)
        add(
            "post_extubation_pacu_stay_feature_present",
            _POST_EXTUBATION_PACU_STAY_FEATURE in block_feature_columns,
            True,
            _POST_EXTUBATION_PACU_STAY_FEATURE in block_feature_columns,
        )
        invalid_post_extubation_duration = int(connection.execute("""
          SELECT count(*) FROM derived_features_long
          WHERE feature_name='post_extubation_pacu_stay_minutes'
            AND value_numeric IS NOT NULL
            AND (value_numeric<0 OR value_numeric>1440 OR unit<>'minutes')
        """).fetchone()[0])
        add("post_extubation_pacu_stay_range", invalid_post_extubation_duration, 0, invalid_post_extubation_duration == 0)
        unsupported_post_extubation_duration = int(connection.execute("""
          SELECT count(*) FROM derived_features_long d
          WHERE d.feature_name='post_extubation_pacu_stay_minutes' AND d.value_numeric IS NOT NULL
            AND (
              NOT EXISTS (
                SELECT 1 FROM (
                  SELECT encounter_id,event_text,start_time FROM clinical_events
                  UNION ALL
                  SELECT encounter_id,event_text,start_time FROM anesthesia_timeline
                ) x
                WHERE x.encounter_id=d.encounter_id AND x.start_time IS NOT NULL
                  AND regexp_matches(lower(coalesce(x.event_text,'')),
                    'extubat|endotracheal tube removed|tracheal tube removed')
                  AND NOT regexp_matches(lower(coalesce(x.event_text,'')),
                    '(order|ordered|plan|planned|prepare|prepared|request|requested).{0,30}extubat')
              )
              OR NOT EXISTS (
                SELECT 1 FROM encounters e
                WHERE e.encounter_id=d.encounter_id AND e.pacu_discharge IS NOT NULL
              )
            )
        """).fetchone()[0])
        add(
            "post_extubation_pacu_stay_requires_explicit_sources",
            unsupported_post_extubation_duration,
            0,
            unsupported_post_extubation_duration == 0,
        )
        reviewed_standalone_neostigmine = int(connection.execute("""
          SELECT count(*) FROM clinical_review_queue
          WHERE reason_code='standalone_neostigmine_not_counted_as_reversal'
            AND reviewer_decision='confirm_administered' AND resolution_status='resolved'
        """).fetchone()[0])
        add(
            "standalone_neostigmine_expert_decisions",
            reviewed_standalone_neostigmine,
            7,
            reviewed_standalone_neostigmine == 7,
        )
        standalone_neostigmine_missed = int(connection.execute("""
          SELECT count(*) FROM clinical_review_queue q JOIN encounter_features e USING(encounter_id)
          WHERE q.reason_code='standalone_neostigmine_not_counted_as_reversal'
            AND q.reviewer_decision='confirm_administered'
            AND e.neuromuscular_block_reversal_exposed IS NOT TRUE
        """).fetchone()[0])
        add(
            "standalone_neostigmine_counts_as_reversal",
            standalone_neostigmine_missed,
            0,
            standalone_neostigmine_missed == 0,
        )
        venous_olv = int(connection.execute("""
          SELECT count(*) FROM one_lung_ventilation o
          WHERE exposure_status IS TRUE AND evidence_type='double_lumen_airway'
            AND airway_device IS NULL
        """).fetchone()[0])
        add("venous_double_lumen_excluded", venous_olv, 0, venous_olv == 0)
        mediastinal_not_positive = int(connection.execute("""
          SELECT count(*) FROM one_lung_ventilation o JOIN encounter_features f USING(encounter_id)
          WHERE f.procedure_category='mediastinal_procedure' AND o.exposure_status IS NOT TRUE
        """).fetchone()[0])
        add("mediastinal_procedures_are_olv_positive", mediastinal_not_positive, 0, mediastinal_not_positive == 0)
        esophageal_rule_failures = int(connection.execute("""
          SELECT count(*) FROM one_lung_ventilation o JOIN encounter_features f USING(encounter_id)
          WHERE f.procedure_category='esophageal_procedure'
            AND (o.exposure_status IS NOT TRUE OR o.duration_minutes<>70
                 OR o.calculation_method<>'estimated_esophageal_fixed_70min')
        """).fetchone()[0])
        add("esophageal_olv_fixed_70min", esophageal_rule_failures, 0, esophageal_rule_failures == 0)
        mediastinal_rule_failures = int(connection.execute("""
          SELECT count(*) FROM one_lung_ventilation o JOIN encounter_features f USING(encounter_id)
          WHERE o.calculation_method='estimated_mediastinal_procedure_duration_minus_40min'
            AND abs(o.duration_minutes-(f.procedure_duration_minutes-40))>0.000001
        """).fetchone()[0])
        add("mediastinal_olv_duration_rule", mediastinal_rule_failures, 0, mediastinal_rule_failures == 0)
        dlt_rule_failures = int(connection.execute("""
          SELECT count(*) FROM one_lung_ventilation o JOIN encounter_features f USING(encounter_id)
          WHERE o.calculation_method='estimated_dlt_procedure_duration_minus_10min'
            AND abs(o.duration_minutes-(f.procedure_duration_minutes-10))>0.000001
        """).fetchone()[0])
        add("double_lumen_olv_duration_rule", dlt_rule_failures, 0, dlt_rule_failures == 0)
        procedure_rule_without_evidence = int(connection.execute("""
          SELECT count(*) FROM one_lung_ventilation
          WHERE calculation_method IN ('estimated_esophageal_fixed_70min',
                                       'estimated_mediastinal_procedure_duration_minus_40min',
                                       'estimated_dlt_procedure_duration_minus_10min')
            AND json_array_length(evidence_ids_json)=0
        """).fetchone()[0])
        add("procedure_rule_olv_has_evidence", procedure_rule_without_evidence, 0, procedure_rule_without_evidence == 0)
        special_duration = int(connection.execute("""
          SELECT count(*) FROM one_lung_ventilation
          WHERE review_status='pending_manual_review' AND duration_minutes IS NOT NULL
        """).fetchone()[0])
        add("olv_review_duration_is_null", special_duration, 0, special_duration == 0)
        invalid_olv = int(connection.execute("""
          SELECT count(*) FROM one_lung_ventilation WHERE duration_minutes<0 OR duration_minutes>1440
        """).fetchone()[0])
        add("olv_duration_range", invalid_olv, 0, invalid_olv == 0)
        conflicts_at_threshold = int(connection.execute("""
          SELECT count(*) FROM clinical_review_queue
          WHERE review_type='time_conflict' AND difference_minutes<=30
        """).fetchone()[0])
        add("time_conflict_threshold", conflicts_at_threshold, 0, conflicts_at_threshold == 0)
        wrong_time_policy = int(connection.execute("""
          SELECT count(*) FROM clinical_review_queue
          WHERE review_type='time_conflict' AND provisional_action<>'registry_provisional_pending_review'
        """).fetchone()[0])
        add("registry_provisional_priority", wrong_time_policy, 0, wrong_time_policy == 0)
        wide_total, wide_distinct = connection.execute(
            "SELECT count(*),count(DISTINCT encounter_id) FROM encounter_features"
        ).fetchone()
        add("encounter_features_unique", [int(wide_total), int(wide_distinct)], [1775, 1775], wide_total == wide_distinct == 1775)
        duplicate_long = int(connection.execute("""
          SELECT count(*) FROM (
            SELECT encounter_id,feature_definition_id,window_name,count(*) n
            FROM derived_features_long GROUP BY 1,2,3 HAVING n>1
          )
        """).fetchone()[0])
        add("derived_feature_uniqueness", duplicate_long, 0, duplicate_long == 0)
        nonnull_without_evidence = int(connection.execute("""
          SELECT count(*) FROM derived_features_long
          WHERE (value_numeric IS NOT NULL OR value_boolean IS NOT NULL OR value_text IS NOT NULL)
            AND (evidence_ids_json IS NULL OR json_array_length(evidence_ids_json)=0)
        """).fetchone()[0])
        add("nonnull_values_have_evidence", nonnull_without_evidence, 0, nonnull_without_evidence == 0)
        han_pattern = f"[{chr(0x3400)}-{chr(0x4DBF)}{chr(0x4E00)}-{chr(0x9FFF)}{chr(0xF900)}-{chr(0xFAFF)}]"
        han = _correction_public_text_findings(connection, han_pattern)
        add("english_only_public_layers", han, [], not han)
        secrets = _correction_public_text_findings(connection, "sk-[A-Za-z0-9_-]{8,}")
        add("api_key_absent", secrets, [], not secrets)
        paths = _correction_public_text_findings(connection, "(^|[^A-Za-z])[A-Za-z]:[\\\\/]")
        add("absolute_paths_absent", paths, [], not paths)
        identity_columns = [
            f"{table}.{row[1]}" for table in CORRECTION_TABLES
            for row in connection.execute(f"PRAGMA table_info('{table}')").fetchall()
            if str(row[1]).lower() in {"patient_name", "hospital_number", "medical_record_number", "real_date"}
        ]
        add("identity_columns_absent", identity_columns, [], not identity_columns)
    finally:
        connection.close()

    if manifest:
        hash_failures: list[str] = []
        bom_failures: list[str] = []
        for table in manifest.get("tables", []):
            parquet = target / table["parquet_relative_path"]
            csv_path = target / table["csv_relative_path"]
            if not parquet.exists() or not csv_path.exists():
                hash_failures.append(f"{table['table_name']}:missing")
                continue
            if _sha256_tree(parquet.parent) != table["parquet_sha256"]:
                hash_failures.append(f"{table['table_name']}:parquet")
            if sha256_file(csv_path) != table["csv_sha256"]:
                hash_failures.append(f"{table['table_name']}:csv")
            if not _csv_has_bom(csv_path):
                bom_failures.append(table["table_name"])
        add("export_hashes", hash_failures, [], not hash_failures)
        add("csv_utf8_bom", bom_failures, [], not bom_failures)
        report_failures = [
            item["relative_path"] for item in manifest.get("reports", [])
            if not (target / item["relative_path"]).exists()
            or sha256_file(target / item["relative_path"]) != item["sha256"]
        ]
        add("report_hashes", report_failures, [], not report_failures)
        database_hash = sha256_file(database)
        add("database_hash", database_hash, manifest.get("database_sha256"), database_hash == manifest.get("database_sha256"))
        add(
            "build_revision", manifest.get("build_revision"), resolved_expected_revision,
            manifest.get("build_revision") == resolved_expected_revision,
        )
    failed = [item for item in checks if not item["passed"]]
    return {
        "release_id": RELEASE_ID, "version": VERSION, "build_revision": resolved_expected_revision,
        "correction_set": CORRECTION_SET, "validated_at": _now(), "strict": bool(strict),
        "passed": not failed, "checks": checks, "failed_checks": failed,
    }


def apply_clinical_corrections(*, base: str = RELEASE_ID, overwrite: bool = False) -> dict[str, Any]:
    if base != RELEASE_ID:
        raise RuntimeError("Clinical correction application is locked to TAPDW-1.0")
    if not overwrite:
        raise RuntimeError("In-place TAPDW 1.0 replacement requires --overwrite")
    if not CHECKPOINT_PATH.exists() or not (STAGING_DIR / DATABASE_FILE).exists():
        raise RuntimeError("Run derive-clinical-corrections before apply-clinical-corrections")
    current_dir, current_database, current_manifest = _base_release_paths(base)
    previous_database_sha256 = sha256_file(current_database)
    checkpoint = json.loads(CHECKPOINT_PATH.read_text(encoding="utf-8-sig"))
    if checkpoint.get("base_database_sha256") != previous_database_sha256:
        raise RuntimeError("The TAPDW 1.0 base changed after correction derivation; rerun derivation")
    staging_validation = validate_clinical_corrections(strict=True, release_dir=STAGING_DIR)
    if not staging_validation["passed"]:
        raise RuntimeError("Clinical-correction staging failed: " + ", ".join(
            item["check"] for item in staging_validation["failed_checks"]
        ))
    _safe_build_remove(BUILD_DIR)
    _safe_build_remove(ROLLBACK_DIR)
    shutil.copytree(current_dir, BUILD_DIR)
    build_database = BUILD_DIR / DATABASE_FILE
    shutil.copy2(STAGING_DIR / DATABASE_FILE, build_database)
    shutil.copy2(CHECKPOINT_PATH, BUILD_DIR / "clinical_corrections_build.json")
    connection = duckdb.connect(str(build_database))
    try:
        updated_table_manifest = [
            _export_feature_table(connection, BUILD_DIR, table)
            for table in (*FEATURE_TABLES, *CORRECTION_TABLES)
        ]
        connection.execute("CHECKPOINT")
        metrics = _correction_metrics(connection)
        _write_feature_reports(connection, BUILD_DIR / "reports", checkpoint)
        report_manifest = _write_correction_reports(connection, BUILD_DIR / "reports", checkpoint)
    finally:
        connection.close()
    database_sha256 = sha256_file(build_database)
    quality_path = BUILD_DIR / "quality_report.json"
    quality = json.loads(quality_path.read_text(encoding="utf-8-sig")) if quality_path.exists() else {}
    quality.update({
        "database_name": DATABASE_NAME, "database_acronym": DATABASE_ACRONYM, "version": VERSION,
        "build_revision": BUILD_REVISION, "correction_set": CORRECTION_SET, "created_at": _now(),
        "clinical_correction_metrics": metrics,
        "clinical_correction_component_metrics": checkpoint.get("component_metrics", {}),
        "manual_review_allowed": True,
    })
    atomic_write_json(quality_path, quality)
    base_table_manifest = [
        item for item in current_manifest.get("tables", []) if item.get("table_name") in BASE_RELEASE_TABLES
    ]
    manifest = dict(current_manifest)
    manifest.update({
        "database_name": DATABASE_NAME, "database_acronym": DATABASE_ACRONYM, "version": VERSION,
        "build_revision": BUILD_REVISION, "release_id": RELEASE_ID, "database_file": DATABASE_FILE,
        "database_sha256": database_sha256, "previous_database_sha256": previous_database_sha256,
        "created_at": _now(), "language": "English", "csv_encoding": "UTF-8 with BOM",
        "contains_sensitive_identity_data": False, "correction_set": CORRECTION_SET,
        "clinical_corrections_build": checkpoint,
        "clinical_correction_policy": "Canonical medication status, drug-specific dose units, clinician-specified procedure-aware OLV timing, and registry-provisional time conflicts with a review queue.",
        "reports": report_manifest, "tables": [*base_table_manifest, *updated_table_manifest],
    })
    atomic_write_json(BUILD_DIR / "release_manifest.json", manifest)
    validation = validate_clinical_corrections(strict=True, release_dir=BUILD_DIR)
    atomic_write_json(BUILD_DIR / "validation_report.json", validation)
    if not validation["passed"]:
        raise RuntimeError("Clinical-correction release failed strict validation: " + ", ".join(
            item["check"] for item in validation["failed_checks"]
        ))
    current_dir.rename(ROLLBACK_DIR)
    try:
        BUILD_DIR.rename(current_dir)
        top_level = OUTPUT_ROOT / DATABASE_FILE
        temporary = OUTPUT_ROOT / f".{DATABASE_FILE}.tmp"
        shutil.copy2(current_dir / DATABASE_FILE, temporary)
        os.replace(temporary, top_level)
    except BaseException:
        if current_dir.exists():
            current_dir.rename(BUILD_DIR)
        ROLLBACK_DIR.rename(current_dir)
        raise
    _safe_build_remove(ROLLBACK_DIR)
    return {
        "status": "completed", "database_name": DATABASE_NAME, "database_acronym": DATABASE_ACRONYM,
        "version": VERSION, "build_revision": BUILD_REVISION, "release_id": RELEASE_ID,
        "database": str(current_dir / DATABASE_FILE), "database_sha256": database_sha256,
        "previous_database_sha256": previous_database_sha256, "validation_passed": True,
        "table_count": len(RELEASE_TABLES), **metrics,
    }


def _restricted_identity_map(connection: duckdb.DuckDBPyConnection) -> dict[str, dict[str, str]]:
    result: dict[str, dict[str, str]] = {}
    for item in _read_jsonl(RESTRICTED_SUPPLEMENT_ROOT / "matches.jsonl"):
        encounter_id = item.get("encounter_id")
        record = item.get("record") if isinstance(item.get("record"), Mapping) else item
        if not encounter_id or not isinstance(record, Mapping):
            continue
        hospital_number = str(record.get("hospital_number") or "").strip()
        real_date = str(record.get("real_surgery_date") or "").strip()
        if not hospital_number or not real_date:
            continue
        candidate = {
            "hospital_number": hospital_number,
            "real_surgery_date": real_date,
            "source_role": str(record.get("source_role") or ""),
        }
        prior = result.get(str(encounter_id))
        if prior is None or (candidate["source_role"] == "main" and prior.get("source_role") != "main"):
            result[str(encounter_id)] = candidate
    encounter_metadata = {}
    for encounter_id, patient_id, encounter_date, date_is_inferred, patient_shift_days, source_sha in connection.execute("""
      SELECT e.encounter_id,e.patient_id,e.encounter_date,e.date_is_inferred,p.date_shift_days,
             coalesce(s.sha256,(
               SELECT sf.sha256 FROM source_encounter_assignments a
               JOIN source_files sf USING(source_file_id)
               WHERE a.encounter_id=e.encounter_id AND sf.extension='.xls'
               ORDER BY a.is_primary DESC,a.assignment_confidence DESC LIMIT 1
             )) AS source_sha
      FROM encounters e JOIN patients p USING(patient_id)
      LEFT JOIN source_files s ON s.source_file_id=e.candidate_xls_source_file_id
    """).fetchall():
        encounter_metadata[str(encounter_id)] = {
            "patient_id": str(patient_id or ""), "encounter_date": encounter_date,
            "date_is_inferred": bool(date_is_inferred), "patient_shift_days": int(patient_shift_days or 0),
            "source_sha": str(source_sha or ""),
        }
    missing_sha = {
        item["source_sha"] for encounter_id, item in encounter_metadata.items()
        if encounter_id not in result and item["source_sha"]
    }
    path_by_sha: dict[str, Path] = {}
    if missing_sha:
        for path in DATA_ROOT.rglob("*.xls"):
            digest = sha256_file(path)
            if digest in missing_sha:
                path_by_sha[digest] = path
                if len(path_by_sha) == len(missing_sha):
                    break
    full_dates: dict[str, datetime] = {}
    for encounter_id, value in connection.execute("""
      SELECT encounter_id,start_time FROM clinical_events
      WHERE regexp_matches(coalesce(start_time,''),'^[0-9]{4}-[0-9]{2}-[0-9]{2}')
      UNION ALL
      SELECT encounter_id,start_time FROM anesthesia_timeline
      WHERE regexp_matches(coalesce(start_time,''),'^[0-9]{4}-[0-9]{2}-[0-9]{2}')
    """).fetchall():
        parsed = _parse_datetime(value)
        if parsed and str(encounter_id) not in full_dates:
            full_dates[str(encounter_id)] = parsed.replace(tzinfo=None)
    for encounter_id, metadata in encounter_metadata.items():
        if encounter_id in result:
            continue
        path = path_by_sha.get(metadata["source_sha"])
        hospital_number = ""
        if path:
            match = re.match(r"case_(.+?)_data(?:_|$)", path.stem, flags=re.I)
            hospital_number = match.group(1) if match else ""
        shifted = None if metadata["date_is_inferred"] else (
            _parse_datetime(metadata["encounter_date"]) or full_dates.get(encounter_id)
        )
        real_date = ""
        if shifted and metadata["patient_id"]:
            real_date = (shifted - timedelta(days=metadata["patient_shift_days"])).date().isoformat()
        result[encounter_id] = {
            "hospital_number": hospital_number, "real_surgery_date": real_date,
            "source_role": "original_source_hash_fallback",
        }
    return result


def _ensure_artifact_runtime() -> Path:
    node, modules = resolve_artifact_tool_runtime()
    SPREADSHEET_RUNTIME.mkdir(parents=True, exist_ok=True)
    link = SPREADSHEET_RUNTIME / "node_modules"
    if not link.exists():
        result = subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(link), str(modules)],
            cwd=SPREADSHEET_RUNTIME, capture_output=True, text=True, check=False,
        )
        if result.returncode != 0:
            raise RuntimeError("Unable to create the isolated spreadsheet runtime junction")
    runtime_builder = SPREADSHEET_RUNTIME / BUILDER_PATH.name
    shutil.copy2(BUILDER_PATH, runtime_builder)
    return node


def _run_review_builder(mode: str, *args: Path) -> None:
    node = _ensure_artifact_runtime()
    runtime_builder = SPREADSHEET_RUNTIME / BUILDER_PATH.name
    result = subprocess.run(
        [str(node), str(runtime_builder), mode, *[str(path) for path in args]],
        cwd=SPREADSHEET_RUNTIME, capture_output=True, text=True, check=False,
    )
    if result.returncode != 0:
        message = (result.stderr or result.stdout or "spreadsheet builder failed")[-3000:]
        raise RuntimeError(message)


def _review_payload(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    identity = _restricted_identity_map(connection)
    patient_shifts = {
        str(encounter_id): int(shift_days or 0)
        for encounter_id, shift_days in connection.execute("""
          SELECT e.encounter_id,p.date_shift_days FROM encounters e JOIN patients p USING(patient_id)
        """).fetchall()
    }

    def restricted_datetime(encounter_id: str, value: Any, phi: Mapping[str, str]) -> str | None:
        parsed = _parse_datetime(value)
        if parsed and encounter_id in patient_shifts:
            return (parsed.replace(tzinfo=None) - timedelta(days=patient_shifts[encounter_id])).isoformat(sep=" ")
        clock = _time_text(value)
        real_date = phi.get("real_surgery_date")
        return f"{real_date} {clock}" if real_date and clock else clock
    queue_cursor = connection.execute("""
      SELECT review_id,encounter_id,review_type,field_name,canonical_administration_id,
             current_value,registry_value,chart_value,difference_minutes,reason_code,
             provisional_action,resolution_status
      FROM clinical_review_queue ORDER BY review_type,encounter_id,field_name,review_id
    """)
    queue_columns = [item[0] for item in queue_cursor.description]
    queue = [dict(zip(queue_columns, row)) for row in queue_cursor.fetchall()]
    olv = {
        str(row[0]): {
            "exposure_status": row[1], "airway_device": row[2], "evidence_type": row[3],
            "start_time": row[4], "end_time": row[5], "duration_minutes": row[6],
            "calculation_method": row[7], "review_reason": row[8],
        }
        for row in connection.execute("""
          SELECT encounter_id,exposure_status,airway_device,evidence_type,start_time,end_time,
                 duration_minutes,calculation_method,review_reason
          FROM one_lung_ventilation
        """).fetchall()
    }
    meds = {
        str(row[0]): {
            "generic_name": row[1], "administration_status": row[2], "source_roles": row[3],
            "start_time": row[4], "dose_value": row[5], "dose_unit": row[6],
        }
        for row in connection.execute("""
          SELECT canonical_administration_id,generic_name,administration_status,source_roles_json,
                 start_time,canonical_dose_value,canonical_dose_unit
          FROM medication_administrations_canonical
        """).fetchall()
    }
    time_rows: list[dict[str, Any]] = []
    olv_rows: list[dict[str, Any]] = []
    medication_rows: list[dict[str, Any]] = []
    missing_identity: set[str] = set()
    for item in queue:
        encounter_id = str(item["encounter_id"])
        phi = identity.get(encounter_id, {})
        if not phi.get("hospital_number") or not phi.get("real_surgery_date"):
            missing_identity.add(encounter_id)
        common = {
            "review_id": item["review_id"], "hospital_number": phi.get("hospital_number", ""),
            "real_surgery_date": phi.get("real_surgery_date", ""), "encounter_id": encounter_id,
        }
        if item["review_type"] == "time_conflict":
            time_rows.append({
                **common, "field_name": item["field_name"],
                "registry_datetime": restricted_datetime(encounter_id, item["registry_value"], phi),
                "chart_datetime": restricted_datetime(encounter_id, item["chart_value"], phi),
                "difference_minutes": item["difference_minutes"], "current_source": item["provisional_action"],
                "decision": "", "custom_time": "", "review_note": "",
            })
        elif item["review_type"] == "one_lung_ventilation":
            detail = olv.get(encounter_id, {})
            olv_rows.append({
                **common, "exposure_status": detail.get("exposure_status"), "airway_device": detail.get("airway_device"),
                "evidence_type": detail.get("evidence_type"), "start_time": _time_text(detail.get("start_time")),
                "end_time": _time_text(detail.get("end_time")), "duration_minutes": detail.get("duration_minutes"),
                "calculation_method": detail.get("calculation_method"), "reason_code": item["reason_code"],
                "decision": "", "custom_start_time": "", "custom_end_time": "", "review_note": "",
            })
        elif item["review_type"] == "medication_uncertain":
            detail = meds.get(str(item["canonical_administration_id"]), {})
            medication_rows.append({
                **common, "canonical_administration_id": item["canonical_administration_id"],
                "generic_name": detail.get("generic_name"), "current_status": detail.get("administration_status"),
                "source_roles": detail.get("source_roles"), "administration_time": _time_text(detail.get("start_time")),
                "canonical_dose_value": detail.get("dose_value"), "canonical_dose_unit": detail.get("dose_unit"),
                "reason_code": item["reason_code"], "decision": "", "review_note": "",
            })
    return {
        "release_id": RELEASE_ID, "build_revision": BUILD_REVISION, "generated_at": _now(),
        "time_conflicts": time_rows, "olv_review": olv_rows, "medication_uncertain": medication_rows,
        "missing_identity_encounter_count": len(missing_identity),
        "instructions": [
            ["Purpose", "Restricted expert adjudication for TAPDW 1.0 build revision 4. Do not place this workbook in a public release directory."],
            ["Identity", "The workbook contains hospital number, real surgery date and anonymous encounter_id, but no patient name."],
            ["Time", "Registry values are authoritative. Use accept_registry for every cross-source time conflict."],
            ["One-lung ventilation", "Use expert_excluded_duration when a duration cannot be supported after expert review; retain exposure evidence and leave duration NULL."],
            ["Medication", "Standalone administered neostigmine counts as neuromuscular-block reversal. Piperacillin/tazobactam is an antibiotic and may be expert-excluded from this targeted review."],
            ["Publication", "Every review row must have a valid expert decision before build revision 5 can be published."],
        ],
    }


def export_clinical_review(*, release_id: str = RELEASE_ID) -> dict[str, Any]:
    if release_id != RELEASE_ID:
        raise RuntimeError("Clinical review export is locked to TAPDW-1.0")
    release_dir, database, manifest = _base_release_paths(release_id)
    if int(manifest.get("build_revision", 0)) != BUILD_REVISION:
        raise RuntimeError("Clinical review export requires TAPDW 1.0 build revision 4")
    _restrict_acl(RESTRICTED_REVIEW_ROOT)
    connection = duckdb.connect(str(database), read_only=True)
    try:
        payload = _review_payload(connection)
    finally:
        connection.close()
    atomic_write_json(REVIEW_PAYLOAD_PATH, payload)
    qa_dir = RESTRICTED_REVIEW_ROOT / "workbook_qa"
    qa_dir.mkdir(parents=True, exist_ok=True)
    _run_review_builder("build", REVIEW_PAYLOAD_PATH, REVIEW_WORKBOOK_PATH, qa_dir)
    _restrict_acl(RESTRICTED_REVIEW_ROOT)
    return {
        "status": "completed", "release_id": RELEASE_ID, "build_revision": BUILD_REVISION,
        "workbook": str(REVIEW_WORKBOOK_PATH), "workbook_sha256": sha256_file(REVIEW_WORKBOOK_PATH),
        "time_conflict_rows": len(payload["time_conflicts"]), "olv_review_rows": len(payload["olv_review"]),
        "medication_uncertain_rows": len(payload["medication_uncertain"]),
        "missing_identity_encounter_count": payload["missing_identity_encounter_count"],
        "contains_patient_names": False, "restricted_to_current_windows_user": True,
    }


def _rows_from_extracted_sheet(payload: Mapping[str, Any], sheet_name: str) -> list[dict[str, Any]]:
    sheet = payload.get(sheet_name)
    if not isinstance(sheet, Mapping):
        raise RuntimeError(f"Missing review worksheet: {sheet_name}")
    headers = [str(item or "") for item in sheet.get("headers", [])]
    output = []
    for values in sheet.get("rows", []):
        if not isinstance(values, list):
            continue
        output.append({header: values[index] if index < len(values) else None for index, header in enumerate(headers)})
    return output


def import_clinical_review(*, workbook: Path, dry_run: bool = False) -> dict[str, Any]:
    workbook = Path(workbook).resolve()
    if not workbook.exists():
        raise RuntimeError(f"Review workbook not found: {workbook}")
    _restrict_acl(RESTRICTED_REVIEW_ROOT)
    extracted = RESTRICTED_REVIEW_ROOT / "imported_workbook_values.json"
    _run_review_builder("extract", workbook, extracted)
    payload = json.loads(extracted.read_text(encoding="utf-8"))
    time_rows = _rows_from_extracted_sheet(payload, "Time_Conflicts")
    olv_rows = _rows_from_extracted_sheet(payload, "OLV_Review")
    medication_rows = _rows_from_extracted_sheet(payload, "Medication_Uncertain")
    allowed = {
        "time_conflict": {"accept_registry", "accept_chart", "custom_time", "unresolved"},
        "one_lung_ventilation": {
            "accept_current", "confirm_no_olv", "confirm_olv", "custom_interval",
            "expert_excluded_duration", "unresolved",
        },
        "medication_uncertain": {
            "confirm_administered", "confirm_not_administered", "expert_excluded", "unresolved",
        },
    }
    _, database, manifest = _base_release_paths(RELEASE_ID)
    if int(manifest.get("build_revision", 0)) != BUILD_REVISION:
        raise RuntimeError("Review import requires TAPDW 1.0 build revision 4")
    connection = duckdb.connect(str(database), read_only=True)
    try:
        queue = {
            str(row[0]): {"encounter_id": str(row[1]), "review_type": str(row[2])}
            for row in connection.execute("SELECT review_id,encounter_id,review_type FROM clinical_review_queue").fetchall()
        }
    finally:
        connection.close()
    decisions: list[dict[str, Any]] = []
    invalid: list[str] = []
    seen: set[str] = set()
    for review_type, rows in (
        ("time_conflict", time_rows), ("one_lung_ventilation", olv_rows),
        ("medication_uncertain", medication_rows),
    ):
        for row in rows:
            review_id = str(row.get("review_id") or "").strip()
            decision = str(row.get("decision") or "").strip()
            if not review_id:
                continue
            if review_id in seen:
                invalid.append(f"duplicate_review_id:{review_id}")
                continue
            seen.add(review_id)
            expected = queue.get(review_id)
            if expected is None or expected["review_type"] != review_type:
                invalid.append(f"unknown_or_mismatched_review_id:{review_id}")
                continue
            if not decision:
                continue
            if decision not in allowed[review_type]:
                invalid.append(f"invalid_decision:{review_id}:{decision}")
                continue
            custom: dict[str, Any] = {}
            if review_type == "time_conflict":
                custom["custom_time"] = row.get("custom_time")
                if decision == "custom_time" and row.get("custom_time") in (None, ""):
                    invalid.append(f"missing_custom_time:{review_id}")
            elif review_type == "one_lung_ventilation":
                custom["custom_start_time"] = row.get("custom_start_time")
                custom["custom_end_time"] = row.get("custom_end_time")
                if decision == "custom_interval" and (row.get("custom_start_time") in (None, "") or row.get("custom_end_time") in (None, "")):
                    invalid.append(f"missing_custom_interval:{review_id}")
            decisions.append({
                "review_id": review_id, "encounter_id": expected["encounter_id"], "review_type": review_type,
                "decision": decision, "review_note": row.get("review_note"), **custom,
            })
    missing = sorted(set(queue) - {item["review_id"] for item in decisions})
    result = {
        "status": "validated" if not invalid else "invalid", "dry_run": bool(dry_run),
        "workbook": str(workbook), "expected_review_count": len(queue), "decision_count": len(decisions),
        "missing_decision_count": len(missing), "invalid_count": len(invalid),
        "invalid": invalid[:100], "ready_for_revision_5": not invalid and not missing,
    }
    if invalid:
        return result
    if not dry_run:
        atomic_write_json(REVIEW_DECISIONS_PATH, {
            **result, "source_workbook_sha256": sha256_file(workbook), "imported_at": _now(),
            "base_database_sha256": sha256_file(database),
            "decisions": decisions, "missing_review_ids": missing,
        })
        _restrict_acl(RESTRICTED_REVIEW_ROOT)
    return result


_STATIC_FEATURE_NAMES = (
    "age_years", "sex", "asa_class", "anesthesia_method", "surgery_urgency", "surgery_grade",
    "incision_class", "clinical_department", "operating_room_type",
    "operating_room_occupancy_minutes", "anesthesia_duration_minutes", "procedure_duration_minutes",
    "anesthesia_to_procedure_start_minutes", "procedure_end_to_anesthesia_end_minutes",
    "anesthesia_end_to_operating_room_exit_minutes", "operating_room_exit_to_pacu_admission_minutes",
    "pacu_length_of_stay_minutes", "anesthesia_start_minute_of_day", "procedure_start_minute_of_day",
    "perioperative_cross_midnight", "pacu_los_ge_120min", "pacu_los_gt_120min",
)


def _preferred_unit_for_generic(generic: str) -> str | None:
    for _, name, _, unit in _DRUG_RULES:
        if name == generic:
            return unit
    return None


def _load_canonical_medication_rows(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    cursor = connection.execute("""
      SELECT m.canonical_administration_id,m.encounter_id,m.generic_name,m.medication_class,
             m.administration_status,m.administration_phase,m.source_priority,m.source_roles_json,m.route,
             m.original_dose_value,m.original_dose_unit,m.canonical_dose_value,m.canonical_dose_unit,
             m.infusion_duration_minutes,m.rate_value,m.rate_unit,m.concentration_value,m.concentration_unit,
             m.dose_method,m.start_time,m.end_time,m.source_medication_administration_ids_json,
             m.evidence_ids_json,m.quality_flag,e.encounter_date
      FROM medication_administrations_canonical m JOIN encounters e USING(encounter_id)
      ORDER BY m.encounter_id,m.canonical_administration_id
    """)
    columns = [item[0] for item in cursor.description]
    rows: list[dict[str, Any]] = []
    for raw in cursor.fetchall():
        item = dict(zip(columns, raw))
        item["source_roles"] = _safe_json_array(item.pop("source_roles_json"))
        item["source_ids"] = _safe_json_array(item.pop("source_medication_administration_ids_json"))
        item["evidence_ids"] = _safe_json_array(item.pop("evidence_ids_json"))
        item["preferred_unit"] = _preferred_unit_for_generic(str(item["generic_name"]))
        item["source_name"] = str(item["generic_name"])
        item["source_position"] = 1
        rows.append(item)
    return rows


def _load_olv_rows(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    cursor = connection.execute("""
      SELECT one_lung_ventilation_id,encounter_id,exposure_status,airway_device,evidence_type,
             start_time,end_time,duration_minutes,calculation_method,review_status,review_reason,evidence_ids_json
      FROM one_lung_ventilation ORDER BY encounter_id
    """)
    columns = [item[0] for item in cursor.description]
    rows = []
    for raw in cursor.fetchall():
        item = dict(zip(columns, raw))
        item["evidence_ids"] = _safe_json_array(item.pop("evidence_ids_json"))
        rows.append(item)
    return rows


def _effective_public_time(registry_value: Any, selected_value: Any) -> str | None:
    registry = _context_datetime(registry_value, registry_value)
    selected = _context_datetime(selected_value, registry_value)
    if selected is None:
        return str(registry_value) if registry_value not in (None, "") else None
    if registry is None:
        return selected.isoformat()
    base = datetime.combine(registry.date(), selected.time())
    chosen = min(
        (base - timedelta(days=1), base, base + timedelta(days=1)),
        key=lambda item: abs((item - registry).total_seconds()),
    )
    return chosen.isoformat()


def _create_effective_encounter_view(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute("CREATE TEMP TABLE _effective_time_overrides(encounter_id VARCHAR,field_name VARCHAR,value VARCHAR)")
    rows: list[tuple[str, str, str]] = []
    for encounter_id, field, decision, registry, chart, custom in connection.execute("""
      SELECT encounter_id,field_name,reviewer_decision,registry_value,chart_value,custom_value
      FROM clinical_review_queue WHERE review_type='time_conflict'
    """).fetchall():
        selected = registry
        if decision == "accept_chart":
            selected = chart
        elif decision == "custom_time":
            selected = custom
        effective = _effective_public_time(registry, selected)
        if effective:
            rows.append((str(encounter_id), str(field), effective))
            connection.execute(
                "UPDATE clinical_review_queue SET custom_value=? WHERE review_type='time_conflict' AND encounter_id=? AND field_name=?",
                [effective, encounter_id, field],
            )
    if rows:
        connection.executemany("INSERT INTO _effective_time_overrides VALUES (?,?,?)", rows)
    connection.execute("ALTER TABLE encounters RENAME TO _encounters_immutable")
    replacements = []
    for field in _TIME_FIELDS:
        replacements.append(
            f"coalesce((SELECT value FROM _effective_time_overrides o WHERE o.encounter_id=e.encounter_id AND o.field_name='{field}' LIMIT 1),e.\"{field}\") AS \"{field}\""
        )
    connection.execute(
        "CREATE VIEW encounters AS SELECT e.* REPLACE (" + ",".join(replacements) + ") FROM _encounters_immutable e"
    )


def _restore_immutable_encounters(connection: duckdb.DuckDBPyConnection) -> None:
    tables = {row[0] for row in connection.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
    ).fetchall()}
    views = {row[0] for row in connection.execute(
        "SELECT table_name FROM information_schema.views WHERE table_schema='main'"
    ).fetchall()}
    if "encounters" in views:
        connection.execute("DROP VIEW encounters")
    if "_encounters_immutable" in tables:
        connection.execute("ALTER TABLE _encounters_immutable RENAME TO encounters")


def _rebuild_reviewed_features(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    _create_effective_encounter_view(connection)
    try:
        encounters = [
            (str(row[0]), str(row[1]) if row[1] is not None else None)
            for row in connection.execute("SELECT encounter_id,patient_id FROM encounters ORDER BY encounter_id").fetchall()
        ]
        writer = FeatureWriter(encounters)
        _build_static_features(connection, writer)
        medication_rows = _load_canonical_medication_rows(connection)
        olv_rows = _load_olv_rows(connection)
        codebook_rows: list[tuple[Any, ...]] = []
        medication_metrics, _ = _build_medication_feature_rows(connection, writer, medication_rows, codebook_rows)
        postoperative_block_metrics = _build_postoperative_nerve_block_feature(connection, writer, medication_rows)
        post_extubation_metrics = _build_post_extubation_pacu_feature(connection, writer)
        olv_metrics = _build_olv_features(writer, olv_rows)
        _replace_corrected_feature_domains(
            connection,
            writer,
            extra_feature_names=(*_STATIC_FEATURE_NAMES, *_CORRECTED_EXTRA_FEATURE_NAMES),
        )
        codebook_rows = _deduplicate_codebook(codebook_rows)
        if codebook_rows:
            connection.executemany("INSERT INTO clinical_concept_codebook VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", codebook_rows)
    finally:
        _restore_immutable_encounters(connection)
    return {
        **medication_metrics,
        **postoperative_block_metrics,
        **post_extubation_metrics,
        **olv_metrics,
    }


def apply_clinical_review(*, base: str = RELEASE_ID, overwrite: bool = False) -> dict[str, Any]:
    """Publish revision 5 after a complete human workbook.

    Base clinical source tables remain immutable. Reviewed effective time values are retained in
    clinical_review_queue; OLV and medication decisions update only the new canonical layers.
    """
    if base != RELEASE_ID or not overwrite:
        raise RuntimeError("Revision 5 requires --base TAPDW-1.0 --overwrite")
    if not REVIEW_DECISIONS_PATH.exists():
        raise RuntimeError("Import a completed clinical review workbook before applying revision 5")
    decisions_payload = json.loads(REVIEW_DECISIONS_PATH.read_text(encoding="utf-8-sig"))
    if not decisions_payload.get("ready_for_revision_5"):
        raise RuntimeError("Every review row must have a valid decision or explicit unresolved status")
    current_dir, current_database, current_manifest = _base_release_paths(base)
    if int(current_manifest.get("build_revision", 0)) != BUILD_REVISION:
        raise RuntimeError("Clinical review application requires build revision 4")
    if decisions_payload.get("base_database_sha256") != sha256_file(current_database):
        raise RuntimeError("The TAPDW revision 4 database changed after review import; re-export and re-import the workbook")
    review_build = RELEASE_ROOT / f".{RELEASE_ID}.clinical-review-building"
    review_rollback = RELEASE_ROOT / f".{RELEASE_ID}.clinical-review-rollback"
    _safe_build_remove(review_build)
    _safe_build_remove(review_rollback)
    shutil.copytree(current_dir, review_build)
    database = review_build / DATABASE_FILE
    connection = duckdb.connect(str(database))
    try:
        queue = {
            str(row[0]): dict(zip(
                ["review_id", "encounter_id", "review_type", "field_name", "canonical_administration_id", "registry_value", "chart_value"], row,
            ))
            for row in connection.execute("""
              SELECT review_id,encounter_id,review_type,field_name,canonical_administration_id,registry_value,chart_value
              FROM clinical_review_queue
            """).fetchall()
        }
        for item in decisions_payload["decisions"]:
            review_id = str(item["review_id"])
            target = queue[review_id]
            decision = str(item["decision"])
            custom_value = None
            if target["review_type"] == "time_conflict":
                if decision == "accept_registry":
                    custom_value = target["registry_value"]
                elif decision == "accept_chart":
                    custom_value = target["chart_value"]
                elif decision == "custom_time":
                    custom_value = str(item.get("custom_time") or "")
            elif target["review_type"] == "one_lung_ventilation":
                encounter_id = str(target["encounter_id"])
                if decision == "confirm_no_olv":
                    connection.execute("""
                      UPDATE one_lung_ventilation SET exposure_status=FALSE,start_time=NULL,end_time=NULL,
                        duration_minutes=NULL,calculation_method='human_confirmed_no_olv',review_status='resolved'
                      WHERE encounter_id=?
                    """, [encounter_id])
                elif decision == "confirm_olv":
                    connection.execute("""
                      UPDATE one_lung_ventilation SET exposure_status=TRUE,
                        calculation_method='human_confirmed_olv_timing_unresolved',review_status='resolved'
                      WHERE encounter_id=?
                    """, [encounter_id])
                elif decision == "custom_interval":
                    encounter_date = connection.execute(
                        "SELECT encounter_date FROM encounters WHERE encounter_id=?", [encounter_id],
                    ).fetchone()[0]
                    left, right, minutes = _ordered_interval(
                        item.get("custom_start_time"), item.get("custom_end_time"), encounter_date,
                    )
                    if minutes is None:
                        raise RuntimeError(f"Invalid reviewed OLV interval: {review_id}")
                    connection.execute("""
                      UPDATE one_lung_ventilation SET exposure_status=TRUE,start_time=?,end_time=?,duration_minutes=?,
                        calculation_method='human_custom_interval',review_status='resolved'
                      WHERE encounter_id=?
                    """, [left.isoformat(), right.isoformat(), minutes, encounter_id])
                elif decision == "expert_excluded_duration":
                    connection.execute("""
                      UPDATE one_lung_ventilation SET duration_minutes=NULL,
                        calculation_method='expert_adjudicated_duration_excluded',review_status='resolved'
                      WHERE encounter_id=?
                    """, [encounter_id])
            elif target["review_type"] == "medication_uncertain":
                status = {
                    "confirm_administered": "administered",
                    "confirm_not_administered": "not_administered_standby",
                }.get(decision)
                if status:
                    connection.execute("""
                      UPDATE medication_administrations_canonical SET administration_status=?,quality_flag='human_reviewed'
                      WHERE canonical_administration_id=?
                    """, [status, target["canonical_administration_id"]])
                elif decision == "expert_excluded":
                    connection.execute("""
                      UPDATE medication_administrations_canonical
                      SET quality_flag='expert_adjudicated_excluded'
                      WHERE canonical_administration_id=?
                    """, [target["canonical_administration_id"]])
            resolution = "unresolved" if decision == "unresolved" else "resolved"
            connection.execute("""
              UPDATE clinical_review_queue SET reviewer_decision=?,custom_value=?,resolution_status=?,updated_at=?
              WHERE review_id=?
            """, [decision, custom_value, resolution, _now(), review_id])
        reviewed_feature_metrics = _rebuild_reviewed_features(connection)
        connection.execute("CHECKPOINT")
        base_digests = _base_table_digests(connection)
        expected_base_digests = current_manifest.get("clinical_corrections_build", {}).get("base_table_digests", {})
        if base_digests != expected_base_digests:
            raise RuntimeError("A source/base table changed while applying the clinical review")
        metrics = _correction_metrics(connection)
    finally:
        connection.close()
    checkpoint = dict(current_manifest.get("clinical_corrections_build", {}))
    checkpoint.update({
        "build_revision": REVIEW_BUILD_REVISION, "review_source_workbook_sha256": decisions_payload.get("source_workbook_sha256"),
        "review_decision_count": len(decisions_payload["decisions"]), "reviewed_feature_metrics": reviewed_feature_metrics,
        "metrics": metrics, "review_applied_at": _now(),
    })
    atomic_write_json(review_build / "clinical_corrections_build.json", checkpoint)
    connection = duckdb.connect(str(database))
    try:
        updated_table_manifest = [
            _export_feature_table(connection, review_build, table)
            for table in (*FEATURE_TABLES, *CORRECTION_TABLES)
        ]
        connection.execute("CHECKPOINT")
        _write_feature_reports(connection, review_build / "reports", checkpoint)
        report_manifest = _write_correction_reports(connection, review_build / "reports", checkpoint)
    finally:
        connection.close()
    previous_database_sha256 = sha256_file(current_database)
    database_sha256 = sha256_file(database)
    quality_path = review_build / "quality_report.json"
    quality = json.loads(quality_path.read_text(encoding="utf-8-sig")) if quality_path.exists() else {}
    quality.update({
        "database_name": DATABASE_NAME, "database_acronym": DATABASE_ACRONYM, "version": VERSION,
        "build_revision": REVIEW_BUILD_REVISION, "created_at": _now(), "clinical_review_applied": True,
        "review_decision_count": len(decisions_payload["decisions"]), "clinical_correction_metrics": metrics,
    })
    atomic_write_json(quality_path, quality)
    base_table_manifest = [
        item for item in current_manifest.get("tables", []) if item.get("table_name") in BASE_RELEASE_TABLES
    ]
    manifest = dict(current_manifest)
    manifest.update({
        "build_revision": REVIEW_BUILD_REVISION, "database_sha256": database_sha256,
        "previous_database_sha256": previous_database_sha256, "created_at": _now(),
        "clinical_corrections_build": checkpoint, "clinical_review_applied": True,
        "clinical_review_source_workbook_sha256": decisions_payload.get("source_workbook_sha256"),
        "reports": report_manifest, "tables": [*base_table_manifest, *updated_table_manifest],
    })
    atomic_write_json(review_build / "release_manifest.json", manifest)
    validation = validate_clinical_corrections(
        strict=True, release_dir=review_build, expected_revision=REVIEW_BUILD_REVISION,
    )
    check_connection = duckdb.connect(str(database), read_only=True)
    try:
        invalid_review_status = int(check_connection.execute("""
          SELECT count(*) FROM clinical_review_queue
          WHERE resolution_status NOT IN ('resolved','unresolved') OR reviewer_decision IS NULL
        """).fetchone()[0])
    finally:
        check_connection.close()
    review_check = {
        "check": "all_review_items_decided_or_unresolved", "passed": invalid_review_status == 0,
        "observed": invalid_review_status, "expected": 0,
    }
    validation["checks"].append(review_check)
    if not review_check["passed"]:
        validation["failed_checks"].append(review_check)
        validation["passed"] = False
    atomic_write_json(review_build / "validation_report.json", validation)
    if not validation["passed"]:
        _safe_build_remove(review_build)
        raise RuntimeError("Clinical review release failed strict validation: " + ", ".join(
            item["check"] for item in validation["failed_checks"]
        ))
    current_dir.rename(review_rollback)
    try:
        review_build.rename(current_dir)
        top_level = OUTPUT_ROOT / DATABASE_FILE
        temporary = OUTPUT_ROOT / f".{DATABASE_FILE}.tmp"
        shutil.copy2(current_dir / DATABASE_FILE, temporary)
        os.replace(temporary, top_level)
    except BaseException:
        if current_dir.exists():
            current_dir.rename(review_build)
        review_rollback.rename(current_dir)
        raise
    _safe_build_remove(review_rollback)
    return {
        "status": "completed", "release_id": RELEASE_ID, "version": VERSION,
        "build_revision": REVIEW_BUILD_REVISION, "database": str(current_dir / DATABASE_FILE),
        "database_sha256": database_sha256, "previous_database_sha256": previous_database_sha256,
        "validation_passed": True, "review_decision_count": len(decisions_payload["decisions"]),
        "table_count": len(RELEASE_TABLES), **metrics,
    }
