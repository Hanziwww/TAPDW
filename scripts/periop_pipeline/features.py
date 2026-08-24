from __future__ import annotations

import asyncio
import codecs
import gzip
import hashlib
import json
import math
import os
import re
import shutil
import statistics
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import duckdb

from .common import OUTPUT_ROOT, RELEASE_ROOT, atomic_write_json, sha256_file, write_csv
from .repair import _ensure_excel_utf8_bom, _export_table, _sha256_tree, _sql_path
from .supplement import (
    DATABASE_ACRONYM,
    DATABASE_FILE,
    DATABASE_NAME,
    RELEASE_ID,
    RELEASE_TABLES as BASE_RELEASE_TABLES,
    VERSION,
    SupplementAPI,
    _base_release_paths,
    _csv_has_bom,
    _safe_build_remove,
)


BUILD_REVISION = 3
FEATURE_SET = "tapdw-features-v1"
FEATURE_TABLES = (
    "feature_definitions",
    "clinical_concept_codebook",
    "derived_features_long",
    "encounter_features",
    "recovery_outcomes_canonical",
)
RELEASE_TABLES = (*BASE_RELEASE_TABLES, *FEATURE_TABLES)
STAGING_DIR = RELEASE_ROOT / f".{RELEASE_ID}.features-staging"
BUILD_DIR = RELEASE_ROOT / f".{RELEASE_ID}.features-building"
ROLLBACK_DIR = RELEASE_ROOT / f".{RELEASE_ID}.features-rollback"
CHECKPOINT_PATH = STAGING_DIR / "feature_build.json"
_FEATURE_NAMESPACE = uuid.UUID("50e8db40-b875-59bd-a7a0-f99e13009c62")
_HAN_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]")


def _now() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def _stable_id(kind: str, *parts: Any) -> str:
    material = "|".join(str(part) for part in parts)
    return f"{kind}_{uuid.uuid5(_FEATURE_NAMESPACE, material).hex}"


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _safe_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _parse_datetime(value: Any) -> datetime | None:
    if value in (None, ""):
        return None
    text = str(value).strip().replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def _minutes_between(start: Any, end: Any, *, maximum: float = 1440.0) -> tuple[float | None, str | None]:
    left = _parse_datetime(start)
    right = _parse_datetime(end)
    if left is None or right is None:
        return None, "missing_time"
    minutes = (right - left).total_seconds() / 60.0
    if minutes < 0 and minutes >= -1440:
        minutes += 1440
    if minutes < 0 or minutes > maximum:
        return None, "invalid_temporal_order_or_duration"
    return minutes, None


def _minute_of_day(value: Any) -> float | None:
    item = _parse_datetime(value)
    if item is None:
        return None
    return float(item.hour * 60 + item.minute + item.second / 60.0)


def _table_digest(connection: duckdb.DuckDBPyConnection, table: str) -> dict[str, Any]:
    columns = [str(row[1]) for row in connection.execute(f"PRAGMA table_info('{table}')").fetchall()]
    quoted = ",".join(f'"{column}"' for column in columns)
    count, hash_sum, hash_xor = connection.execute(
        f'SELECT count(*),sum(hash({quoted}))::VARCHAR,bit_xor(hash({quoted}))::VARCHAR FROM "{table}"'
    ).fetchone()
    payload = {
        "columns": columns,
        "row_count": int(count),
        "hash_sum": str(hash_sum),
        "hash_xor": str(hash_xor),
    }
    payload["digest"] = hashlib.sha256(_json(payload).encode("utf-8")).hexdigest()
    return payload


def _base_table_digests(connection: duckdb.DuckDBPyConnection) -> dict[str, dict[str, Any]]:
    return {table: _table_digest(connection, table) for table in BASE_RELEASE_TABLES}


@dataclass(frozen=True)
class FeatureDefinition:
    feature_definition_id: str
    feature_name: str
    wide_column: str
    domain: str
    value_type: str
    unit: str | None
    window_name: str
    source_tables: tuple[str, ...]
    algorithm: str
    eligibility_rule: str
    missingness_rule: str
    evidence_policy: str
    threshold_operator: str | None = None
    threshold_value: float | None = None
    threshold_unit: str | None = None
    references: tuple[str, ...] = ()


class FeatureWriter:
    def __init__(self, encounters: Sequence[tuple[str, str | None]]) -> None:
        self.encounter_ids = [str(row[0]) for row in encounters]
        self.wide: dict[str, dict[str, Any]] = {
            str(encounter_id): {"encounter_id": str(encounter_id), "patient_id": patient_id}
            for encounter_id, patient_id in encounters
        }
        self.definitions: dict[str, FeatureDefinition] = {}
        self.rows: list[tuple[Any, ...]] = []
        self.emitted: set[tuple[str, str]] = set()

    def define(
        self,
        name: str,
        *,
        domain: str,
        value_type: str,
        unit: str | None = None,
        window: str = "encounter",
        sources: Sequence[str],
        algorithm: str,
        eligibility: str,
        missingness: str,
        evidence_policy: str = "Every non-null value must reference one or more source record identifiers.",
        threshold_operator: str | None = None,
        threshold_value: float | None = None,
        threshold_unit: str | None = None,
        references: Sequence[str] = (),
    ) -> FeatureDefinition:
        if name in self.definitions:
            return self.definitions[name]
        definition = FeatureDefinition(
            feature_definition_id=_stable_id("FDEF", FEATURE_SET, name, window),
            feature_name=name,
            wide_column=name,
            domain=domain,
            value_type=value_type,
            unit=unit,
            window_name=window,
            source_tables=tuple(sources),
            algorithm=algorithm,
            eligibility_rule=eligibility,
            missingness_rule=missingness,
            evidence_policy=evidence_policy,
            threshold_operator=threshold_operator,
            threshold_value=threshold_value,
            threshold_unit=threshold_unit,
            references=tuple(references),
        )
        self.definitions[name] = definition
        return definition

    def emit(
        self,
        encounter_id: str,
        definition: FeatureDefinition,
        value: Any,
        *,
        eligible: bool,
        missing_reason: str | None = None,
        quality_flag: str = "derived",
        observed_minutes: float | None = None,
        coverage_fraction: float | None = None,
        evidence_ids: Sequence[str] = (),
        source_count: int | None = None,
    ) -> None:
        encounter_id = str(encounter_id)
        if encounter_id not in self.wide:
            raise RuntimeError(f"Unknown encounter_id in derived feature: {encounter_id}")
        key = (encounter_id, definition.feature_definition_id)
        if key in self.emitted:
            raise RuntimeError(f"Duplicate derived feature: {encounter_id}/{definition.feature_name}")
        self.emitted.add(key)
        value_numeric: float | None = None
        value_boolean: bool | None = None
        value_text: str | None = None
        if value is not None:
            if definition.value_type == "boolean":
                value_boolean = bool(value)
                self.wide[encounter_id][definition.wide_column] = value_boolean
            elif definition.value_type in {"integer", "numeric"}:
                value_numeric = float(value)
                self.wide[encounter_id][definition.wide_column] = int(value) if definition.value_type == "integer" else value_numeric
            else:
                value_text = str(value)
                self.wide[encounter_id][definition.wide_column] = value_text
        else:
            self.wide[encounter_id][definition.wide_column] = None
        evidence = sorted({str(item) for item in evidence_ids if item not in (None, "")})
        if value is not None and not evidence:
            raise RuntimeError(f"Non-null feature lacks evidence: {encounter_id}/{definition.feature_name}")
        self.rows.append((
            _stable_id("DF", encounter_id, definition.feature_definition_id, definition.window_name),
            encounter_id,
            definition.feature_definition_id,
            definition.feature_name,
            definition.window_name,
            definition.value_type,
            value_numeric,
            value_boolean,
            value_text,
            definition.unit,
            bool(eligible),
            None if value is not None else (missing_reason or ("eligible_but_not_observed" if eligible else "not_eligible_or_source_unavailable")),
            quality_flag,
            observed_minutes,
            coverage_fraction,
            int(source_count if source_count is not None else len(evidence)),
            _json(evidence),
            _now(),
        ))

    def complete_missing(self) -> None:
        for definition in self.definitions.values():
            for encounter_id in self.encounter_ids:
                if (encounter_id, definition.feature_definition_id) not in self.emitted:
                    self.emit(
                        encounter_id,
                        definition,
                        None,
                        eligible=False,
                        missing_reason="source_unavailable",
                        quality_flag="not_observed",
                    )


def _create_feature_tables(connection: duckdb.DuckDBPyConnection) -> None:
    for table in FEATURE_TABLES:
        connection.execute(f'DROP TABLE IF EXISTS "{table}"')
    connection.execute("""
        CREATE TABLE feature_definitions (
          feature_definition_id VARCHAR PRIMARY KEY,
          feature_name VARCHAR NOT NULL,
          wide_column VARCHAR NOT NULL,
          feature_set VARCHAR NOT NULL,
          feature_version VARCHAR NOT NULL,
          domain VARCHAR NOT NULL,
          value_type VARCHAR NOT NULL,
          unit VARCHAR,
          window_name VARCHAR NOT NULL,
          source_tables_json JSON NOT NULL,
          algorithm VARCHAR NOT NULL,
          threshold_operator VARCHAR,
          threshold_value DOUBLE,
          threshold_unit VARCHAR,
          eligibility_rule VARCHAR NOT NULL,
          missingness_rule VARCHAR NOT NULL,
          evidence_policy VARCHAR NOT NULL,
          reference_urls_json JSON NOT NULL,
          created_at VARCHAR NOT NULL
        )
    """)
    connection.execute("""
        CREATE TABLE clinical_concept_codebook (
          concept_map_id VARCHAR PRIMARY KEY,
          domain VARCHAR NOT NULL,
          source_term_hash VARCHAR NOT NULL,
          source_term VARCHAR NOT NULL,
          canonical_code VARCHAR NOT NULL,
          canonical_label VARCHAR NOT NULL,
          canonical_unit VARCHAR,
          mapping_method VARCHAR NOT NULL,
          mapping_confidence DOUBLE,
          mapping_status VARCHAR NOT NULL,
          mapping_version VARCHAR NOT NULL,
          model_name VARCHAR,
          cache_key VARCHAR,
          created_at VARCHAR NOT NULL
        )
    """)
    connection.execute("""
        CREATE TABLE derived_features_long (
          derived_feature_id VARCHAR PRIMARY KEY,
          encounter_id VARCHAR NOT NULL,
          feature_definition_id VARCHAR NOT NULL,
          feature_name VARCHAR NOT NULL,
          window_name VARCHAR NOT NULL,
          value_type VARCHAR NOT NULL,
          value_numeric DOUBLE,
          value_boolean BOOLEAN,
          value_text VARCHAR,
          unit VARCHAR,
          eligible BOOLEAN NOT NULL,
          missing_reason VARCHAR,
          quality_flag VARCHAR NOT NULL,
          observed_minutes DOUBLE,
          coverage_fraction DOUBLE,
          source_count INTEGER NOT NULL,
          evidence_ids_json JSON NOT NULL,
          calculated_at VARCHAR NOT NULL
        )
    """)
    connection.execute("""
        CREATE TABLE recovery_outcomes_canonical (
          canonical_outcome_id VARCHAR PRIMARY KEY,
          encounter_id VARCHAR NOT NULL,
          canonical_name VARCHAR NOT NULL,
          time_context VARCHAR NOT NULL,
          value_numeric DOUBLE,
          value_text VARCHAR,
          unit VARCHAR,
          measurement_time VARCHAR,
          location VARCHAR,
          selection_method VARCHAR NOT NULL,
          quality_flag VARCHAR NOT NULL,
          source_outcome_ids_json JSON NOT NULL,
          evidence_ids_json JSON NOT NULL,
          created_at VARCHAR NOT NULL
        )
    """)


def _insert_feature_definitions(connection: duckdb.DuckDBPyConnection, writer: FeatureWriter) -> None:
    rows = []
    for item in writer.definitions.values():
        rows.append((
            item.feature_definition_id, item.feature_name, item.wide_column, FEATURE_SET, "1.0.0",
            item.domain, item.value_type, item.unit, item.window_name, _json(item.source_tables),
            item.algorithm, item.threshold_operator, item.threshold_value, item.threshold_unit,
            item.eligibility_rule, item.missingness_rule, item.evidence_policy,
            _json(item.references), _now(),
        ))
    connection.executemany("INSERT INTO feature_definitions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)


def _insert_derived_rows(connection: duckdb.DuckDBPyConnection, writer: FeatureWriter) -> None:
    import pandas as pd

    columns = (
        "derived_feature_id", "encounter_id", "feature_definition_id", "feature_name", "window_name",
        "value_type", "value_numeric", "value_boolean", "value_text", "unit", "eligible",
        "missing_reason", "quality_flag", "observed_minutes", "coverage_fraction", "source_count",
        "evidence_ids_json", "calculated_at",
    )
    for start in range(0, len(writer.rows), 50000):
        frame = pd.DataFrame.from_records(writer.rows[start:start + 50000], columns=columns)
        for column in frame.columns:
            if str(frame[column].dtype).lower().startswith(("str", "string")):
                frame[column] = frame[column].astype(object)
        connection.register("_derived_batch", frame)
        try:
            connection.execute("INSERT INTO derived_features_long SELECT * FROM _derived_batch")
        finally:
            connection.unregister("_derived_batch")


def _create_wide_table(connection: duckdb.DuckDBPyConnection, writer: FeatureWriter) -> None:
    import pandas as pd

    columns = ["encounter_id", "patient_id", *writer.definitions.keys()]
    types = {"encounter_id": "VARCHAR", "patient_id": "VARCHAR"}
    for name, definition in writer.definitions.items():
        types[name] = {"boolean": "BOOLEAN", "integer": "BIGINT", "numeric": "DOUBLE"}.get(definition.value_type, "VARCHAR")
    connection.execute("CREATE TABLE encounter_features (" + ",".join(f'"{name}" {types[name]}' for name in columns) + ")")
    rows = [tuple(writer.wide[encounter_id].get(column) for column in columns) for encounter_id in writer.encounter_ids]
    frame = pd.DataFrame.from_records(rows, columns=columns)
    for column in frame.columns:
        if str(frame[column].dtype).lower().startswith(("str", "string")):
            frame[column] = frame[column].astype(object)
    connection.register("_wide_features", frame)
    try:
        connection.execute("INSERT INTO encounter_features SELECT * FROM _wide_features")
    finally:
        connection.unregister("_wide_features")


def _quantile(values: Sequence[float], probability: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = probability * (len(ordered) - 1)
    lower = int(math.floor(position))
    upper = int(math.ceil(position))
    if lower == upper:
        return ordered[lower]
    weight = position - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


def _continuous_summary(points: Sequence[tuple[datetime, float, str]]) -> dict[str, float]:
    values = [item[1] for item in points]
    if not values:
        return {}
    observed = sum(
        max(0.0, min(10.0, (right[0] - left[0]).total_seconds() / 60.0))
        for left, right in zip(points, points[1:])
    )
    return {
        "min": min(values),
        "max": max(values),
        "mean": statistics.fmean(values),
        "median": statistics.median(values),
        "std": statistics.stdev(values) if len(values) > 1 else 0.0,
        "p05": float(_quantile(values, 0.05)),
        "p95": float(_quantile(values, 0.95)),
        "valid_measurement_count": float(len(values)),
        "observed_minutes": observed,
    }


def _condition(value: float, operator: str, threshold: float) -> bool:
    if operator == "<":
        return value < threshold
    if operator == "<=":
        return value <= threshold
    if operator == ">":
        return value > threshold
    if operator == ">=":
        return value >= threshold
    raise ValueError(operator)


def _segment_metrics(y0: float, y1: float, minutes: float, operator: str, threshold: float) -> tuple[float, float]:
    """Return abnormal minutes and absolute threshold-area for a linear segment."""
    a0 = _condition(y0, operator, threshold)
    a1 = _condition(y1, operator, threshold)
    if y0 == y1:
        abnormal_minutes = minutes if a0 else 0.0
        area = abs(y0 - threshold) * abnormal_minutes if a0 else 0.0
        return abnormal_minutes, area
    if a0 == a1:
        if not a0:
            return 0.0, 0.0
        return minutes, (abs(y0 - threshold) + abs(y1 - threshold)) * minutes / 2.0
    fraction = (threshold - y0) / (y1 - y0)
    fraction = max(0.0, min(1.0, fraction))
    if a0:
        abnormal_minutes = minutes * fraction
        area = abs(y0 - threshold) * abnormal_minutes / 2.0
    else:
        abnormal_minutes = minutes * (1.0 - fraction)
        area = abs(y1 - threshold) * abnormal_minutes / 2.0
    return abnormal_minutes, area


def _threshold_summary(
    points: Sequence[tuple[datetime, float, str]],
    *,
    operator: str,
    threshold: float,
    window_minutes: float | None,
) -> dict[str, Any]:
    if not points:
        return {"any": None, "eligible_negative": False, "observed_minutes": 0.0, "coverage_fraction": 0.0}
    point_positive = any(_condition(item[1], operator, threshold) for item in points)
    observed = 0.0
    abnormal = 0.0
    area = 0.0
    longest = 0.0
    current = 0.0
    events = 0
    active = False
    for left, right in zip(points, points[1:]):
        gap = (right[0] - left[0]).total_seconds() / 60.0
        if gap <= 0 or gap > 10:
            active = False
            current = 0.0
            continue
        observed += gap
        bad_minutes, bad_area = _segment_metrics(left[1], right[1], gap, operator, threshold)
        abnormal += bad_minutes
        area += bad_area
        if bad_minutes > 0:
            if not active:
                events += 1
                active = True
            current += bad_minutes
            longest = max(longest, current)
        else:
            active = False
            current = 0.0
    coverage = 0.0 if not window_minutes or window_minutes <= 0 else min(1.0, observed / window_minutes)
    negative_eligible = len(points) >= 3 and coverage >= 0.80
    any_value: bool | None = True if point_positive else (False if negative_eligible else None)
    return {
        "any": any_value,
        "minutes": abnormal if (point_positive or negative_eligible) else None,
        "proportion": (abnormal / observed) if observed > 0 and (point_positive or negative_eligible) else None,
        "longest_event_minutes": longest if (point_positive or negative_eligible) else None,
        "event_count": events if (point_positive or negative_eligible) else None,
        "auc": area if (point_positive or negative_eligible) else None,
        "twa": area / observed if observed > 0 and (point_positive or negative_eligible) else None,
        "eligible_negative": negative_eligible,
        "observed_minutes": observed,
        "coverage_fraction": coverage,
        "quality_flag": "complete_observation" if negative_eligible else ("partial_observation" if point_positive else "insufficient_coverage"),
    }


def _public_term(term: str) -> str:
    cleaned = re.sub(r"\s+", " ", str(term or "")).strip()
    if not cleaned:
        return "missing"
    if _HAN_RE.search(cleaned):
        digest = hashlib.sha256(cleaned.encode("utf-8")).hexdigest()[:16]
        return f"restricted_term_{digest}"
    cleaned = re.sub(r"\b\d{4}[-/]\d{1,2}[-/]\d{1,2}\b", "[date]", cleaned)
    cleaned = re.sub(r"\b\d{5,}\b", "[identifier]", cleaned)
    return cleaned[:500]


def _procedure_rules(text: str) -> dict[str, str]:
    value = text.lower()
    if re.search(r"lobect|segmentect|wedge resect|pneumonect|lung resect|pulmonary resect", value):
        category = "lung_resection"
    elif re.search(r"pleur|decortication|empyema", value):
        category = "pleural_procedure"
    elif re.search(r"mediast|thym", value):
        category = "mediastinal_procedure"
    elif re.search(r"esoph", value):
        category = "esophageal_procedure"
    elif re.search(r"trache|bronch|airway", value):
        category = "airway_procedure"
    elif re.search(r"rib|chest wall|stern", value):
        category = "chest_wall_procedure"
    elif re.search(r"biopsy|explor|diagnostic", value):
        category = "diagnostic_or_exploratory"
    elif value.strip():
        category = "other_thoracic_procedure"
    else:
        category = "unknown"
    if "robot" in value:
        approach = "robotic"
    elif re.search(r"thoracosc|vats", value):
        approach = "thoracoscopic"
    elif re.search(r"thoracotom|open", value):
        approach = "open"
    else:
        approach = "unknown"
    if "wedge" in value:
        extent = "wedge"
    elif "segmentect" in value:
        extent = "segmentectomy"
    elif "bilobect" in value:
        extent = "bilobectomy"
    elif "lobect" in value:
        extent = "lobectomy"
    elif "pneumonect" in value:
        extent = "pneumonectomy"
    elif "sleeve" in value:
        extent = "sleeve"
    else:
        extent = "unknown"
    left = bool(re.search(r"\bleft\b", value))
    right = bool(re.search(r"\bright\b", value))
    laterality = "bilateral" if left and right else ("left" if left else ("right" if right else "unknown"))
    return {"procedure_category": category, "surgical_approach": approach, "resection_extent": extent, "procedure_laterality": laterality}


def _diagnosis_rule(text: str) -> str:
    value = text.lower()
    if re.search(r"lung|pulmonary", value) and re.search(r"tumou?r|cancer|carcin|nodule|mass|neoplasm", value):
        return "lung_neoplasm"
    if re.search(r"mediast|thym", value):
        return "mediastinal_lesion"
    if re.search(r"pleur|empyema|effusion", value):
        return "pleural_disease"
    if "esoph" in value:
        return "esophageal_disease"
    if re.search(r"trache|bronch|airway", value):
        return "airway_disease"
    if re.search(r"pneumonia|infection|inflammation|abscess|tuberc", value):
        return "infection_or_inflammation"
    if "pneumothorax" in value:
        return "pneumothorax"
    if re.search(r"trauma|fracture|injury", value):
        return "trauma"
    return "other" if value.strip() else "unknown"


_MEDICATION_RULES: tuple[tuple[str, str, str], ...] = (
    (r"remifentanil", "remifentanil", "opioid"),
    (r"sufentanil", "sufentanil", "opioid"),
    (r"fentanyl", "fentanyl", "opioid"),
    (r"morphine", "morphine", "opioid"),
    (r"oxycodone", "oxycodone", "opioid"),
    (r"propofol", "propofol", "intravenous_hypnotic"),
    (r"ciprofol", "ciprofol", "intravenous_hypnotic"),
    (r"remimazolam", "remimazolam", "intravenous_hypnotic"),
    (r"midazolam", "midazolam", "intravenous_hypnotic"),
    (r"etomidate", "etomidate", "intravenous_hypnotic"),
    (r"sevoflurane", "sevoflurane", "volatile_anesthetic"),
    (r"desflurane", "desflurane", "volatile_anesthetic"),
    (r"rocuronium", "rocuronium", "neuromuscular_blocker"),
    (r"cisatracurium", "cisatracurium", "neuromuscular_blocker"),
    (r"vecuronium", "vecuronium", "neuromuscular_blocker"),
    (r"dexmedetomidine", "dexmedetomidine", "alpha2_agonist"),
    (r"phenylephrine", "phenylephrine", "vasopressor_or_inotrope"),
    (r"norepinephrine|noradrenaline", "norepinephrine", "vasopressor_or_inotrope"),
    (r"epinephrine|adrenaline", "epinephrine", "vasopressor_or_inotrope"),
    (r"dopamine", "dopamine", "vasopressor_or_inotrope"),
    (r"ephedrine", "ephedrine", "vasopressor_or_inotrope"),
    (r"atropine", "atropine", "anticholinergic"),
    (r"granisetron", "granisetron", "antiemetic"),
    (r"ondansetron", "ondansetron", "antiemetic"),
    (r"dexamethasone", "dexamethasone", "corticosteroid"),
    (r"flurbiprofen|kaifen", "flurbiprofen_axetil", "nonopioid_analgesic"),
    (r"parecoxib", "parecoxib", "nonopioid_analgesic"),
    (r"acetaminophen|paracetamol", "acetaminophen", "nonopioid_analgesic"),
    (r"lidocaine", "lidocaine", "local_anesthetic"),
    (r"ropivacaine", "ropivacaine", "local_anesthetic"),
)


def _medication_rule(text: str) -> tuple[str, str, str]:
    value = text.lower()
    for pattern, generic, group in _MEDICATION_RULES:
        if re.search(pattern, value):
            return generic, group, "deterministic_dictionary"
    return "unknown", "unknown", "unresolved"


async def _llm_classify_terms(
    api: SupplementAPI,
    *,
    domain: str,
    terms: Sequence[str],
    candidates: Sequence[str],
) -> tuple[dict[str, str], list[dict[str, Any]]]:
    """Candidate-constrained three-role classification of identity-free English terms."""
    unique = sorted({_public_term(term) for term in terms if term and not _HAN_RE.search(str(term))})
    batches = [unique[index:index + 30] for index in range(0, len(unique), 30)]
    results: dict[str, str] = {}
    audit: list[dict[str, Any]] = []

    def validator(expected_ids: set[str]):
        def check(payload: Mapping[str, Any]) -> list[str]:
            rows = payload.get("classifications")
            if not isinstance(rows, list):
                return ["classifications must be a list"]
            errors: list[str] = []
            returned = set()
            for row in rows:
                if not isinstance(row, Mapping):
                    errors.append("classification row must be an object")
                    continue
                item_id = str(row.get("id", ""))
                code = str(row.get("code", ""))
                returned.add(item_id)
                if item_id not in expected_ids:
                    errors.append(f"unknown id {item_id}")
                if code not in candidates:
                    errors.append(f"invalid code {code}")
            if returned != expected_ids:
                errors.append("all and only supplied ids must be returned")
            return errors
        return check

    async def classify(batch: Sequence[str]) -> None:
        items = [{"id": hashlib.sha256(term.encode("utf-8")).hexdigest()[:16], "term": term} for term in batch]
        expected = {item["id"] for item in items}
        material = {"domain": domain, "allowed_codes": list(candidates), "items": items}
        system = (
            "Classify each identity-free perioperative term using only an allowed code. "
            "Do not infer unstated pathology, stage, malignancy, dose, or clinical events. "
            "Return JSON {classifications:[{id,code}]}. Use unknown when evidence is insufficient."
        )
        extract, extract_meta = await api.json_request(
            role=f"feature_{domain}_extractor", system=system, material=material,
            validator=validator(expected), thinking=False,
        )
        review, review_meta = await api.json_request(
            role=f"feature_{domain}_blind_reviewer", system=system, material=material,
            validator=validator(expected), thinking=False,
        )
        judge_material = dict(material)
        judge_material["extractor"] = extract
        judge_material["blind_reviewer"] = review
        judge, judge_meta = await api.json_request(
            role=f"feature_{domain}_judge",
            system=(system + " Adjudicate the two independent classifications. Return the same JSON shape."),
            material=judge_material, validator=validator(expected), thinking=True,
        )
        by_id = {item["id"]: item["term"] for item in items}
        for row in judge["classifications"]:
            results[by_id[str(row["id"])]] = str(row["code"])
        audit.append({
            "domain": domain, "item_count": len(items),
            "extractor_cache_key": extract_meta.get("cache_key"),
            "reviewer_cache_key": review_meta.get("cache_key"),
            "judge_cache_key": judge_meta.get("cache_key"),
            "cache_hits": sum(bool(meta.get("cache_hit")) for meta in (extract_meta, review_meta, judge_meta)),
        })

    await asyncio.gather(*(classify(batch) for batch in batches))
    return results, audit


def _insert_codebook_row(
    rows: list[tuple[Any, ...]], *, domain: str, term: str, code: str, label: str | None = None,
    unit: str | None = None, method: str, confidence: float | None, status: str,
    model: str | None = None, cache_key: str | None = None,
) -> None:
    public = _public_term(term)
    digest = hashlib.sha256(str(term).encode("utf-8")).hexdigest()
    rows.append((
        _stable_id("CMAP", FEATURE_SET, domain, digest, code), domain, digest, public, code,
        label or code.replace("_", " ").title(), unit, method, confidence, status,
        "tapdw-concepts-v1", model, cache_key, _now(),
    ))


def _build_static_features(connection: duckdb.DuckDBPyConnection, writer: FeatureWriter) -> None:
    baseline_fields = (
        ("age_years", "numeric", "years"), ("sex", "text", None), ("asa_class", "text", None),
        ("anesthesia_method", "text", None), ("surgery_urgency", "text", None),
        ("surgery_grade", "text", None), ("incision_class", "text", None),
        ("clinical_department", "text", None), ("operating_room_type", "text", None),
    )
    duration_specs = (
        ("operating_room_occupancy_minutes", "operating_room_entry", "operating_room_exit"),
        ("anesthesia_duration_minutes", "anesthesia_start", "anesthesia_end"),
        ("procedure_duration_minutes", "procedure_start", "procedure_end"),
        ("anesthesia_to_procedure_start_minutes", "anesthesia_start", "procedure_start"),
        ("procedure_end_to_anesthesia_end_minutes", "procedure_end", "anesthesia_end"),
        ("anesthesia_end_to_operating_room_exit_minutes", "anesthesia_end", "operating_room_exit"),
        ("operating_room_exit_to_pacu_admission_minutes", "operating_room_exit", "pacu_admission"),
        ("pacu_length_of_stay_minutes", "pacu_admission", "pacu_discharge"),
    )
    definitions: dict[str, FeatureDefinition] = {}
    for name, value_type, unit in baseline_fields:
        definitions[name] = writer.define(
            name, domain="baseline", value_type=value_type, unit=unit, sources=("encounters", "perioperative_registry"),
            algorithm="Canonical encounter value with supplemental registry priority.",
            eligibility="All encounters.", missingness="NULL when no canonical registry or legacy value exists.",
        )
    for name, _, _ in duration_specs:
        definitions[name] = writer.define(
            name, domain="perioperative_timing", value_type="numeric", unit="minutes",
            sources=("encounters", "perioperative_registry"),
            algorithm="Ordered event-time difference; one midnight rollover allowed; values outside 0 to 1440 minutes are NULL.",
            eligibility="Both source times are present and parseable.",
            missingness="NULL for missing times, repeated temporal reversal, or duration above 24 hours.",
        )
    for name, source in (("anesthesia_start_minute_of_day", "anesthesia_start"), ("procedure_start_minute_of_day", "procedure_start")):
        definitions[name] = writer.define(
            name, domain="perioperative_timing", value_type="numeric", unit="minutes_after_midnight",
            sources=("encounters",), algorithm=f"Hour, minute and second extracted from canonical {source}.",
            eligibility=f"Canonical {source} is present.", missingness="NULL when source time is missing or invalid.",
        )
    definitions["perioperative_cross_midnight"] = writer.define(
        "perioperative_cross_midnight", domain="perioperative_timing", value_type="boolean",
        sources=("encounters",), algorithm="True when any ordered canonical event pair crosses a calendar-day boundary.",
        eligibility="At least one canonical event time is present.",
        missingness="NULL when no canonical event time is available; otherwise false is an observed negative.",
    )
    for name, operator in (("pacu_los_ge_120min", ">="), ("pacu_los_gt_120min", ">")):
        definitions[name] = writer.define(
            name, domain="recovery", value_type="boolean", sources=("encounters",),
            algorithm="Computed from recalculated PACU length of stay; not copied from the registry indicator.",
            eligibility="Valid PACU admission and discharge timestamps.",
            missingness="NULL without a valid recalculated PACU stay.", threshold_operator=operator,
            threshold_value=120.0, threshold_unit="minutes",
        )

    rows = connection.execute("""
        SELECT encounter_id,registry_record_id,candidate_xls_source_file_id,
               age_years,sex,asa_class,anesthesia_method,surgery_urgency,surgery_grade,incision_class,
               clinical_department,operating_room_type,operating_room_entry,operating_room_exit,
               anesthesia_start,anesthesia_end,procedure_start,procedure_end,pacu_admission,pacu_discharge
        FROM encounters ORDER BY encounter_id
    """).fetchall()
    columns = [row[0] for row in connection.description]
    for raw in rows:
        row = dict(zip(columns, raw))
        encounter_id = str(row["encounter_id"])
        evidence = [row["registry_record_id"] or row["candidate_xls_source_file_id"]]
        for name, _, _ in baseline_fields:
            value = row[name]
            writer.emit(encounter_id, definitions[name], value, eligible=True, evidence_ids=evidence if value is not None else ())
        for name, start_field, end_field in duration_specs:
            value, error = _minutes_between(row[start_field], row[end_field])
            writer.emit(
                encounter_id, definitions[name], value, eligible=bool(row[start_field] and row[end_field]),
                missing_reason=error, quality_flag="derived" if value is not None else (error or "not_observed"),
                evidence_ids=evidence if value is not None else (),
            )
        for name, source in (("anesthesia_start_minute_of_day", "anesthesia_start"), ("procedure_start_minute_of_day", "procedure_start")):
            value = _minute_of_day(row[source])
            writer.emit(encounter_id, definitions[name], value, eligible=bool(row[source]), evidence_ids=evidence if value is not None else ())
        event_times = [_parse_datetime(row[field]) for field in (
            "operating_room_entry", "anesthesia_start", "procedure_start", "procedure_end",
            "anesthesia_end", "operating_room_exit", "pacu_admission", "pacu_discharge",
        )]
        present = [value for value in event_times if value is not None]
        cross_midnight = any(right.date() > left.date() for left, right in zip(present, present[1:])) if present else None
        writer.emit(encounter_id, definitions["perioperative_cross_midnight"], cross_midnight, eligible=bool(present), evidence_ids=evidence if cross_midnight is not None else ())
        pacu_los, _ = _minutes_between(row["pacu_admission"], row["pacu_discharge"])
        for name, operator in (("pacu_los_ge_120min", ">="), ("pacu_los_gt_120min", ">")):
            value = _condition(pacu_los, operator, 120.0) if pacu_los is not None else None
            writer.emit(encounter_id, definitions[name], value, eligible=pacu_los is not None, evidence_ids=evidence if value is not None else ())


def _build_recovery_canonical(connection: duckdb.DuckDBPyConnection, writer: FeatureWriter) -> dict[str, int]:
    aliases = {
        "steward_admission_score": ("steward", "admission", 0.0, 6.0, "score"),
        "steward_discharge_score": ("steward", "discharge", 0.0, 6.0, "score"),
        "steward_score": ("steward", "unspecified", 0.0, 6.0, "score"),
        "vas_admission_score": ("vas", "admission", 0.0, 10.0, "score"),
        "vas_discharge_score": ("vas", "discharge", 0.0, 10.0, "score"),
        "vas_score": ("vas", "unspecified", 0.0, 10.0, "score"),
        "pacu_admission_temperature": ("pacu_temperature", "admission", 30.0, 45.0, "deg_c"),
        "pacu_temperature": ("pacu_temperature", "unspecified", 30.0, 45.0, "deg_c"),
    }
    grouped: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in connection.execute("""
        SELECT recovery_outcome_id,encounter_id,outcome_name,value_numeric,value_text,unit,
               measurement_time,location,evidence_ids_json FROM recovery_outcomes
        ORDER BY encounter_id,recovery_outcome_id
    """).fetchall():
        outcome_id, encounter_id, name, numeric, text, unit, measurement_time, location, evidence_json = row
        normalized = re.sub(r"[^a-z0-9]+", "_", str(name or "").lower()).strip("_")
        if "steward" in normalized:
            context = "discharge" if any(token in normalized for token in ("discharge", "exit", "out")) else ("admission" if any(token in normalized for token in ("admission", "entry", "in")) else "unspecified")
            key = "steward"
            bounds = (0.0, 6.0)
            canonical_unit = "score"
        elif "vas" in normalized:
            context = "discharge" if any(token in normalized for token in ("discharge", "exit", "out")) else ("admission" if any(token in normalized for token in ("admission", "entry", "in")) else "unspecified")
            key = "vas"
            bounds = (0.0, 10.0)
            canonical_unit = "score"
        elif "temp" in normalized:
            explicit_pacu = "pacu" in normalized or "pacu" in str(location or "").lower()
            explicit_admission = any(token in normalized for token in ("admission", "entry", "in_pacu"))
            if not explicit_pacu:
                continue
            key = "pacu_temperature"
            context = "admission" if explicit_admission else "unspecified"
            bounds = (30.0, 45.0)
            canonical_unit = "deg_c"
        else:
            continue
        value = _safe_float(numeric)
        valid = value is not None and bounds[0] <= value <= bounds[1]
        try:
            evidence = json.loads(evidence_json or "[]")
        except json.JSONDecodeError:
            evidence = []
        grouped[(str(encounter_id), key, context)].append({
            "id": str(outcome_id), "value": value, "valid": valid, "unit": canonical_unit,
            "time": measurement_time, "location": location, "evidence": evidence,
        })
    canonical_rows: list[tuple[Any, ...]] = []
    selected: dict[tuple[str, str, str], dict[str, Any]] = {}
    out_of_range = 0
    for key, candidates in grouped.items():
        valid = [item for item in candidates if item["valid"]]
        if not valid:
            out_of_range += len(candidates)
            continue
        chosen = valid[-1]
        selected[key] = chosen
        encounter_id, canonical_name, context = key
        source_ids = [item["id"] for item in valid]
        evidence_ids = sorted({str(e) for item in valid for e in item["evidence"] if e}) or source_ids
        canonical_rows.append((
            _stable_id("ROCAN", encounter_id, canonical_name, context), encounter_id, canonical_name, context,
            chosen["value"], None, chosen["unit"], chosen["time"], chosen["location"],
            "latest_valid_context_specific_measurement", "canonical_valid_range",
            _json(source_ids), _json(evidence_ids), _now(),
        ))
    if canonical_rows:
        connection.executemany("INSERT INTO recovery_outcomes_canonical VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", canonical_rows)

    for canonical_name, context, unit in (
        ("steward", "unspecified", "score"), ("steward", "admission", "score"), ("steward", "discharge", "score"),
        ("vas", "unspecified", "score"), ("vas", "admission", "score"), ("vas", "discharge", "score"),
        ("pacu_temperature", "admission", "deg_c"),
    ):
        if canonical_name == "pacu_temperature":
            feature_name = "pacu_admission_temperature_c"
        elif context == "unspecified":
            feature_name = f"{canonical_name}_score"
        else:
            feature_name = f"{canonical_name}_{context}_score"
        definition = writer.define(
            feature_name, domain="recovery", value_type="numeric", unit=unit,
            sources=("recovery_outcomes_canonical", "recovery_outcomes"),
            algorithm="Select latest valid context-specific measurement after deterministic alias normalization.",
            eligibility="A context-specific measurement is documented.",
            missingness="NULL when unobserved or outside the prespecified valid range; no binary recovery endpoint is inferred.",
        )
        for encounter_id in writer.encounter_ids:
            item = selected.get((encounter_id, canonical_name, context))
            writer.emit(
                encounter_id, definition, item["value"] if item else None, eligible=item is not None,
                evidence_ids=([item["id"]] if item else ()),
                quality_flag="canonical_valid_range" if item else "not_observed",
            )
    return {"canonical_row_count": len(canonical_rows), "out_of_range_source_count": out_of_range}


def _build_text_and_team_features(
    connection: duckdb.DuckDBPyConnection,
    writer: FeatureWriter,
    *,
    llm_maps: Mapping[str, Mapping[str, str]],
    codebook_rows: list[tuple[Any, ...]],
    model: str,
) -> dict[str, int]:
    procedure_candidates = {
        "procedure_category": ("lung_resection", "pleural_procedure", "mediastinal_procedure", "esophageal_procedure", "airway_procedure", "chest_wall_procedure", "diagnostic_or_exploratory", "other_thoracic_procedure", "unknown"),
        "surgical_approach": ("robotic", "thoracoscopic", "open", "conversion", "other", "unknown"),
        "resection_extent": ("wedge", "segmentectomy", "lobectomy", "bilobectomy", "pneumonectomy", "sleeve", "other", "unknown"),
        "procedure_laterality": ("left", "right", "bilateral", "unknown"),
    }
    definitions: dict[str, FeatureDefinition] = {}
    for name in procedure_candidates:
        definitions[name] = writer.define(
            name, domain="procedure_phenotype", value_type="text", sources=("procedures", "perioperative_registry"),
            algorithm="Conservative deterministic text rules followed by candidate-constrained three-role adjudication for unresolved terms.",
            eligibility="At least one procedure record is available.",
            missingness="unknown for documented but unclassifiable text; NULL when no procedure record exists.",
        )
    definitions["surgical_position"] = writer.define(
        "surgical_position", domain="procedure_phenotype", value_type="text", sources=("procedures",),
        algorithm="Use documented normalized surgical position; do not infer from laterality or procedure name.",
        eligibility="At least one procedure row contains a position.",
        missingness="NULL when position is not documented.",
    )
    definitions["diagnosis_group"] = writer.define(
        "diagnosis_group", domain="diagnosis_phenotype", value_type="text", sources=("diagnoses", "perioperative_registry"),
        algorithm="Conservative deterministic diagnostic grouping followed by candidate-constrained adjudication; no unstated malignancy or stage is inferred.",
        eligibility="At least one diagnosis record is available.",
        missingness="unknown for documented but unclassifiable text; NULL when no diagnosis record exists.",
    )

    procedure_rows: dict[str, list[tuple[str, str, str | None]]] = defaultdict(list)
    for procedure_id, encounter_id, text, position in connection.execute("""
        SELECT procedure_id,encounter_id,procedure_text,surgical_position
        FROM procedures ORDER BY encounter_id,(procedure_type='registry_canonical') DESC,procedure_id
    """).fetchall():
        procedure_rows[str(encounter_id)].append((str(procedure_id), str(text or ""), position))
    diagnosis_rows: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for diagnosis_id, encounter_id, text in connection.execute("""
        SELECT diagnosis_id,encounter_id,diagnosis_text FROM diagnoses
        ORDER BY encounter_id,(diagnosis_type='registry_canonical') DESC,diagnosis_id
    """).fetchall():
        diagnosis_rows[str(encounter_id)].append((str(diagnosis_id), str(text or "")))

    for encounter_id in writer.encounter_ids:
        procedures = procedure_rows.get(encounter_id, [])
        if procedures:
            procedure_id, text, position = procedures[0]
            mapped = _procedure_rules(text)
            public = _public_term(text)
            for name, candidates in procedure_candidates.items():
                value = mapped[name]
                method = "deterministic_dictionary"
                if value in {"unknown", "other_thoracic_procedure"}:
                    llm_value = llm_maps.get(name, {}).get(public)
                    if llm_value in candidates:
                        value = llm_value
                        method = "deepseek_three_role"
                writer.emit(encounter_id, definitions[name], value, eligible=True, evidence_ids=[procedure_id])
                _insert_codebook_row(
                    codebook_rows, domain=name, term=text, code=value, method=method,
                    confidence=1.0 if method == "deterministic_dictionary" else 0.8,
                    status="mapped" if value != "unknown" else "unresolved", model=model if method.startswith("deepseek") else None,
                )
            normalized_position = str(position).strip().lower().replace(" ", "_") if position else None
            writer.emit(
                encounter_id, definitions["surgical_position"], normalized_position,
                eligible=position is not None, evidence_ids=[procedure_id] if position else (),
            )
        diagnoses = diagnosis_rows.get(encounter_id, [])
        if diagnoses:
            diagnosis_id, text = diagnoses[0]
            value = _diagnosis_rule(text)
            method = "deterministic_dictionary"
            if value in {"unknown", "other"}:
                llm_value = llm_maps.get("diagnosis_group", {}).get(_public_term(text))
                allowed = {"lung_neoplasm", "mediastinal_lesion", "pleural_disease", "esophageal_disease", "airway_disease", "infection_or_inflammation", "pneumothorax", "trauma", "other", "unknown"}
                if llm_value in allowed:
                    value = llm_value
                    method = "deepseek_three_role"
            writer.emit(encounter_id, definitions["diagnosis_group"], value, eligible=True, evidence_ids=[diagnosis_id])
            _insert_codebook_row(
                codebook_rows, domain="diagnosis_group", term=text, code=value, method=method,
                confidence=1.0 if method == "deterministic_dictionary" else 0.8,
                status="mapped" if value != "unknown" else "unresolved", model=model if method.startswith("deepseek") else None,
            )

    role_groups = {
        "surgeon_count": ("surgeon", "primary_surgeon", "operator"),
        "assistant_surgeon_count": ("assistant", "surgical_assistant", "assistant_surgeon"),
        "anesthesiologist_count": ("anesthesiologist", "anesthetist", "anesthesia_physician"),
        "anesthesia_support_count": ("anesthesia_assistant", "anesthesia_nurse", "anesthesia_support"),
        "scrub_nurse_count": ("scrub_nurse", "instrument_nurse"),
        "circulating_nurse_count": ("circulating_nurse", "roving_nurse"),
        "recovery_staff_count": ("pacu_nurse", "recovery_nurse", "recovery_staff"),
    }
    role_counts: dict[str, Counter[str]] = defaultdict(Counter)
    role_evidence: dict[tuple[str, str], list[str]] = defaultdict(list)
    total_staff: dict[str, set[str]] = defaultdict(set)
    total_evidence: dict[str, list[str]] = defaultdict(list)
    for assignment_id, encounter_id, staff_id, role in connection.execute(
        "SELECT staff_assignment_id,encounter_id,staff_id,lower(role) FROM staff_assignments"
    ).fetchall():
        encounter_id = str(encounter_id)
        staff_key = str(staff_id or assignment_id)
        total_staff[encounter_id].add(staff_key)
        total_evidence[encounter_id].append(str(assignment_id))
        normalized = re.sub(r"[^a-z0-9]+", "_", str(role or "")).strip("_")
        for feature_name, aliases in role_groups.items():
            if normalized in aliases or any(alias in normalized for alias in aliases):
                role_counts[encounter_id][feature_name] += 1
                role_evidence[(encounter_id, feature_name)].append(str(assignment_id))
                break
    for feature_name in (*role_groups.keys(), "total_team_count"):
        definition = writer.define(
            feature_name, domain="team_structure", value_type="integer", unit="persons",
            sources=("staff_assignments",), algorithm="Count distinct documented anonymous staff assignments in normalized role groups.",
            eligibility="At least one staff assignment is documented for the encounter.",
            missingness="NULL without systematic staff documentation; zero only when the staff source is present and the role is absent.",
        )
        for encounter_id in writer.encounter_ids:
            eligible = encounter_id in total_staff
            if feature_name == "total_team_count":
                value = len(total_staff.get(encounter_id, set())) if eligible else None
                evidence = total_evidence.get(encounter_id, [])
            else:
                value = role_counts[encounter_id][feature_name] if eligible else None
                evidence = role_evidence.get((encounter_id, feature_name), []) or (total_evidence.get(encounter_id, [])[:1] if eligible else [])
            writer.emit(encounter_id, definition, value, eligible=eligible, evidence_ids=evidence)
    return {
        "procedure_encounter_count": len(procedure_rows),
        "diagnosis_encounter_count": len(diagnosis_rows),
        "staff_eligible_encounter_count": len(total_staff),
    }


def _mass_to_mg(value: Any, unit: Any) -> float | None:
    number = _safe_float(value)
    normalized = re.sub(r"[^a-z]", "", str(unit or "").lower().replace("μ", "u").replace("µ", "u"))
    if number is None:
        return None
    if normalized in {"mg", "milligram", "milligrams"}:
        return number
    if normalized in {"g", "gram", "grams"}:
        return number * 1000.0
    if normalized in {"ug", "mcg", "microgram", "micrograms"}:
        return number / 1000.0
    return None


def _rate_to_canonical(value: Any, unit: Any) -> tuple[float, str] | None:
    number = _safe_float(value)
    if number is None:
        return None
    normalized = re.sub(r"\s+", "", str(unit or "").lower()).replace("μ", "u").replace("µ", "u")
    aliases = {
        "ml/h": "ml_per_hour", "ml/hr": "ml_per_hour", "ml/hour": "ml_per_hour",
        "mg/h": "mg_per_hour", "mg/hr": "mg_per_hour", "mg/hour": "mg_per_hour",
        "ug/min": "mcg_per_minute", "mcg/min": "mcg_per_minute",
    }
    code = aliases.get(normalized)
    return (number, code) if code else None


def _build_medication_features(
    connection: duckdb.DuckDBPyConnection,
    writer: FeatureWriter,
    *,
    llm_map: Mapping[str, str],
    codebook_rows: list[tuple[Any, ...]],
    model: str,
) -> dict[str, int]:
    classes = (
        "opioid", "intravenous_hypnotic", "volatile_anesthetic", "neuromuscular_blocker",
        "alpha2_agonist", "vasopressor_or_inotrope", "antiemetic", "corticosteroid",
        "nonopioid_analgesic", "local_anesthetic", "antibiotic", "anticholinergic", "other",
    )
    source_evidence: dict[str, list[str]] = defaultdict(list)
    for encounter_id, image_id in connection.execute("""
          SELECT encounter_id,image_id FROM image_index
          WHERE lower(coalesce(ocr_status,''))='success'
            AND lower(coalesce(image_role,'')) IN
              ('medication_record','medication_data','intraoperative_medication','preoperative_medication')
        """).fetchall():
        source_evidence[str(encounter_id)].append(str(image_id))
    eligible = set(source_evidence)
    medications: dict[str, list[dict[str, Any]]] = defaultdict(list)
    unresolved_terms: set[str] = set()
    for row in connection.execute("""
        SELECT medication_administration_id,encounter_id,medication_name,dose_value,dose_unit,
               rate_value,rate_unit,start_time,end_time,evidence_ids_json
        FROM medication_administrations ORDER BY encounter_id,medication_administration_id
    """).fetchall():
        medication_id, encounter_id, name, dose, dose_unit, rate, rate_unit, start, end, evidence_json = row
        generic, drug_class, method = _medication_rule(str(name or ""))
        if drug_class == "unknown":
            llm_value = llm_map.get(_public_term(str(name or "")))
            if llm_value in {*classes, "unknown"}:
                drug_class = llm_value
                method = "deepseek_three_role"
            else:
                unresolved_terms.add(str(name or ""))
        try:
            evidence = json.loads(evidence_json or "[]")
        except json.JSONDecodeError:
            evidence = []
        item = {
            "id": str(medication_id), "name": str(name or ""), "generic": generic,
            "class": drug_class, "method": method, "dose_mg": _mass_to_mg(dose, dose_unit),
            "dose_raw_present": dose is not None, "rate": _rate_to_canonical(rate, rate_unit),
            "duration": _minutes_between(start, end)[0] if start and end else None,
            "evidence": evidence,
        }
        medications[str(encounter_id)].append(item)
        _insert_codebook_row(
            codebook_rows, domain="medication", term=str(name or ""), code=(generic if generic != "unknown" else drug_class),
            method=method, confidence=1.0 if method == "deterministic_dictionary" else (0.8 if method.startswith("deepseek") else None),
            status="mapped" if drug_class != "unknown" else "unresolved", model=model if method.startswith("deepseek") else None,
        )

    for drug_class in classes:
        name = f"medication_class_{drug_class}_exposed"
        definition = writer.define(
            name, domain="medication", value_type="boolean", sources=("medication_administrations", "image_index"),
            algorithm="Any normalized medication in the class; false only with a successfully processed medication source.",
            eligibility="Successful medication image OCR or a positive normalized administration.",
            missingness="NULL when no class exposure is observed and medication-source completeness is unavailable.",
        )
        for encounter_id in writer.encounter_ids:
            positive = [item for item in medications.get(encounter_id, []) if item["class"] == drug_class]
            is_eligible = encounter_id in eligible
            value = True if positive else (False if is_eligible else None)
            evidence = [item["id"] for item in positive] or (source_evidence.get(encounter_id, [])[:1] if is_eligible else [])
            writer.emit(
                encounter_id, definition, value, eligible=is_eligible or bool(positive), evidence_ids=evidence,
                quality_flag="partial_observation" if positive and not is_eligible else ("complete_observation" if is_eligible else "source_unavailable"),
            )

    generics = sorted({generic for _, generic, _ in _MEDICATION_RULES})
    for generic in generics:
        dose_def = writer.define(
            f"{generic}_total_dose_mg", domain="medication", value_type="numeric", unit="mg",
            sources=("medication_administrations",), algorithm="Sum documented doses after exact g/mg/mcg conversion to mg.",
            eligibility="At least one administration of the generic drug with every included dose convertible to mass.",
            missingness="NULL for absent drug, absent dose, incompatible unit, or mixed unconvertible units.",
        )
        duration_def = writer.define(
            f"{generic}_infusion_duration_minutes", domain="medication", value_type="numeric", unit="minutes",
            sources=("medication_administrations",), algorithm="Sum valid documented infusion intervals with one midnight rollover allowed.",
            eligibility="At least one administration of the generic drug has valid start and end times.",
            missingness="NULL when infusion timing is absent or invalid.",
        )
        rate_defs = {
            unit: writer.define(
                f"{generic}_max_rate_{unit}", domain="medication", value_type="numeric", unit=unit,
                sources=("medication_administrations",), algorithm=f"Maximum documented compatible {unit} rate.",
                eligibility=f"At least one {generic} administration has a {unit} rate.",
                missingness="NULL when no compatible reliable rate is documented.",
            ) for unit in ("ml_per_hour", "mg_per_hour", "mcg_per_minute")
        }
        for encounter_id in writer.encounter_ids:
            rows = [item for item in medications.get(encounter_id, []) if item["generic"] == generic]
            doses = [item["dose_mg"] for item in rows if item["dose_mg"] is not None]
            dose_present = [item for item in rows if item["dose_raw_present"]]
            reliable_dose = bool(doses) and len(doses) == len(dose_present) and len(dose_present) == len(rows)
            writer.emit(
                encounter_id, dose_def, sum(doses) if reliable_dose else None, eligible=reliable_dose,
                evidence_ids=[item["id"] for item in rows] if reliable_dose else (),
                quality_flag="unit_normalized" if reliable_dose else "incompatible_or_missing_unit",
            )
            durations = [item["duration"] for item in rows if item["duration"] is not None]
            writer.emit(
                encounter_id, duration_def, sum(durations) if durations else None, eligible=bool(durations),
                evidence_ids=[item["id"] for item in rows if item["duration"] is not None],
            )
            for unit, definition in rate_defs.items():
                rates = [(item["rate"][0], item["id"]) for item in rows if item["rate"] and item["rate"][1] == unit]
                writer.emit(
                    encounter_id, definition, max((item[0] for item in rates), default=None), eligible=bool(rates),
                    evidence_ids=[item[1] for item in rates],
                )
    return {
        "medication_eligible_encounter_count": len(eligible),
        "medication_observed_encounter_count": len(medications),
        "unresolved_medication_term_count": len(unresolved_terms),
    }


def _volume_to_ml(value: Any, unit: Any) -> float | None:
    number = _safe_float(value)
    normalized = re.sub(r"[^a-z]", "", str(unit or "").lower())
    if number is None:
        return None
    if normalized in {"ml", "milliliter", "milliliters"}:
        return number
    if normalized in {"l", "liter", "liters"}:
        return number * 1000.0
    return None


def _fluid_concept(category: Any, name: Any) -> str:
    text = f"{category or ''} {name or ''}".lower()
    if re.search(r"total.*input|input.*total|total_in", text): return "explicit_total_input"
    if re.search(r"total.*output|output.*total|total_out", text): return "explicit_total_output"
    if re.search(r"crystalloid|ringer|saline", text): return "crystalloid"
    if re.search(r"colloid|gelatin|hydroxyethyl|albumin", text): return "colloid"
    if re.search(r"urine", text): return "urine_output"
    if re.search(r"blood loss|estimated blood", text): return "blood_loss"
    if re.search(r"red blood|rbc", text): return "red_blood_cells"
    if re.search(r"plasma|ffp", text): return "plasma"
    if re.search(r"platelet", text): return "platelets"
    if re.search(r"cryoprecipitate", text): return "cryoprecipitate"
    if re.search(r"autolog", text): return "autologous_blood"
    return "other"


def _build_fluid_features(connection: duckdb.DuckDBPyConnection, writer: FeatureWriter, codebook_rows: list[tuple[Any, ...]]) -> dict[str, int]:
    rows_by_encounter: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in connection.execute("""
        SELECT fluid_output_id,encounter_id,category,name,amount_value,amount_unit,evidence_ids_json
        FROM fluids_outputs ORDER BY encounter_id,fluid_output_id
    """).fetchall():
        fluid_id, encounter_id, category, name, amount, unit, evidence_json = row
        concept = _fluid_concept(category, name)
        try:
            evidence = json.loads(evidence_json or "[]")
        except json.JSONDecodeError:
            evidence = []
        normalized = {
            "id": str(fluid_id), "concept": concept, "volume_ml": _volume_to_ml(amount, unit),
            "units": _safe_float(amount) if re.sub(r"[^a-z]", "", str(unit or "").lower()) in {"u", "unit", "units"} else None,
            "evidence": evidence,
        }
        rows_by_encounter[str(encounter_id)].append(normalized)
        _insert_codebook_row(
            codebook_rows, domain="fluid", term=f"{category or ''} {name or ''}", code=concept,
            method="deterministic_dictionary", confidence=1.0, status="mapped",
        )
    volume_concepts = (
        "crystalloid", "colloid", "urine_output", "blood_loss", "red_blood_cells", "plasma",
        "platelets", "cryoprecipitate", "autologous_blood",
    )
    for concept in volume_concepts:
        definition = writer.define(
            f"{concept}_total_ml", domain="fluid_balance", value_type="numeric", unit="mL",
            sources=("fluids_outputs",), algorithm="Sum deduplicated compatible volume components after L-to-mL conversion.",
            eligibility="At least one compatible documented component exists.",
            missingness="NULL when unobserved or units are incompatible; never coerce unobserved to zero.",
        )
        unit_definition = None
        if concept in {"red_blood_cells", "plasma", "platelets", "cryoprecipitate", "autologous_blood"}:
            unit_definition = writer.define(
                f"{concept}_total_units", domain="fluid_balance", value_type="numeric", unit="units",
                sources=("fluids_outputs",), algorithm="Sum explicitly documented product units without mixing with volume.",
                eligibility="At least one compatible documented unit count exists.",
                missingness="NULL when unobserved or not recorded in units.",
            )
        for encounter_id in writer.encounter_ids:
            selected = [item for item in rows_by_encounter.get(encounter_id, []) if item["concept"] == concept]
            volumes = [item for item in selected if item["volume_ml"] is not None]
            writer.emit(
                encounter_id, definition, sum(item["volume_ml"] for item in volumes) if volumes else None,
                eligible=bool(volumes), evidence_ids=[item["id"] for item in volumes],
            )
            if unit_definition:
                units = [item for item in selected if item["units"] is not None]
                writer.emit(
                    encounter_id, unit_definition, sum(item["units"] for item in units) if units else None,
                    eligible=bool(units), evidence_ids=[item["id"] for item in units],
                )

    aggregate_defs = {}
    for name, value_type, unit in (
        ("total_input_ml", "numeric", "mL"), ("total_output_ml", "numeric", "mL"),
        ("net_fluid_balance_ml", "numeric", "mL"),
        ("total_input_calculation_method", "text", None), ("total_output_calculation_method", "text", None),
        ("explicit_vs_component_input_difference_ml", "numeric", "mL"),
        ("explicit_vs_component_output_difference_ml", "numeric", "mL"),
    ):
        aggregate_defs[name] = writer.define(
            name, domain="fluid_balance", value_type=value_type, unit=unit, sources=("fluids_outputs",),
            algorithm="Explicit total has priority; otherwise sum compatible deduplicated components. Difference fields retain explicit-versus-component discrepancies.",
            eligibility="A compatible explicit total or component set is documented.",
            missingness="NULL when no compatible observation exists; different units are never summed.",
        )
    for encounter_id in writer.encounter_ids:
        rows = rows_by_encounter.get(encounter_id, [])
        by_concept = defaultdict(list)
        for item in rows:
            by_concept[item["concept"]].append(item)
        explicit_in = [item for item in by_concept["explicit_total_input"] if item["volume_ml"] is not None]
        explicit_out = [item for item in by_concept["explicit_total_output"] if item["volume_ml"] is not None]
        input_components = [item for concept in ("crystalloid", "colloid", "red_blood_cells", "plasma", "platelets", "cryoprecipitate", "autologous_blood") for item in by_concept[concept] if item["volume_ml"] is not None]
        output_components = [item for concept in ("urine_output", "blood_loss") for item in by_concept[concept] if item["volume_ml"] is not None]
        component_in = sum(item["volume_ml"] for item in input_components) if input_components else None
        component_out = sum(item["volume_ml"] for item in output_components) if output_components else None
        total_in = sum(item["volume_ml"] for item in explicit_in) if explicit_in else component_in
        total_out = sum(item["volume_ml"] for item in explicit_out) if explicit_out else component_out
        method_in = "explicit_total" if explicit_in else ("component_sum" if input_components else None)
        method_out = "explicit_total" if explicit_out else ("component_sum" if output_components else None)
        in_evidence = [item["id"] for item in (explicit_in or input_components)]
        out_evidence = [item["id"] for item in (explicit_out or output_components)]
        values = {
            "total_input_ml": (total_in, in_evidence), "total_output_ml": (total_out, out_evidence),
            "net_fluid_balance_ml": ((total_in - total_out) if total_in is not None and total_out is not None else None, in_evidence + out_evidence),
            "total_input_calculation_method": (method_in, in_evidence), "total_output_calculation_method": (method_out, out_evidence),
            "explicit_vs_component_input_difference_ml": ((sum(item["volume_ml"] for item in explicit_in) - component_in) if explicit_in and component_in is not None else None, [item["id"] for item in explicit_in + input_components]),
            "explicit_vs_component_output_difference_ml": ((sum(item["volume_ml"] for item in explicit_out) - component_out) if explicit_out and component_out is not None else None, [item["id"] for item in explicit_out + output_components]),
        }
        for name, (value, evidence) in values.items():
            writer.emit(encounter_id, aggregate_defs[name], value, eligible=value is not None, evidence_ids=evidence if value is not None else ())
    return {"fluid_observed_encounter_count": len(rows_by_encounter)}


_VITAL_SOURCE_MAP: dict[str, tuple[str, int]] = {
    "arterial_pressure_mean": ("map", 0), "invasive_pressure_2_mean": ("map", 1),
    "noninvasive_pressure_mean": ("map", 2),
    "arterial_pressure_systolic": ("sbp", 0), "invasive_pressure_2_systolic": ("sbp", 1),
    "noninvasive_pressure_systolic": ("sbp", 2),
    "arterial_pressure_diastolic": ("dbp", 0), "invasive_pressure_2_diastolic": ("dbp", 1),
    "noninvasive_pressure_diastolic": ("dbp", 2),
    "heart_rate": ("heart_rate", 0), "pulse_rate": ("heart_rate", 1),
    "oxygen_saturation": ("spo2", 0), "temperature_1": ("temperature", 0),
    "end_tidal_carbon_dioxide": ("etco2", 0), "peak_airway_pressure": ("ppeak", 0),
    "plateau_airway_pressure": ("pplat", 0), "positive_end_expiratory_pressure": ("peep", 0),
    "exhaled_tidal_volume": ("tidal_volume", 0), "minute_ventilation": ("minute_ventilation", 0),
    "respiratory_rate": ("respiratory_rate", 0), "ventilator_respiratory_rate": ("respiratory_rate", 1),
    "anesthesia_depth_index": ("anesthesia_depth_index", 0),
}

_VITAL_RANGES = {
    "map": (10.0, 300.0), "sbp": (20.0, 350.0), "dbp": (5.0, 250.0),
    "heart_rate": (20.0, 250.0), "spo2": (50.0, 100.0), "temperature": (25.0, 45.0),
    "etco2": (5.0, 100.0), "ppeak": (1.0, 100.0), "pplat": (1.0, 80.0),
    "peep": (0.0, 50.0), "tidal_volume": (1.0, 2000.0), "minute_ventilation": (0.1, 50.0),
    "respiratory_rate": (1.0, 100.0), "anesthesia_depth_index": (0.0, 100.0),
}

_VITAL_UNITS = {
    "map": "mmHg", "sbp": "mmHg", "dbp": "mmHg", "heart_rate": "beats_per_minute",
    "spo2": "percent", "temperature": "deg_c", "etco2": "mmHg", "ppeak": "cmH2O",
    "pplat": "cmH2O", "peep": "cmH2O", "tidal_volume": "mL",
    "minute_ventilation": "L_per_minute", "respiratory_rate": "breaths_per_minute",
    "anesthesia_depth_index": "index",
}

_THRESHOLDS = (
    ("map", "lt65", "<", 65.0, "https://pmc.ncbi.nlm.nih.gov/articles/PMC11282474/"),
    ("map", "lt60", "<", 60.0, "https://pmc.ncbi.nlm.nih.gov/articles/PMC11282474/"),
    ("spo2", "lt90", "<", 90.0, "https://pmc.ncbi.nlm.nih.gov/articles/PMC2991088/"),
    ("spo2", "le85", "<=", 85.0, "https://pmc.ncbi.nlm.nih.gov/articles/PMC2991088/"),
    ("temperature", "lt36", "<", 36.0, "https://www.nice.org.uk/guidance/CG65/chapter/Context"),
    ("heart_rate", "lt50", "<", 50.0, "https://cpr.heart.org/"),
    ("heart_rate", "gt100", ">", 100.0, "https://cpr.heart.org/"),
    ("etco2", "lt30", "<", 30.0, "research_threshold"),
    ("etco2", "gt45", ">", 45.0, "research_threshold"),
    ("pplat", "gt30", ">", 30.0, "https://pmc.ncbi.nlm.nih.gov/articles/PMC10156545/"),
)


def _evidence_sample(points: Sequence[tuple[datetime, float, str]], limit: int = 50) -> list[str]:
    ids = list(dict.fromkeys(
        evidence_id
        for item in points if item[2]
        for evidence_id in str(item[2]).split("+") if evidence_id
    ))
    if len(ids) <= limit:
        return ids
    half = limit // 2
    return [*ids[:half], *ids[-half:]]


def _build_vital_features(connection: duckdb.DuckDBPyConnection, writer: FeatureWriter) -> dict[str, Any]:
    raw: dict[str, dict[str, dict[datetime, dict[int, list[tuple[float, str]]]]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
    )
    nibp: dict[str, dict[datetime, dict[str, list[tuple[float, str]]]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(list))
    )
    selected_sources = tuple(_VITAL_SOURCE_MAP)
    placeholders = ",".join("?" for _ in selected_sources)
    cursor = connection.execute(f"""
        SELECT v.encounter_id,v.concept_clean,v.measurement_datetime,v.time_local,v.day_offset,
               e.encounter_date,e.anesthesia_start,v.value_clean,v.vital_id
        FROM vitals_long v
        LEFT JOIN encounters e USING(encounter_id)
        WHERE v.concept_clean IN ({placeholders}) AND v.value_clean IS NOT NULL
        ORDER BY v.encounter_id,v.sequence_number
    """, list(selected_sources))
    invalid_values = 0
    while True:
        batch = cursor.fetchmany(50000)
        if not batch:
            break
        for encounter_id, source_concept, timestamp, time_local, day_offset, encounter_date, anesthesia_start, value, vital_id in batch:
            parsed = _parse_datetime(timestamp)
            if parsed is None and time_local:
                base = _parse_datetime(encounter_date) or _parse_datetime(anesthesia_start) or datetime(2000, 1, 1)
                try:
                    time_value = datetime.strptime(str(time_local).strip(), "%H:%M:%S").time()
                except ValueError:
                    try:
                        time_value = datetime.strptime(str(time_local).strip(), "%H:%M").time()
                    except ValueError:
                        time_value = None
                if time_value is not None:
                    parsed = datetime.combine(base.date(), time_value) + timedelta(days=int(day_offset or 0))
            target, rank = _VITAL_SOURCE_MAP[str(source_concept)]
            number = _safe_float(value)
            if parsed is None or number is None:
                invalid_values += 1
                continue
            lower, upper = _VITAL_RANGES[target]
            if number < lower or number > upper:
                invalid_values += 1
                continue
            encounter_id = str(encounter_id)
            raw[encounter_id][target][parsed][rank].append((number, str(vital_id)))
            if source_concept == "noninvasive_pressure_systolic":
                nibp[encounter_id][parsed]["sbp"].append((number, str(vital_id)))
            elif source_concept == "noninvasive_pressure_diastolic":
                nibp[encounter_id][parsed]["dbp"].append((number, str(vital_id)))
    for encounter_id, timestamps in nibp.items():
        for timestamp, values in timestamps.items():
            if values.get("sbp") and values.get("dbp"):
                sbp = statistics.median(item[0] for item in values["sbp"])
                dbp = statistics.median(item[0] for item in values["dbp"])
                if sbp >= dbp:
                    evidence = [item[1] for item in values["sbp"] + values["dbp"]]
                    raw[encounter_id]["map"][timestamp][3].append(((sbp + 2.0 * dbp) / 3.0, "+".join(evidence)))

    series: dict[str, dict[str, list[tuple[datetime, float, str]]]] = defaultdict(dict)
    for encounter_id, concepts in raw.items():
        for concept, timestamps in concepts.items():
            output = []
            for timestamp, ranked in sorted(timestamps.items()):
                rank = min(ranked)
                values = ranked[rank]
                output.append((timestamp, statistics.median(item[0] for item in values), "+".join(item[1] for item in values)))
            series[encounter_id][concept] = output

    encounters = {}
    for encounter_id, anesthesia_start, anesthesia_end in connection.execute(
        "SELECT encounter_id,anesthesia_start,anesthesia_end FROM encounters"
    ).fetchall():
        encounters[str(encounter_id)] = (_parse_datetime(anesthesia_start), _parse_datetime(anesthesia_end))
    continuous_metrics = ("min", "max", "mean", "median", "std", "p05", "p95", "valid_measurement_count", "observed_minutes", "coverage_fraction")
    definitions: dict[tuple[str, str, str], FeatureDefinition] = {}
    for concept in _VITAL_UNITS:
        for window in ("anesthesia_window", "monitor_window"):
            for metric in continuous_metrics:
                unit = (
                    "count" if metric == "valid_measurement_count" else
                    "minutes" if metric == "observed_minutes" else
                    "proportion" if metric == "coverage_fraction" else _VITAL_UNITS[concept]
                )
                value_type = "integer" if metric == "valid_measurement_count" else "numeric"
                name = f"{concept}_{metric}_{window}"
                definitions[(concept, metric, window)] = writer.define(
                    name, domain="vital_sign", value_type=value_type, unit=unit, window=window,
                    sources=("vitals_long", "encounters"),
                    algorithm="Same-time duplicates use the median; the preferred channel hierarchy is applied before summary statistics.",
                    eligibility="The analysis window is defined and at least one physiologically plausible measurement is present.",
                    missingness="NULL when the window or measurement is unavailable; zeros are not substituted for unobserved values.",
                )
    threshold_defs: dict[tuple[str, str, str, str], FeatureDefinition] = {}
    threshold_metrics = ("any", "minutes", "proportion", "longest_event_minutes", "event_count", "auc", "twa")
    for concept, token, operator, threshold, reference in _THRESHOLDS:
        for window in ("anesthesia_window", "monitor_window"):
            for metric in threshold_metrics:
                name = f"{concept}_{token}_{metric}_{window}"
                value_type = "boolean" if metric == "any" else ("integer" if metric == "event_count" else "numeric")
                unit = {
                    "any": None, "minutes": "minutes", "proportion": "proportion",
                    "longest_event_minutes": "minutes", "event_count": "count",
                    "auc": f"{_VITAL_UNITS[concept]}_minutes", "twa": _VITAL_UNITS[concept],
                }[metric]
                threshold_defs[(concept, token, metric, window)] = writer.define(
                    name, domain="vital_threshold", value_type=value_type, unit=unit, window=window,
                    sources=("vitals_long", "encounters"),
                    algorithm="Linear interpolation only across adjacent valid points no more than 10 minutes apart; duplicate timestamps use the median.",
                    eligibility="At least three valid points and at least 80% temporal coverage are required for a negative result; an observed positive may be retained under partial observation.",
                    missingness="NULL when an abnormality is not seen but completeness criteria are not met.",
                    threshold_operator=operator, threshold_value=threshold, threshold_unit=_VITAL_UNITS[concept], references=(reference,),
                )

    processed_windows = 0
    for encounter_id in writer.encounter_ids:
        encounter_series = series.get(encounter_id, {})
        anesthesia_start, anesthesia_end = encounters[encounter_id]
        if anesthesia_start and anesthesia_end and anesthesia_end < anesthesia_start:
            anesthesia_end += timedelta(days=1)
        all_points = [point for concept_points in encounter_series.values() for point in concept_points]
        monitor_start = min((item[0] for item in all_points), default=None)
        monitor_end = max((item[0] for item in all_points), default=None)
        windows = {
            "anesthesia_window": (anesthesia_start, anesthesia_end),
            "monitor_window": (monitor_start, monitor_end),
        }
        for window, (start, end) in windows.items():
            if start is None or end is None or end < start:
                continue
            window_minutes = (end - start).total_seconds() / 60.0
            if window_minutes < 0 or window_minutes > 1440:
                continue
            processed_windows += 1
            for concept in _VITAL_UNITS:
                points = [item for item in encounter_series.get(concept, []) if start <= item[0] <= end]
                if not points:
                    continue
                summary = _continuous_summary(points)
                coverage = min(1.0, summary.get("observed_minutes", 0.0) / window_minutes) if window_minutes > 0 else 0.0
                summary["coverage_fraction"] = coverage
                evidence = _evidence_sample(points)
                for metric in continuous_metrics:
                    value = summary.get(metric)
                    writer.emit(
                        encounter_id, definitions[(concept, metric, window)], value, eligible=True,
                        observed_minutes=summary.get("observed_minutes"), coverage_fraction=coverage,
                        evidence_ids=evidence, source_count=len(points),
                        quality_flag="preferred_channel_deduplicated",
                    )
                for threshold_concept, token, operator, threshold, _ in _THRESHOLDS:
                    if threshold_concept != concept:
                        continue
                    result = _threshold_summary(points, operator=operator, threshold=threshold, window_minutes=window_minutes)
                    for metric in threshold_metrics:
                        value = result.get(metric)
                        writer.emit(
                            encounter_id, threshold_defs[(concept, token, metric, window)], value,
                            eligible=bool(result["eligible_negative"] or result["any"] is True),
                            missing_reason="insufficient_temporal_coverage",
                            quality_flag=result["quality_flag"], observed_minutes=result["observed_minutes"],
                            coverage_fraction=result["coverage_fraction"], evidence_ids=evidence if value is not None else (),
                            source_count=len(points),
                        )
    return {
        "vital_series_encounter_count": len(series),
        "processed_vital_windows": processed_windows,
        "physiologically_invalid_value_count": invalid_values,
    }


async def _prepare_llm_maps(
    connection: duckdb.DuckDBPyConnection,
    *,
    model: str,
    concurrency: int,
) -> tuple[dict[str, dict[str, str]], list[dict[str, Any]]]:
    procedure_terms = [str(row[0]) for row in connection.execute(
        "SELECT DISTINCT procedure_text FROM procedures WHERE procedure_text IS NOT NULL AND trim(procedure_text)<>''"
    ).fetchall()]
    diagnosis_terms = [str(row[0]) for row in connection.execute(
        "SELECT DISTINCT diagnosis_text FROM diagnoses WHERE diagnosis_text IS NOT NULL AND trim(diagnosis_text)<>''"
    ).fetchall()]
    medication_terms = [str(row[0]) for row in connection.execute(
        "SELECT DISTINCT medication_name FROM medication_administrations WHERE medication_name IS NOT NULL AND trim(medication_name)<>''"
    ).fetchall()]
    requests: list[tuple[str, list[str], tuple[str, ...]]] = []
    for field, candidates in (
        ("procedure_category", ("lung_resection", "pleural_procedure", "mediastinal_procedure", "esophageal_procedure", "airway_procedure", "chest_wall_procedure", "diagnostic_or_exploratory", "other_thoracic_procedure", "unknown")),
        ("surgical_approach", ("robotic", "thoracoscopic", "open", "conversion", "other", "unknown")),
        ("resection_extent", ("wedge", "segmentectomy", "lobectomy", "bilobectomy", "pneumonectomy", "sleeve", "other", "unknown")),
        ("procedure_laterality", ("left", "right", "bilateral", "unknown")),
    ):
        unresolved = [term for term in procedure_terms if _procedure_rules(term)[field] in {"unknown", "other_thoracic_procedure"}]
        requests.append((field, unresolved, candidates))
    requests.append((
        "diagnosis_group", [term for term in diagnosis_terms if _diagnosis_rule(term) in {"unknown", "other"}],
        ("lung_neoplasm", "mediastinal_lesion", "pleural_disease", "esophageal_disease", "airway_disease", "infection_or_inflammation", "pneumothorax", "trauma", "other", "unknown"),
    ))
    requests.append((
        "medication_class", [term for term in medication_terms if _medication_rule(term)[1] == "unknown"],
        ("opioid", "intravenous_hypnotic", "volatile_anesthetic", "neuromuscular_blocker", "alpha2_agonist", "vasopressor_or_inotrope", "antiemetic", "corticosteroid", "nonopioid_analgesic", "local_anesthetic", "antibiotic", "anticholinergic", "other", "unknown"),
    ))
    requests = [(domain, terms, candidates) for domain, terms, candidates in requests if terms]
    if not requests:
        return {}, []
    maps: dict[str, dict[str, str]] = {}
    audit: list[dict[str, Any]] = []
    try:
        async with SupplementAPI(model=model, concurrency=concurrency) as api:
            async def run(domain: str, terms: list[str], candidates: tuple[str, ...]) -> None:
                try:
                    mapping, metadata = await _llm_classify_terms(
                        api, domain=domain, terms=terms, candidates=candidates,
                    )
                    maps[domain] = mapping
                    audit.extend(metadata)
                except BaseException as exc:
                    maps[domain] = {}
                    audit.append({
                        "domain": domain, "item_count": len(terms), "status": "model_unavailable",
                        "error_type": type(exc).__name__,
                    })
            await asyncio.gather(*(run(*request) for request in requests))
    except BaseException as exc:
        for domain, terms, _ in requests:
            maps[domain] = {}
            audit.append({
                "domain": domain, "item_count": len(terms), "status": "model_unavailable",
                "error_type": type(exc).__name__,
            })
    return maps, audit


def _deduplicate_codebook(rows: Sequence[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    result: dict[str, tuple[Any, ...]] = {}
    for row in rows:
        result[str(row[0])] = row
    return [result[key] for key in sorted(result)]


def _flush_writer(connection: duckdb.DuckDBPyConnection, writer: FeatureWriter) -> int:
    count = len(writer.rows)
    if count:
        _insert_derived_rows(connection, writer)
        writer.rows.clear()
    return count


def _database_feature_metrics(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    return {
        "feature_definition_count": int(connection.execute("SELECT count(*) FROM feature_definitions").fetchone()[0]),
        "derived_feature_row_count": int(connection.execute("SELECT count(*) FROM derived_features_long").fetchone()[0]),
        "non_null_feature_value_count": int(connection.execute("""
            SELECT count(*) FROM derived_features_long
            WHERE value_numeric IS NOT NULL OR value_boolean IS NOT NULL OR value_text IS NOT NULL
        """).fetchone()[0]),
        "encounter_feature_row_count": int(connection.execute("SELECT count(*) FROM encounter_features").fetchone()[0]),
        "encounter_feature_column_count": len(connection.execute("PRAGMA table_info('encounter_features')").fetchall()),
        "canonical_recovery_row_count": int(connection.execute("SELECT count(*) FROM recovery_outcomes_canonical").fetchone()[0]),
        "concept_codebook_row_count": int(connection.execute("SELECT count(*) FROM clinical_concept_codebook").fetchone()[0]),
    }


async def derive_features(
    *,
    base: str = RELEASE_ID,
    feature_set: str = FEATURE_SET,
    model: str = "deepseek-v4-flash",
    concurrency: int = 15,
    resume: bool = True,
) -> dict[str, Any]:
    if base != RELEASE_ID:
        raise RuntimeError("Feature derivation is locked to the TAPDW-1.0 base release")
    if feature_set != FEATURE_SET:
        raise RuntimeError(f"Unsupported feature set: {feature_set}")
    if concurrency < 1 or concurrency > 15:
        raise RuntimeError("Feature model concurrency must be between 1 and 15")
    _, base_database, base_manifest = _base_release_paths(base)
    base_sha = sha256_file(base_database)
    staging_database = STAGING_DIR / DATABASE_FILE
    if resume and CHECKPOINT_PATH.exists() and staging_database.exists():
        checkpoint = json.loads(CHECKPOINT_PATH.read_text(encoding="utf-8-sig"))
        if checkpoint.get("base_database_sha256") == base_sha and checkpoint.get("feature_set") == feature_set:
            connection = duckdb.connect(str(staging_database), read_only=True)
            try:
                metrics = _database_feature_metrics(connection)
            finally:
                connection.close()
            return {
                "status": "resumed", "feature_set": feature_set, "model": model,
                "global_concurrency": concurrency, "staging_database": str(staging_database), **metrics,
            }
    _safe_build_remove(STAGING_DIR)
    STAGING_DIR.mkdir(parents=True)
    shutil.copy2(base_database, staging_database)
    connection = duckdb.connect(str(staging_database))
    try:
        base_digests = _base_table_digests(connection)
        _create_feature_tables(connection)
        encounters = [(str(row[0]), str(row[1]) if row[1] is not None else None) for row in connection.execute(
            "SELECT encounter_id,patient_id FROM encounters ORDER BY encounter_id"
        ).fetchall()]
        writer = FeatureWriter(encounters)
        llm_maps, llm_audit = await _prepare_llm_maps(connection, model=model, concurrency=concurrency)
        component_metrics: dict[str, Any] = {}
        codebook_rows: list[tuple[Any, ...]] = []

        _build_static_features(connection, writer)
        component_metrics.update(_build_recovery_canonical(connection, writer))
        component_metrics.update(_build_text_and_team_features(
            connection, writer, llm_maps=llm_maps, codebook_rows=codebook_rows, model=model,
        ))
        component_metrics.update(_build_medication_features(
            connection, writer, llm_map=llm_maps.get("medication_class", {}),
            codebook_rows=codebook_rows, model=model,
        ))
        component_metrics.update(_build_fluid_features(connection, writer, codebook_rows))
        _flush_writer(connection, writer)
        component_metrics.update(_build_vital_features(connection, writer))
        _flush_writer(connection, writer)
        _insert_feature_definitions(connection, writer)
        connection.execute("""
            INSERT INTO derived_features_long
            SELECT 'DF_' || md5(e.encounter_id || '|' || f.feature_definition_id || '|' || f.window_name),
                   e.encounter_id,f.feature_definition_id,f.feature_name,f.window_name,f.value_type,
                   NULL,NULL,NULL,f.unit,FALSE,'source_unavailable','not_observed',NULL,NULL,0,
                   json('[]'),?
            FROM encounters e CROSS JOIN feature_definitions f
            LEFT JOIN derived_features_long d
              ON d.encounter_id=e.encounter_id AND d.feature_definition_id=f.feature_definition_id
             AND d.window_name=f.window_name
            WHERE d.derived_feature_id IS NULL
        """, [_now()])
        codebook_rows = _deduplicate_codebook(codebook_rows)
        if codebook_rows:
            connection.executemany("INSERT INTO clinical_concept_codebook VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", codebook_rows)
        _create_wide_table(connection, writer)
        connection.execute("CHECKPOINT")
        metrics = _database_feature_metrics(connection)
        final_base_digests = _base_table_digests(connection)
        if final_base_digests != base_digests:
            raise RuntimeError("One or more of the 24 base tables changed during feature derivation")
    finally:
        connection.close()
    checkpoint = {
        "database_name": DATABASE_NAME, "version": VERSION, "build_revision": BUILD_REVISION,
        "feature_set": feature_set, "model": model, "global_concurrency": concurrency,
        "base_database_sha256": base_sha, "base_build_revision": base_manifest.get("build_revision"),
        "base_table_digests": base_digests, "component_metrics": component_metrics,
        "llm_audit": llm_audit, "metrics": metrics, "completed_at": _now(),
    }
    atomic_write_json(CHECKPOINT_PATH, checkpoint)
    return {
        "status": "completed", "feature_set": feature_set, "model": model,
        "global_concurrency": concurrency, "staging_database": str(staging_database),
        "component_metrics": component_metrics, "llm_batches": len(llm_audit), **metrics,
    }


def _export_feature_table(connection: duckdb.DuckDBPyConnection, release_dir: Path, table: str) -> dict[str, Any]:
    if table != "derived_features_long":
        return _export_table(connection, release_dir, table)
    parquet_dir = release_dir / "parquet" / table
    parquet_dir.mkdir(parents=True, exist_ok=True)
    parquet_file = parquet_dir / "part-0.parquet"
    csv_dir = release_dir / "csv"
    csv_dir.mkdir(parents=True, exist_ok=True)
    csv_file = csv_dir / f"{table}.csv.gz"
    connection.execute(
        f"COPY (SELECT * FROM \"{table}\") TO '{_sql_path(parquet_file)}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    connection.execute(
        f"COPY (SELECT * FROM \"{table}\") TO '{_sql_path(csv_file)}' (FORMAT CSV, HEADER, COMPRESSION GZIP)"
    )
    _ensure_excel_utf8_bom(csv_file)
    return {
        "table_name": table,
        "row_count": int(connection.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0]),
        "parquet_relative_path": f"parquet/{table}/part-0.parquet",
        "parquet_sha256": _sha256_tree(parquet_dir),
        "csv_relative_path": f"csv/{csv_file.name}",
        "csv_sha256": sha256_file(csv_file),
    }


def _query_dicts(connection: duckdb.DuckDBPyConnection, query: str) -> list[dict[str, Any]]:
    cursor = connection.execute(query)
    columns = [item[0] for item in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _write_feature_reports(connection: duckdb.DuckDBPyConnection, reports_dir: Path, checkpoint: Mapping[str, Any]) -> list[dict[str, str]]:
    reports_dir.mkdir(parents=True, exist_ok=True)
    report_queries = {
        "feature_coverage.csv": """
          SELECT feature_name,window_name,count(*) AS encounter_rows,
                 count(*) FILTER (WHERE value_numeric IS NOT NULL OR value_boolean IS NOT NULL OR value_text IS NOT NULL) AS non_null_rows,
                 round(count(*) FILTER (WHERE value_numeric IS NOT NULL OR value_boolean IS NOT NULL OR value_text IS NOT NULL)/1775.0,6) AS overall_coverage,
                 count(*) FILTER (WHERE eligible) AS eligible_rows,
                 round(count(*) FILTER (WHERE (value_numeric IS NOT NULL OR value_boolean IS NOT NULL OR value_text IS NOT NULL) AND eligible)
                       /nullif(count(*) FILTER (WHERE eligible),0),6) AS eligible_coverage
          FROM derived_features_long GROUP BY 1,2 ORDER BY 1,2
        """,
        "threshold_prevalence.csv": """
          SELECT feature_name,window_name,
                 count(*) FILTER (WHERE value_boolean IS TRUE) AS positive_count,
                 count(*) FILTER (WHERE value_boolean IS FALSE) AS negative_count,
                 count(*) FILTER (WHERE value_boolean IS NULL) AS null_count,
                 round(count(*) FILTER (WHERE value_boolean IS TRUE)
                       /nullif(count(*) FILTER (WHERE value_boolean IS NOT NULL),0),6) AS prevalence_among_observed
          FROM derived_features_long
          WHERE feature_name LIKE '%_any_%' OR feature_name IN ('pacu_los_ge_120min','pacu_los_gt_120min')
          GROUP BY 1,2 ORDER BY 1,2
        """,
        "missingness_and_eligibility.csv": """
          SELECT feature_name,window_name,eligible,coalesce(missing_reason,'non_null') AS missing_reason,count(*) AS row_count
          FROM derived_features_long GROUP BY 1,2,3,4 ORDER BY 1,2,3,4
        """,
        "concept_mapping.csv": """
          SELECT domain,canonical_code,mapping_method,mapping_status,count(*) AS source_term_count,
                 round(avg(mapping_confidence),4) AS mean_mapping_confidence
          FROM clinical_concept_codebook GROUP BY 1,2,3,4 ORDER BY 1,2,3,4
        """,
        "feature_quality.csv": """
          SELECT quality_flag,count(*) AS row_count,
                 count(*) FILTER (WHERE value_numeric IS NOT NULL OR value_boolean IS NOT NULL OR value_text IS NOT NULL) AS non_null_rows
          FROM derived_features_long GROUP BY 1 ORDER BY 1
        """,
    }
    for filename, query in report_queries.items():
        rows = _query_dicts(connection, query)
        columns = list(rows[0]) if rows else ["status"]
        write_csv(reports_dir / filename, columns, rows)
    atomic_write_json(reports_dir / "feature_build_audit.json", {
        "feature_set": checkpoint.get("feature_set"),
        "model": checkpoint.get("model"),
        "global_concurrency": checkpoint.get("global_concurrency"),
        "component_metrics": checkpoint.get("component_metrics", {}),
        "llm_audit": checkpoint.get("llm_audit", []),
        "metrics": checkpoint.get("metrics", {}),
        "claim_limitation": "Automated three-role consistency and rule validation were used; no human clinical gold standard was available.",
    })
    return [
        {"relative_path": path.relative_to(reports_dir.parent).as_posix(), "sha256": sha256_file(path)}
        for path in sorted(reports_dir.glob("*")) if path.is_file()
    ]


def _public_text_findings(connection: duckdb.DuckDBPyConnection, pattern: str) -> list[str]:
    findings = []
    for table in FEATURE_TABLES:
        for _, column, kind, *_ in connection.execute(f"PRAGMA table_info('{table}')").fetchall():
            if str(kind).upper() not in {"VARCHAR", "JSON"}:
                continue
            count = int(connection.execute(
                f'SELECT count(*) FROM "{table}" WHERE regexp_matches(cast("{column}" AS VARCHAR), ?)', [pattern]
            ).fetchone()[0])
            if count:
                findings.append(f"{table}.{column}:{count}")
    return findings


def validate_features(
    *,
    strict: bool = False,
    release_dir: Path | None = None,
) -> dict[str, Any]:
    target = release_dir or (STAGING_DIR if CHECKPOINT_PATH.exists() else RELEASE_ROOT / RELEASE_ID)
    manifest_path = target / "release_manifest.json"
    checkpoint_path = target / "feature_build.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig")) if manifest_path.exists() else {}
    if checkpoint_path.exists():
        checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8-sig"))
    elif manifest.get("feature_build"):
        checkpoint = manifest["feature_build"]
    else:
        raise RuntimeError(f"Feature checkpoint not found in {target}")
    database = target / str(manifest.get("database_file", DATABASE_FILE))
    if not database.exists():
        raise RuntimeError(f"Feature database not found: {database}")
    connection = duckdb.connect(str(database), read_only=True)
    checks: list[dict[str, Any]] = []

    def add(name: str, observed: Any, expected: Any, passed: bool) -> None:
        checks.append({"check": name, "passed": bool(passed), "observed": observed, "expected": expected})

    tables = {row[0] for row in connection.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
    ).fetchall()}
    add("required_tables", sorted(tables), sorted(RELEASE_TABLES), tables == set(RELEASE_TABLES))
    for table, expected in (("source_files", 7614), ("patients", 1676), ("encounters", 1775), ("vitals_long", 1490806), ("encounter_features", 1775)):
        observed = int(connection.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0])
        add(f"row_count:{table}", observed, expected, observed == expected)
    monitor_points = int(connection.execute(
        "SELECT count(DISTINCT source_file_id || ':' || cast(sequence_number AS VARCHAR)) FROM vitals_long"
    ).fetchone()[0])
    add("monitor_timepoints", monitor_points, 73902, monitor_points == 73902)
    observed_digests = _base_table_digests(connection)
    expected_digests = checkpoint.get("base_table_digests", {})
    changed = [table for table in BASE_RELEASE_TABLES if observed_digests.get(table) != expected_digests.get(table)]
    add("base_24_tables_unchanged", changed, [], not changed)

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
    definition_coverage = connection.execute("""
        SELECT count(*),count(DISTINCT feature_definition_id) FROM derived_features_long
    """).fetchone()
    definition_count = int(connection.execute("SELECT count(*) FROM feature_definitions").fetchone()[0])
    add("all_definitions_have_encounter_rows", int(definition_coverage[1]), definition_count, int(definition_coverage[1]) == definition_count)
    orphan_features = int(connection.execute("""
        SELECT count(*) FROM derived_features_long d
        LEFT JOIN feature_definitions f USING(feature_definition_id)
        LEFT JOIN encounters e USING(encounter_id)
        WHERE f.feature_definition_id IS NULL OR e.encounter_id IS NULL
    """).fetchone()[0])
    add("feature_foreign_keys", orphan_features, 0, orphan_features == 0)
    nonnull_without_evidence = int(connection.execute("""
        SELECT count(*) FROM derived_features_long
        WHERE (value_numeric IS NOT NULL OR value_boolean IS NOT NULL OR value_text IS NOT NULL)
          AND (evidence_ids_json IS NULL OR json_array_length(evidence_ids_json)=0)
    """).fetchone()[0])
    add("nonnull_values_have_evidence", nonnull_without_evidence, 0, nonnull_without_evidence == 0)
    multi_value_rows = int(connection.execute("""
        SELECT count(*) FROM derived_features_long
        WHERE (CASE WHEN value_numeric IS NOT NULL THEN 1 ELSE 0 END
             + CASE WHEN value_boolean IS NOT NULL THEN 1 ELSE 0 END
             + CASE WHEN value_text IS NOT NULL THEN 1 ELSE 0 END) > 1
    """).fetchone()[0])
    add("one_typed_value_per_row", multi_value_rows, 0, multi_value_rows == 0)
    false_ineligible = int(connection.execute(
        "SELECT count(*) FROM derived_features_long WHERE value_boolean IS FALSE AND eligible IS NOT TRUE"
    ).fetchone()[0])
    add("observed_negative_requires_eligibility", false_ineligible, 0, false_ineligible == 0)
    invalid_threshold_negative = int(connection.execute("""
        SELECT count(*) FROM derived_features_long
        WHERE feature_name LIKE '%_any_%' AND value_boolean IS FALSE
          AND (source_count<3 OR coverage_fraction<0.8)
    """).fetchone()[0])
    add("threshold_negative_completeness", invalid_threshold_negative, 0, invalid_threshold_negative == 0)
    vital_monitor_encounters = int(connection.execute("""
        SELECT count(DISTINCT encounter_id) FROM derived_features_long
        WHERE feature_name LIKE '%_valid_measurement_count_monitor_window'
          AND value_numeric IS NOT NULL
    """).fetchone()[0])
    add("monitor_window_vital_encounter_coverage", vital_monitor_encounters, 1775, vital_monitor_encounters == 1775)
    invalid_recovery = int(connection.execute("""
        SELECT count(*) FROM recovery_outcomes_canonical
        WHERE (canonical_name='steward' AND (value_numeric<0 OR value_numeric>6))
           OR (canonical_name='vas' AND (value_numeric<0 OR value_numeric>10))
           OR (canonical_name='pacu_temperature' AND (value_numeric<30 OR value_numeric>45))
    """).fetchone()[0])
    add("canonical_recovery_ranges", invalid_recovery, 0, invalid_recovery == 0)
    forbidden_columns = [
        row[1] for row in connection.execute("PRAGMA table_info('encounter_features')").fetchall()
        if re.search(r"(^|_)(weekday|month|holiday|real_date)($|_)", str(row[1]), flags=re.I)
    ]
    add("real_calendar_features_absent", forbidden_columns, [], not forbidden_columns)
    han_pattern = f"[{chr(0x3400)}-{chr(0x4DBF)}{chr(0x4E00)}-{chr(0x9FFF)}{chr(0xF900)}-{chr(0xFAFF)}]"
    han = _public_text_findings(connection, han_pattern)
    add("english_only_feature_layer", han, [], not han)
    secrets = _public_text_findings(connection, "sk-[A-Za-z0-9_-]{8,}")
    add("api_key_absent", secrets, [], not secrets)
    paths = _public_text_findings(connection, "(^|[^A-Za-z])[A-Za-z]:[\\\\/]")
    add("absolute_paths_absent", paths, [], not paths)
    identity_columns = [
        f"{table}.{row[1]}" for table in FEATURE_TABLES
        for row in connection.execute(f"PRAGMA table_info('{table}')").fetchall()
        if str(row[1]).lower() in {"patient_name", "hospital_number", "medical_record_number", "real_date"}
    ]
    add("identity_columns_absent", identity_columns, [], not identity_columns)
    connection.close()

    if manifest:
        bom_failures = []
        hash_failures = []
        for table in manifest.get("tables", []):
            parquet = target / table["parquet_relative_path"]
            csv_path = target / table["csv_relative_path"]
            if not parquet.exists() or not csv_path.exists():
                hash_failures.append(f"{table['table_name']}:missing")
                continue
            if not _csv_has_bom(csv_path):
                bom_failures.append(table["table_name"])
            if _sha256_tree(parquet.parent) != table["parquet_sha256"]:
                hash_failures.append(f"{table['table_name']}:parquet")
            if sha256_file(csv_path) != table["csv_sha256"]:
                hash_failures.append(f"{table['table_name']}:csv")
        add("csv_utf8_bom", bom_failures, [], not bom_failures)
        add("export_hashes", hash_failures, [], not hash_failures)
        report_failures = [
            item["relative_path"] for item in manifest.get("reports", [])
            if not (target / item["relative_path"]).exists()
            or sha256_file(target / item["relative_path"]) != item["sha256"]
        ]
        add("report_hashes", report_failures, [], not report_failures)
        database_hash = sha256_file(database)
        add("database_hash", database_hash, manifest.get("database_sha256"), database_hash == manifest.get("database_sha256"))
        add("build_revision", manifest.get("build_revision"), BUILD_REVISION, manifest.get("build_revision") == BUILD_REVISION)
    failed = [item for item in checks if not item["passed"]]
    return {
        "release_id": RELEASE_ID, "version": VERSION, "build_revision": BUILD_REVISION,
        "feature_set": checkpoint.get("feature_set"), "validated_at": _now(), "strict": bool(strict),
        "passed": not failed, "checks": checks, "failed_checks": failed,
        "claim_limitation": "Automated three-role consistency and rule validation were used; no human clinical gold standard was available.",
    }


def apply_features(*, base: str = RELEASE_ID, overwrite: bool = False) -> dict[str, Any]:
    if base != RELEASE_ID:
        raise RuntimeError("Feature application is locked to the TAPDW-1.0 base release")
    if not overwrite:
        raise RuntimeError("In-place TAPDW 1.0 replacement requires --overwrite")
    if not CHECKPOINT_PATH.exists() or not (STAGING_DIR / DATABASE_FILE).exists():
        raise RuntimeError("Run derive-features before apply-features")
    current_dir, current_database, current_manifest = _base_release_paths(base)
    previous_database_sha256 = sha256_file(current_database)
    checkpoint = json.loads(CHECKPOINT_PATH.read_text(encoding="utf-8-sig"))
    if checkpoint.get("base_database_sha256") != previous_database_sha256:
        raise RuntimeError("The TAPDW 1.0 base changed after feature derivation; rerun derive-features")
    staging_validation = validate_features(strict=True, release_dir=STAGING_DIR)
    if not staging_validation["passed"]:
        raise RuntimeError(
            "Feature staging database failed strict validation: "
            + ", ".join(item["check"] for item in staging_validation["failed_checks"])
        )
    _safe_build_remove(BUILD_DIR)
    _safe_build_remove(ROLLBACK_DIR)
    shutil.copytree(current_dir, BUILD_DIR)
    build_database = BUILD_DIR / DATABASE_FILE
    shutil.copy2(STAGING_DIR / DATABASE_FILE, build_database)
    shutil.copy2(CHECKPOINT_PATH, BUILD_DIR / "feature_build.json")
    connection = duckdb.connect(str(build_database))
    try:
        feature_table_manifest = [_export_feature_table(connection, BUILD_DIR, table) for table in FEATURE_TABLES]
        connection.execute("CHECKPOINT")
        metrics = _database_feature_metrics(connection)
        report_manifest = _write_feature_reports(connection, BUILD_DIR / "reports", checkpoint)
    finally:
        connection.close()
    database_sha256 = sha256_file(build_database)
    quality_path = BUILD_DIR / "quality_report.json"
    quality = json.loads(quality_path.read_text(encoding="utf-8-sig")) if quality_path.exists() else {}
    quality.update({
        "database_name": DATABASE_NAME, "database_acronym": DATABASE_ACRONYM, "version": VERSION,
        "build_revision": BUILD_REVISION, "feature_set": FEATURE_SET, "created_at": _now(),
        "feature_metrics": metrics, "feature_component_metrics": checkpoint.get("component_metrics", {}),
        "feature_llm_batch_count": len(checkpoint.get("llm_audit", [])),
        "claim_limitation": "Automated three-role consistency and rule validation were used; no human clinical gold standard was available.",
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
        "contains_sensitive_identity_data": False, "feature_set": FEATURE_SET,
        "feature_policy": "Versioned research features preserve strict missingness, evidence lineage, conservative phenotyping, and unchanged base tables.",
        "feature_build": checkpoint, "reports": report_manifest,
        "tables": [*base_table_manifest, *feature_table_manifest],
    })
    atomic_write_json(BUILD_DIR / "release_manifest.json", manifest)
    validation = validate_features(strict=True, release_dir=BUILD_DIR)
    atomic_write_json(BUILD_DIR / "validation_report.json", validation)
    if not validation["passed"]:
        raise RuntimeError(
            "Feature release failed strict validation; current TAPDW 1.0 was not changed. Failed checks: "
            + ", ".join(item["check"] for item in validation["failed_checks"])
        )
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
