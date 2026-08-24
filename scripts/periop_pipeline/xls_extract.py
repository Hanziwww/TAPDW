from __future__ import annotations

import hashlib
import io
import json
import math
from collections import Counter, defaultdict
from datetime import datetime, time
from pathlib import Path
from typing import Any, Iterable

from openpyxl import load_workbook

from .common import (
    DATA_ROOT,
    RESTRICTED_ROOT,
    SILVER_ROOT,
    atomic_write_json,
    pseudonym,
    read_csv,
    stable_uuid,
    write_csv,
    write_parquet,
)
from .inventory import load_source_map


VITAL_COLUMNS = [
    "vital_id", "encounter_id", "patient_id", "source_file_id", "source_row",
    "source_column", "measurement_code", "label_raw", "concept_normalized",
    "unit_normalized", "sequence_index", "time_of_day", "elapsed_minute",
    "day_offset", "value_raw", "value_numeric", "is_blank", "is_zero",
    "zero_policy_applied", "value_clean", "range_flag", "quality_flag",
    "evidence_id",
]

ENCOUNTER_COLUMNS = [
    "encounter_id", "patient_id", "packet_id", "candidate_source_file_id",
    "acquisition_year", "acquisition_batch", "timepoint_raw", "laterality_raw",
    "sex_raw", "sex_normalized", "age_raw", "age_years", "weight_kg",
    "height_cm", "monitor_start_time", "monitor_end_time", "duration_minutes",
    "cross_midnight_flag", "measurement_timepoint_count", "template_signature",
    "clinical_date_shifted", "date_precision", "review_status",
]

ASSIGNMENT_COLUMNS = [
    "assignment_id", "source_file_id", "encounter_id", "assignment_state",
    "assignment_method", "confidence", "timepoint_raw", "laterality_raw",
    "review_status",
]


def _rules() -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    try:
        from .schemas import MONITOR_CODE_CANDIDATES, ZERO_RANGE_RULES
        return MONITOR_CODE_CANDIDATES, ZERO_RANGE_RULES
    except (ImportError, AttributeError):
        return {}, {}


def _string(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def _numeric(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _clock(value: Any) -> time | None:
    if isinstance(value, datetime):
        return value.time().replace(microsecond=0)
    if isinstance(value, time):
        return value.replace(microsecond=0)
    if isinstance(value, (int, float)) and 0 <= float(value) < 1:
        seconds = round(float(value) * 86400) % 86400
        return time(seconds // 3600, (seconds % 3600) // 60, seconds % 60)
    if isinstance(value, str):
        try:
            return time.fromisoformat(value.strip()).replace(microsecond=0)
        except ValueError:
            return None
    return None


def _demographics(values: tuple[Any, ...]) -> dict[str, str]:
    """Extract the five known Chinese demographic labels without altering raw text."""

    result: dict[str, str] = {}
    labels = {"姓名", "性别", "年龄", "体重", "身高"}
    for index, value in enumerate(values[:-1]):
        label = _string(value)
        if label in labels:
            result[label] = _string(values[index + 1])
    return result


def _clean_value(code: str, raw: Any) -> dict[str, Any]:
    _, rules = _rules()
    rule = rules.get(code, {})
    number = _numeric(raw)
    is_blank = raw is None or raw == ""
    is_zero = number == 0 if number is not None else False
    lower = rule.get("min")
    upper = rule.get("max")
    zero_is_missing = bool(rule.get("zero_is_missing", lower is not None and float(lower) > 0))
    if is_blank:
        clean = None
        quality = "missing_blank"
        zero_policy = "not_applicable"
    elif number is None:
        clean = None
        quality = "non_numeric"
        zero_policy = "not_applicable"
    elif is_zero and zero_is_missing:
        clean = None
        quality = "possible_not_measured_zero"
        zero_policy = "zero_to_null_by_code_rule"
    else:
        clean = number
        quality = "recorded"
        zero_policy = "zero_preserved" if is_zero else "not_applicable"
    if number is None:
        range_flag = "not_assessed"
    elif lower is not None and number < float(lower):
        range_flag = "below_expected"
    elif upper is not None and number > float(upper):
        range_flag = "above_expected"
    else:
        range_flag = "within_expected" if lower is not None or upper is not None else "not_assessed"
    return {
        "value_numeric": number,
        "is_blank": is_blank,
        "is_zero": is_zero,
        "zero_policy_applied": zero_policy,
        "value_clean": clean,
        "range_flag": range_flag,
        "quality_flag": quality,
    }


def extract_workbook(source: dict[str, str]) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]:
    path = DATA_ROOT / Path(source["relative_path"])
    workbook = load_workbook(io.BytesIO(path.read_bytes()), read_only=True, data_only=True)
    worksheet = workbook.active
    row1 = tuple(next(worksheet.iter_rows(min_row=1, max_row=1, values_only=True), tuple()))
    row2 = tuple(next(worksheet.iter_rows(min_row=2, max_row=2, values_only=True), tuple()))
    row3 = tuple(next(worksheet.iter_rows(min_row=3, max_row=3, values_only=True), tuple()))
    demographics = _demographics(row1)
    codes = [_string(value) for value in row2]
    labels = [_string(value) for value in row3]
    template_signature = hashlib.sha256(json.dumps({"codes": codes, "labels": labels}, ensure_ascii=False).encode()).hexdigest()
    encounter_id = stable_uuid("encounter-candidate", source["source_file_id"])
    candidates, _ = _rules()
    observations: list[dict[str, Any]] = []
    first_absolute: int | None = None
    previous_clock: int | None = None
    day_offset = 0
    sequence = 0
    for row_number, values in enumerate(worksheet.iter_rows(min_row=4, values_only=True), start=4):
        clock = _clock(values[0] if values else None)
        if clock is None:
            continue
        clock_minute = clock.hour * 60 + clock.minute
        if previous_clock is not None and clock_minute + 720 < previous_clock:
            day_offset += 1
        absolute_minute = clock_minute + day_offset * 1440
        first_absolute = absolute_minute if first_absolute is None else first_absolute
        previous_clock = clock_minute
        sequence += 1
        for column_index in range(1, max(len(codes), len(labels), len(values))):
            code = codes[column_index] if column_index < len(codes) else ""
            label = labels[column_index] if column_index < len(labels) else ""
            raw = values[column_index] if column_index < len(values) else None
            if not code and not label and (raw is None or raw == ""):
                continue
            code_key = code[:-2] if code.endswith(".0") else code
            concept = candidates.get(code_key, {})
            evidence_id = stable_uuid("evidence", source["source_file_id"], worksheet.title, row_number, column_index + 1)
            row = {
                "vital_id": stable_uuid("vital", source["source_file_id"], row_number, column_index + 1),
                "encounter_id": encounter_id,
                "patient_id": source["patient_id"],
                "source_file_id": source["source_file_id"],
                "source_row": row_number,
                "source_column": column_index + 1,
                "measurement_code": code_key,
                "label_raw": label,
                "concept_normalized": concept.get("concept", "unmapped_monitor_channel"),
                "unit_normalized": concept.get("unit", ""),
                "sequence_index": sequence,
                "time_of_day": clock.isoformat(),
                "elapsed_minute": absolute_minute - first_absolute,
                "day_offset": day_offset,
                "value_raw": _string(raw),
                **_clean_value(code_key, raw),
                "evidence_id": evidence_id,
            }
            observations.append(row)
    if not observations:
        raise RuntimeError(f"No monitoring observations parsed from {source['relative_path']}")
    time_rows = {row["sequence_index"]: row for row in observations}
    ordered_times = [time_rows[index] for index in sorted(time_rows)]
    start = ordered_times[0]
    end = ordered_times[-1]
    sex = demographics.get("性别", "")
    age_raw = demographics.get("年龄", "")
    encounter = {
        "encounter_id": encounter_id,
        "patient_id": source["patient_id"],
        "packet_id": source["packet_id"],
        "candidate_source_file_id": source["source_file_id"],
        "acquisition_year": source["year"],
        "acquisition_batch": source["acquisition_batch"],
        "timepoint_raw": source.get("role_suffix_raw", ""),
        "laterality_raw": source.get("laterality_raw", ""),
        "sex_raw": sex,
        "sex_normalized": "male" if sex == "男" else "female" if sex == "女" else "unknown",
        "age_raw": age_raw,
        "age_years": _numeric(age_raw),
        "weight_kg": _numeric(demographics.get("体重")),
        "height_cm": _numeric(demographics.get("身高")),
        "monitor_start_time": start["time_of_day"],
        "monitor_end_time": end["time_of_day"],
        "duration_minutes": end["elapsed_minute"],
        "cross_midnight_flag": int(end["day_offset"]) > 0,
        "measurement_timepoint_count": len(ordered_times),
        "template_signature": template_signature,
        "clinical_date_shifted": "",
        "date_precision": "unknown",
        "review_status": "candidate",
    }
    sex = demographics.get("性别", sex)
    encounter["sex_raw"] = sex
    encounter["sex_normalized"] = "male" if sex == "男" else "female" if sex == "女" else "unknown"
    encounter["age_raw"] = demographics.get("年龄", age_raw)
    encounter["age_years"] = _numeric(encounter["age_raw"])
    encounter["weight_kg"] = _numeric(demographics.get("体重"))
    encounter["height_cm"] = _numeric(demographics.get("身高"))
    restricted = {
        "encounter_id": encounter_id,
        "patient_id": source["patient_id"],
        "source_case_id": source["source_case_id"],
        "patient_name": demographics.get("姓名", ""),
        "batch_date": source.get("batch_date", ""),
        "relative_path": source["relative_path"],
    }
    restricted["patient_name"] = demographics.get("姓名", restricted["patient_name"])
    return encounter, restricted, observations


def extract_all_xls(*, resume: bool = True, year: str | None = None) -> dict[str, Any]:
    sources = [
        row for row in load_source_map()
        if row["extension"] == ".xls" and (not year or row["year"] == year)
    ]
    vitals_root = SILVER_ROOT / "vitals_long"
    meta_root = SILVER_ROOT / "encounter_candidates"
    issues: list[dict[str, Any]] = []
    parsed = 0
    skipped = 0
    total_observations = 0
    for source in sources:
        parquet_path = vitals_root / f"year={source['year']}" / f"source_file_id={source['source_file_id']}" / "part-0.parquet"
        meta_path = meta_root / f"{source['source_file_id']}.json"
        if resume and parquet_path.exists() and meta_path.exists():
            skipped += 1
            continue
        try:
            encounter, restricted, observations = extract_workbook(source)
            write_parquet(parquet_path, observations, VITAL_COLUMNS)
            atomic_write_json(meta_path, {"encounter": encounter, "restricted": restricted, "observation_count": len(observations)})
            parsed += 1
            total_observations += len(observations)
        except Exception as exc:
            issues.append({
                "issue_id": stable_uuid("issue", "xls", source["source_file_id"]),
                "source_file_id": source["source_file_id"],
                "encounter_id": "",
                "issue_type": "xls_parse_error",
                "severity": "error",
                "details": f"{type(exc).__name__}: {exc}",
                "resolution": "",
                "review_status": "open",
            })

    encounter_rows: list[dict[str, Any]] = []
    restricted_rows: list[dict[str, Any]] = []
    assignments: list[dict[str, Any]] = []
    for meta_path in sorted(meta_root.glob("*.json")):
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        encounter = meta["encounter"]
        if year and encounter["acquisition_year"] != year:
            continue
        encounter_rows.append(encounter)
        restricted_rows.append(meta["restricted"])
        assignments.append({
            "assignment_id": stable_uuid("assignment", encounter["candidate_source_file_id"], encounter["encounter_id"]),
            "source_file_id": encounter["candidate_source_file_id"],
            "encounter_id": encounter["encounter_id"],
            "assignment_state": "assigned",
            "assignment_method": "one_candidate_encounter_per_xls",
            "confidence": 1.0,
            "timepoint_raw": encounter["timepoint_raw"],
            "laterality_raw": encounter["laterality_raw"],
            "review_status": "machine_assigned",
        })
    write_csv(SILVER_ROOT / "encounters.csv", ENCOUNTER_COLUMNS, encounter_rows)
    write_parquet(SILVER_ROOT / "encounters.parquet", encounter_rows, ENCOUNTER_COLUMNS)
    write_csv(RESTRICTED_ROOT / "encounter_identity.csv", [
        "encounter_id", "patient_id", "source_case_id", "patient_name", "batch_date", "relative_path",
    ], restricted_rows)
    write_csv(SILVER_ROOT / "source_encounter_assignments.csv", ASSIGNMENT_COLUMNS, assignments)
    write_parquet(SILVER_ROOT / "source_encounter_assignments.parquet", assignments, ASSIGNMENT_COLUMNS)
    if issues:
        write_csv(SILVER_ROOT / "xls_parse_issues.csv", list(issues[0]), issues)
    return {
        "source_xls": len(sources),
        "parsed_now": parsed,
        "resumed": skipped,
        "observations_written_now": total_observations,
        "encounter_candidates": len(encounter_rows),
        "parse_errors": len(issues),
    }
