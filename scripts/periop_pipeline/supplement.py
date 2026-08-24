"""TAPDW 1.0 supplemental surgical-registry integration.

This module deliberately separates restricted workbook material from the
published warehouse.  Public artifacts contain stable anonymous record IDs,
English values, and hashes of source cells; names, hospital numbers, original
dates, source paths, and raw cell values stay beneath ``restricted_data``.
"""

from __future__ import annotations

import asyncio
import codecs
import csv
import gzip
import hashlib
import hmac
import json
import os
import random
import re
import secrets
import shutil
import subprocess
import tempfile
import time
import zipfile
from collections import Counter, defaultdict
from datetime import date, datetime, time as datetime_time, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence
from xml.etree import ElementTree as ET

import duckdb

from .common import (
    DATA_ROOT,
    OUTPUT_ROOT,
    PROJECT_ROOT,
    RELEASE_ROOT,
    atomic_write_json,
    atomic_write_text,
    canonical_json,
    parse_source_path,
    sha256_file,
    stable_uuid,
    write_csv,
)
from .llm import load_deepseek_api_key
from .repair import _export_table, _sha256_tree


DATABASE_NAME = "Thoracic Anesthesia Perioperative Data Warehouse"
DATABASE_ACRONYM = "TAPDW"
VERSION = "1.0"
RELEASE_ID = "TAPDW-1.0"
DATABASE_FILE = "TAPDW_v1.0.duckdb"
BUILD_REVISION = 2

RESTRICTED_SUPPLEMENT_ROOT = PROJECT_ROOT / "restricted_data" / "TAPDW-1.0-supplement"
AUDIT_PATH = RESTRICTED_SUPPLEMENT_ROOT / "audit.json"
ROWS_PATH = RESTRICTED_SUPPLEMENT_ROOT / "normalized_rows.jsonl"
CELLS_PATH = RESTRICTED_SUPPLEMENT_ROOT / "frozen_cells.jsonl"
MATCHES_PATH = RESTRICTED_SUPPLEMENT_ROOT / "matches.jsonl"
TRANSLATIONS_PATH = RESTRICTED_SUPPLEMENT_ROOT / "translations.json"
STAFF_MAP_PATH = RESTRICTED_SUPPLEMENT_ROOT / "staff_identity_map.csv"
STAFF_KEY_PATH = RESTRICTED_SUPPLEMENT_ROOT / "staff_hmac.key"

BASE_TABLES = (
    "source_files", "case_packets", "patients", "source_encounter_assignments",
    "image_index", "ocr_blocks", "monitor_codebook", "vitals_long", "encounters",
    "diagnoses", "procedures", "anesthesia_timeline", "medication_administrations",
    "fluids_outputs", "clinical_events", "recovery_outcomes", "staff_assignments",
    "structured_fields", "quality_issues", "field_evidence",
)
SUPPLEMENT_TABLES = (
    "perioperative_registry", "supplement_match_ledger",
    "spreadsheet_cell_evidence", "field_observations",
)
RELEASE_TABLES = (*BASE_TABLES, *SUPPLEMENT_TABLES)

_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
_REL_NS = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"
_HAN_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]")
_ERROR_VALUES = {"#VALUE!", "#REF!", "#N/A", "#DIV/0!", "#NAME?", "#NUM!", "#NULL!"}


HEADER_MAP = {
    "手术日期": "surgery_date",
    "手术室": "operating_room_type",
    "手术间": "operating_room_number",
    "住院号": "hospital_number",
    "患者姓名": "patient_name",
    "姓名": "patient_name",
    "性别": "sex",
    "年龄": "age_years",
    "临床科室": "clinical_department",
    "手术名称": "procedure_text",
    "麻醉方法": "anesthesia_method",
    "入PACU时间": "pacu_admission",
    "出PACU时间": "pacu_discharge",
    "手术类型": "surgery_urgency",
    "手术级别": "surgery_grade",
    "切口等级": "incision_class",
    "入室时间": "operating_room_entry",
    "麻醉开始时间": "anesthesia_start",
    "手术开始时间": "procedure_start",
    "手术结束时间": "procedure_end",
    "麻醉结束时间": "anesthesia_end",
    "出室时间": "operating_room_exit",
    "术前诊断": "diagnosis_text",
    "手术医生": "surgeon",
    "一助": "assistant_1",
    "二助": "assistant_2",
    "三助": "assistant_3",
    "主麻": "anesthesiologist_1",
    "副麻": "anesthesiologist_2",
    "麻醉助手": "anesthesia_assistant",
    "灌注医生": "perfusionist",
    "洗手护士1": "scrub_nurse_1",
    "洗手护士2": "scrub_nurse_2",
    "巡回护士1": "circulating_nurse_1",
    "巡回护士2": "circulating_nurse_2",
    "ASA分级": "asa_class",
    "PACU医师": "pacu_physician",
    "PACU护士": "pacu_nurse",
    "出PACUSteward评分": "discharge_steward_score",
    "Steward评分": "steward_score",
    "VAS评分": "vas_score",
    "入PACU体温": "pacu_temperature_c",
    "复苏室滞留时间": "pacu_stay_raw",
    "滞留小时": "pacu_stay_hours_formula",
    "滞留分钟": "pacu_stay_minutes_formula",
    "Patient_ID": "hospital_number",
    "patient_id": "hospital_number",
    "sex": "sex",
    "Age": "age_years",
    "age": "age_years",
    "inpacu": "pacu_admission",
    "outpacu": "pacu_discharge",
    "asa": "asa_class",
}

TIME_FIELDS = {
    "pacu_admission", "pacu_discharge", "operating_room_entry", "anesthesia_start",
    "procedure_start", "procedure_end", "anesthesia_end", "operating_room_exit",
}
STAFF_FIELDS = {
    "surgeon", "assistant_1", "assistant_2", "assistant_3", "anesthesiologist_1",
    "anesthesiologist_2", "anesthesia_assistant", "perfusionist", "scrub_nurse_1",
    "scrub_nurse_2", "circulating_nurse_1", "circulating_nurse_2", "pacu_physician",
    "pacu_nurse",
}
TRANSLATED_FIELDS = {
    "clinical_department", "anesthesia_method", "procedure_text", "diagnosis_text",
}
CANONICAL_ENCOUNTER_FIELDS = (
    "age_years", "sex", "encounter_date", "anesthesia_start", "anesthesia_end",
    "procedure_start", "procedure_end", "operating_room_type", "operating_room_number",
    "clinical_department", "anesthesia_method", "surgery_urgency", "surgery_grade",
    "incision_class", "asa_class", "operating_room_entry", "operating_room_exit",
    "pacu_admission", "pacu_discharge", "registry_record_id",
)

FIELD_ALIASES = {
    "surgery_date": "encounter_date",
}

STAFF_ROLES = {
    "surgeon": ("surgeon", 1),
    "assistant_1": ("assistant_surgeon", 1),
    "assistant_2": ("assistant_surgeon", 2),
    "assistant_3": ("assistant_surgeon", 3),
    "anesthesiologist_1": ("anesthesiologist", 1),
    "anesthesiologist_2": ("anesthesiologist", 2),
    "anesthesia_assistant": ("anesthesia_assistant", 1),
    "perfusionist": ("perfusionist", 1),
    "scrub_nurse_1": ("scrub_nurse", 1),
    "scrub_nurse_2": ("scrub_nurse", 2),
    "circulating_nurse_1": ("circulating_nurse", 1),
    "circulating_nurse_2": ("circulating_nurse", 2),
    "pacu_physician": ("recovery_room_physician", 1),
    "pacu_nurse": ("recovery_room_nurse", 1),
}


def _now() -> str:
    return datetime.now().astimezone().isoformat()


def _sha256_text(value: Any) -> str:
    return hashlib.sha256(str(value).encode("utf-8")).hexdigest()


def _sql_path(path: Path) -> str:
    return str(path.resolve()).replace("'", "''").replace("\\", "/")


def _safe_json_line(value: Mapping[str, Any]) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"


def _write_jsonl(path: Path, rows: Iterable[Mapping[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="\n") as stream:
            for row in rows:
                stream.write(_safe_json_line(row))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8") as stream:
        return [json.loads(line) for line in stream if line.strip()]


def _restrict_acl(path: Path) -> None:
    """Restrict the supplemental PHI directory to the current OS user."""

    path.mkdir(parents=True, exist_ok=True)
    if os.name != "nt":
        os.chmod(path, 0o700)
        return
    who = subprocess.run(["whoami"], check=True, capture_output=True, text=True).stdout.strip()
    directory_result = subprocess.run(
        ["icacls", str(path), "/inheritance:r", "/grant:r", f"{who}:(OI)(CI)F", "/C"],
        check=False, capture_output=True, text=True,
    )
    child_result = subprocess.run(
        ["icacls", str(path / "*"), "/inheritance:r", "/grant:r", f"{who}:F", "/T", "/C"],
        check=False, capture_output=True, text=True,
    )
    if directory_result.returncode != 0 or child_result.returncode not in {0, 2}:
        raise RuntimeError("Unable to restrict supplemental identity directory to the current Windows user")


def _discover_workbooks() -> list[Path]:
    candidates = sorted(DATA_ROOT.glob("*.xlsx"))
    selected = [path for path in candidates if path.name.startswith("20-24") or path.name.startswith("25")]
    if len(selected) != 2:
        raise RuntimeError(f"Expected exactly two supplemental registry workbooks; found {len(selected)}")
    return selected


def _column_index(address: str) -> int:
    letters = re.match(r"[A-Z]+", address.upper())
    if not letters:
        return 0
    value = 0
    for character in letters.group(0):
        value = value * 26 + ord(character) - 64
    return value


def _normalize_header(value: Any) -> str:
    return re.sub(r"[\s：:]+", "", str(value or "")).replace("＞", ">").strip()


def _sheet_alias(name: str) -> str:
    year_match = re.search(r"(?:^|\D)(20|21|22|23|24|25)(?:\D|$)", name)
    year = 2000 + int(year_match.group(1)) if year_match else 2025 if name == "Sheet1" else 0
    if name == "Sheet1":
        return "full_hospital_2025"
    return f"{'over_120min' if '120' in name else 'main'}_{year}"


def _sheet_year(alias: str) -> int:
    match = re.search(r"(20\d{2})$", alias)
    return int(match.group(1)) if match else 0


def _workbook_kind(path: Path) -> str:
    return "registry_2020_2024" if path.name.startswith("20-24") else "registry_2025"


def _workbook_source_id(path: Path, digest: str | None = None) -> str:
    return stable_uuid("source", f"supplement/{_workbook_kind(path)}.xlsx", digest or sha256_file(path))


class XLSXReader:
    """Small read-only OOXML reader retaining coordinates and cached values."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.archive = zipfile.ZipFile(path)
        self.shared_strings = self._shared_strings()
        self.date_styles = self._date_styles()
        self.sheets = self._sheets()

    def close(self) -> None:
        self.archive.close()

    def _shared_strings(self) -> list[str]:
        if "xl/sharedStrings.xml" not in self.archive.namelist():
            return []
        root = ET.fromstring(self.archive.read("xl/sharedStrings.xml"))
        return ["".join(node.text or "" for node in item.iter(_NS + "t")) for item in root]

    def _date_styles(self) -> dict[int, str]:
        if "xl/styles.xml" not in self.archive.namelist():
            return {}
        root = ET.fromstring(self.archive.read("xl/styles.xml"))
        custom = {
            int(node.attrib["numFmtId"]): node.attrib.get("formatCode", "")
            for node in root.findall(f"{_NS}numFmts/{_NS}numFmt")
        }
        builtin_date = {14, 15, 16, 17, 18, 19, 20, 21, 22, 45, 46, 47}
        output: dict[int, str] = {}
        xfs = root.find(_NS + "cellXfs")
        if xfs is None:
            return output
        for index, xf in enumerate(xfs):
            number_format = int(xf.attrib.get("numFmtId", "0"))
            code = custom.get(number_format, "")
            cleaned = re.sub(r'"[^"]*"|\\.', "", code.lower())
            if number_format in builtin_date or re.search(r"[ymdhis]", cleaned):
                output[index] = "time" if re.search(r"[hHsS]", code) and not re.search(r"[yYdD]", code) else "date"
        return output

    def _sheets(self) -> list[tuple[str, str]]:
        workbook = ET.fromstring(self.archive.read("xl/workbook.xml"))
        relationships = ET.fromstring(self.archive.read("xl/_rels/workbook.xml.rels"))
        targets = {node.attrib["Id"]: node.attrib["Target"] for node in relationships}
        output = []
        for sheet in workbook.find(_NS + "sheets") or []:
            target = targets[sheet.attrib[_REL_NS + "id"]].lstrip("/")
            if not target.startswith("xl/"):
                target = "xl/" + target
            output.append((sheet.attrib["name"], target))
        return output

    def _decode(self, cell: ET.Element) -> Any:
        kind = cell.attrib.get("t", "")
        value_node = cell.find(_NS + "v")
        raw = "" if value_node is None else value_node.text or ""
        if kind == "s":
            return self.shared_strings[int(raw)] if raw else ""
        if kind == "inlineStr":
            return "".join(node.text or "" for node in cell.iter(_NS + "t"))
        if kind == "b":
            return raw == "1"
        if kind in {"str", "e"}:
            return raw
        if not raw:
            return ""
        try:
            number = float(raw)
        except ValueError:
            return raw
        style = int(cell.attrib.get("s", "0"))
        date_kind = self.date_styles.get(style)
        if date_kind:
            parsed = datetime(1899, 12, 30) + timedelta(days=number)
            return parsed.strftime("%H:%M:%S") if date_kind == "time" else parsed.date().isoformat()
        return int(number) if number.is_integer() else number

    def iter_sheet_rows(self, target: str) -> tuple[str, Iterable[list[dict[str, Any]]]]:
        root = ET.fromstring(self.archive.read(target))
        dimension = root.find(_NS + "dimension")
        used_range = dimension.attrib.get("ref", "") if dimension is not None else ""
        sheet_data = root.find(_NS + "sheetData")

        def generate() -> Iterable[list[dict[str, Any]]]:
            if sheet_data is None:
                return
            for row in sheet_data:
                cells = []
                for cell in row:
                    address = cell.attrib.get("r", "")
                    formula = cell.find(_NS + "f")
                    value = self._decode(cell)
                    cells.append({
                        "address": address,
                        "column_index": _column_index(address),
                        "row": int(re.search(r"\d+", address).group(0)) if re.search(r"\d+", address) else 0,
                        "value": value,
                        "formula": formula.text if formula is not None else None,
                        "cell_type": cell.attrib.get("t", "number"),
                    })
                yield cells

        return used_range, generate()


def _is_missing(value: Any, field_name: str = "") -> bool:
    if value is None:
        return True
    text = str(value).strip()
    if not text or text.upper() in _ERROR_VALUES:
        return True
    if text in {"62", "62.0"} and (field_name in TIME_FIELDS or field_name in STAFF_FIELDS):
        return True
    return False


def _normalize_hospital_number(value: Any) -> str:
    if _is_missing(value):
        return ""
    text = str(value).strip()
    if re.fullmatch(r"\d+\.0", text):
        text = text[:-2]
    digits = re.sub(r"\D", "", text)
    return digits.lstrip("0") or "0" if digits else ""


def _normalize_date(value: Any) -> str:
    if _is_missing(value):
        return ""
    text = str(value).strip().replace("/", "-").replace(".", "-")
    for fmt in ("%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y%m%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            pass
    return ""


def _normalize_time(value: Any, field_name: str = "") -> str:
    if _is_missing(value, field_name):
        return ""
    if isinstance(value, (int, float)) and 0 <= float(value) < 1:
        seconds = round(float(value) * 86400) % 86400
        return f"{seconds // 3600:02d}:{seconds % 3600 // 60:02d}:{seconds % 60:02d}"
    text = str(value).strip()
    for fmt in ("%H:%M:%S", "%H:%M", "%H：%M", "%H.%M"):
        try:
            return datetime.strptime(text, fmt).time().strftime("%H:%M:%S")
        except ValueError:
            pass
    return ""


def _normalize_number(value: Any, field_name: str = "") -> float | None:
    if _is_missing(value, field_name):
        return None
    try:
        return float(str(value).strip())
    except ValueError:
        return None


def _roman(value: Any) -> str:
    if _is_missing(value):
        return ""
    text = str(value).strip().upper().replace("级", "").replace("ASA", "")
    table = {"Ⅰ": "I", "Ⅱ": "II", "Ⅲ": "III", "Ⅳ": "IV", "Ⅴ": "V", "Ⅵ": "VI"}
    for source, target in table.items():
        text = text.replace(source, target)
    match = re.search(r"\b(VI|IV|V|III|II|I)\b", text)
    return match.group(1) if match else ""


def _sex(value: Any) -> str:
    text = str(value or "").strip().lower()
    if text in {"女", "female", "f"}:
        return "female"
    if text in {"男", "male", "m"}:
        return "male"
    return ""


def _category(field: str, value: Any) -> str:
    if _is_missing(value, field):
        return ""
    text = str(value).strip()
    mappings = {
        "operating_room_type": {"手术": "operating_room", "介入": "interventional_room", "门诊": "outpatient_room"},
        "surgery_urgency": {"择期": "elective", "急诊": "emergency", "限期": "urgent"},
        "incision_class": {"其他": "other", "清洁": "clean", "污染": "contaminated", "感染": "infected"},
    }
    if field in {"surgery_grade", "asa_class"}:
        return _roman(text)
    result = mappings.get(field, {}).get(text, "")
    if result:
        return result
    return text if not _HAN_RE.search(text) else ""


def _normalized_cell_value(field: str, value: Any) -> Any:
    if field == "hospital_number":
        return _normalize_hospital_number(value)
    if field == "surgery_date":
        return _normalize_date(value)
    if field in TIME_FIELDS:
        return _normalize_time(value, field)
    if field in {"age_years", "steward_score", "discharge_steward_score", "vas_score", "pacu_temperature_c"}:
        return _normalize_number(value, field)
    if field == "sex":
        return _sex(value)
    if field in {"operating_room_type", "surgery_urgency", "surgery_grade", "incision_class", "asa_class"}:
        return _category(field, value)
    return "" if _is_missing(value, field) else str(value).strip()


def _row_header_map(rows: Sequence[list[dict[str, Any]]]) -> tuple[int, dict[int, str]]:
    best_row = 0
    best: dict[int, str] = {}
    for cells in rows[:10]:
        mapping: dict[int, str] = {}
        for cell in cells:
            field = HEADER_MAP.get(_normalize_header(cell.get("value")))
            if field:
                mapping[int(cell["column_index"])] = field
        if len(mapping) > len(best):
            best_row = cells[0]["row"] if cells else 0
            best = mapping
    return best_row, best


def _parse_workbooks() -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    normalized_rows: list[dict[str, Any]] = []
    frozen_cells: list[dict[str, Any]] = []
    workbook_entries: list[dict[str, Any]] = []
    for workbook in _discover_workbooks():
        digest = sha256_file(workbook)
        source_id = _workbook_source_id(workbook, digest)
        reader = XLSXReader(workbook)
        sheet_entries = []
        try:
            for sheet_name, target in reader.sheets:
                alias = _sheet_alias(sheet_name)
                used_range, generated = reader.iter_sheet_rows(target)
                rows = list(generated)
                for cells in rows:
                    for cell in cells:
                        if cell.get("value") in {None, ""} and not cell.get("formula"):
                            continue
                        cell_id = stable_uuid("supplement-frozen-cell", source_id, sheet_name, cell["address"])
                        frozen_cells.append({
                            "restricted_cell_id": cell_id,
                            "source_file_id": source_id,
                            "workbook_path": str(workbook.resolve()),
                            "sheet_name": sheet_name,
                            "worksheet_alias": alias,
                            "cell_address": cell["address"],
                            "row_number": cell["row"],
                            "value": cell.get("value"),
                            "formula": cell.get("formula"),
                            "cell_type": cell.get("cell_type"),
                            "value_sha256": _sha256_text(cell.get("value", "")),
                        })
                header_row, columns = _row_header_map(rows)
                sheet_entries.append({
                    "sheet_name": sheet_name,
                    "worksheet_alias": alias,
                    "used_range": used_range,
                    "header_row": header_row,
                    "standard_field_count": len(columns),
                })
                if not columns or alias == "full_hospital_2025":
                    continue
                year = _sheet_year(alias)
                is_derived = alias.startswith("over_120min")
                for cells in rows:
                    if not cells or int(cells[0]["row"]) <= header_row:
                        continue
                    by_column = {int(cell["column_index"]): cell for cell in cells}
                    values: dict[str, Any] = {}
                    evidence: dict[str, dict[str, Any]] = {}
                    for column_index, field in columns.items():
                        cell = by_column.get(column_index)
                        if cell is None:
                            continue
                        value = _normalized_cell_value(field, cell.get("value"))
                        values[field] = value
                        evidence[field] = {
                            "cell_address": cell["address"],
                            "value_sha256": _sha256_text(cell.get("value", "")),
                            "restricted_cell_id": stable_uuid(
                                "supplement-frozen-cell", source_id, sheet_name, cell["address"]
                            ),
                        }
                    if not values.get("hospital_number") and not values.get("surgery_date"):
                        continue
                    row_number = int(cells[0]["row"])
                    record_id = stable_uuid("supplement-row", source_id, alias, row_number)
                    normalized_rows.append({
                        "registry_record_id": record_id,
                        "source_file_id": source_id,
                        "workbook_kind": _workbook_kind(workbook),
                        "sheet_name": sheet_name,
                        "worksheet_alias": alias,
                        "source_row": row_number,
                        "year": year,
                        "source_role": "over_120min" if is_derived else "main",
                        "hospital_number": values.get("hospital_number", ""),
                        "patient_name": values.get("patient_name", ""),
                        "real_surgery_date": values.get("surgery_date", ""),
                        "values": values,
                        "cell_evidence": evidence,
                    })
            workbook_entries.append({
                "workbook_kind": _workbook_kind(workbook),
                "source_file_id": source_id,
                "restricted_path": str(workbook.resolve()),
                "size_bytes": workbook.stat().st_size,
                "sha256": digest,
                "sheets": sheet_entries,
            })
        finally:
            reader.close()
    audit = {
        "schema_version": "1.0",
        "created_at": _now(),
        "workbooks": workbook_entries,
        "normalized_row_count": len(normalized_rows),
        "frozen_nonempty_cell_count": len(frozen_cells),
        "row_counts": dict(sorted(Counter(row["worksheet_alias"] for row in normalized_rows).items())),
    }
    return normalized_rows, frozen_cells, audit


def audit_supplement(*, dry_run: bool = False) -> dict[str, Any]:
    """Freeze workbook structure/cells and normalize registry rows without modifying TAPDW."""

    _restrict_acl(RESTRICTED_SUPPLEMENT_ROOT)
    rows, cells, audit = _parse_workbooks()
    _write_jsonl(ROWS_PATH, rows)
    _write_jsonl(CELLS_PATH, cells)
    atomic_write_json(AUDIT_PATH, audit)
    _restrict_acl(RESTRICTED_SUPPLEMENT_ROOT)
    return {
        "status": "audited",
        "dry_run": bool(dry_run),
        "workbook_count": len(audit["workbooks"]),
        "normalized_row_count": len(rows),
        "frozen_nonempty_cell_count": len(cells),
        "row_counts": audit["row_counts"],
        "tapdw_modified": False,
    }


def _base_release_paths(base: str = RELEASE_ID) -> tuple[Path, Path, dict[str, Any]]:
    release_dir = RELEASE_ROOT / base
    manifest_path = release_dir / "release_manifest.json"
    if not manifest_path.exists():
        raise RuntimeError(f"Base release manifest not found: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig"))
    database = release_dir / str(manifest.get("database_file", DATABASE_FILE))
    if not database.exists():
        raise RuntimeError(f"Base TAPDW database not found: {database}")
    return release_dir, database, manifest


def _date_value(value: Any) -> date | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value)[:10]).date()
    except ValueError:
        return None


def _minutes_of_day(value: Any) -> int | None:
    if not value:
        return None
    text = str(value).strip()
    if "T" in text:
        text = text.split("T", 1)[1]
    elif " " in text and re.search(r"\d{2}:\d{2}", text):
        text = text.rsplit(" ", 1)[-1]
    match = re.search(r"(?<!\d)(\d{1,2}):(\d{2})(?::(\d{2}))?", text)
    if not match:
        return None
    hour, minute, second = (int(item or 0) for item in match.groups())
    if hour > 23 or minute > 59 or second > 59:
        return None
    return hour * 60 + minute + (1 if second >= 30 else 0)


def _circular_delta(left: Any, right: Any) -> int | None:
    a, b = _minutes_of_day(left), _minutes_of_day(right)
    if a is None or b is None:
        return None
    difference = abs(a - b)
    return min(difference, 1440 - difference)


def _current_encounters(database: Path) -> tuple[dict[str, dict[str, Any]], dict[tuple[int, str], list[str]]]:
    packet_identity: dict[str, tuple[int, str]] = {}
    for path in DATA_ROOT.rglob("*"):
        if not path.is_file() or path.parent == DATA_ROOT:
            continue
        metadata = parse_source_path(path)
        raw_case_id = str(metadata.get("source_case_id") or "")
        case_id = _normalize_hospital_number(raw_case_id)
        year = int(metadata.get("year") or 0)
        batch = str(metadata.get("acquisition_batch") or "")
        if not raw_case_id or not case_id or not year or not batch:
            continue
        packet_identity[stable_uuid("packet", year, batch, raw_case_id)] = (year, case_id)

    connection = duckdb.connect(str(database), read_only=True)
    procedure_rows = connection.execute("""
        SELECT encounter_id,string_agg(DISTINCT procedure_text,' | ')
        FROM procedures WHERE procedure_text IS NOT NULL AND trim(procedure_text)<>'' GROUP BY encounter_id
    """).fetchall()
    diagnosis_rows = connection.execute("""
        SELECT encounter_id,string_agg(DISTINCT diagnosis_text,' | ')
        FROM diagnoses WHERE diagnosis_text IS NOT NULL AND trim(diagnosis_text)<>'' GROUP BY encounter_id
    """).fetchall()
    procedures = {str(key): value for key, value in procedure_rows}
    diagnoses = {str(key): value for key, value in diagnosis_rows}
    rows = connection.execute("""
        SELECT e.encounter_id,e.patient_id,e.packet_id,p.date_shift_days,
               e.encounter_date,e.anesthesia_start,e.anesthesia_end,
               e.procedure_start,e.procedure_end,e.monitor_start_time,e.monitor_end_time
        FROM encounters e JOIN patients p USING(patient_id)
    """).fetchall()
    connection.close()

    encounters: dict[str, dict[str, Any]] = {}
    index: dict[tuple[int, str], list[str]] = defaultdict(list)
    for row in rows:
        encounter_id, patient_id, packet_id, shift, encounter_date, anesthesia_start, anesthesia_end, procedure_start, procedure_end, monitor_start, monitor_end = row
        identity = packet_identity.get(str(packet_id))
        if identity is None:
            continue
        year, case_id = identity
        item = {
            "encounter_id": str(encounter_id),
            "patient_id": str(patient_id),
            "packet_id": str(packet_id),
            "year": year,
            "case_id": case_id,
            "date_shift_days": int(shift or 0),
            "encounter_date": encounter_date,
            "anesthesia_start": anesthesia_start,
            "anesthesia_end": anesthesia_end,
            "procedure_start": procedure_start,
            "procedure_end": procedure_end,
            "monitor_start_time": monitor_start,
            "monitor_end_time": monitor_end,
            "procedure_text": procedures.get(str(encounter_id), ""),
            "diagnosis_text": diagnoses.get(str(encounter_id), ""),
        }
        encounters[str(encounter_id)] = item
        index[(year, case_id)].append(str(encounter_id))
    return encounters, index


def _derived_key(row: Mapping[str, Any]) -> tuple[int, str, str]:
    return (
        int(row.get("year") or 0),
        str(row.get("hospital_number") or ""),
        str(row.get("real_surgery_date") or ""),
    )


def _effective_rows(rows: Sequence[Mapping[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Merge derived-sheet duplicates into main rows and retain non-main additions."""

    import copy

    main = [copy.deepcopy(dict(row)) for row in rows if row.get("source_role") == "main"]
    derived = [copy.deepcopy(dict(row)) for row in rows if row.get("source_role") == "over_120min"]
    by_key: dict[tuple[int, str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in main:
        by_key[_derived_key(row)].append(row)
        row["enrichment_records"] = []
    derived_ledger: list[dict[str, Any]] = []
    recovery_fields = {
        "discharge_steward_score", "steward_score", "vas_score", "pacu_temperature_c",
        "pacu_stay_raw", "pacu_stay_hours_formula", "pacu_stay_minutes_formula",
        "pacu_physician", "pacu_nurse",
    }
    nonmain: list[dict[str, Any]] = []
    for row in derived:
        candidates = by_key.get(_derived_key(row), [])
        if len(candidates) > 1:
            start = str(row.get("values", {}).get("procedure_start") or "")
            exact = [item for item in candidates if str(item.get("values", {}).get("procedure_start") or "") == start and start]
            if len(exact) == 1:
                candidates = exact
        if len(candidates) == 1:
            parent = candidates[0]
            parent["enrichment_records"].append(row["registry_record_id"])
            for field, value in row.get("values", {}).items():
                if field in recovery_fields or _is_missing(parent.get("values", {}).get(field), field):
                    if not _is_missing(value, field):
                        parent.setdefault("values", {})[field] = value
                        evidence = row.get("cell_evidence", {}).get(field)
                        if evidence:
                            parent.setdefault("cell_evidence", {})[field] = evidence
            derived_ledger.append({
                "record": row,
                "parent_record_id": parent["registry_record_id"],
                "status": "derived_duplicate_enrichment",
            })
        else:
            row["enrichment_records"] = []
            nonmain.append(row)
    return [*main, *nonmain], derived_ledger


def _candidate_score(row: Mapping[str, Any], encounter: Mapping[str, Any]) -> tuple[int, dict[str, Any]]:
    score = 100
    details: dict[str, Any] = {"exact_hospital_number_and_year": True, "relative_day_difference": None, "time_deltas_minutes": {}}
    real_date = _date_value(row.get("real_surgery_date"))
    shifted = real_date + timedelta(days=int(encounter.get("date_shift_days") or 0)) if real_date else None
    existing_date = _date_value(encounter.get("encounter_date"))
    if shifted and existing_date:
        day_delta = (shifted - existing_date).days
        details["relative_day_difference"] = day_delta
        if day_delta == 0:
            score += 1000
        elif abs(day_delta) <= 1:
            score += 80
    for field in ("anesthesia_start", "procedure_start", "procedure_end", "anesthesia_end"):
        delta = _circular_delta(row.get("values", {}).get(field), encounter.get(field))
        details["time_deltas_minutes"][field] = delta
        if delta is not None:
            if delta <= 5:
                score += 100
            elif delta <= 30:
                score += 25
    return score, details


def _candidate_edges(
    rows: Sequence[Mapping[str, Any]],
    encounters: Mapping[str, Mapping[str, Any]],
    index: Mapping[tuple[int, str], Sequence[str]],
) -> dict[str, list[dict[str, Any]]]:
    output: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        key = (int(row.get("year") or 0), str(row.get("hospital_number") or ""))
        candidates = []
        for encounter_id in index.get(key, []):
            encounter = encounters[encounter_id]
            score, details = _candidate_score(row, encounter)
            candidates.append({"encounter_id": encounter_id, "score": score, "details": details})
        output[str(row["registry_record_id"])] = sorted(candidates, key=lambda item: (-item["score"], item["encounter_id"]))
    return output


def _maximum_weight_assignment(edges: Mapping[str, Sequence[Mapping[str, Any]]]) -> dict[str, str]:
    try:
        import networkx as nx
    except ImportError as exc:
        raise RuntimeError("networkx is required for global one-to-one supplement matching") from exc
    graph = nx.Graph()
    for record_id, candidates in edges.items():
        row_node = f"row:{record_id}"
        graph.add_node(row_node, bipartite=0)
        for candidate in candidates:
            encounter_node = f"enc:{candidate['encounter_id']}"
            graph.add_node(encounter_node, bipartite=1)
            graph.add_edge(row_node, encounter_node, weight=int(candidate["score"]))
    matching = nx.algorithms.matching.max_weight_matching(graph, maxcardinality=True, weight="weight")
    output: dict[str, str] = {}
    for left, right in matching:
        if left.startswith("enc:"):
            left, right = right, left
        if left.startswith("row:") and right.startswith("enc:"):
            output[left[4:]] = right[4:]
    return output


def _deterministic_matches(
    rows: Sequence[Mapping[str, Any]],
    edges: Mapping[str, Sequence[Mapping[str, Any]]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], set[str]]:
    assignment = _maximum_weight_assignment(edges)
    accepted: list[dict[str, Any]] = []
    ambiguous: list[dict[str, Any]] = []
    used: set[str] = set()
    for row in rows:
        record_id = str(row["registry_record_id"])
        candidates = list(edges.get(record_id, []))
        if int(row.get("year") or 0) <= 2022:
            accepted.append({
                "record": row, "encounter_id": None, "match_method": "excluded",
                "match_score": None, "confidence_status": "excluded",
                "candidate_count": len(candidates), "exclusion_reason": "out_of_scope_no_existing_encounter",
            })
            continue
        if not candidates:
            accepted.append({
                "record": row, "encounter_id": None, "match_method": "excluded",
                "match_score": None, "confidence_status": "excluded",
                "candidate_count": 0, "exclusion_reason": "out_of_scope_no_existing_encounter",
            })
            continue
        assigned = assignment.get(record_id)
        selected = next((item for item in candidates if item["encounter_id"] == assigned), None)
        top = candidates[0]
        runner_up = candidates[1] if len(candidates) > 1 else None
        margin = int(top["score"]) - int(runner_up["score"]) if runner_up else int(top["score"])
        date_exact = top["details"].get("relative_day_difference") == 0
        strong_time = sum(
            delta is not None and delta <= 5
            for delta in top["details"].get("time_deltas_minutes", {}).values()
        )
        deterministic = len(candidates) == 1 or (
            assigned == top["encounter_id"] and date_exact and (margin >= 100 or strong_time >= 2)
        )
        if deterministic and selected and assigned not in used:
            used.add(str(assigned))
            accepted.append({
                "record": row, "encounter_id": str(assigned),
                "match_method": "deterministic_global_max_weight",
                "match_score": int(selected["score"]), "confidence_status": "high",
                "candidate_count": len(candidates), "exclusion_reason": None,
                "candidate_details": selected["details"],
            })
        else:
            ambiguous.append({"record": row, "candidates": candidates})
    return accepted, ambiguous, used


class SupplementAPI:
    """Shared connection pool, semaphore, retry policy, and disk cache."""

    def __init__(self, *, model: str, concurrency: int) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be positive")
        self.model = model
        self.concurrency = concurrency
        self.semaphore = asyncio.Semaphore(concurrency)
        self.client: Any = None
        self.http_client: Any = None
        self.cache_root = RESTRICTED_SUPPLEMENT_ROOT / "api_cache"

    async def __aenter__(self) -> "SupplementAPI":
        import httpx
        from openai import AsyncOpenAI

        key = load_deepseek_api_key()
        self.http_client = httpx.AsyncClient(
            limits=httpx.Limits(
                max_connections=max(30, self.concurrency * 2),
                max_keepalive_connections=max(15, self.concurrency),
                keepalive_expiry=60,
            ),
            timeout=httpx.Timeout(120.0),
        )
        self.client = AsyncOpenAI(
            api_key=key,
            base_url="https://api.deepseek.com",
            http_client=self.http_client,
            max_retries=0,
            timeout=120.0,
        )
        key = ""
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        if self.client is not None:
            await self.client.close()

    def _cache_path(self, role: str, messages: Sequence[Mapping[str, Any]]) -> tuple[str, Path]:
        cache_key = _sha256_text(canonical_json({
            "model": self.model, "role": role, "prompt_version": "tapdw-supplement-v1",
            "request": list(messages),
        }))
        return cache_key, self.cache_root / role / cache_key[:2] / f"{cache_key}.json"

    @staticmethod
    def _parse(content: Any) -> dict[str, Any]:
        text = str(content or "").strip()
        fenced = re.fullmatch(r"```(?:json)?\s*(.*?)\s*```", text, flags=re.I | re.S)
        if fenced:
            text = fenced.group(1)
        value = json.loads(text)
        if not isinstance(value, dict):
            raise ValueError("model output must be a JSON object")
        return value

    async def json_request(
        self,
        *,
        role: str,
        system: str,
        material: Mapping[str, Any],
        validator: Any,
        thinking: bool = False,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        messages = [
            {"role": "system", "content": system},
            {"role": "user", "content": canonical_json(material)},
        ]
        cache_key, cache_path = self._cache_path(role, messages)
        if cache_path.exists():
            cached = json.loads(cache_path.read_text(encoding="utf-8"))
            result = cached.get("result")
            if isinstance(result, dict) and not validator(result):
                return result, {"cache_key": cache_key, "cache_hit": True, "usage": cached.get("usage", {})}

        repair_messages = list(messages)
        total_usage: Counter[str] = Counter()
        last_errors: list[str] = []
        transport_attempts = 0
        for repair_attempt in range(3):
            response = None
            for retry in range(6):
                transport_attempts += 1
                kwargs: dict[str, Any] = {
                    "model": self.model,
                    "messages": repair_messages,
                    "response_format": {"type": "json_object"},
                    "temperature": 0,
                    "max_tokens": 8192,
                    "extra_body": {"thinking": {"type": "enabled" if thinking else "disabled"}},
                }
                if thinking:
                    kwargs["reasoning_effort"] = "high"
                try:
                    async with self.semaphore:
                        response = await self.client.chat.completions.create(**kwargs)
                    break
                except BaseException as exc:
                    status = getattr(exc, "status_code", None)
                    retryable = status == 429 or isinstance(status, int) and 500 <= status <= 599
                    retryable = retryable or "timeout" in type(exc).__name__.lower() or "connection" in type(exc).__name__.lower()
                    if not retryable or retry >= 5:
                        raise
                    delay = min(30.0, 2 ** retry) * (1 + random.random() * 0.25)
                    await asyncio.sleep(delay)
            if response is None:
                raise RuntimeError("DeepSeek returned no response")
            usage = getattr(response, "usage", None)
            if usage is not None:
                for key in ("prompt_tokens", "completion_tokens", "total_tokens"):
                    value = getattr(usage, key, None)
                    if isinstance(value, int):
                        total_usage[key] += value
            try:
                result = self._parse(response.choices[0].message.content)
                last_errors = list(validator(result))
            except (ValueError, json.JSONDecodeError) as exc:
                result = {}
                last_errors = [str(exc)]
            if not last_errors:
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                atomic_write_json(cache_path, {
                    "cache_key": cache_key, "model": self.model, "role": role,
                    "result": result, "usage": dict(total_usage), "created_at": _now(),
                })
                return result, {
                    "cache_key": cache_key, "cache_hit": False, "usage": dict(total_usage),
                    "repair_attempts": repair_attempt, "transport_attempts": transport_attempts,
                }
            repair_messages.extend([
                {"role": "assistant", "content": json.dumps(result, ensure_ascii=False)},
                {"role": "user", "content": "Repair the JSON only. Errors: " + "; ".join(last_errors[:20])},
            ])
        raise RuntimeError("DeepSeek JSON validation failed after two repairs: " + "; ".join(last_errors[:10]))


def _match_packet(
    item: Mapping[str, Any],
    encounters: Mapping[str, Mapping[str, Any]],
    used: set[str],
) -> tuple[dict[str, Any], set[str]]:
    row = item["record"]
    candidates = [candidate for candidate in item["candidates"] if candidate["encounter_id"] not in used]
    evidence_ids: set[str] = set()
    candidate_material = []
    for index, candidate in enumerate(candidates, start=1):
        encounter = encounters[candidate["encounter_id"]]
        evidence = []
        day_delta = candidate["details"].get("relative_day_difference")
        if day_delta is not None:
            evidence_id = f"C{index}_RELATIVE_DATE"
            evidence.append({"evidence_id": evidence_id, "relative_day_difference": day_delta})
            evidence_ids.add(evidence_id)
        for field, delta in candidate["details"].get("time_deltas_minutes", {}).items():
            if delta is None:
                continue
            evidence_id = f"C{index}_{field.upper()}_DELTA"
            evidence.append({"evidence_id": evidence_id, "minutes": delta})
            evidence_ids.add(evidence_id)
        candidate_material.append({
            "candidate_id": candidate["encounter_id"],
            "score": candidate["score"],
            "evidence": evidence,
            "existing_procedure_english": encounter.get("procedure_text") or None,
            "existing_diagnosis_english": encounter.get("diagnosis_text") or None,
        })
    packet = {
        "record_id": row["registry_record_id"],
        "registry_clinical_text": {
            "procedure": row.get("values", {}).get("procedure_text") or None,
            "diagnosis": row.get("values", {}).get("diagnosis_text") or None,
            "anesthesia_method": row.get("values", {}).get("anesthesia_method") or None,
        },
        "candidates": candidate_material,
        "allowed_candidate_ids": [candidate["encounter_id"] for candidate in candidates],
        "allowed_evidence_ids": sorted(evidence_ids),
    }
    return packet, evidence_ids


def _match_validator(candidate_ids: set[str], evidence_ids: set[str]):
    def validate(value: Mapping[str, Any]) -> list[str]:
        errors = []
        selected = value.get("selected_candidate_id")
        if selected is not None and selected not in candidate_ids:
            errors.append("selected_candidate_id must be null or one allowed candidate")
        confidence = value.get("confidence")
        if not isinstance(confidence, (int, float)) or isinstance(confidence, bool) or not 0 <= float(confidence) <= 1:
            errors.append("confidence must be a number from 0 to 1")
        references = value.get("evidence_ids")
        if not isinstance(references, list) or any(str(item) not in evidence_ids for item in references):
            errors.append("evidence_ids must be a list drawn from allowed_evidence_ids")
        if selected is not None and not references:
            errors.append("a selected candidate requires direct evidence")
        if not isinstance(value.get("rationale_code"), str):
            errors.append("rationale_code must be a string")
        return errors
    return validate


async def _adjudicate_one(
    api: SupplementAPI,
    item: Mapping[str, Any],
    encounters: Mapping[str, Mapping[str, Any]],
    used: set[str],
) -> dict[str, Any]:
    packet, evidence_ids = _match_packet(item, encounters, used)
    candidate_ids = set(packet["allowed_candidate_ids"])
    if not candidate_ids:
        return {
            "record": item["record"], "encounter_id": None, "match_method": "excluded",
            "match_score": None, "confidence_status": "unresolved", "candidate_count": 0,
            "exclusion_reason": "one_to_one_candidate_already_assigned", "llm_runs": [],
        }
    validator = _match_validator(candidate_ids, evidence_ids)
    schema_instruction = (
        "Return one JSON object with exactly selected_candidate_id, confidence, evidence_ids, and rationale_code. "
        "Select only from allowed_candidate_ids or return null. Never invent evidence. Use null when evidence is insufficient."
    )
    extractor_task = api.json_request(
        role="supplement_extractor", system="You independently match one deidentified surgical registry row. " + schema_instruction,
        material=packet, validator=validator,
    )
    reviewer_task = api.json_request(
        role="supplement_blind_reviewer", system="You are an isolated blind reviewer matching one deidentified registry row. " + schema_instruction,
        material=packet, validator=validator,
    )
    (extractor, extractor_run), (reviewer, reviewer_run) = await asyncio.gather(extractor_task, reviewer_task)
    judge_material = {**packet, "extractor_result": extractor, "blind_reviewer_result": reviewer}
    judge, judge_run = await api.json_request(
        role="supplement_judge",
        system=(
            "You adjudicate two independent matches using only the original deidentified evidence. "
            + schema_instruction + " Prefer null over a weak or conflicting match."
        ),
        material=judge_material,
        validator=validator,
        thinking=True,
    )
    selected = judge.get("selected_candidate_id")
    score = next((candidate["score"] for candidate in item["candidates"] if candidate["encounter_id"] == selected), None)
    return {
        "record": item["record"],
        "encounter_id": selected,
        "match_method": "deepseek_three_role" if selected else "deepseek_unresolved",
        "match_score": score,
        "confidence_status": "adjudicated" if selected else "unresolved",
        "candidate_count": len(candidate_ids),
        "exclusion_reason": None if selected else "ambiguous_insufficient_evidence",
        "adjudication_cache_key": judge_run.get("cache_key"),
        "judge_confidence": float(judge.get("confidence") or 0),
        "judge_evidence_ids": list(judge.get("evidence_ids") or []),
        "llm_runs": [extractor_run, reviewer_run, judge_run],
    }


async def _translate_values(
    api: SupplementAPI,
    matches: Sequence[Mapping[str, Any]],
) -> tuple[dict[str, str], dict[str, Any]]:
    existing: dict[str, Any] = {}
    if TRANSLATIONS_PATH.exists():
        loaded = json.loads(TRANSLATIONS_PATH.read_text(encoding="utf-8"))
        existing = dict(loaded.get("entries", {})) if isinstance(loaded, dict) else {}
    texts: set[str] = set()
    for match in matches:
        if not match.get("encounter_id"):
            continue
        for field in TRANSLATED_FIELDS:
            value = match.get("record", {}).get("values", {}).get(field)
            if isinstance(value, str) and value.strip() and _HAN_RE.search(value):
                texts.add(value.strip())
    translations: dict[str, str] = {}
    missing: list[str] = []
    for source in sorted(texts):
        key = _sha256_text(source)
        cached = existing.get(key, {})
        english = str(cached.get("english") or "") if isinstance(cached, dict) else ""
        if english and not _HAN_RE.search(english):
            translations[source] = english
        else:
            missing.append(source)

    batches = [missing[index:index + 20] for index in range(0, len(missing), 20)]
    usage: Counter[str] = Counter()

    async def translate_batch(batch: Sequence[str]) -> tuple[dict[str, str], Mapping[str, Any]]:
        items = [{"id": f"T_{_sha256_text(text)[:16]}", "source_zh": text} for text in batch]
        expected = {item["id"] for item in items}

        def validator(value: Mapping[str, Any]) -> list[str]:
            errors = []
            rows = value.get("translations")
            if not isinstance(rows, list):
                return ["translations must be an array"]
            found = set()
            for row in rows:
                if not isinstance(row, Mapping) or row.get("id") not in expected:
                    errors.append("translation id must be from the input")
                    continue
                english = row.get("english")
                if not isinstance(english, str) or not english.strip() or _HAN_RE.search(english):
                    errors.append(f"{row.get('id')}: english must be nonempty and contain no Chinese characters")
                found.add(str(row.get("id")))
            if found != expected:
                errors.append("every input id must appear exactly once")
            return errors

        result, run = await api.json_request(
            role="supplement_translator",
            system=(
                "Translate Chinese thoracic-surgery registry text into concise clinical English. "
                "Preserve meaning, laterality, anatomy, procedure details, abbreviations, and uncertainty. "
                "Return JSON as {translations:[{id,english}]}; never add names or identifiers."
            ),
            material={"items": items},
            validator=validator,
        )
        by_id = {str(row["id"]): str(row["english"]).strip() for row in result["translations"]}
        return {text: by_id[f"T_{_sha256_text(text)[:16]}"] for text in batch}, run

    if batches:
        results = await asyncio.gather(*(translate_batch(batch) for batch in batches))
        for translated, run in results:
            translations.update(translated)
            for key, value in dict(run.get("usage", {})).items():
                if isinstance(value, int):
                    usage[key] += value
    entries = dict(existing)
    for source, english in translations.items():
        entries[_sha256_text(source)] = {"source_text": source, "english": english, "model": api.model}
    atomic_write_json(TRANSLATIONS_PATH, {"model": api.model, "created_at": _now(), "entries": entries})
    return translations, {
        "unique_source_text_count": len(texts),
        "cache_hit_count": len(texts) - len(missing),
        "translated_now_count": len(missing),
        "batch_count": len(batches),
        "usage": dict(usage),
    }


async def match_supplement(
    *,
    model: str = "deepseek-v4-flash",
    concurrency: int = 15,
    resume: bool = True,
) -> dict[str, Any]:
    """Perform global deterministic matching, tri-role adjudication, and translation."""

    if not AUDIT_PATH.exists() or not ROWS_PATH.exists():
        audit_supplement(dry_run=True)
    _, database, _ = _base_release_paths()
    rows = _read_jsonl(ROWS_PATH)
    effective, derived_ledger = _effective_rows(rows)
    encounters, index = _current_encounters(database)
    edges = _candidate_edges(effective, encounters, index)
    accepted, ambiguous, used = _deterministic_matches(effective, edges)

    adjudicated: list[dict[str, Any]] = []
    translation_summary: dict[str, Any] = {}
    async with SupplementAPI(model=model, concurrency=concurrency) as api:
        if ambiguous:
            adjudicated = list(await asyncio.gather(*(
                _adjudicate_one(api, item, encounters, used) for item in ambiguous
            )))
        selected_groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for result in adjudicated:
            if result.get("encounter_id"):
                selected_groups[str(result["encounter_id"])].append(result)
        for encounter_id, group in selected_groups.items():
            if len(group) <= 1 and encounter_id not in used:
                used.add(encounter_id)
                continue
            group.sort(key=lambda item: (float(item.get("judge_confidence") or 0), int(item.get("match_score") or 0)), reverse=True)
            keep = group[0] if encounter_id not in used else None
            if keep is not None:
                used.add(encounter_id)
            for result in group:
                if result is keep:
                    continue
                result.update({
                    "encounter_id": None,
                    "match_method": "deepseek_unresolved",
                    "confidence_status": "unresolved",
                    "exclusion_reason": "one_to_one_post_adjudication_conflict",
                })
        all_matches = [*accepted, *adjudicated]
        translations, translation_summary = await _translate_values(api, all_matches)
        for result in all_matches:
            values = result.get("record", {}).get("values", {})
            result["translations"] = {
                field: translations.get(value, value if isinstance(value, str) and not _HAN_RE.search(value) else None)
                for field in TRANSLATED_FIELDS
                if (value := values.get(field))
            }

    for item in derived_ledger:
        parent = next((match for match in [*accepted, *adjudicated] if match["record"]["registry_record_id"] == item["parent_record_id"]), None)
        item.update({
            "encounter_id": parent.get("encounter_id") if parent else None,
            "match_method": "derived_duplicate_enrichment",
            "match_score": parent.get("match_score") if parent else None,
            "confidence_status": parent.get("confidence_status") if parent else "unresolved",
            "candidate_count": parent.get("candidate_count") if parent else 0,
            "exclusion_reason": parent.get("exclusion_reason") if parent else "parent_unresolved",
        })
    output = [*accepted, *adjudicated, *derived_ledger]
    output.sort(key=lambda item: (
        int(item.get("record", {}).get("year") or 0),
        str(item.get("record", {}).get("worksheet_alias") or ""),
        int(item.get("record", {}).get("source_row") or 0),
    ))
    _write_jsonl(MATCHES_PATH, output)
    _restrict_acl(RESTRICTED_SUPPLEMENT_ROOT)
    statuses = Counter(
        item.get("exclusion_reason") or item.get("match_method") or "unknown"
        for item in output
    )
    llm_calls = sum(len(item.get("llm_runs", [])) for item in adjudicated)
    return {
        "status": "matched",
        "model": model,
        "global_concurrency": concurrency,
        "resume": bool(resume),
        "effective_candidate_row_count": len(effective),
        "derived_duplicate_enrichment_count": len(derived_ledger),
        "deterministic_match_count": sum(item.get("encounter_id") is not None for item in accepted),
        "ambiguous_row_count": len(ambiguous),
        "adjudicated_match_count": sum(item.get("encounter_id") is not None for item in adjudicated),
        "matched_unique_encounter_count": len({item["encounter_id"] for item in output if item.get("encounter_id")}),
        "llm_role_run_count": llm_calls,
        "status_counts": dict(sorted(statuses.items())),
        "translation": translation_summary,
        "tapdw_modified": False,
    }


def _canonical_staff_role(value: str) -> str:
    text = re.sub(r"[_\s]+", "_", str(value or "").strip().lower())
    aliases = {
        "assistant": "assistant_surgeon",
        "anesthesia_nurse": "anesthesia_assistant",
        "nurse_anesthetist": "anesthesia_assistant",
        "scrub_nurse": "scrub_nurse",
        "nurse_scrub": "scrub_nurse",
        "circulating_nurse": "circulating_nurse",
        "nurse_circulating": "circulating_nurse",
        "recovery_room_physician": "recovery_room_physician",
        "recovery_room_nurse": "recovery_room_nurse",
    }
    return aliases.get(text, text)


def _split_staff(value: Any) -> list[str]:
    if _is_missing(value, "surgeon"):
        return []
    parts = re.split(r"[\s,，、;；/\\+]+", str(value).strip())
    output = []
    for part in parts:
        name = part.strip("()（）[]【】")
        if not name or name == "62" or re.search(r"同学|\d+人|不详|未知|无$|未填|空缺", name):
            continue
        if len(name) > 20:
            continue
        output.append(name)
    return list(dict.fromkeys(output))


def _staff_key() -> bytes:
    RESTRICTED_SUPPLEMENT_ROOT.mkdir(parents=True, exist_ok=True)
    if not STAFF_KEY_PATH.exists():
        STAFF_KEY_PATH.write_bytes(secrets.token_bytes(32))
    key = STAFF_KEY_PATH.read_bytes()
    if len(key) != 32:
        raise RuntimeError("Invalid restricted staff HMAC key")
    return key


def _hmac_staff_id(name: str, key: bytes) -> str:
    digest = hmac.new(key, f"tapdw-staff\x1f{name}".encode("utf-8"), hashlib.sha256).hexdigest()
    return "STAFF_" + digest[:20]


def _load_staff_map() -> dict[str, dict[str, str]]:
    if not STAFF_MAP_PATH.exists():
        return {}
    with STAFF_MAP_PATH.open("r", encoding="utf-8-sig", newline="") as stream:
        return {row["staff_name"]: row for row in csv.DictReader(stream)}


def _save_staff_map(mapping: Mapping[str, Mapping[str, str]]) -> None:
    columns = ["staff_name", "staff_id", "linkage_status", "first_linked_at"]
    write_csv(STAFF_MAP_PATH, columns, [mapping[name] for name in sorted(mapping)])


def _build_staff_rows(
    connection: duckdb.DuckDBPyConnection,
    matches: Sequence[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    old_rows = connection.execute("""
        SELECT staff_assignment_id,encounter_id,staff_id,role
        FROM staff_assignments ORDER BY encounter_id,role,staff_assignment_id
    """).fetchall()
    by_encounter_role: dict[tuple[str, str], list[str]] = defaultdict(list)
    for _, encounter_id, staff_id, role in old_rows:
        key = (str(encounter_id), _canonical_staff_role(str(role)))
        if str(staff_id) not in by_encounter_role[key]:
            by_encounter_role[key].append(str(staff_id))

    anchors: dict[str, Counter[str]] = defaultdict(Counter)
    occurrences: list[dict[str, Any]] = []
    for match in matches:
        if not match.get("encounter_id") or match.get("match_method") == "derived_duplicate_enrichment":
            continue
        values = match["record"].get("values", {})
        for field, (role, base_position) in STAFF_ROLES.items():
            for offset, name in enumerate(_split_staff(values.get(field))):
                position = base_position + offset
                candidates = by_encounter_role.get((str(match["encounter_id"]), role), [])
                if len(candidates) == 1:
                    anchors[name][candidates[0]] += 1
                evidence = match["record"].get("cell_evidence", {}).get(field, {})
                occurrences.append({
                    "name": name,
                    "encounter_id": str(match["encounter_id"]),
                    "registry_record_id": match["record"]["registry_record_id"],
                    "role": role,
                    "role_position": position,
                    "evidence_id": stable_uuid("spreadsheet-cell-evidence", evidence.get("restricted_cell_id", "")) if evidence else None,
                })

    persistent = _load_staff_map()
    key = _staff_key()
    now = _now()
    recovered_ids: set[str] = set()
    claimed_ids = {item["staff_id"]: name for name, item in persistent.items()}
    for occurrence in occurrences:
        name = occurrence["name"]
        if name in persistent:
            continue
        candidates = anchors.get(name, Counter())
        proposed = next(iter(candidates)) if len(candidates) == 1 else None
        if proposed and claimed_ids.get(proposed, name) == name:
            staff_id = proposed
            linkage = "recovered_legacy"
            recovered_ids.add(staff_id)
        else:
            staff_id = _hmac_staff_id(name, key)
            linkage = "new_hmac"
        persistent[name] = {
            "staff_name": name,
            "staff_id": staff_id,
            "linkage_status": linkage,
            "first_linked_at": now,
        }
        claimed_ids[staff_id] = name

    rows = []
    seen: set[tuple[str, str, str, int]] = set()
    for occurrence in occurrences:
        item = persistent[occurrence["name"]]
        unique = (
            occurrence["encounter_id"], item["staff_id"], occurrence["role"],
            int(occurrence["role_position"]),
        )
        if unique in seen:
            continue
        seen.add(unique)
        rows.append({
            "staff_assignment_id": stable_uuid("supplement-staff-assignment", *unique, occurrence["registry_record_id"]),
            "encounter_id": occurrence["encounter_id"],
            "source_record_key": occurrence["registry_record_id"],
            "staff_id": item["staff_id"],
            "role": occurrence["role"],
            "start_time": None,
            "evidence_ids_json": json.dumps([occurrence["evidence_id"]] if occurrence["evidence_id"] else []),
            "source_type": "supplemental_registry",
            "role_position": int(occurrence["role_position"]),
            "linkage_status": item["linkage_status"],
        })
    _save_staff_map(persistent)
    return rows, {
        "staff_occurrence_count": len(occurrences),
        "new_assignment_count": len(rows),
        "persistent_identity_count": len(persistent),
        "recovered_legacy_identity_count": sum(item["linkage_status"] == "recovered_legacy" for item in persistent.values()),
        "new_hmac_identity_count": sum(item["linkage_status"] == "new_hmac" for item in persistent.values()),
        "recovered_legacy_staff_ids": recovered_ids,
    }


def _shifted_temporal_values(
    record: Mapping[str, Any],
    shift_days: int,
) -> tuple[dict[str, str | None], bool, list[str]]:
    real_date = _date_value(record.get("real_surgery_date"))
    if real_date is None:
        return {field: None for field in TIME_FIELDS}, False, ["invalid_registry_date"]
    base = real_date + timedelta(days=int(shift_days))
    sequence = (
        "operating_room_entry", "anesthesia_start", "procedure_start", "procedure_end",
        "anesthesia_end", "operating_room_exit", "pacu_admission", "pacu_discharge",
    )
    values = record.get("values", {})
    parsed: dict[str, datetime | None] = {}
    previous: datetime | None = None
    inversions = 0
    issues: list[str] = []
    day_offset = 0
    for field in sequence:
        minute = _minutes_of_day(values.get(field))
        if minute is None:
            parsed[field] = None
            continue
        candidate = datetime.combine(base + timedelta(days=day_offset), datetime_time()) + timedelta(minutes=minute)
        if previous is not None and candidate < previous:
            if previous.hour >= 18 and candidate.hour <= 6 and (previous - candidate) >= timedelta(hours=8):
                day_offset += 1
                candidate += timedelta(days=1)
            elif previous - candidate <= timedelta(minutes=30):
                issues.append(f"minor_event_order_conflict:{field}")
                parsed[field] = None
                inversions += 1
                continue
            else:
                issues.append(f"event_order_conflict:{field}")
                parsed[field] = None
                inversions += 1
                continue
        parsed[field] = candidate
        previous = candidate
    nonempty = [item for item in parsed.values() if item is not None]
    if inversions > 1:
        issues.append("implausible_perioperative_sequence")
    if nonempty and max(nonempty) - min(nonempty) > timedelta(hours=24):
        issues.append("perioperative_sequence_exceeds_24_hours")
        return {field: None for field in sequence}, False, issues
    return {
        field: parsed.get(field).isoformat(timespec="seconds") if parsed.get(field) else None
        for field in sequence
    }, day_offset > 0, issues


def _fallback_anesthesia_times(
    existing: Mapping[str, Any],
    temporal: Mapping[str, str | None],
    shifted_date: str,
) -> tuple[dict[str, str | None], bool]:
    """Place legacy time-only anesthesia landmarks on the new shifted date.

    Legacy TAPDW values can be time-only or carry an unrelated historical date.
    When the supplemental cell is blank, only the legacy clock time is retained;
    its date component is never allowed to override the registry date.
    """

    output = dict(temporal)
    base = _date_value(shifted_date)
    if base is None:
        return output, False
    start = output.get("anesthesia_start")
    if not start:
        minute = _minutes_of_day(existing.get("anesthesia_start"))
        if minute is not None:
            start = (datetime.combine(base, datetime_time()) + timedelta(minutes=minute)).isoformat(timespec="seconds")
            output["anesthesia_start"] = start
    end = output.get("anesthesia_end")
    crossed = False
    if not end:
        minute = _minutes_of_day(existing.get("anesthesia_end"))
        if minute is not None:
            candidate = datetime.combine(base, datetime_time()) + timedelta(minutes=minute)
            start_dt = datetime.fromisoformat(start) if start else None
            if start_dt and candidate < start_dt:
                candidate += timedelta(days=1)
                crossed = True
            if not start_dt or 0 <= (candidate - start_dt).total_seconds() / 60 <= 1200:
                output["anesthesia_end"] = candidate.isoformat(timespec="seconds")
    return output, crossed


def _translated_value(match: Mapping[str, Any], field: str) -> Any:
    value = match.get("record", {}).get("values", {}).get(field)
    if field in TRANSLATED_FIELDS:
        translated = match.get("translations", {}).get(field)
        return str(translated).strip() if translated and not _HAN_RE.search(str(translated)) else None
    if field in {"operating_room_type", "surgery_urgency", "surgery_grade", "incision_class", "asa_class"}:
        result = _category(field, value)
        return result or None
    if _is_missing(value, field):
        return None
    return value


def _needed_cell_metadata(matches: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    needed = {
        str(evidence.get("restricted_cell_id"))
        for match in matches
        for field, evidence in match.get("record", {}).get("cell_evidence", {}).items()
        if evidence.get("restricted_cell_id")
        and not _is_missing(match.get("record", {}).get("values", {}).get(field), field)
    }
    output: dict[str, dict[str, Any]] = {}
    with CELLS_PATH.open("r", encoding="utf-8") as stream:
        for line in stream:
            if not line.strip():
                continue
            item = json.loads(line)
            cell_id = str(item.get("restricted_cell_id") or "")
            if cell_id in needed:
                output[cell_id] = item
                if len(output) == len(needed):
                    break
    missing = needed - output.keys()
    if missing:
        raise RuntimeError(f"Frozen-cell evidence is incomplete for {len(missing)} normalized cells")
    return output


def _cell_evidence_rows(
    matches: Sequence[Mapping[str, Any]],
    metadata: Mapping[str, Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    rows: dict[str, dict[str, Any]] = {}
    by_restricted_id: dict[str, str] = {}
    for match in matches:
        record = match.get("record", {})
        for field, evidence in record.get("cell_evidence", {}).items():
            if _is_missing(record.get("values", {}).get(field), field):
                continue
            restricted_id = str(evidence.get("restricted_cell_id") or "")
            if not restricted_id:
                continue
            source = metadata[restricted_id]
            public_id = stable_uuid("spreadsheet-cell-evidence", restricted_id)
            by_restricted_id[restricted_id] = public_id
            is_identity = field in {"hospital_number", "patient_name", *STAFF_FIELDS}
            rows[public_id] = {
                "spreadsheet_cell_evidence_id": public_id,
                "source_file_id": source["source_file_id"],
                "worksheet_alias": source["worksheet_alias"],
                "source_row": int(source["row_number"]),
                "cell_address": source["cell_address"],
                "source_field": "restricted_identity" if is_identity else field,
                "original_value_sha256": source["value_sha256"],
                "field_type": (
                    "time" if field in TIME_FIELDS else "date" if field == "surgery_date"
                    else "number" if field in {"age_years", "steward_score", "discharge_steward_score", "vas_score", "pacu_temperature_c"}
                    else "identity" if is_identity
                    else "text"
                ),
                "restricted_value_ref": f"restricted://tapdw-supplement/cell/{restricted_id}",
                "created_at": _now(),
            }
    return list(rows.values()), by_restricted_id


def _insert_rows(
    connection: duckdb.DuckDBPyConnection,
    table: str,
    columns: Sequence[str],
    rows: Sequence[Mapping[str, Any]],
) -> None:
    if not rows:
        return
    placeholders = ",".join("?" for _ in columns)
    quoted = ",".join(f'"{column}"' for column in columns)
    connection.executemany(
        f'INSERT INTO "{table}" ({quoted}) VALUES ({placeholders})',
        [[row.get(column) for column in columns] for row in rows],
    )


def _prepare_schema(connection: duckdb.DuckDBPyConnection) -> None:
    encounter_columns = {
        "operating_room_type": "VARCHAR", "operating_room_number": "VARCHAR",
        "clinical_department": "VARCHAR", "anesthesia_method": "VARCHAR",
        "surgery_urgency": "VARCHAR", "surgery_grade": "VARCHAR",
        "incision_class": "VARCHAR", "asa_class": "VARCHAR",
        "operating_room_entry": "VARCHAR", "operating_room_exit": "VARCHAR",
        "pacu_admission": "VARCHAR", "pacu_discharge": "VARCHAR",
        "registry_record_id": "VARCHAR",
    }
    for column, kind in encounter_columns.items():
        connection.execute(f'ALTER TABLE encounters ADD COLUMN IF NOT EXISTS "{column}" {kind}')
    for column, kind in {
        "source_type": "VARCHAR", "role_position": "INTEGER", "linkage_status": "VARCHAR",
    }.items():
        connection.execute(f'ALTER TABLE staff_assignments ADD COLUMN IF NOT EXISTS "{column}" {kind}')
    connection.execute("""
        CREATE TABLE perioperative_registry (
          registry_record_id VARCHAR, encounter_id VARCHAR, source_file_id VARCHAR,
          worksheet_alias VARCHAR, source_row INTEGER, record_origin VARCHAR,
          shifted_surgery_date VARCHAR, age_years DOUBLE, sex VARCHAR,
          operating_room_type VARCHAR, operating_room_number VARCHAR,
          clinical_department VARCHAR, anesthesia_method VARCHAR,
          surgery_urgency VARCHAR, surgery_grade VARCHAR, incision_class VARCHAR, asa_class VARCHAR,
          operating_room_entry VARCHAR, anesthesia_start VARCHAR, procedure_start VARCHAR,
          procedure_end VARCHAR, anesthesia_end VARCHAR, operating_room_exit VARCHAR,
          pacu_admission VARCHAR, pacu_discharge VARCHAR, pacu_length_of_stay_minutes DOUBLE,
          diagnosis_text VARCHAR, procedure_text VARCHAR, match_method VARCHAR,
          match_confidence VARCHAR, evidence_ids_json VARCHAR, created_at VARCHAR
        )
    """)
    connection.execute("""
        CREATE TABLE supplement_match_ledger (
          registry_record_id VARCHAR, source_file_id VARCHAR, worksheet_alias VARCHAR,
          source_row INTEGER, source_role VARCHAR, registry_year INTEGER,
          encounter_id VARCHAR, match_method VARCHAR, match_score DOUBLE,
          confidence_status VARCHAR, candidate_count INTEGER, exclusion_reason VARCHAR,
          adjudication_cache_key VARCHAR, parent_record_id VARCHAR, created_at VARCHAR
        )
    """)
    connection.execute("""
        CREATE TABLE spreadsheet_cell_evidence (
          spreadsheet_cell_evidence_id VARCHAR, source_file_id VARCHAR,
          worksheet_alias VARCHAR, source_row INTEGER, cell_address VARCHAR,
          source_field VARCHAR, original_value_sha256 VARCHAR, field_type VARCHAR,
          restricted_value_ref VARCHAR, created_at VARCHAR
        )
    """)
    connection.execute("""
        CREATE TABLE field_observations (
          observation_id VARCHAR, encounter_id VARCHAR, entity_type VARCHAR,
          source_record_key VARCHAR, field_name VARCHAR, value_type VARCHAR,
          value_text VARCHAR, value_numeric DOUBLE, source_type VARCHAR,
          evidence_id VARCHAR, observation_status VARCHAR, conflict_type VARCHAR,
          observed_at VARCHAR
        )
    """)


def _source_registry_digest(connection: duckdb.DuckDBPyConnection, *, include_supplement: bool) -> str:
    where = "" if include_supplement else "WHERE role <> 'supplemental_registry' OR role IS NULL"
    rows = connection.execute(
        f"SELECT source_file_id,sha256,size_bytes FROM source_files {where} ORDER BY source_file_id"
    ).fetchall()
    digest = hashlib.sha256()
    for row in rows:
        digest.update(canonical_json(list(row)).encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()


def _coverage(connection: duckdb.DuckDBPyConnection, column: str) -> dict[str, Any]:
    total, filled = connection.execute(f"""
        SELECT count(*),sum(CASE WHEN \"{column}\" IS NOT NULL
          AND trim(cast(\"{column}\" AS VARCHAR))<>'' THEN 1 ELSE 0 END)
        FROM encounters
    """).fetchone()
    return {"field": column, "total": int(total), "filled": int(filled or 0), "rate": float(filled or 0) / int(total) if total else 1.0}


def _table_hash(path: Path) -> str:
    return sha256_file(path)


def _observation(
    *,
    encounter_id: str,
    record_key: str,
    field: str,
    value: Any,
    source_type: str,
    evidence_id: str | None,
    status: str,
    conflict_type: str | None = None,
) -> dict[str, Any]:
    numeric = float(value) if field == "age_years" and value is not None else None
    return {
        "observation_id": stable_uuid(
            "field-observation", encounter_id, record_key, field, source_type,
            evidence_id or "", canonical_json(value),
        ),
        "encounter_id": encounter_id,
        "entity_type": "encounters",
        "source_record_key": record_key,
        "field_name": field,
        "value_type": "number" if numeric is not None else "text",
        "value_text": None if numeric is not None else str(value) if value is not None else None,
        "value_numeric": numeric,
        "source_type": source_type,
        "evidence_id": evidence_id,
        "observation_status": status,
        "conflict_type": conflict_type,
        "observed_at": _now(),
    }


def _quality_issue(
    encounter_id: str | None,
    record_key: str,
    issue_type: str,
    details: str,
    *,
    table: str = "encounters",
    severity: str = "warning",
) -> dict[str, Any]:
    return {
        "issue_id": stable_uuid("supplement-quality-issue", encounter_id or "", record_key, issue_type, details),
        "encounter_id": encounter_id,
        "table_name": table,
        "source_record_key": record_key,
        "issue_type": issue_type,
        "severity": severity,
        "details": details,
    }


def _safe_build_remove(path: Path) -> None:
    resolved = path.resolve()
    root = RELEASE_ROOT.resolve()
    if resolved.parent != root or not resolved.name.startswith("."):
        raise RuntimeError(f"Refusing to remove unexpected build path: {resolved}")
    if resolved.exists():
        shutil.rmtree(resolved)


def _apply_database(
    connection: duckdb.DuckDBPyConnection,
    matches: Sequence[Mapping[str, Any]],
    audit: Mapping[str, Any],
) -> dict[str, Any]:
    _prepare_schema(connection)
    prior_source_digest = _source_registry_digest(connection, include_supplement=False)
    before_coverage = {field: _coverage(connection, field) for field in (
        "age_years", "sex", "anesthesia_start", "procedure_start", "procedure_end", "anesthesia_end",
    )}

    source_rows = []
    for workbook in audit["workbooks"]:
        source_rows.append({
            "source_file_id": workbook["source_file_id"],
            "year": None,
            "acquisition_batch": workbook["workbook_kind"],
            "packet_id": None,
            "patient_id": None,
            "role": "supplemental_registry",
            "role_suffix": None,
            "sequence_label": None,
            "laterality_label": None,
            "timepoint_label": None,
            "extension": ".xlsx",
            "size_bytes": int(workbook["size_bytes"]),
            "sha256": workbook["sha256"],
            "duplicate_group_id": None,
            "duplicate_count": 1,
            "disposition": "assigned",
            "clinical_state": "supplemental_registry_authority",
            "image_width": None,
            "image_height": None,
            "pdf_pages": None,
            "parse_status": "supplemental_registry_frozen",
            "frozen_at": audit["created_at"],
        })
    source_columns = [row[1] for row in connection.execute("PRAGMA table_info('source_files')").fetchall()]
    _insert_rows(connection, "source_files", source_columns, source_rows)

    metadata = _needed_cell_metadata(matches)
    cell_rows, public_cell_ids = _cell_evidence_rows(matches, metadata)
    _insert_rows(connection, "spreadsheet_cell_evidence", [
        "spreadsheet_cell_evidence_id", "source_file_id", "worksheet_alias", "source_row",
        "cell_address", "source_field", "original_value_sha256", "field_type",
        "restricted_value_ref", "created_at",
    ], cell_rows)

    ledger_rows = []
    for match in matches:
        record = match["record"]
        ledger_rows.append({
            "registry_record_id": record["registry_record_id"],
            "source_file_id": record["source_file_id"],
            "worksheet_alias": record["worksheet_alias"],
            "source_row": int(record["source_row"]),
            "source_role": record["source_role"],
            "registry_year": int(record["year"]),
            "encounter_id": match.get("encounter_id"),
            "match_method": match.get("match_method") or match.get("status"),
            "match_score": match.get("match_score"),
            "confidence_status": match.get("confidence_status"),
            "candidate_count": int(match.get("candidate_count") or 0),
            "exclusion_reason": match.get("exclusion_reason"),
            "adjudication_cache_key": match.get("adjudication_cache_key"),
            "parent_record_id": match.get("parent_record_id"),
            "created_at": _now(),
        })
    _insert_rows(connection, "supplement_match_ledger", [
        "registry_record_id", "source_file_id", "worksheet_alias", "source_row", "source_role",
        "registry_year", "encounter_id", "match_method", "match_score", "confidence_status",
        "candidate_count", "exclusion_reason", "adjudication_cache_key", "parent_record_id", "created_at",
    ], ledger_rows)

    primary_matches = [
        match for match in matches
        if match.get("encounter_id") and match.get("match_method") != "derived_duplicate_enrichment"
    ]
    if len({match["encounter_id"] for match in primary_matches}) != len(primary_matches):
        raise RuntimeError("One-to-one constraint failed before database application")

    encounter_cursor = connection.execute("SELECT * FROM encounters")
    encounter_columns = [item[0] for item in encounter_cursor.description]
    existing_encounters = {
        str(row[encounter_columns.index("encounter_id")]): dict(zip(encounter_columns, row))
        for row in encounter_cursor.fetchall()
    }
    patient_shift = {
        str(patient_id): int(offset or 0)
        for patient_id, offset in connection.execute("SELECT patient_id,date_shift_days FROM patients").fetchall()
    }
    legacy_evidence = {
        (str(encounter_id), str(field_name)): str(evidence_id)
        for encounter_id, field_name, evidence_id in connection.execute("""
            SELECT encounter_id,field_name,min(evidence_id)
            FROM field_evidence
            WHERE encounter_id IS NOT NULL AND field_name IS NOT NULL AND evidence_id IS NOT NULL
            GROUP BY encounter_id,field_name
        """).fetchall()
    }

    registry_rows: list[dict[str, Any]] = []
    observations: list[dict[str, Any]] = []
    conflicts: list[dict[str, Any]] = []
    issues: list[dict[str, Any]] = []
    evidence_rows: list[dict[str, Any]] = []
    timeline_rows: list[dict[str, Any]] = []
    diagnosis_rows: list[dict[str, Any]] = []
    procedure_rows: list[dict[str, Any]] = []
    recovery_rows: list[dict[str, Any]] = []
    assignment_rows: list[dict[str, Any]] = []
    encounter_updates: list[dict[str, Any]] = []

    event_labels = {
        "operating_room_entry": "Operating room entry",
        "anesthesia_start": "Anesthesia start",
        "procedure_start": "Procedure start",
        "procedure_end": "Procedure end",
        "anesthesia_end": "Anesthesia end",
        "operating_room_exit": "Operating room exit",
        "pacu_admission": "PACU admission",
        "pacu_discharge": "PACU discharge",
    }

    for match in primary_matches:
        encounter_id = str(match["encounter_id"])
        record = match["record"]
        record_id = str(record["registry_record_id"])
        existing = existing_encounters[encounter_id]
        offset = patient_shift[str(existing["patient_id"])]
        temporal, crossed_midnight, temporal_issues = _shifted_temporal_values(record, offset)
        for issue_type in temporal_issues:
            issues.append(_quality_issue(
                encounter_id, record_id, "registry_time_sequence_issue",
                f"Supplemental registry time normalization reported {issue_type}.",
            ))
        shifted_date = (_date_value(record.get("real_surgery_date")) + timedelta(days=offset)).isoformat()
        applied_temporal, fallback_crossed_midnight = _fallback_anesthesia_times(
            existing, temporal, shifted_date
        )
        age = _normalize_number(record.get("values", {}).get("age_years"), "age_years")
        if age is not None and not 0 <= age <= 120:
            issues.append(_quality_issue(encounter_id, record_id, "registry_age_out_of_range", "Registry age was outside 0-120 and was set to NULL."))
            age = None
        sex = _sex(record.get("values", {}).get("sex")) or None
        asa = _translated_value(match, "asa_class")
        if asa and asa not in {"I", "II", "III", "IV", "V", "VI"}:
            issues.append(_quality_issue(encounter_id, record_id, "registry_asa_invalid", "Registry ASA class was outside I-VI and was set to NULL."))
            asa = None
        new_values: dict[str, Any] = {
            "age_years": age,
            "sex": sex,
            "encounter_date": shifted_date,
            "anesthesia_start": temporal.get("anesthesia_start"),
            "anesthesia_end": temporal.get("anesthesia_end"),
            "procedure_start": temporal.get("procedure_start"),
            "procedure_end": temporal.get("procedure_end"),
            "operating_room_type": _translated_value(match, "operating_room_type"),
            "operating_room_number": _translated_value(match, "operating_room_number"),
            "clinical_department": _translated_value(match, "clinical_department"),
            "anesthesia_method": _translated_value(match, "anesthesia_method"),
            "surgery_urgency": _translated_value(match, "surgery_urgency"),
            "surgery_grade": _translated_value(match, "surgery_grade"),
            "incision_class": _translated_value(match, "incision_class"),
            "asa_class": asa,
            "operating_room_entry": temporal.get("operating_room_entry"),
            "operating_room_exit": temporal.get("operating_room_exit"),
            "pacu_admission": temporal.get("pacu_admission"),
            "pacu_discharge": temporal.get("pacu_discharge"),
            "registry_record_id": record_id,
        }

        for field in CANONICAL_ENCOUNTER_FIELDS:
            if field == "registry_record_id":
                continue
            old_value = existing.get(field)
            new_value = new_values.get(field)
            evidence_field = "surgery_date" if field == "encounter_date" else field
            restricted_id = str(record.get("cell_evidence", {}).get(evidence_field, {}).get("restricted_cell_id") or "")
            evidence_id = public_cell_ids.get(restricted_id)
            conflict_type = None
            delta = None
            if old_value not in {None, ""} and new_value not in {None, ""}:
                if field in TIME_FIELDS or field in {"anesthesia_start", "anesthesia_end", "procedure_start", "procedure_end"}:
                    delta = _circular_delta(old_value, new_value)
                    if delta is not None and delta > 5:
                        conflict_type = "registry_time_conflict"
                elif field == "encounter_date" and _date_value(old_value) != _date_value(new_value):
                    conflict_type = "registry_date_conflict"
                elif field in {"age_years", "sex"} and str(old_value) != str(new_value):
                    conflict_type = "registry_demographic_conflict"
            if old_value not in {None, ""}:
                observations.append(_observation(
                    encounter_id=encounter_id, record_key=record_id, field=field, value=old_value,
                    source_type="legacy_tapdw_1_0", evidence_id=legacy_evidence.get((encounter_id, field)),
                    status="conflict" if conflict_type else "superseded" if new_value not in {None, ""} else "canonical",
                    conflict_type=conflict_type,
                ))
            if new_value not in {None, ""}:
                if not evidence_id:
                    raise RuntimeError(f"Canonical supplemental field lacks cell evidence: {record_id}/{field}")
                observations.append(_observation(
                    encounter_id=encounter_id, record_key=record_id, field=field, value=new_value,
                    source_type="supplemental_registry", evidence_id=evidence_id,
                    status="canonical", conflict_type=conflict_type,
                ))
                evidence_rows.append({
                    "field_evidence_id": stable_uuid("supplement-field-evidence", encounter_id, record_id, field, evidence_id),
                    "structured_field_id": None,
                    "encounter_id": encounter_id,
                    "entity_type": "encounters",
                    "source_record_key": record_id,
                    "field_name": field,
                    "evidence_id": evidence_id,
                    "evidence_type": "spreadsheet_cell",
                    "source_file_id": record["source_file_id"],
                    "image_id": None,
                    "ocr_block_id": None,
                    "bbox_json": None,
                    "ocr_confidence": None,
                })
            if conflict_type:
                details = f"Legacy and supplemental values conflict for {field}. Supplemental registry is canonical."
                issues.append(_quality_issue(encounter_id, record_id, conflict_type, details))
                conflicts.append({
                    "encounter_id": encounter_id,
                    "registry_record_id": record_id,
                    "field_name": field,
                    "conflict_type": conflict_type,
                    "absolute_time_delta_minutes": delta,
                    "resolution": "supplemental_registry_canonical",
                })

        applied_values = {
            field: value if value not in {None, ""} else existing.get(field)
            for field, value in new_values.items()
        }
        for field in {"anesthesia_start", "anesthesia_end"}:
            applied_values[field] = applied_temporal.get(field)
        for field in (TIME_FIELDS | {"procedure_start", "procedure_end"}) - {"anesthesia_start", "anesthesia_end"}:
            if applied_temporal.get(field):
                applied_values[field] = applied_temporal[field]
        applied_values["registry_record_id"] = record_id
        if applied_values.get("anesthesia_start") and applied_values.get("anesthesia_end"):
            anesthesia_duration = (
                datetime.fromisoformat(str(applied_values["anesthesia_end"]))
                - datetime.fromisoformat(str(applied_values["anesthesia_start"]))
            ).total_seconds() / 60
            if 960 < anesthesia_duration <= 1200:
                issues.append(_quality_issue(
                    encounter_id, record_id, "prolonged_anesthesia_duration_review",
                    "Anesthesia duration exceeds 16 hours but remains within the 20-hour retained-evidence limit.",
                ))
        encounter_updates.append({
            "encounter_id": encounter_id,
            **applied_values,
            "date_precision": "day",
            "date_is_inferred": False,
            "date_conflict": bool(existing.get("encounter_date") and _date_value(existing.get("encounter_date")) != _date_value(shifted_date)),
            "cross_midnight": bool(crossed_midnight or fallback_crossed_midnight),
        })

        evidence_ids = sorted({
            public_cell_ids[str(item.get("restricted_cell_id"))]
            for item in record.get("cell_evidence", {}).values()
            if str(item.get("restricted_cell_id")) in public_cell_ids
        })
        pacu_minutes = None
        if temporal.get("pacu_admission") and temporal.get("pacu_discharge"):
            pacu_minutes = (
                datetime.fromisoformat(str(temporal["pacu_discharge"]))
                - datetime.fromisoformat(str(temporal["pacu_admission"]))
            ).total_seconds() / 60
            if pacu_minutes < 0 or pacu_minutes > 1440:
                issues.append(_quality_issue(encounter_id, record_id, "implausible_pacu_duration", "Derived PACU duration was outside 0-1440 minutes and was set to NULL."))
                pacu_minutes = None
        formula_minutes = _normalize_number(record.get("values", {}).get("pacu_stay_minutes_formula"))
        if pacu_minutes is not None and formula_minutes is not None and abs(pacu_minutes - formula_minutes) > 1:
            issues.append(_quality_issue(
                encounter_id, record_id, "pacu_formula_discrepancy",
                "Source formula duration differs from the duration recomputed from PACU admission and discharge.",
                table="recovery_outcomes",
            ))
        diagnosis = _translated_value(match, "diagnosis_text")
        procedure = _translated_value(match, "procedure_text")
        registry_rows.append({
            "registry_record_id": record_id,
            "encounter_id": encounter_id,
            "source_file_id": record["source_file_id"],
            "worksheet_alias": record["worksheet_alias"],
            "source_row": int(record["source_row"]),
            "record_origin": "main_registry" if record["source_role"] == "main" else "over_120min_nonmain",
            "shifted_surgery_date": shifted_date,
            "age_years": age,
            "sex": sex,
            "operating_room_type": new_values["operating_room_type"],
            "operating_room_number": new_values["operating_room_number"],
            "clinical_department": new_values["clinical_department"],
            "anesthesia_method": new_values["anesthesia_method"],
            "surgery_urgency": new_values["surgery_urgency"],
            "surgery_grade": new_values["surgery_grade"],
            "incision_class": new_values["incision_class"],
            "asa_class": new_values["asa_class"],
            "operating_room_entry": temporal.get("operating_room_entry"),
            "anesthesia_start": temporal.get("anesthesia_start"),
            "procedure_start": temporal.get("procedure_start"),
            "procedure_end": temporal.get("procedure_end"),
            "anesthesia_end": temporal.get("anesthesia_end"),
            "operating_room_exit": temporal.get("operating_room_exit"),
            "pacu_admission": temporal.get("pacu_admission"),
            "pacu_discharge": temporal.get("pacu_discharge"),
            "pacu_length_of_stay_minutes": pacu_minutes,
            "diagnosis_text": diagnosis,
            "procedure_text": procedure,
            "match_method": match["match_method"],
            "match_confidence": match.get("confidence_status"),
            "evidence_ids_json": json.dumps(evidence_ids, separators=(",", ":")),
            "created_at": _now(),
        })

        for field, event_type in event_labels.items():
            event_time = temporal.get(field)
            evidence = record.get("cell_evidence", {}).get(field, {})
            evidence_id = public_cell_ids.get(str(evidence.get("restricted_cell_id") or ""))
            if not event_time or not evidence_id:
                continue
            timeline_rows.append({
                "timeline_event_id": stable_uuid("supplement-timeline", encounter_id, record_id, field),
                "encounter_id": encounter_id,
                "source_record_key": record_id,
                "event_text": event_type,
                "event_type": field,
                "start_time": event_time,
                "end_time": None,
                "evidence_ids_json": json.dumps([evidence_id]),
            })

        if diagnosis:
            evidence = record.get("cell_evidence", {}).get("diagnosis_text", {})
            evidence_id = public_cell_ids.get(str(evidence.get("restricted_cell_id") or ""))
            diagnosis_rows.append({
                "diagnosis_id": stable_uuid("supplement-diagnosis", encounter_id, record_id),
                "encounter_id": encounter_id,
                "source_record_key": record_id,
                "diagnosis_text": diagnosis,
                "diagnosis_type": "preoperative_registry_canonical",
                "evidence_ids_json": json.dumps([evidence_id] if evidence_id else []),
            })
            for legacy_id, legacy_text, legacy_evidence_json in connection.execute(
                "SELECT diagnosis_id,diagnosis_text,evidence_ids_json FROM diagnoses WHERE encounter_id=? AND diagnosis_text IS NOT NULL",
                [encounter_id],
            ).fetchall():
                observations.append(_observation(
                    encounter_id=encounter_id, record_key=str(legacy_id), field="diagnosis_text",
                    value=legacy_text, source_type="legacy_tapdw_1_0",
                    evidence_id=(json.loads(legacy_evidence_json or "[]") or [None])[0],
                    status="superseded",
                ))
            observations.append(_observation(
                encounter_id=encounter_id, record_key=record_id, field="diagnosis_text",
                value=diagnosis, source_type="supplemental_registry", evidence_id=evidence_id,
                status="canonical",
            ))
        if procedure:
            evidence = record.get("cell_evidence", {}).get("procedure_text", {})
            evidence_id = public_cell_ids.get(str(evidence.get("restricted_cell_id") or ""))
            procedure_rows.append({
                "procedure_id": stable_uuid("supplement-procedure", encounter_id, record_id),
                "encounter_id": encounter_id,
                "source_record_key": record_id,
                "procedure_text": procedure,
                "procedure_type": "registry_canonical",
                "surgical_position": None,
                "start_time": temporal.get("procedure_start"),
                "end_time": temporal.get("procedure_end"),
                "evidence_ids_json": json.dumps([evidence_id] if evidence_id else []),
            })
            for legacy_id, legacy_text, legacy_evidence_json in connection.execute(
                "SELECT procedure_id,procedure_text,evidence_ids_json FROM procedures WHERE encounter_id=? AND procedure_text IS NOT NULL",
                [encounter_id],
            ).fetchall():
                observations.append(_observation(
                    encounter_id=encounter_id, record_key=str(legacy_id), field="procedure_text",
                    value=legacy_text, source_type="legacy_tapdw_1_0",
                    evidence_id=(json.loads(legacy_evidence_json or "[]") or [None])[0],
                    status="superseded",
                ))
            observations.append(_observation(
                encounter_id=encounter_id, record_key=record_id, field="procedure_text",
                value=procedure, source_type="supplemental_registry", evidence_id=evidence_id,
                status="canonical",
            ))

        recovery_specs = (
            ("steward_score", "steward_score", None),
            ("vas_score", "vas_score", None),
            ("pacu_temperature_c", "pacu_admission_temperature", "degC"),
        )
        for source_field, outcome_name, unit in recovery_specs:
            value = _normalize_number(record.get("values", {}).get(source_field), source_field)
            evidence = record.get("cell_evidence", {}).get(source_field, {})
            evidence_id = public_cell_ids.get(str(evidence.get("restricted_cell_id") or ""))
            if value is None or not evidence_id:
                continue
            recovery_rows.append({
                "recovery_outcome_id": stable_uuid("supplement-recovery", encounter_id, record_id, outcome_name),
                "encounter_id": encounter_id,
                "source_record_key": record_id,
                "outcome_name": outcome_name,
                "value_raw": str(value),
                "value_numeric": value,
                "value_text": None,
                "unit": unit,
                "measurement_time": temporal.get("pacu_admission"),
                "location": "PACU",
                "evidence_ids_json": json.dumps([evidence_id]),
            })
        if pacu_minutes is not None:
            ids = []
            for field in ("pacu_admission", "pacu_discharge"):
                evidence = record.get("cell_evidence", {}).get(field, {})
                evidence_id = public_cell_ids.get(str(evidence.get("restricted_cell_id") or ""))
                if evidence_id:
                    ids.append(evidence_id)
            recovery_rows.append({
                "recovery_outcome_id": stable_uuid("supplement-recovery", encounter_id, record_id, "pacu_length_of_stay_minutes"),
                "encounter_id": encounter_id,
                "source_record_key": record_id,
                "outcome_name": "pacu_length_of_stay_minutes",
                "value_raw": None,
                "value_numeric": pacu_minutes,
                "value_text": None,
                "unit": "min",
                "measurement_time": temporal.get("pacu_discharge"),
                "location": "PACU",
                "evidence_ids_json": json.dumps(ids),
            })

        assignment_rows.append({
            "assignment_id": stable_uuid("supplement-source-assignment", record["source_file_id"], record_id, encounter_id),
            "source_file_id": record["source_file_id"],
            "encounter_id": encounter_id,
            "packet_id": existing["packet_id"],
            "assignment_method": match["match_method"],
            "assignment_basis_json": canonical_json({
                "registry_record_id": record_id,
                "worksheet_alias": record["worksheet_alias"],
                "source_row": int(record["source_row"]),
                "basis": "exact_case_year_shifted_date_and_time_evidence",
            }),
            "assignment_confidence": 0.99 if match["match_method"].startswith("deterministic") else float(match.get("judge_confidence") or 0),
            "is_primary": False,
            "created_at": _now(),
        })

    update_columns = [
        "age_years", "sex", "encounter_date", "anesthesia_start", "anesthesia_end",
        "procedure_start", "procedure_end", "operating_room_type", "operating_room_number",
        "clinical_department", "anesthesia_method", "surgery_urgency", "surgery_grade",
        "incision_class", "asa_class", "operating_room_entry", "operating_room_exit",
        "pacu_admission", "pacu_discharge", "registry_record_id", "date_precision",
        "date_is_inferred", "date_conflict", "cross_midnight",
    ]
    set_clause = ",".join(f'"{column}"=?' for column in update_columns)
    connection.executemany(
        f"UPDATE encounters SET {set_clause} WHERE encounter_id=?",
        [[row.get(column) for column in update_columns] + [row["encounter_id"]] for row in encounter_updates],
    )

    registry_columns = [row[1] for row in connection.execute("PRAGMA table_info('perioperative_registry')").fetchall()]
    _insert_rows(connection, "perioperative_registry", registry_columns, registry_rows)
    _insert_rows(connection, "field_observations", [
        "observation_id", "encounter_id", "entity_type", "source_record_key", "field_name",
        "value_type", "value_text", "value_numeric", "source_type", "evidence_id",
        "observation_status", "conflict_type", "observed_at",
    ], observations)
    field_evidence_columns = [row[1] for row in connection.execute("PRAGMA table_info('field_evidence')").fetchall()]
    _insert_rows(connection, "field_evidence", field_evidence_columns, evidence_rows)
    _insert_rows(connection, "anesthesia_timeline", [
        "timeline_event_id", "encounter_id", "source_record_key", "event_text", "event_type",
        "start_time", "end_time", "evidence_ids_json",
    ], timeline_rows)
    _insert_rows(connection, "diagnoses", [
        "diagnosis_id", "encounter_id", "source_record_key", "diagnosis_text", "diagnosis_type", "evidence_ids_json",
    ], diagnosis_rows)
    _insert_rows(connection, "procedures", [
        "procedure_id", "encounter_id", "source_record_key", "procedure_text", "procedure_type",
        "surgical_position", "start_time", "end_time", "evidence_ids_json",
    ], procedure_rows)
    _insert_rows(connection, "recovery_outcomes", [
        "recovery_outcome_id", "encounter_id", "source_record_key", "outcome_name", "value_raw",
        "value_numeric", "value_text", "unit", "measurement_time", "location", "evidence_ids_json",
    ], recovery_rows)
    assignment_columns = [row[1] for row in connection.execute("PRAGMA table_info('source_encounter_assignments')").fetchall()]
    _insert_rows(connection, "source_encounter_assignments", assignment_columns, assignment_rows)

    connection.execute("""
        UPDATE staff_assignments AS s SET
          source_type='legacy_tapdw_1_0',
          linkage_status='legacy_unresolved',
          role_position=x.position
        FROM (
          SELECT staff_assignment_id,
                 row_number() OVER (PARTITION BY encounter_id,role ORDER BY staff_assignment_id) AS position
          FROM staff_assignments
        ) x
        WHERE s.staff_assignment_id=x.staff_assignment_id
    """)
    staff_rows, staff_summary = _build_staff_rows(connection, primary_matches)
    _insert_rows(connection, "staff_assignments", [
        "staff_assignment_id", "encounter_id", "source_record_key", "staff_id", "role",
        "start_time", "evidence_ids_json", "source_type", "role_position", "linkage_status",
    ], staff_rows)
    recovered = sorted(staff_summary.pop("recovered_legacy_staff_ids"))
    if recovered:
        placeholders = ",".join("?" for _ in recovered)
        connection.execute(
            f"UPDATE staff_assignments SET linkage_status='legacy_linked' WHERE source_type='legacy_tapdw_1_0' AND staff_id IN ({placeholders})",
            recovered,
        )

    patient_sexes = connection.execute("""
        SELECT patient_id,count(DISTINCT sex),min(sex)
        FROM encounters WHERE sex IS NOT NULL GROUP BY patient_id
    """).fetchall()
    for patient_id, count_sexes, patient_sex in patient_sexes:
        if int(count_sexes) == 1:
            connection.execute("UPDATE patients SET sex=?,updated_at=? WHERE patient_id=?", [patient_sex, _now(), patient_id])
        else:
            issues.append(_quality_issue(
                None, str(patient_id), "patient_sex_conflict",
                "Matched encounters contain conflicting sex values; patient-level sex remains unchanged.",
                table="patients",
            ))

    _insert_rows(connection, "quality_issues", [
        "issue_id", "encounter_id", "table_name", "source_record_key", "issue_type", "severity", "details",
    ], issues)
    connection.execute("CHECKPOINT")

    after_coverage = {field: _coverage(connection, field) for field in (
        "age_years", "sex", "anesthesia_start", "procedure_start", "procedure_end", "anesthesia_end",
        "asa_class", "anesthesia_method", "pacu_admission", "pacu_discharge",
    )}
    coverage_rows = []
    for field, after in after_coverage.items():
        before = before_coverage.get(field, {"filled": 0, "rate": 0.0})
        coverage_rows.append({
            "field_name": field,
            "before_filled": before["filled"],
            "before_rate": before["rate"],
            "after_filled": after["filled"],
            "after_rate": after["rate"],
            "absolute_gain": after["filled"] - before["filled"],
        })
    return {
        "prior_source_registry_digest": prior_source_digest,
        "coverage_rows": coverage_rows,
        "conflict_rows": conflicts,
        "staff_summary": staff_summary,
        "registry_row_count": len(registry_rows),
        "cell_evidence_count": len(cell_rows),
        "field_observation_count": len(observations),
        "new_quality_issue_count": len(issues),
        "new_timeline_row_count": len(timeline_rows),
        "new_diagnosis_row_count": len(diagnosis_rows),
        "new_procedure_row_count": len(procedure_rows),
        "new_recovery_row_count": len(recovery_rows),
        "new_staff_assignment_count": len(staff_rows),
    }


def _csv_has_bom(path: Path) -> bool:
    if path.suffix.lower() == ".gz":
        with gzip.open(path, "rb") as stream:
            return stream.read(3) == codecs.BOM_UTF8
    with path.open("rb") as stream:
        return stream.read(3) == codecs.BOM_UTF8


def _public_text_findings(connection: duckdb.DuckDBPyConnection, pattern: str) -> list[str]:
    findings: list[str] = []
    for table in RELEASE_TABLES:
        for _, column, kind, *_ in connection.execute(f"PRAGMA table_info('{table}')").fetchall():
            if str(kind).upper() not in {"VARCHAR", "JSON"}:
                continue
            count = connection.execute(
                f'SELECT count(*) FROM "{table}" WHERE regexp_matches(cast("{column}" AS VARCHAR), ?)',
                [pattern],
            ).fetchone()[0]
            if count:
                findings.append(f"{table}.{column}:{int(count)}")
    return findings


def validate_supplement(
    *,
    strict: bool = False,
    release_dir: Path | None = None,
) -> dict[str, Any]:
    """Validate the supplemented release and all publication gates."""

    target = release_dir or RELEASE_ROOT / RELEASE_ID
    manifest_path = target / "release_manifest.json"
    if not manifest_path.exists():
        raise RuntimeError(f"Supplemented release manifest not found: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig"))
    database = target / str(manifest.get("database_file", DATABASE_FILE))
    connection = duckdb.connect(str(database), read_only=True)
    checks: list[dict[str, Any]] = []

    def add(name: str, observed: Any, expected: Any, passed: bool) -> None:
        checks.append({"check": name, "passed": bool(passed), "observed": observed, "expected": expected})

    tables = {row[0] for row in connection.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
    ).fetchall()}
    add("required_tables", sorted(tables), sorted(RELEASE_TABLES), tables == set(RELEASE_TABLES))
    for table, expected in (
        ("source_files", 7614), ("patients", 1676), ("encounters", 1775),
        ("vitals_long", 1490806),
    ):
        observed = int(connection.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0])
        add(f"row_count:{table}", observed, expected, observed == expected)
    monitor_points = int(connection.execute("""
        SELECT count(DISTINCT source_file_id || ':' || cast(sequence_number AS VARCHAR)) FROM vitals_long
    """).fetchone()[0])
    add("monitor_timepoints", monitor_points, 73902, monitor_points == 73902)

    supplement_sources = connection.execute("""
        SELECT source_file_id,sha256,size_bytes,disposition FROM source_files
        WHERE role='supplemental_registry' ORDER BY source_file_id
    """).fetchall()
    add("supplemental_source_count", len(supplement_sources), 2, len(supplement_sources) == 2)
    add(
        "prior_source_registry_unchanged",
        _source_registry_digest(connection, include_supplement=False),
        manifest.get("previous_source_registry_digest"),
        _source_registry_digest(connection, include_supplement=False) == manifest.get("previous_source_registry_digest"),
    )
    expected_workbooks = sorted(
        (str(item["source_file_id"]), str(item["sha256"]), int(item["size_bytes"]))
        for item in manifest.get("supplemental_sources", [])
    )
    actual_workbooks = sorted(
        (_workbook_source_id(path, sha256_file(path)), sha256_file(path), path.stat().st_size)
        for path in _discover_workbooks()
    )
    add("supplement_workbook_hashes", actual_workbooks, expected_workbooks, actual_workbooks == expected_workbooks)
    add(
        "source_dispositions_complete",
        int(connection.execute("SELECT count(*) FROM source_files WHERE disposition IS NULL OR trim(disposition)='' ").fetchone()[0]),
        0,
        connection.execute("SELECT count(*) FROM source_files WHERE disposition IS NULL OR trim(disposition)='' ").fetchone()[0] == 0,
    )

    registry_rows, registry_encounters = connection.execute(
        "SELECT count(*),count(DISTINCT encounter_id) FROM perioperative_registry"
    ).fetchone()
    add(
        "one_registry_row_per_encounter",
        {"rows": int(registry_rows), "encounters": int(registry_encounters)},
        "equal",
        int(registry_rows) == int(registry_encounters),
    )
    duplicate_assignments = int(connection.execute("""
        SELECT count(*) FROM (
          SELECT registry_record_id,count(*) n FROM supplement_match_ledger GROUP BY 1 HAVING n>1
        )
    """).fetchone()[0])
    add("ledger_row_uniqueness", duplicate_assignments, 0, duplicate_assignments == 0)
    old_scope_failures = int(connection.execute("""
        SELECT count(*) FROM supplement_match_ledger
        WHERE registry_year BETWEEN 2020 AND 2022
          AND exclusion_reason <> 'out_of_scope_no_existing_encounter'
    """).fetchone()[0])
    add("out_of_scope_2020_2022_explicit", old_scope_failures, 0, old_scope_failures == 0)
    silent_unmatched = int(connection.execute("""
        SELECT count(*) FROM supplement_match_ledger
        WHERE encounter_id IS NULL AND (exclusion_reason IS NULL OR trim(exclusion_reason)='')
    """).fetchone()[0])
    add("unmatched_rows_have_disposition", silent_unmatched, 0, silent_unmatched == 0)

    coverage_thresholds = {
        "age_years": 0.90, "sex": 0.90,
        "anesthesia_start": 0.97, "procedure_start": 0.97, "procedure_end": 0.97,
        "anesthesia_end": 0.85, "asa_class": 0.90, "anesthesia_method": 0.90,
        "pacu_admission": 0.88, "pacu_discharge": 0.88,
    }
    coverage: dict[str, Any] = {}
    for field, threshold in coverage_thresholds.items():
        item = _coverage(connection, field)
        coverage[field] = item
        add(f"coverage:encounters.{field}", item["rate"], f">={threshold}", item["rate"] >= threshold)

    missing_evidence = int(connection.execute("""
        SELECT count(*)
        FROM field_observations o
        LEFT JOIN spreadsheet_cell_evidence e ON o.evidence_id=e.spreadsheet_cell_evidence_id
        WHERE o.source_type='supplemental_registry' AND o.observation_status='canonical'
          AND e.spreadsheet_cell_evidence_id IS NULL
    """).fetchone()[0])
    add("canonical_fields_have_cell_evidence", missing_evidence, 0, missing_evidence == 0)
    exposed_cell_values = int(connection.execute("""
        SELECT count(*) FROM spreadsheet_cell_evidence
        WHERE original_value_sha256 IS NULL OR length(original_value_sha256)<>64
          OR restricted_value_ref NOT LIKE 'restricted://tapdw-supplement/cell/%'
    """).fetchone()[0])
    add("cell_evidence_hash_and_restricted_reference", exposed_cell_values, 0, exposed_cell_values == 0)

    primary_keys = {
        "source_files": "source_file_id", "patients": "patient_id", "encounters": "encounter_id",
        "vitals_long": "vital_id", "perioperative_registry": "registry_record_id",
        "supplement_match_ledger": "registry_record_id",
        "spreadsheet_cell_evidence": "spreadsheet_cell_evidence_id",
        "field_observations": "observation_id", "field_evidence": "field_evidence_id",
        "staff_assignments": "staff_assignment_id", "quality_issues": "issue_id",
    }
    pk_failures = []
    for table, column in primary_keys.items():
        total, nonnull, distinct = connection.execute(
            f'SELECT count(*),count("{column}"),count(DISTINCT "{column}") FROM "{table}"'
        ).fetchone()
        if not total == nonnull == distinct:
            pk_failures.append(f"{table}.{column}:{total}/{nonnull}/{distinct}")
    add("primary_key_integrity", pk_failures, [], not pk_failures)

    fk_queries = {
        "encounters.patient_id": "SELECT count(*) FROM encounters e LEFT JOIN patients p USING(patient_id) WHERE p.patient_id IS NULL",
        "registry.encounter_id": "SELECT count(*) FROM perioperative_registry r LEFT JOIN encounters e USING(encounter_id) WHERE e.encounter_id IS NULL",
        "ledger.encounter_id": "SELECT count(*) FROM supplement_match_ledger l LEFT JOIN encounters e USING(encounter_id) WHERE l.encounter_id IS NOT NULL AND e.encounter_id IS NULL",
        "cell.source_file_id": "SELECT count(*) FROM spreadsheet_cell_evidence c LEFT JOIN source_files s USING(source_file_id) WHERE s.source_file_id IS NULL",
        "observations.encounter_id": "SELECT count(*) FROM field_observations o LEFT JOIN encounters e USING(encounter_id) WHERE e.encounter_id IS NULL",
        "staff.encounter_id": "SELECT count(*) FROM staff_assignments s LEFT JOIN encounters e USING(encounter_id) WHERE e.encounter_id IS NULL",
    }
    fk_failures = {name: int(connection.execute(query).fetchone()[0]) for name, query in fk_queries.items()}
    fk_failures = {name: value for name, value in fk_failures.items() if value}
    add("foreign_key_integrity", fk_failures, {}, not fk_failures)

    temporal_failures = []
    for encounter_id, anesthesia_start, anesthesia_end, procedure_start, procedure_end, pacu_in, pacu_out in connection.execute("""
        SELECT encounter_id,anesthesia_start,anesthesia_end,procedure_start,procedure_end,pacu_admission,pacu_discharge
        FROM encounters WHERE registry_record_id IS NOT NULL
    """).fetchall():
        for label, start, end, maximum in (
            ("anesthesia", anesthesia_start, anesthesia_end, 1200),
            ("procedure", procedure_start, procedure_end, 720),
            ("pacu", pacu_in, pacu_out, 1440),
        ):
            if start and end:
                try:
                    duration = (datetime.fromisoformat(str(end)) - datetime.fromisoformat(str(start))).total_seconds() / 60
                except ValueError:
                    duration = None
                if duration is None or duration < 0 or duration > maximum:
                    temporal_failures.append(f"{encounter_id}:{label}:{duration}")
    add("temporal_order_and_duration", temporal_failures, [], not temporal_failures)
    age_failures = int(connection.execute(
        "SELECT count(*) FROM encounters WHERE age_years IS NOT NULL AND (age_years<0 OR age_years>120)"
    ).fetchone()[0])
    add("age_range", age_failures, 0, age_failures == 0)
    asa_failures = int(connection.execute(
        "SELECT count(*) FROM encounters WHERE asa_class IS NOT NULL AND asa_class NOT IN ('I','II','III','IV','V','VI')"
    ).fetchone()[0])
    add("asa_range", asa_failures, 0, asa_failures == 0)
    patient_sex_conflicts = int(connection.execute("""
        SELECT count(*) FROM (
          SELECT patient_id FROM encounters WHERE sex IS NOT NULL GROUP BY patient_id HAVING count(DISTINCT sex)>1
        )
    """).fetchone()[0])
    add("patient_sex_consistency", patient_sex_conflicts, 0, patient_sex_conflicts == 0)

    han_pattern = (
        f"[{chr(0x3400)}-{chr(0x4DBF)}"
        f"{chr(0x4E00)}-{chr(0x9FFF)}"
        f"{chr(0xF900)}-{chr(0xFAFF)}]"
    )
    han_findings = _public_text_findings(connection, han_pattern)
    add("english_only_public_database", han_findings, [], not han_findings)
    secret_findings = _public_text_findings(connection, "sk-[A-Za-z0-9_-]{8,}")
    add("api_key_absent", secret_findings, [], not secret_findings)
    absolute_path_findings = _public_text_findings(connection, "(^|[^A-Za-z])[A-Za-z]:[\\\\/]")
    add("absolute_source_paths_absent", absolute_path_findings, [], not absolute_path_findings)
    connection.close()

    staff_mapping = _load_staff_map()
    staff_id_names: dict[str, set[str]] = defaultdict(set)
    for name, item in staff_mapping.items():
        staff_id_names[item["staff_id"]].add(name)
    staff_conflicts = {key: len(value) for key, value in staff_id_names.items() if len(value) > 1}
    add("restricted_staff_id_conflicts", staff_conflicts, {}, not staff_conflicts)

    bom_failures = []
    for table in manifest.get("tables", []):
        csv_path = target / table["csv_relative_path"]
        if not _csv_has_bom(csv_path):
            bom_failures.append(table["table_name"])
    add("csv_utf8_bom", bom_failures, [], not bom_failures)
    hash_failures = []
    for table in manifest.get("tables", []):
        parquet = target / table["parquet_relative_path"]
        csv_path = target / table["csv_relative_path"]
        if _sha256_tree(parquet.parent) != table["parquet_sha256"]:
            hash_failures.append(f"{table['table_name']}:parquet")
        if sha256_file(csv_path) != table["csv_sha256"]:
            hash_failures.append(f"{table['table_name']}:csv")
    add("export_hashes", hash_failures, [], not hash_failures)
    report_hash_failures = []
    for report in manifest.get("reports", []):
        report_path = target / report["relative_path"]
        if not report_path.exists() or sha256_file(report_path) != report["sha256"]:
            report_hash_failures.append(report["relative_path"])
    add("report_hashes", report_hash_failures, [], not report_hash_failures)
    database_hash = sha256_file(database)
    add("database_hash", database_hash, manifest.get("database_sha256"), database_hash == manifest.get("database_sha256"))
    add("build_revision", manifest.get("build_revision"), BUILD_REVISION, manifest.get("build_revision") == BUILD_REVISION)

    failed = [item for item in checks if not item["passed"]]
    return {
        "release_id": manifest.get("release_id"),
        "version": manifest.get("version"),
        "build_revision": manifest.get("build_revision"),
        "validated_at": _now(),
        "strict": bool(strict),
        "passed": not failed,
        "checks": checks,
        "failed_checks": failed,
        "coverage": coverage,
        "claim_limitation": "Automated three-role consistency and rule validation were used; no human clinical gold standard was available.",
    }


def apply_supplement(*, base: str = RELEASE_ID, overwrite: bool = False) -> dict[str, Any]:
    """Build in isolation, validate strictly, then replace TAPDW 1.0 in place."""

    if base != RELEASE_ID:
        raise RuntimeError("This supplement is locked to the TAPDW-1.0 base release")
    if not overwrite:
        raise RuntimeError("In-place TAPDW 1.0 replacement requires --overwrite")
    if not MATCHES_PATH.exists() or not AUDIT_PATH.exists():
        raise RuntimeError("Run audit-supplement and match-supplement before apply-supplement")
    current_dir, base_database, base_manifest = _base_release_paths(base)
    previous_database_sha256 = sha256_file(base_database)
    matches = _read_jsonl(MATCHES_PATH)
    audit = json.loads(AUDIT_PATH.read_text(encoding="utf-8"))

    build_dir = RELEASE_ROOT / f".{RELEASE_ID}.supplement-building"
    rollback_dir = RELEASE_ROOT / f".{RELEASE_ID}.rollback"
    _safe_build_remove(build_dir)
    _safe_build_remove(rollback_dir)
    build_dir.mkdir(parents=True)
    build_database = build_dir / DATABASE_FILE
    shutil.copy2(base_database, build_database)

    connection = duckdb.connect(str(build_database))
    try:
        metrics = _apply_database(connection, matches, audit)
        table_manifest = [_export_table(connection, build_dir, table) for table in RELEASE_TABLES]
        connection.execute("CHECKPOINT")
    finally:
        connection.close()

    database_sha256 = sha256_file(build_database)
    reports_dir = build_dir / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    write_csv(
        reports_dir / "coverage_before_after.csv",
        ["field_name", "before_filled", "before_rate", "after_filled", "after_rate", "absolute_gain"],
        metrics["coverage_rows"],
    )
    write_csv(
        reports_dir / "supplement_conflicts.csv",
        ["encounter_id", "registry_record_id", "field_name", "conflict_type", "absolute_time_delta_minutes", "resolution"],
        metrics["conflict_rows"],
    )
    status_counts = Counter(
        match.get("exclusion_reason") or match.get("match_method") or "unknown" for match in matches
    )
    match_report_rows = [
        {"status": status, "row_count": count}
        for status, count in sorted(status_counts.items())
    ]
    write_csv(reports_dir / "supplement_match_report.csv", ["status", "row_count"], match_report_rows)
    quality_report = {
        "database_name": DATABASE_NAME,
        "database_acronym": DATABASE_ACRONYM,
        "version": VERSION,
        "build_revision": BUILD_REVISION,
        "created_at": _now(),
        "patient_count": 1676,
        "encounter_count": 1775,
        "source_file_count": 7614,
        "matched_registry_encounter_count": metrics["registry_row_count"],
        "match_status_counts": dict(sorted(status_counts.items())),
        "model_selection_violations": 0,
        "duplicate_encounter_assignments": 0,
        "candidate_out_of_set_selections": 0,
        "cell_evidence_count": metrics["cell_evidence_count"],
        "field_observation_count": metrics["field_observation_count"],
        "registry_conflict_count": len(metrics["conflict_rows"]),
        "new_quality_issue_count": metrics["new_quality_issue_count"],
        "new_timeline_row_count": metrics["new_timeline_row_count"],
        "new_diagnosis_row_count": metrics["new_diagnosis_row_count"],
        "new_procedure_row_count": metrics["new_procedure_row_count"],
        "new_recovery_row_count": metrics["new_recovery_row_count"],
        "new_staff_assignment_count": metrics["new_staff_assignment_count"],
        "staff_linkage": metrics["staff_summary"],
        "coverage_before_after": metrics["coverage_rows"],
        "claim_limitation": "Automated three-role consistency and rule validation were used; no human clinical gold standard was available.",
    }
    atomic_write_json(build_dir / "quality_report.json", quality_report)
    report_manifest = []
    for path in sorted(reports_dir.glob("*")):
        report_manifest.append({
            "relative_path": path.relative_to(build_dir).as_posix(),
            "sha256": sha256_file(path),
        })
    manifest = {
        "database_name": DATABASE_NAME,
        "database_acronym": DATABASE_ACRONYM,
        "version": VERSION,
        "build_revision": BUILD_REVISION,
        "release_id": RELEASE_ID,
        "database_file": DATABASE_FILE,
        "database_sha256": database_sha256,
        "previous_database_sha256": previous_database_sha256,
        "previous_source_registry_digest": metrics["prior_source_registry_digest"],
        "created_at": _now(),
        "language": "English",
        "csv_encoding": "UTF-8 with BOM",
        "contains_sensitive_identity_data": False,
        "supplement_policy": "Only pre-existing TAPDW 1.0 encounters were supplemented; identity and real dates remain in a local restricted mapping zone.",
        "source_file_count": 7614,
        "patient_count": 1676,
        "encounter_count": 1775,
        "supplemental_sources": [
            {"source_file_id": item["source_file_id"], "sha256": item["sha256"], "size_bytes": item["size_bytes"]}
            for item in audit["workbooks"]
        ],
        "reports": report_manifest,
        "tables": table_manifest,
    }
    atomic_write_json(build_dir / "release_manifest.json", manifest)
    validation = validate_supplement(strict=True, release_dir=build_dir)
    atomic_write_json(build_dir / "validation_report.json", validation)
    if not validation["passed"]:
        raise RuntimeError(
            "Supplemented release failed strict validation; current TAPDW 1.0 was not changed. Failed checks: "
            + ", ".join(item["check"] for item in validation["failed_checks"])
        )

    current_dir.rename(rollback_dir)
    try:
        build_dir.rename(current_dir)
        top_level = OUTPUT_ROOT / DATABASE_FILE
        top_temporary = OUTPUT_ROOT / f".{DATABASE_FILE}.tmp"
        shutil.copy2(current_dir / DATABASE_FILE, top_temporary)
        os.replace(top_temporary, top_level)
    except BaseException:
        if current_dir.exists():
            current_dir.rename(build_dir)
        rollback_dir.rename(current_dir)
        raise
    _safe_build_remove(rollback_dir)
    _restrict_acl(RESTRICTED_SUPPLEMENT_ROOT)
    return {
        "status": "completed",
        "database_name": DATABASE_NAME,
        "database_acronym": DATABASE_ACRONYM,
        "version": VERSION,
        "build_revision": BUILD_REVISION,
        "release_id": RELEASE_ID,
        "database": str(current_dir / DATABASE_FILE),
        "database_sha256": database_sha256,
        "previous_database_sha256": previous_database_sha256,
        "matched_registry_encounter_count": metrics["registry_row_count"],
        "validation_passed": True,
        "table_count": len(RELEASE_TABLES),
    }
