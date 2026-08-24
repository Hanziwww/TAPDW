from __future__ import annotations

import hashlib
import io
import json
import re
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from openpyxl import load_workbook
from pypdf import PdfReader

from .common import DATA_ROOT, RESTRICTED_ROOT, SILVER_ROOT, stable_uuid, write_csv, write_parquet
from .inventory import load_source_map
from .xls_extract import ASSIGNMENT_COLUMNS


AUDIT_COLUMNS = [
    "pdf_source_file_id", "paired_xls_source_file_id", "encounter_id", "page_count",
    "text_char_count", "text_sha256", "time_token_count", "time_match_rate",
    "numeric_token_count", "numeric_match_rate", "audit_status", "details",
]


def _suffix_key(value: str) -> str:
    return re.sub(r"[^0-9a-z]+", "_", value.lower()).strip("_")


def _xls_tokens(path: Path) -> tuple[list[str], list[str]]:
    workbook = load_workbook(io.BytesIO(path.read_bytes()), read_only=True, data_only=True)
    times: list[str] = []
    numbers: list[str] = []
    for row in workbook.active.iter_rows(min_row=4, values_only=True):
        if not row:
            continue
        first = row[0]
        if hasattr(first, "hour"):
            times.append(f"{first.hour:02d}:{first.minute:02d}")
        for value in row[1:]:
            if isinstance(value, (int, float)):
                numbers.append(str(int(value)) if float(value).is_integer() else format(float(value), "g"))
    return times, numbers


def _multiset_match_rate(expected: list[str], haystack: str) -> float:
    if not expected:
        return 1.0
    expected_counts = Counter(expected)
    matched = 0
    for token, count in expected_counts.items():
        matched += min(count, len(re.findall(rf"(?<![\d.]){re.escape(token)}(?![\d.])", haystack)))
    return matched / len(expected)


def audit_all_pdfs(*, year: str | None = None) -> dict[str, Any]:
    sources = load_source_map()
    xls_sources = [row for row in sources if row["extension"] == ".xls"]
    pdf_sources = [row for row in sources if row["extension"] == ".pdf" and (not year or row["year"] == year)]
    by_packet: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in xls_sources:
        by_packet[row["packet_id"]].append(row)
    encounter_by_source: dict[str, str] = {}
    assignment_path = SILVER_ROOT / "source_encounter_assignments.csv"
    if assignment_path.exists():
        from .common import read_csv
        encounter_by_source = {row["source_file_id"]: row["encounter_id"] for row in read_csv(assignment_path)}

    audits: list[dict[str, Any]] = []
    pdf_assignments: list[dict[str, Any]] = []
    text_root = RESTRICTED_ROOT / "pdf_text"
    text_root.mkdir(parents=True, exist_ok=True)
    for pdf in pdf_sources:
        candidates = by_packet.get(pdf["packet_id"], [])
        pdf_suffix = _suffix_key(pdf.get("role_suffix_raw", ""))
        exact = [candidate for candidate in candidates if _suffix_key(candidate.get("role_suffix_raw", "")) == pdf_suffix]
        if len(exact) == 1:
            paired = exact[0]
        elif len(candidates) == 1:
            paired = candidates[0]
        else:
            paired = None
        path = DATA_ROOT / Path(pdf["relative_path"])
        try:
            reader = PdfReader(str(path))
            text = "\n".join(page.extract_text() or "" for page in reader.pages)
            text_path = text_root / f"{pdf['source_file_id']}.txt"
            text_path.write_text(text, encoding="utf-8")
            if paired:
                times, numbers = _xls_tokens(DATA_ROOT / Path(paired["relative_path"]))
                time_rate = sum(token in text for token in times) / len(times) if times else 1.0
                number_rate = _multiset_match_rate(numbers, text)
                encounter_id = encounter_by_source.get(paired["source_file_id"], "")
                status = "matched" if time_rate == 1.0 and number_rate >= 0.99 else "content_mismatch"
                details = ""
                if encounter_id:
                    pdf_assignments.append({
                        "assignment_id": stable_uuid("assignment", pdf["source_file_id"], encounter_id),
                        "source_file_id": pdf["source_file_id"],
                        "encounter_id": encounter_id,
                        "assignment_state": "assigned",
                        "assignment_method": "pdf_to_xls_suffix_pair",
                        "confidence": 1.0 if status == "matched" else 0.8,
                        "timepoint_raw": pdf.get("role_suffix_raw", ""),
                        "laterality_raw": pdf.get("laterality_raw", ""),
                        "review_status": "machine_assigned",
                    })
            else:
                times, numbers = [], []
                time_rate = 0.0
                number_rate = 0.0
                encounter_id = ""
                status = "pair_unresolved"
                details = f"candidate_xls={len(candidates)}"
            audits.append({
                "pdf_source_file_id": pdf["source_file_id"],
                "paired_xls_source_file_id": paired["source_file_id"] if paired else "",
                "encounter_id": encounter_id,
                "page_count": len(reader.pages),
                "text_char_count": len(text),
                "text_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
                "time_token_count": len(times),
                "time_match_rate": time_rate,
                "numeric_token_count": len(numbers),
                "numeric_match_rate": number_rate,
                "audit_status": status,
                "details": details,
            })
        except Exception as exc:
            audits.append({
                "pdf_source_file_id": pdf["source_file_id"],
                "paired_xls_source_file_id": paired["source_file_id"] if paired else "",
                "encounter_id": "",
                "page_count": 0,
                "text_char_count": 0,
                "text_sha256": "",
                "time_token_count": 0,
                "time_match_rate": 0.0,
                "numeric_token_count": 0,
                "numeric_match_rate": 0.0,
                "audit_status": "parse_error",
                "details": f"{type(exc).__name__}: {exc}",
            })
    write_csv(SILVER_ROOT / "pdf_audit.csv", AUDIT_COLUMNS, audits)
    write_parquet(SILVER_ROOT / "pdf_audit.parquet", audits, AUDIT_COLUMNS)
    if assignment_path.exists() and pdf_assignments:
        from .common import read_csv
        existing = read_csv(assignment_path)
        merged = {row["assignment_id"]: row for row in existing}
        merged.update({row["assignment_id"]: row for row in pdf_assignments})
        rows = list(merged.values())
        write_csv(assignment_path, ASSIGNMENT_COLUMNS, rows)
        write_parquet(SILVER_ROOT / "source_encounter_assignments.parquet", rows, ASSIGNMENT_COLUMNS)
    counts = Counter(row["audit_status"] for row in audits)
    return {"source_pdfs": len(pdf_sources), "status_counts": dict(sorted(counts.items()))}
