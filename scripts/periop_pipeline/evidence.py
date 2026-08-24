from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from pathlib import Path
from typing import Any

from .common import (
    RESTRICTED_ROOT,
    SILVER_ROOT,
    atomic_write_json,
    read_csv,
    stable_uuid,
    write_csv,
    write_parquet,
)
from .inventory import load_source_map
from .xls_extract import ASSIGNMENT_COLUMNS


DATE_PATTERNS = (
    re.compile(r"(?<!\d)(20\d{2})[-/.年](\d{1,2})[-/.月](\d{1,2})(?:日)?(?!\d)"),
    re.compile(r"(?<!\d)(\d{1,2})[-/.月](\d{1,2})(?:日)?(?!\d)"),
)
TIME_PATTERN = re.compile(r"(?<!\d)([01]?\d|2[0-3])[:：]([0-5]\d)(?::([0-5]\d))?(?!\d)")


def _norm_suffix(value: str) -> str:
    return re.sub(r"[^0-9a-z]+", "_", (value or "").lower()).strip("_")


def _ocr_cache_path(source_id: str) -> Path:
    digest = hashlib.sha256(source_id.encode("utf-8")).hexdigest()
    return RESTRICTED_ROOT / "ocr_cache" / digest[:2] / f"{digest}.json"


def _load_ocr(source_id: str) -> dict[str, Any] | None:
    candidates = (
        _ocr_cache_path(source_id),
        SILVER_ROOT / "ocr" / f"{source_id}.json",
        SILVER_ROOT / "ocr_cache" / f"{source_id}.json",
    )
    for path in candidates:
        if not path.exists():
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        return payload if isinstance(payload, dict) else None
    return None


def _date_candidates(blocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    for block in blocks:
        text = str(block.get("text", ""))
        evidence_id = str(block.get("evidence_id") or block.get("block_id") or "")
        for pattern in DATE_PATTERNS:
            for match in pattern.finditer(text):
                candidates.append(
                    {"raw": match.group(0), "groups": list(match.groups()), "evidence_id": evidence_id}
                )
    return candidates


def _ocr_time_tokens(payload: dict[str, Any] | None) -> set[str]:
    tokens: set[str] = set()
    for block in (payload or {}).get("blocks", []):
        for match in TIME_PATTERN.finditer(str(block.get("text", ""))):
            tokens.add(f"{int(match.group(1)):02d}:{int(match.group(2)):02d}")
    return tokens


def _select_image_encounter(
    source: dict[str, str],
    candidates: list[dict[str, str]],
    ocr: dict[str, Any] | None,
) -> tuple[dict[str, str] | None, str, float]:
    if len(candidates) == 1:
        return candidates[0], "only_candidate_in_packet", 0.95
    if not candidates or not ocr or ocr.get("status") != "success":
        return None, "ambiguous_packet_membership", 0.0

    # Raw suffixes are never interpreted clinically.  They are used only as an
    # exact pairing label and must be corroborated by the OCR time window.
    suffix = _norm_suffix(source.get("role_suffix_raw", ""))
    times = _ocr_time_tokens(ocr)
    matched: list[dict[str, str]] = []
    for candidate in candidates:
        candidate_suffix = _norm_suffix(candidate.get("timepoint_raw", ""))
        start = str(candidate.get("monitor_start_time", ""))[:5]
        end = str(candidate.get("monitor_end_time", ""))[:5]
        boundary_matches = sum(bool(token and token in times) for token in (start, end))
        if suffix and suffix == candidate_suffix and boundary_matches >= 1:
            matched.append(candidate)
    if len(matched) == 1:
        return matched[0], "exact_raw_suffix_plus_ocr_time", 0.9
    return None, "ambiguous_packet_membership", 0.0


def build_evidence_bundles(*, year: str | None = None) -> dict[str, Any]:
    encounters = read_csv(SILVER_ROOT / "encounters.csv")
    if year:
        encounters = [row for row in encounters if row["acquisition_year"] == year]
    by_packet: dict[str, list[dict[str, str]]] = defaultdict(list)
    for encounter in encounters:
        by_packet[encounter["packet_id"]].append(encounter)

    sources = load_source_map()
    existing_assignments = read_csv(SILVER_ROOT / "source_encounter_assignments.csv")
    assignment_by_source = {row["source_file_id"]: row for row in existing_assignments}
    image_sources = [
        row
        for row in sources
        if row["extension"] in {".jpg", ".jpeg", ".png"} and (not year or row["year"] == year)
    ]
    unresolved = 0
    assigned = 0
    for source in image_sources:
        selected, method, confidence = _select_image_encounter(
            source,
            by_packet.get(source["packet_id"], []),
            _load_ocr(source["source_file_id"]),
        )
        if selected:
            assignment = {
                "assignment_id": stable_uuid("assignment", source["source_file_id"], selected["encounter_id"]),
                "source_file_id": source["source_file_id"],
                "encounter_id": selected["encounter_id"],
                "assignment_state": "assigned",
                "assignment_method": method,
                "confidence": confidence,
                "timepoint_raw": source.get("role_suffix_raw", ""),
                "laterality_raw": source.get("laterality_raw", ""),
                "review_status": "machine_assigned",
            }
            assigned += 1
        else:
            assignment = {
                "assignment_id": stable_uuid("assignment", source["source_file_id"], "unresolved"),
                "source_file_id": source["source_file_id"],
                "encounter_id": "",
                "assignment_state": "unresolved",
                "assignment_method": method,
                "confidence": confidence,
                "timepoint_raw": source.get("role_suffix_raw", ""),
                "laterality_raw": source.get("laterality_raw", ""),
                "review_status": "requires_llm_or_override",
            }
            unresolved += 1
        assignment_by_source[source["source_file_id"]] = assignment

    all_assignments = list(assignment_by_source.values())
    write_csv(SILVER_ROOT / "source_encounter_assignments.csv", ASSIGNMENT_COLUMNS, all_assignments)
    write_parquet(SILVER_ROOT / "source_encounter_assignments.parquet", all_assignments, ASSIGNMENT_COLUMNS)

    source_by_id = {row["source_file_id"]: row for row in sources}
    sources_by_encounter: dict[str, list[dict[str, str]]] = defaultdict(list)
    for assignment in all_assignments:
        source_id = assignment["source_file_id"]
        if assignment.get("encounter_id") and source_id in source_by_id:
            sources_by_encounter[assignment["encounter_id"]].append(source_by_id[source_id])

    restricted_identity = {
        row["encounter_id"]: row for row in read_csv(RESTRICTED_ROOT / "encounter_identity.csv")
    }
    bundle_root = RESTRICTED_ROOT / "evidence_bundles"
    bundle_root.mkdir(parents=True, exist_ok=True)
    built = 0
    missing_ocr = 0
    for encounter in encounters:
        blocks: list[dict[str, Any]] = []
        source_descriptors: list[dict[str, Any]] = []
        for source in sorted(
            sources_by_encounter.get(encounter["encounter_id"], []),
            key=lambda row: row["source_file_id"],
        ):
            descriptor = {
                "source_file_id": source["source_file_id"],
                "role": source["role"],
                "role_suffix_raw": source.get("role_suffix_raw", ""),
                "laterality_raw": source.get("laterality_raw", ""),
                "extension": source["extension"],
            }
            if source["extension"] in {".jpg", ".jpeg", ".png"}:
                ocr = _load_ocr(source["source_file_id"])
                if ocr and ocr.get("status") == "success":
                    for index, block in enumerate(ocr.get("blocks", []), start=1):
                        item = dict(block)
                        item.setdefault("source_file_id", source["source_file_id"])
                        item.setdefault(
                            "evidence_id",
                            item.get("block_id")
                            or stable_uuid("ocr-evidence", source["source_file_id"], index),
                        )
                        blocks.append(item)
                    descriptor["ocr_status"] = "success"
                else:
                    descriptor["ocr_status"] = (ocr or {}).get("status", "missing")
                    missing_ocr += 1
            source_descriptors.append(descriptor)

        identity = restricted_identity.get(encounter["encounter_id"], {})
        xls_summary = {
            key: encounter.get(key, "")
            for key in (
                "candidate_source_file_id",
                "monitor_start_time",
                "monitor_end_time",
                "duration_minutes",
                "cross_midnight_flag",
                "measurement_timepoint_count",
                "template_signature",
            )
        }
        bundle = {
            "schema_version": "2.0.0",
            "encounter_id": encounter["encounter_id"],
            "patient_id": encounter["patient_id"],
            "packet_id": encounter["packet_id"],
            "source_case_id": identity.get("source_case_id", ""),
            "patient_name": identity.get("patient_name", ""),
            "batch_date": identity.get("batch_date", ""),
            "candidate_encounter": encounter,
            "xls_summary": xls_summary,
            "sources": source_descriptors,
            "ocr_blocks": blocks,
            "date_candidates": _date_candidates(blocks),
            "constraints": {
                "curve_digitization": "forbidden",
                "unsupported_values": "must_be_null",
                "patient_linkage": "same_source_case_id_only",
                "filename_suffix_semantics": "unknown_preserve_raw_only",
            },
        }
        atomic_write_json(bundle_root / f"{encounter['encounter_id']}.json", bundle)
        built += 1

    return {
        "bundles": built,
        "images_assigned": assigned,
        "images_unresolved": unresolved,
        "missing_ocr_references": missing_ocr,
    }
