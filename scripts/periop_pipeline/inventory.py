from __future__ import annotations

import json
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any

from .common import (
    BRONZE_ROOT,
    CLINICAL_EXTENSIONS,
    DATA_ROOT,
    IMAGE_EXTENSIONS,
    RESTRICTED_ROOT,
    atomic_write_json,
    canonical_json,
    ensure_layout,
    iter_source_files,
    parse_source_path,
    pseudonym,
    read_csv,
    sha256_file,
    stable_uuid,
    write_csv,
    write_parquet,
)


PUBLIC_COLUMNS = [
    "source_file_id", "year", "acquisition_batch", "packet_id", "patient_id",
    "role", "role_suffix_raw", "sequence_raw", "laterality_raw", "extension",
    "size_bytes", "sha256", "duplicate_group_id", "duplicate_count",
    "disposition", "clinical_state", "image_width", "image_height", "pdf_pages",
    "parse_status", "created_at",
]

RESTRICTED_COLUMNS = PUBLIC_COLUMNS + ["relative_path", "source_case_id", "batch_date"]


def _inspect(path: Path, extension: str) -> dict[str, Any]:
    result: dict[str, Any] = {
        "image_width": None,
        "image_height": None,
        "pdf_pages": None,
        "parse_status": "preserved_other",
    }
    try:
        if extension in IMAGE_EXTENSIONS:
            from PIL import Image
            with Image.open(path) as image:
                image.verify()
            with Image.open(path) as image:
                result["image_width"], result["image_height"] = image.size
            result["parse_status"] = "image_readable"
        elif extension == ".pdf":
            from pypdf import PdfReader
            result["pdf_pages"] = len(PdfReader(str(path)).pages)
            result["parse_status"] = "pdf_text_candidate"
        elif extension == ".xls":
            signature = path.read_bytes()[:4]
            result["parse_status"] = "ooxml_zip" if signature == b"PK\x03\x04" else "unexpected_xls_signature"
        elif path.stat().st_size == 0:
            result["parse_status"] = "zero_byte"
    except Exception as exc:
        result["parse_status"] = f"parse_error:{type(exc).__name__}"
    return result


def _registry_digest(rows: list[dict[str, Any]]) -> str:
    import hashlib
    digest = hashlib.sha256()
    for row in sorted(rows, key=lambda value: value["source_file_id"]):
        digest.update(canonical_json({
            "source_file_id": row["source_file_id"],
            "relative_path": row["relative_path"],
            "size_bytes": row["size_bytes"],
            "sha256": row["sha256"],
        }).encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()


def build_inventory(*, freeze: bool = True) -> dict[str, Any]:
    ensure_layout()
    created_at = datetime.now().astimezone().isoformat()
    preliminary: list[dict[str, Any]] = []
    hashes: dict[str, list[int]] = defaultdict(list)
    for index, path in enumerate(iter_source_files()):
        meta = parse_source_path(path)
        digest = sha256_file(path)
        source_id = stable_uuid("source", meta["relative_path"], digest)
        case_id = meta["source_case_id"]
        patient_id = pseudonym("patient", case_id) if case_id and meta["extension"] in CLINICAL_EXTENSIONS else ""
        packet_id = stable_uuid("packet", meta["year"], meta["acquisition_batch"], case_id) if case_id else ""
        extension = meta["extension"]
        if extension in {".tmp", ".lnk"}:
            disposition = "nonclinical"
            clinical_state = "excluded_nonclinical"
        elif not case_id:
            disposition = "unresolved"
            clinical_state = "orphan_no_case_id"
        elif extension in CLINICAL_EXTENSIONS:
            disposition = "assigned"
            clinical_state = "clinical_candidate"
        else:
            disposition = "unresolved"
            clinical_state = "unsupported_extension"
        row = {
            "source_file_id": source_id,
            **meta,
            "packet_id": packet_id,
            "patient_id": patient_id,
            "size_bytes": path.stat().st_size,
            "sha256": digest,
            "duplicate_group_id": "",
            "duplicate_count": 1,
            "disposition": disposition,
            "clinical_state": clinical_state,
            **_inspect(path, extension),
            "created_at": created_at,
        }
        hashes[digest].append(index)
        preliminary.append(row)

    for digest, indexes in hashes.items():
        if len(indexes) <= 1:
            continue
        group_id = stable_uuid("duplicate", digest)
        for offset, index in enumerate(indexes):
            row = preliminary[index]
            row["duplicate_group_id"] = group_id
            row["duplicate_count"] = len(indexes)
            if row["disposition"] == "assigned" and offset > 0:
                row["disposition"] = "duplicate_candidate"
                row["clinical_state"] = "duplicate_review_required"

    digest = _registry_digest(preliminary)
    baseline_path = RESTRICTED_ROOT / "source_baseline.json"
    existing = json.loads(baseline_path.read_text(encoding="utf-8")) if baseline_path.exists() else None
    if freeze and existing:
        if existing.get("registry_digest") != digest:
            raise RuntimeError("Frozen source registry drift detected; source data changed")
        return existing

    public_rows = [{key: row.get(key) for key in PUBLIC_COLUMNS} for row in preliminary]
    write_csv(BRONZE_ROOT / "source_files.csv", PUBLIC_COLUMNS, public_rows)
    write_parquet(BRONZE_ROOT / "source_files.parquet", public_rows, PUBLIC_COLUMNS)
    write_csv(RESTRICTED_ROOT / "source_file_map.csv", RESTRICTED_COLUMNS, preliminary)

    packet_groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in preliminary:
        if row["packet_id"]:
            packet_groups[row["packet_id"]].append(row)
    packet_columns = [
        "packet_id", "patient_id", "year", "acquisition_batch", "source_count",
        "xls_count", "pdf_count", "image_count", "roles_json", "review_status",
    ]
    packet_rows = []
    restricted_packets = []
    for packet_id, rows in sorted(packet_groups.items()):
        roles = Counter(row["role"] for row in rows)
        packet = {
            "packet_id": packet_id,
            "patient_id": rows[0]["patient_id"],
            "year": rows[0]["year"],
            "acquisition_batch": rows[0]["acquisition_batch"],
            "source_count": len(rows),
            "xls_count": sum(row["extension"] == ".xls" for row in rows),
            "pdf_count": sum(row["extension"] == ".pdf" for row in rows),
            "image_count": sum(row["extension"] in IMAGE_EXTENSIONS for row in rows),
            "roles_json": dict(sorted(roles.items())),
            "review_status": "pending_machine_review",
        }
        packet_rows.append(packet)
        restricted_packets.append({**packet, "source_case_id": rows[0]["source_case_id"], "batch_date": rows[0]["batch_date"]})
    write_csv(BRONZE_ROOT / "case_packets.csv", packet_columns, packet_rows)
    write_parquet(BRONZE_ROOT / "case_packets.parquet", packet_rows, packet_columns)
    write_csv(RESTRICTED_ROOT / "case_packet_map.csv", packet_columns + ["source_case_id", "batch_date"], restricted_packets)

    patient_columns = ["patient_id", "linkage_basis", "review_status"]
    patient_rows = [
        {"patient_id": patient_id, "linkage_basis": "exact_source_case_id_only", "review_status": "machine_linked"}
        for patient_id in sorted({row["patient_id"] for row in preliminary if row["patient_id"]})
    ]
    write_csv(BRONZE_ROOT / "patients.csv", patient_columns, patient_rows)
    write_parquet(BRONZE_ROOT / "patients.parquet", patient_rows, patient_columns)
    restricted_identity = []
    seen_identity: set[tuple[str, str]] = set()
    for row in preliminary:
        key = (row["patient_id"], row["source_case_id"])
        if row["patient_id"] and key not in seen_identity:
            seen_identity.add(key)
            restricted_identity.append({"patient_id": row["patient_id"], "source_case_id": row["source_case_id"]})
    write_csv(RESTRICTED_ROOT / "patient_identifiers.csv", ["patient_id", "source_case_id"], restricted_identity)

    baseline = {
        "created_at": created_at,
        "source_root": str(DATA_ROOT),
        "file_count": len(preliminary),
        "total_bytes": sum(int(row["size_bytes"]) for row in preliminary),
        "registry_digest": digest,
        "extension_counts": dict(sorted(Counter(row["extension"] for row in preliminary).items())),
        "year_counts": dict(sorted(Counter(row["year"] for row in preliminary).items())),
        "role_counts": dict(sorted(Counter(row["role"] for row in preliminary).items())),
        "duplicate_group_count": sum(1 for indexes in hashes.values() if len(indexes) > 1),
        "packet_count": len(packet_rows),
        "patient_count": len(patient_rows),
    }
    atomic_write_json(baseline_path, baseline)
    return baseline


def load_source_map() -> list[dict[str, str]]:
    path = RESTRICTED_ROOT / "source_file_map.csv"
    rows = read_csv(path)
    if not rows:
        raise RuntimeError("Run `inventory --freeze` first")
    return rows
