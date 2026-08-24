from __future__ import annotations

import hashlib
import json
import re
import tempfile
from collections import Counter
from pathlib import Path
from typing import Any, Iterable, Mapping

from PIL import Image

from .common import DATA_ROOT, RESTRICTED_ROOT, SILVER_ROOT, atomic_write_json
from .inventory import load_source_map
from .ocr import PaddleOCRAdapter, RawOCRBlock


POSITION_CACHE_ROOT = RESTRICTED_ROOT / "position_ocr"

POSITION_TERMS: tuple[tuple[str, str], ...] = (
    ("左侧卧位", "left_lateral_decubitus"),
    ("右侧卧位", "right_lateral_decubitus"),
    ("左侧卧", "left_lateral_decubitus"),
    ("右侧卧", "right_lateral_decubitus"),
    ("仰卧位", "supine"),
    ("平卧位", "supine"),
    ("俯卧位", "prone"),
    ("侧卧位", "lateral_decubitus"),
    ("截石位", "lithotomy"),
    ("坐位", "sitting"),
    ("半坐卧位", "semi_fowler"),
)


def normalize_position_text(value: str) -> str | None:
    normalized = re.sub(r"\s+", "", str(value or ""))
    for raw, clean in POSITION_TERMS:
        if raw in normalized:
            return clean
    return None


def _cache_path(source_file_id: str) -> Path:
    digest = hashlib.sha256(source_file_id.encode("utf-8")).hexdigest()
    return POSITION_CACHE_ROOT / digest[:2] / f"{digest}.json"


def _full_ocr_cache_path(source_file_id: str) -> Path:
    digest = hashlib.sha256(source_file_id.encode("utf-8")).hexdigest()
    return RESTRICTED_ROOT / "ocr_cache" / digest[:2] / f"{digest}.json"


def _from_text_blocks(blocks: Iterable[Mapping[str, Any]]) -> tuple[str | None, list[str]]:
    texts = [str(block.get("text", "")).strip() for block in blocks]
    recognized = sorted({position for text in texts if (position := normalize_position_text(text))})
    label_present = any("手术体位" in re.sub(r"\s+", "", text) for text in texts)
    if len(recognized) == 1 and (label_present or any("位" in text for text in texts)):
        return recognized[0], texts
    return None, texts


def _existing_full_ocr(source_file_id: str) -> tuple[str | None, list[str]] | None:
    path = _full_ocr_cache_path(source_file_id)
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if payload.get("status") != "success":
        return None
    return _from_text_blocks(payload.get("blocks", []))


def _cropped_blocks(adapter: PaddleOCRAdapter, image_path: Path, temp_path: Path) -> list[RawOCRBlock]:
    with Image.open(image_path) as image:
        width, height = image.size
        crop_box = (
            int(width * 0.15),
            int(height * 0.60),
            int(width * 0.55),
            int(height * 0.90),
        )
        image.crop(crop_box).convert("RGB").save(temp_path, format="PNG")
    return adapter.recognize(temp_path)


def extract_positions(
    *,
    device: str = "gpu",
    resume: bool = True,
    year: str | None = None,
    limit: int | None = None,
) -> dict[str, Any]:
    sources = [
        row for row in load_source_map()
        if row.get("role") == "primary_chart"
        and row.get("extension") in {".jpg", ".jpeg", ".png"}
        and (not year or row.get("year") == year)
    ]
    if limit is not None:
        sources = sources[:limit]
    POSITION_CACHE_ROOT.mkdir(parents=True, exist_ok=True)
    adapter = PaddleOCRAdapter(device=device)
    startup = dict(adapter.start(warmup=True))
    counts: Counter[str] = Counter()
    values: Counter[str] = Counter()
    with tempfile.TemporaryDirectory(prefix="periop_position_") as temp_dir:
        temp_path = Path(temp_dir) / "footer.png"
        for index, source in enumerate(sources, start=1):
            source_id = source["source_file_id"]
            cache_path = _cache_path(source_id)
            if resume and cache_path.exists():
                try:
                    cached = json.loads(cache_path.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError):
                    cached = None
                if isinstance(cached, dict):
                    status = str(cached.get("status", "unknown"))
                    counts[status] += 1
                    if cached.get("surgical_position"):
                        values[str(cached["surgical_position"])] += 1
                    continue
            image_path = DATA_ROOT / Path(source["relative_path"])
            recognized = _existing_full_ocr(source_id)
            method = "existing_full_ocr"
            try:
                if recognized is None:
                    raw_blocks = _cropped_blocks(adapter, image_path, temp_path)
                    recognized = _from_text_blocks(
                        {"text": block.text, "score": block.score} for block in raw_blocks
                    )
                    method = "gpu_footer_crop"
                position, texts = recognized
                status = "success" if position else "not_found"
                record = {
                    "source_file_id": source_id,
                    "status": status,
                    "surgical_position": position,
                    "evidence_id": source_id if position else None,
                    "method": method,
                    "crop_normalized": [0.15, 0.60, 0.55, 0.90],
                    "recognized_text": texts,
                }
            except Exception as exc:
                status = "failed"
                record = {
                    "source_file_id": source_id,
                    "status": status,
                    "surgical_position": None,
                    "evidence_id": None,
                    "method": method,
                    "error": f"{type(exc).__name__}: {str(exc)[:500]}",
                }
            atomic_write_json(cache_path, record)
            counts[status] += 1
            if record.get("surgical_position"):
                values[str(record["surgical_position"])] += 1
            if index % 100 == 0 or index == len(sources):
                print(
                    f"position_ocr_progress={index}/{len(sources)} "
                    f"success={counts['success']} not_found={counts['not_found']} failed={counts['failed']}",
                    flush=True,
                )
    summary = {
        "selected_images": len(sources),
        "status_counts": dict(sorted(counts.items())),
        "position_counts": dict(sorted(values.items())),
        "device": str(startup.get("selected_device", device)),
        "model": startup.get("model"),
    }
    atomic_write_json(SILVER_ROOT / "position_ocr_summary.json", summary)
    return summary


def load_position_records() -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    if not POSITION_CACHE_ROOT.exists():
        return records
    for path in POSITION_CACHE_ROOT.rglob("*.json"):
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(value, dict):
            records.append(value)
    return records
