"""Resumable, auditable OCR for perioperative screenshots.

The module deliberately treats coloured chart curves as image evidence only.  It
extracts visible text and its geometry, but contains no curve tracing, colour
sampling, or chart-to-number conversion code.

PaddleOCR is imported lazily so inventory/XLS commands do not require the large
GPU environment.  Selecting the default ``gpu`` device is strict: CUDA and the
PP-OCRv6 medium models are checked before the first clinical image is read, and
an unavailable GPU is an error rather than an implicit CPU fallback.
"""

from __future__ import annotations

import asyncio
import gc
import hashlib
import importlib
import importlib.metadata
import json
import math
import os
import platform
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from typing import Any, Iterable, Mapping, Protocol, Sequence

from PIL import Image

from .common import RESTRICTED_ROOT, atomic_write_json, ensure_not_source, sha256_file, stable_uuid


OCR_SCHEMA_VERSION = "1.0"
PROCESSOR_VERSION = "1.0.0"
DEFAULT_MODEL = "PP-OCRv6_medium"
DEFAULT_CACHE_DIR = RESTRICTED_ROOT / "ocr_cache"
SUPPORTED_IMAGE_SUFFIXES = {".jpg", ".jpeg", ".png", ".bmp", ".tif", ".tiff"}


class OCRConfigurationError(RuntimeError):
    """The requested OCR backend cannot satisfy its safety contract."""


class OCRBackendUnavailableError(OCRConfigurationError):
    """An explicitly selected backend is not installed or available."""


class OCRProcessingError(RuntimeError):
    """One image could not be processed after the configured retries."""


@dataclass(frozen=True)
class RawOCRBlock:
    """Backend-neutral recognition block in pixel coordinates."""

    text: str
    polygon: tuple[tuple[float, float], ...]
    score: float | None


@dataclass(frozen=True)
class OCRBlock:
    block_id: str
    text: str
    polygon: list[list[float]]
    bbox: list[float]
    normalized_polygon: list[list[float]]
    normalized_bbox: list[float]
    score: float | None
    reading_order: int
    region: str
    extraction_kind: str = "visible_text"


class OCRAdapter(Protocol):
    """Small adapter contract used by :class:`OCRProcessor` and tests."""

    engine_name: str
    model_name: str
    device: str

    def start(self, *, warmup: bool = True) -> Mapping[str, Any]: ...

    def recognize(self, image_path: Path) -> list[RawOCRBlock]: ...

    def recover_after_failure(self) -> None: ...


def _version_tuple(value: str) -> tuple[int, ...]:
    numbers = re.findall(r"\d+", value)
    return tuple(int(number) for number in numbers[:3])


def _as_plain(value: Any) -> Any:
    """Convert numpy/Paddle values to JSON-friendly Python containers."""

    if hasattr(value, "tolist"):
        try:
            return value.tolist()
        except Exception:
            pass
    if isinstance(value, Mapping):
        return {str(key): _as_plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_as_plain(item) for item in value]
    if hasattr(value, "item"):
        try:
            return value.item()
        except Exception:
            pass
    return value


def _result_mapping(value: Any) -> dict[str, Any] | None:
    """Read both PaddleOCR 3.x Result objects and ordinary dictionaries."""

    candidates = [value]
    for attribute in ("json", "to_dict", "dict"):
        if not hasattr(value, attribute):
            continue
        try:
            candidate = getattr(value, attribute)
            candidates.append(candidate() if callable(candidate) else candidate)
        except Exception:
            continue
    for candidate in candidates:
        if isinstance(candidate, str):
            try:
                candidate = json.loads(candidate)
            except (TypeError, json.JSONDecodeError):
                continue
        if isinstance(candidate, Mapping):
            result = dict(_as_plain(candidate))
            while isinstance(result.get("res"), Mapping):
                result = dict(result["res"])
            return result
    return None


def _box_to_polygon(box: Any) -> tuple[tuple[float, float], ...]:
    plain = _as_plain(box)
    if not isinstance(plain, Sequence) or isinstance(plain, (str, bytes)):
        return ()
    # Paddle rec_boxes are [x1, y1, x2, y2].
    if len(plain) == 4 and all(isinstance(item, (int, float)) for item in plain):
        x1, y1, x2, y2 = (float(item) for item in plain)
        return ((x1, y1), (x2, y1), (x2, y2), (x1, y2))
    points: list[tuple[float, float]] = []
    for point in plain:
        if (
            isinstance(point, Sequence)
            and not isinstance(point, (str, bytes))
            and len(point) >= 2
        ):
            try:
                points.append((float(point[0]), float(point[1])))
            except (TypeError, ValueError):
                continue
    return tuple(points)


def _parse_paddle_v3(results: Any) -> list[RawOCRBlock]:
    if results is None:
        return []
    if isinstance(results, Mapping) or _result_mapping(results) is not None:
        items: Iterable[Any] = [results]
    else:
        try:
            items = list(results)
        except TypeError:
            items = [results]

    blocks: list[RawOCRBlock] = []
    for item in items:
        payload = _result_mapping(item)
        if payload is None or "rec_texts" not in payload:
            continue
        texts = list(_as_plain(payload.get("rec_texts")) or [])
        scores = list(_as_plain(payload.get("rec_scores")) or [])
        polygons = _as_plain(payload.get("rec_polys"))
        if polygons is None:
            polygons = _as_plain(payload.get("dt_polys"))
        if polygons is None:
            polygons = _as_plain(payload.get("rec_boxes"))
        polygons = list(polygons or [])
        for index, text in enumerate(texts):
            text = str(text or "").strip()
            polygon = _box_to_polygon(polygons[index]) if index < len(polygons) else ()
            if not text or len(polygon) < 3:
                continue
            score: float | None = None
            if index < len(scores) and scores[index] is not None:
                try:
                    candidate = float(scores[index])
                    score = candidate if math.isfinite(candidate) else None
                except (TypeError, ValueError):
                    pass
            blocks.append(RawOCRBlock(text=text, polygon=polygon, score=score))
    return blocks


def _parse_paddle_legacy(results: Any) -> list[RawOCRBlock]:
    """Compatibility parser for PaddleOCR 2.x-shaped mock/legacy results."""

    if not isinstance(results, Sequence) or isinstance(results, (str, bytes)):
        return []

    def looks_like_line(value: Any) -> bool:
        if not isinstance(value, Sequence) or isinstance(value, (str, bytes)) or len(value) < 2:
            return False
        polygon = _box_to_polygon(value[0])
        text_score = value[1]
        return bool(
            len(polygon) >= 3
            and isinstance(text_score, Sequence)
            and not isinstance(text_score, (str, bytes))
            and len(text_score) >= 1
            and isinstance(text_score[0], str)
        )

    lines: list[Any] = []

    def visit(value: Any) -> None:
        if looks_like_line(value):
            lines.append(value)
            return
        if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
            for child in value:
                visit(child)

    visit(results)
    blocks: list[RawOCRBlock] = []
    for line in lines or []:
        try:
            polygon = _box_to_polygon(line[0])
            text_score = line[1]
            text = str(text_score[0] or "").strip()
            score = float(text_score[1]) if len(text_score) > 1 else None
        except (IndexError, TypeError, ValueError):
            continue
        if text and len(polygon) >= 3:
            blocks.append(RawOCRBlock(text=text, polygon=polygon, score=score))
    return blocks


class PaddleOCRAdapter:
    """Strict local PP-OCRv6 medium adapter.

    No call in this adapter changes the requested GPU device to CPU.  In
    particular, PaddleOCR's ``device=None`` auto-selection is never used.
    """

    engine_name = "paddleocr"
    model_name = DEFAULT_MODEL

    def __init__(
        self,
        *,
        device: str = "gpu",
        require_paddleocr_37: bool = True,
        require_paddle_33_cuda_129: bool = True,
        paddleocr_kwargs: Mapping[str, Any] | None = None,
    ) -> None:
        if device == "gpu":
            device = "gpu:0"
        if not re.fullmatch(r"gpu(?::\d+)?", device, flags=re.IGNORECASE):
            raise OCRConfigurationError(
                "Paddle OCR is GPU-only in this pipeline; use device='windows' "
                "for the explicit recovery adapter"
            )
        self.device = device.lower()
        self.require_paddleocr_37 = require_paddleocr_37
        self.require_paddle_33_cuda_129 = require_paddle_33_cuda_129
        self.paddleocr_kwargs = dict(paddleocr_kwargs or {})
        self._paddle: Any = None
        self._pipeline: Any = None
        self._started = False
        self._lock = threading.RLock()

    def _validate_cuda(self) -> dict[str, Any]:
        try:
            paddle = importlib.import_module("paddle")
        except ImportError as exc:
            raise OCRBackendUnavailableError(
                "paddlepaddle-gpu is not installed; install the CUDA build before OCR"
            ) from exc

        compiled = False
        for owner in (paddle, getattr(paddle, "device", None)):
            check = getattr(owner, "is_compiled_with_cuda", None)
            if callable(check):
                compiled = bool(check())
                break
        if not compiled:
            raise OCRConfigurationError(
                "Installed PaddlePaddle is not CUDA-enabled; CPU fallback is disabled"
            )

        paddle_version = str(getattr(paddle, "__version__", "unknown"))
        cuda_version_owner = getattr(paddle, "version", None)
        cuda_version_value = getattr(cuda_version_owner, "cuda", None)
        try:
            compiled_cuda_version = str(
                cuda_version_value() if callable(cuda_version_value) else cuda_version_value or "unknown"
            )
        except Exception:
            compiled_cuda_version = "unknown"
        if self.require_paddle_33_cuda_129:
            if _version_tuple(paddle_version)[:2] != (3, 3):
                raise OCRConfigurationError(
                    f"PaddlePaddle GPU 3.3.x is required, found {paddle_version}"
                )
            if _version_tuple(compiled_cuda_version)[:2] != (12, 9):
                raise OCRConfigurationError(
                    "The pinned PaddlePaddle wheel must be built for CUDA 12.9; "
                    f"found CUDA {compiled_cuda_version}"
                )

        index = int(self.device.partition(":")[2] or "0")
        cuda = getattr(getattr(paddle, "device", None), "cuda", None)
        count_fn = getattr(cuda, "device_count", None)
        count = int(count_fn()) if callable(count_fn) else 0
        if count <= index:
            raise OCRConfigurationError(
                f"Requested {self.device}, but Paddle reports {count} CUDA device(s)"
            )
        try:
            selected = str(paddle.set_device(self.device))
        except Exception as exc:
            raise OCRConfigurationError(f"Cannot select Paddle device {self.device}: {exc}") from exc
        if "gpu" not in selected.lower() and "gpu" not in str(
            getattr(getattr(paddle, "device", None), "get_device", lambda: "")()
        ).lower():
            raise OCRConfigurationError("Paddle did not retain the requested GPU device")

        properties: dict[str, Any] = {}
        prop_fn = getattr(cuda, "get_device_properties", None)
        if callable(prop_fn):
            try:
                prop = prop_fn(index)
                properties = {
                    "name": str(getattr(prop, "name", "")),
                    "major": getattr(prop, "major", None),
                    "minor": getattr(prop, "minor", None),
                    "total_memory": getattr(prop, "total_memory", None),
                }
            except Exception:
                properties = {}
        self._paddle = paddle
        return {
            "paddle_version": paddle_version,
            "compiled_cuda_version": compiled_cuda_version,
            "cuda_device_count": count,
            "selected_device": self.device,
            "device_properties": properties,
        }

    def start(self, *, warmup: bool = True) -> Mapping[str, Any]:
        with self._lock:
            if self._started:
                return self._startup_info
            cuda_info = self._validate_cuda()
            try:
                version = importlib.metadata.version("paddleocr")
            except importlib.metadata.PackageNotFoundError as exc:
                raise OCRBackendUnavailableError(
                    "PaddleOCR is not installed; this pipeline requires PaddleOCR 3.7.x"
                ) from exc
            if self.require_paddleocr_37 and _version_tuple(version)[:2] != (3, 7):
                raise OCRConfigurationError(
                    f"PaddleOCR 3.7.x is required, found {version}; use the pinned OCR environment"
                )
            try:
                PaddleOCR = getattr(importlib.import_module("paddleocr"), "PaddleOCR")
                options = {
                    "device": self.device,
                    "lang": "ch",
                    "text_detection_model_name": "PP-OCRv6_medium_det",
                    "text_recognition_model_name": "PP-OCRv6_medium_rec",
                    "use_doc_orientation_classify": False,
                    "use_doc_unwarping": False,
                    "use_textline_orientation": False,
                }
                options.update(self.paddleocr_kwargs)
                # Callers cannot accidentally turn this into an auto/CPU pipeline.
                options["device"] = self.device
                self._pipeline = PaddleOCR(**options)
                if warmup:
                    self._warmup()
            except OCRConfigurationError:
                raise
            except Exception as exc:
                self._pipeline = None
                raise OCRConfigurationError(
                    "PP-OCRv6 medium failed model initialization/warmup on "
                    f"{self.device}: {type(exc).__name__}: {exc}"
                ) from exc
            self._startup_info = {
                **cuda_info,
                "engine": self.engine_name,
                "model": self.model_name,
                "paddleocr_version": version,
                "warmup_completed": bool(warmup),
            }
            self._started = True
            return self._startup_info

    def _warmup(self) -> None:
        """Run real model inference, not merely an import-level CUDA check."""

        try:
            import numpy as np
            sample = np.full((64, 256, 3), 255, dtype=np.uint8)
            list(self._pipeline.predict(sample))
        except Exception as exc:
            raise OCRConfigurationError(f"GPU model warmup failed: {exc}") from exc

    def recognize(self, image_path: Path) -> list[RawOCRBlock]:
        if not self._started:
            self.start()
        with self._lock:
            try:
                raw = list(self._pipeline.predict(str(image_path)))
            except AttributeError:
                raw = self._pipeline.ocr(str(image_path), cls=False)
        parsed = _parse_paddle_v3(raw)
        return parsed if parsed else _parse_paddle_legacy(raw)

    def recover_after_failure(self) -> None:
        """Release recoverable GPU allocations without ever selecting CPU."""

        gc.collect()
        if self._paddle is None:
            return
        empty_cache = getattr(
            getattr(getattr(self._paddle, "device", None), "cuda", None),
            "empty_cache",
            None,
        )
        if callable(empty_cache):
            try:
                empty_cache()
            except Exception:
                pass
        current = str(getattr(getattr(self._paddle, "device", None), "get_device", lambda: "")())
        if current and "gpu" not in current.lower():
            raise OCRConfigurationError(
                f"Paddle device changed to {current}; refusing silent CPU execution"
            )


def _get_attr(value: Any, *names: str, default: Any = None) -> Any:
    for name in names:
        if hasattr(value, name):
            return getattr(value, name)
    return default


def _run_coroutine(coroutine: Any) -> Any:
    """Run WinRT async work even if called from an already-running event loop."""

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coroutine)
    result: list[Any] = []
    error: list[BaseException] = []

    def runner() -> None:
        try:
            result.append(asyncio.run(coroutine))
        except BaseException as exc:  # propagated on the caller thread
            error.append(exc)

    thread = threading.Thread(target=runner, daemon=True)
    thread.start()
    thread.join()
    if error:
        raise error[0]
    return result[0]


class WindowsOCRAdapter:
    """Explicit Windows.Media.Ocr recovery backend (never automatic)."""

    engine_name = "windows_media_ocr"
    model_name = "Windows.Media.Ocr/zh-Hans"
    device = "windows"

    def __init__(self, *, language_tag: str = "zh-Hans") -> None:
        self.language_tag = language_tag
        self._api: dict[str, Any] = {}
        self._engine: Any = None
        self._started = False

    def start(self, *, warmup: bool = True) -> Mapping[str, Any]:
        del warmup  # Windows.Media.Ocr has no separate model warmup API.
        if self._started:
            return self._startup_info
        if sys.platform != "win32":
            raise OCRBackendUnavailableError("device='windows' is available only on Windows")
        failures: list[str] = []
        for prefix in ("winsdk.windows", "winrt.windows"):
            try:
                media = importlib.import_module(prefix + ".media.ocr")
                globalization = importlib.import_module(prefix + ".globalization")
                imaging = importlib.import_module(prefix + ".graphics.imaging")
                storage = importlib.import_module(prefix + ".storage")
                self._api = {
                    "OcrEngine": media.OcrEngine,
                    "Language": globalization.Language,
                    "BitmapDecoder": imaging.BitmapDecoder,
                    "StorageFile": storage.StorageFile,
                    "FileAccessMode": storage.FileAccessMode,
                }
                break
            except (ImportError, AttributeError) as exc:
                failures.append(f"{prefix}: {type(exc).__name__}")
        if not self._api:
            raise OCRBackendUnavailableError(
                "Windows OCR recovery requires the optional winsdk or winrt package ("
                + ", ".join(failures)
                + ")"
            )
        language = self._api["Language"](self.language_tag)
        self._engine = self._api["OcrEngine"].try_create_from_language(language)
        if self._engine is None:
            raise OCRBackendUnavailableError(
                f"Windows has no installed OCR recognizer for {self.language_tag}"
            )
        self._startup_info = {
            "engine": self.engine_name,
            "model": self.model_name,
            "selected_device": self.device,
            "os": platform.platform(),
            "warmup_completed": False,
        }
        self._started = True
        return self._startup_info

    async def _recognize_async(self, image_path: Path) -> list[RawOCRBlock]:
        StorageFile = self._api["StorageFile"]
        FileAccessMode = self._api["FileAccessMode"]
        BitmapDecoder = self._api["BitmapDecoder"]
        storage_file = await StorageFile.get_file_from_path_async(str(image_path.resolve()))
        stream = await storage_file.open_async(FileAccessMode.READ)
        try:
            decoder = await BitmapDecoder.create_async(stream)
            bitmap = await decoder.get_software_bitmap_async()
            result = await self._engine.recognize_async(bitmap)
        finally:
            close = getattr(stream, "close", None)
            if callable(close):
                close()

        blocks: list[RawOCRBlock] = []
        for line in _get_attr(result, "lines", "Lines", default=[]) or []:
            words = _get_attr(line, "words", "Words", default=[]) or []
            for word in words:
                text = str(_get_attr(word, "text", "Text", default="") or "").strip()
                rect = _get_attr(word, "bounding_rect", "BoundingRect")
                if not text or rect is None:
                    continue
                x = float(_get_attr(rect, "x", "X", default=0))
                y = float(_get_attr(rect, "y", "Y", default=0))
                width = float(_get_attr(rect, "width", "Width", default=0))
                height = float(_get_attr(rect, "height", "Height", default=0))
                polygon = ((x, y), (x + width, y), (x + width, y + height), (x, y + height))
                # Windows.Media.Ocr does not expose per-word confidence.
                blocks.append(RawOCRBlock(text=text, polygon=polygon, score=None))
        return blocks

    def recognize(self, image_path: Path) -> list[RawOCRBlock]:
        if not self._started:
            self.start()
        return _run_coroutine(self._recognize_async(image_path))

    def recover_after_failure(self) -> None:
        gc.collect()


def classify_filename_role(path: str | os.PathLike[str]) -> str:
    """Classify clinical page role conservatively from its source filename."""

    stem = Path(path).stem.casefold()
    if re.search(r"(?:^|_)(?:intraoperative_)?event(?:_|$)", stem):
        return "event_table"
    if re.search(
        r"(?:^|_)(?:intraoperative_|preoperative_)?medication(?:_record|_data)?(?:_|$)",
        stem,
    ):
        return "medication_table"
    if re.search(r"(?:^|_)intraoperative_time(?:_|$)", stem):
        return "timeline_table"
    if re.search(r"(?:^|_)intraoperative_record(?:_|$)", stem):
        return "clinical_record"
    if re.search(r"(?:^|_)(?:image|primary_chart)(?:_|$)", stem):
        return "main_chart"
    return "clinical_page"


def classify_size_template(width: int, height: int, role: str | None = None) -> str:
    """Assign a stable layout family without guessing clinical semantics."""

    if width <= 0 or height <= 0:
        return "invalid_dimensions"
    ratio = width / height
    role = role or "clinical_page"
    if role == "main_chart":
        if width >= 1600 and height >= 850:
            return "main_chart_large"
        if width >= 1250 and height >= 700:
            return "main_chart_standard"
        if ratio >= 2.8:
            return "main_chart_cropped_strip"
        return "main_chart_cropped"
    if role in {"medication_table", "event_table", "timeline_table"}:
        if ratio >= 3.2 or height <= 350:
            return f"{role}_compact"
        if ratio >= 2.2 or height <= 600:
            return f"{role}_wide"
        return f"{role}_standard"
    if height > width * 1.2:
        return "clinical_page_portrait"
    if ratio >= 2.8:
        return "clinical_page_strip"
    if ratio >= 1.2:
        return "clinical_page_landscape"
    return "clinical_page_square"


def _bbox(polygon: Sequence[Sequence[float]]) -> tuple[float, float, float, float]:
    xs = [float(point[0]) for point in polygon]
    ys = [float(point[1]) for point in polygon]
    return min(xs), min(ys), max(xs), max(ys)


def _reading_order(blocks: Sequence[RawOCRBlock]) -> list[RawOCRBlock]:
    """Sort into tolerant visual rows, then left-to-right within each row."""

    if not blocks:
        return []
    enriched = [(block, _bbox(block.polygon)) for block in blocks]
    heights = [max(1.0, box[3] - box[1]) for _, box in enriched]
    tolerance = max(3.0, median(heights) * 0.55)
    sorted_by_y = sorted(enriched, key=lambda item: ((item[1][1] + item[1][3]) / 2, item[1][0]))
    rows: list[dict[str, Any]] = []
    for item in sorted_by_y:
        center_y = (item[1][1] + item[1][3]) / 2
        target = next(
            (row for row in rows if abs(center_y - float(row["center_y"])) <= tolerance),
            None,
        )
        if target is None:
            rows.append({"center_y": center_y, "items": [item]})
        else:
            target["items"].append(item)
            centers = [(entry[1][1] + entry[1][3]) / 2 for entry in target["items"]]
            target["center_y"] = sum(centers) / len(centers)
    ordered: list[RawOCRBlock] = []
    for row in sorted(rows, key=lambda value: value["center_y"]):
        ordered.extend(item[0] for item in sorted(row["items"], key=lambda item: item[1][0]))
    return ordered


def _region_for(role: str, bbox: Sequence[float], width: int, height: int) -> str:
    center_y = (bbox[1] + bbox[3]) / 2 / max(height, 1)
    if role == "main_chart":
        if center_y < 0.16:
            return "patient_header"
        if center_y < 0.74:
            # Text only.  This name intentionally does not imply sampled curve data.
            return "chart_area_text"
        return "clinical_footer_table"
    if role == "medication_table":
        return "medication_table"
    if role == "event_table":
        return "event_table"
    if role == "timeline_table":
        return "timeline_table"
    if center_y < 0.15:
        return "page_header"
    if center_y > 0.88:
        return "page_footer"
    return "clinical_body"


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _safe_error(exc: BaseException, *, limit: int = 1200) -> str:
    """Keep failure caches useful without serialising tracebacks/environment."""

    message = re.sub(r"\s+", " ", str(exc)).strip()
    return f"{type(exc).__name__}: {message}"[:limit]


class OCRProcessor:
    """Process images into resumable per-image JSON evidence records."""

    def __init__(
        self,
        cache_dir: str | os.PathLike[str] = DEFAULT_CACHE_DIR,
        *,
        device: str = "gpu",
        adapter: OCRAdapter | None = None,
        max_retries: int = 2,
        retry_base_seconds: float = 1.0,
        score_threshold: float = 0.0,
        validate_startup: bool = True,
        warmup: bool = True,
    ) -> None:
        self.cache_dir = Path(cache_dir)
        ensure_not_source(self.cache_dir)
        if max_retries < 0:
            raise ValueError("max_retries must be non-negative")
        if not 0.0 <= score_threshold <= 1.0:
            raise ValueError("score_threshold must be between 0 and 1")
        normalized_device = device.casefold()
        if adapter is None:
            if normalized_device == "windows":
                adapter = WindowsOCRAdapter()
            elif normalized_device == "gpu" or re.fullmatch(r"gpu:\d+", normalized_device):
                adapter = PaddleOCRAdapter(device=normalized_device)
            else:
                raise OCRConfigurationError(
                    "device must be 'gpu', 'gpu:N', or explicit recovery device 'windows'; "
                    "CPU fallback is disabled"
                )
        self.adapter = adapter
        self.device = str(getattr(adapter, "device", normalized_device))
        self.max_retries = max_retries
        self.retry_base_seconds = max(0.0, retry_base_seconds)
        self.score_threshold = score_threshold
        self._startup_info: Mapping[str, Any] | None = None
        self._warmup = warmup
        if validate_startup:
            self.start()

    def start(self) -> Mapping[str, Any]:
        if self._startup_info is None:
            self._startup_info = self.adapter.start(warmup=self._warmup)
        return self._startup_info

    def _cache_key(self, image_path: Path, source_file_id: str | None) -> str:
        if source_file_id:
            material = source_file_id
        else:
            material = str(image_path.resolve()).replace("\\", "/").casefold()
        return hashlib.sha256(material.encode("utf-8")).hexdigest()

    def cache_path_for(
        self,
        image_path: str | os.PathLike[str],
        *,
        source_file_id: str | None = None,
    ) -> Path:
        path = Path(image_path)
        return self.cache_dir / self._cache_key(path, source_file_id)[:2] / (
            self._cache_key(path, source_file_id) + ".json"
        )

    @staticmethod
    def _cache_matches(record: Mapping[str, Any], image_path: Path, stat: os.stat_result) -> bool:
        source = record.get("source")
        processor = record.get("processor")
        return bool(
            isinstance(source, Mapping)
            and isinstance(processor, Mapping)
            and int(source.get("size_bytes", -1)) == stat.st_size
            and int(source.get("mtime_ns", -1)) == stat.st_mtime_ns
            and processor.get("schema_version") == OCR_SCHEMA_VERSION
            and processor.get("processor_version") == PROCESSOR_VERSION
            and Path(str(source.get("path", ""))).resolve() == image_path.resolve()
        )

    def load_cached(
        self,
        image_path: str | os.PathLike[str],
        *,
        source_file_id: str | None = None,
    ) -> dict[str, Any] | None:
        path = Path(image_path)
        cache_path = self.cache_path_for(path, source_file_id=source_file_id)
        if not cache_path.exists() or not path.exists():
            return None
        try:
            record = json.loads(cache_path.read_text(encoding="utf-8"))
            return record if self._cache_matches(record, path, path.stat()) else None
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            return None

    def _source_metadata(
        self,
        image_path: Path,
        source_file_id: str | None,
        *,
        digest: str,
        width: int,
        height: int,
    ) -> dict[str, Any]:
        stat = image_path.stat()
        return {
            "source_file_id": source_file_id or stable_uuid("ocr-source", image_path.resolve(), digest),
            "path": str(image_path.resolve()),
            "sha256": digest,
            "size_bytes": stat.st_size,
            "mtime_ns": stat.st_mtime_ns,
            "width": width,
            "height": height,
        }

    def _processor_metadata(self) -> dict[str, Any]:
        return {
            "schema_version": OCR_SCHEMA_VERSION,
            "processor_version": PROCESSOR_VERSION,
            "engine": str(getattr(self.adapter, "engine_name", type(self.adapter).__name__)),
            "model": str(getattr(self.adapter, "model_name", "unknown")),
            "device": self.device,
            "score_threshold": self.score_threshold,
            "chart_curve_digitization": False,
        }

    def _make_blocks(
        self,
        raw_blocks: Sequence[RawOCRBlock],
        *,
        digest: str,
        width: int,
        height: int,
        role: str,
    ) -> list[dict[str, Any]]:
        filtered = [
            block
            for block in raw_blocks
            if block.text.strip()
            and len(block.polygon) >= 3
            and (block.score is None or block.score >= self.score_threshold)
        ]
        result: list[dict[str, Any]] = []
        for order, block in enumerate(_reading_order(filtered), start=1):
            polygon = [[round(point[0], 3), round(point[1], 3)] for point in block.polygon]
            box = _bbox(polygon)
            clipped_box = [
                max(0.0, min(float(width), box[0])),
                max(0.0, min(float(height), box[1])),
                max(0.0, min(float(width), box[2])),
                max(0.0, min(float(height), box[3])),
            ]
            normalized_polygon = [
                [
                    round(max(0.0, min(1.0, point[0] / width)), 8),
                    round(max(0.0, min(1.0, point[1] / height)), 8),
                ]
                for point in polygon
            ]
            normalized_box = [
                round(clipped_box[0] / width, 8),
                round(clipped_box[1] / height, 8),
                round(clipped_box[2] / width, 8),
                round(clipped_box[3] / height, 8),
            ]
            output = OCRBlock(
                block_id=stable_uuid("ocr-block", digest, order, block.text, normalized_box),
                text=block.text,
                polygon=polygon,
                bbox=[round(item, 3) for item in clipped_box],
                normalized_polygon=normalized_polygon,
                normalized_bbox=normalized_box,
                score=round(block.score, 8) if block.score is not None else None,
                reading_order=order,
                region=_region_for(role, clipped_box, width, height),
            )
            result.append(asdict(output))
        return result

    def process_image(
        self,
        image_path: str | os.PathLike[str],
        *,
        source_file_id: str | None = None,
        resume: bool = True,
        retry_failed: bool = False,
    ) -> dict[str, Any]:
        path = Path(image_path)
        if not path.is_file():
            raise FileNotFoundError(path)
        if path.suffix.casefold() not in SUPPORTED_IMAGE_SUFFIXES:
            raise OCRProcessingError(f"Unsupported OCR image extension: {path.suffix}")
        if resume:
            cached = self.load_cached(path, source_file_id=source_file_id)
            if cached is not None and (cached.get("status") == "success" or not retry_failed):
                return cached

        self.start()
        started = time.monotonic()
        started_at = _utc_now()
        digest = sha256_file(path)
        try:
            with Image.open(path) as image:
                image.verify()
            with Image.open(path) as image:
                width, height = image.size
        except Exception as exc:
            raise OCRProcessingError(f"Unreadable image {path}: {_safe_error(exc)}") from exc
        if width <= 0 or height <= 0:
            raise OCRProcessingError(f"Image has invalid dimensions: {path}")

        role = classify_filename_role(path)
        template = classify_size_template(width, height, role)
        source = self._source_metadata(
            path, source_file_id, digest=digest, width=width, height=height
        )
        errors: list[str] = []
        cache_path = self.cache_path_for(path, source_file_id=source_file_id)
        attempts = self.max_retries + 1
        for attempt in range(1, attempts + 1):
            try:
                raw_blocks = self.adapter.recognize(path)
                blocks = self._make_blocks(
                    raw_blocks, digest=digest, width=width, height=height, role=role
                )
                record: dict[str, Any] = {
                    "status": "success",
                    "source": source,
                    "processor": self._processor_metadata(),
                    "page": {
                        "filename_role": role,
                        "size_template": template,
                        "curve_policy": "image_evidence_only_not_digitized",
                    },
                    "blocks": blocks,
                    "block_count": len(blocks),
                    "attempt_count": attempt,
                    "errors_before_success": errors,
                    "started_at": started_at,
                    "finished_at": _utc_now(),
                    "duration_seconds": round(time.monotonic() - started, 3),
                }
                atomic_write_json(cache_path, record)
                return record
            except OCRConfigurationError:
                raise
            except Exception as exc:
                errors.append(_safe_error(exc))
                if attempt < attempts:
                    self.adapter.recover_after_failure()
                    if self.retry_base_seconds:
                        time.sleep(self.retry_base_seconds * (2 ** (attempt - 1)))

        failure = {
            "status": "failed",
            "source": source,
            "processor": self._processor_metadata(),
            "page": {
                "filename_role": role,
                "size_template": template,
                "curve_policy": "image_evidence_only_not_digitized",
            },
            "blocks": [],
            "block_count": 0,
            "attempt_count": attempts,
            "errors": errors,
            "retryable": True,
            "started_at": started_at,
            "finished_at": _utc_now(),
            "duration_seconds": round(time.monotonic() - started, 3),
        }
        atomic_write_json(cache_path, failure)
        return failure

    def process_batch(
        self,
        image_paths: Iterable[str | os.PathLike[str]],
        *,
        source_file_ids: Mapping[str, str] | None = None,
        resume: bool = True,
        retry_failed: bool = False,
        workers: int | str = "auto",
    ) -> list[dict[str, Any]]:
        """OCR a batch while retaining one atomic cache record per image.

        A single Paddle model is deliberately consumed serially because Paddle
        predictor instances are not guaranteed thread-safe and oversubscribing a
        5090 increases OOM risk.  The explicit Windows recovery backend can use
        a small thread pool.  Callers can still run independent GPU processes
        with distinct GPU IDs when more than one card exists.
        """

        paths = [Path(path) for path in image_paths]
        if workers == "auto":
            worker_count = min(4, os.cpu_count() or 1) if self.device == "windows" else 1
        else:
            worker_count = int(workers)
            if worker_count < 1:
                raise ValueError("workers must be positive or 'auto'")
            if self.device != "windows":
                worker_count = 1

        def process(index: int, path: Path) -> tuple[int, dict[str, Any]]:
            source_id = None
            if source_file_ids:
                source_id = source_file_ids.get(str(path)) or source_file_ids.get(str(path.resolve()))
            return index, self.process_image(
                path,
                source_file_id=source_id,
                resume=resume,
                retry_failed=retry_failed,
            )

        if worker_count == 1:
            return [process(index, path)[1] for index, path in enumerate(paths)]
        ordered: list[dict[str, Any] | None] = [None] * len(paths)
        with ThreadPoolExecutor(max_workers=worker_count) as pool:
            futures = [pool.submit(process, index, path) for index, path in enumerate(paths)]
            for future in as_completed(futures):
                index, result = future.result()
                ordered[index] = result
        return [result for result in ordered if result is not None]

    # Friendly alias for programmatic pipeline callers.
    batch = process_batch


def ocr_images(
    image_paths: Iterable[str | os.PathLike[str]],
    *,
    cache_dir: str | os.PathLike[str] = DEFAULT_CACHE_DIR,
    device: str = "gpu",
    workers: int | str = "auto",
    resume: bool = True,
    retry_failed: bool = False,
) -> list[dict[str, Any]]:
    """Convenience entry point used by the CLI orchestration layer."""

    processor = OCRProcessor(cache_dir, device=device)
    return processor.process_batch(
        image_paths,
        workers=workers,
        resume=resume,
        retry_failed=retry_failed,
    )


__all__ = [
    "DEFAULT_CACHE_DIR",
    "DEFAULT_MODEL",
    "OCRAdapter",
    "OCRBackendUnavailableError",
    "OCRBlock",
    "OCRConfigurationError",
    "OCRProcessingError",
    "OCRProcessor",
    "PaddleOCRAdapter",
    "RawOCRBlock",
    "WindowsOCRAdapter",
    "classify_filename_role",
    "classify_size_template",
    "ocr_images",
]
