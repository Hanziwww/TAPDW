from __future__ import annotations

import csv
import hashlib
import hmac
import json
import os
import re
import secrets
import shutil
import tempfile
import uuid
from numbers import Number
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = PROJECT_ROOT / "data"
OUTPUT_ROOT = PROJECT_ROOT / "structured_data"
BRONZE_ROOT = OUTPUT_ROOT / "bronze"
SILVER_ROOT = OUTPUT_ROOT / "silver"
GOLD_ROOT = OUTPUT_ROOT / "gold"
WORK_ROOT = OUTPUT_ROOT / "work"
RESTRICTED_ROOT = OUTPUT_ROOT / "restricted"
RELEASE_ROOT = OUTPUT_ROOT / "releases"

ID_NAMESPACE = uuid.UUID("d67c4b72-86ef-58b3-b55f-cf9bc4914b16")
CLINICAL_EXTENSIONS = {".xls", ".pdf", ".jpg", ".jpeg", ".png"}
IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png"}
ROLE_PATTERNS = (
    "intraoperative_medication",
    "preoperative_medication",
    "medication_record",
    "medication_data",
    "intraoperative_record",
    "intraoperative_time",
    "intraoperative_event",
    "temporary",
    "shortcut",
    "event",
    "report",
    "data",
    "image",
)


def resolve_artifact_tool_runtime() -> tuple[Path, Path]:
    """Resolve the optional Node.js runtime used to build review workbooks.

    The runtime is intentionally configured outside the source tree. Set
    ``TAPDW_NODE_EXE`` to the Node.js executable and ``TAPDW_NODE_MODULES`` to
    a node_modules directory containing ``@oai/artifact-tool``. ``NODE_PATH``
    is also accepted for conventional Node.js installations.
    """
    node_value = (
        os.environ.get("TAPDW_NODE_EXE")
        or os.environ.get("CODEX_NODE_EXE")
        or shutil.which("node")
    )
    module_value = (
        os.environ.get("TAPDW_NODE_MODULES")
        or os.environ.get("CODEX_NODE_MODULES")
        or os.environ.get("NODE_PATH")
    )
    if not node_value:
        raise RuntimeError(
            "Node.js is required to build review workbooks; set TAPDW_NODE_EXE"
        )
    node = Path(node_value).expanduser().resolve()
    if not node.is_file():
        raise RuntimeError(f"Node.js executable not found: {node}")
    if not module_value:
        raise RuntimeError(
            "@oai/artifact-tool is required to build review workbooks; "
            "set TAPDW_NODE_MODULES"
        )
    candidates = [
        Path(item).expanduser().resolve()
        for item in module_value.split(os.pathsep)
        if item.strip()
    ]
    for modules in candidates:
        artifact_module = modules / "@oai" / "artifact-tool" / "dist" / "artifact_tool.mjs"
        if modules.is_dir() and artifact_module.is_file():
            return node, modules
    raise RuntimeError(
        "No NODE_PATH/TAPDW_NODE_MODULES entry contains @oai/artifact-tool"
    )


def ensure_layout() -> None:
    for path in (
        OUTPUT_ROOT,
        BRONZE_ROOT,
        SILVER_ROOT,
        GOLD_ROOT,
        WORK_ROOT,
        RESTRICTED_ROOT,
        RELEASE_ROOT,
    ):
        path.mkdir(parents=True, exist_ok=True)


def ensure_not_source(path: Path) -> None:
    resolved = path.resolve()
    source = DATA_ROOT.resolve()
    if resolved == source or source in resolved.parents:
        raise RuntimeError(f"Refusing to write beneath immutable source data: {resolved}")


def atomic_write_text(path: Path, text: str, *, encoding: str = "utf-8") -> None:
    ensure_not_source(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(handle, "w", encoding=encoding, newline="") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp_name, path)
    finally:
        if os.path.exists(temp_name):
            os.unlink(temp_name)


def atomic_write_json(path: Path, value: Any) -> None:
    atomic_write_text(path, json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def write_csv(path: Path, columns: Sequence[str], rows: Iterable[Mapping[str, Any]]) -> None:
    ensure_not_source(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(handle, "w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(columns), extrasaction="ignore")
            writer.writeheader()
            for row in rows:
                writer.writerow({column: serialize(row.get(column)) for column in columns})
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp_name, path)
    finally:
        if os.path.exists(temp_name):
            os.unlink(temp_name)


def read_csv(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def serialize(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (dict, list, tuple, set)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return value


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def stable_uuid(kind: str, *parts: Any) -> str:
    material = "\x1f".join([kind, *(str(part).strip().lower() for part in parts)])
    return str(uuid.uuid5(ID_NAMESPACE, material))


def load_local_env(path: Path | None = None) -> None:
    """Load a minimal .env without ever printing values or overriding the process."""
    env_path = path or PROJECT_ROOT / ".env"
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def secret_key() -> bytes:
    """Return the persistent local pseudonym key, creating it in the restricted zone."""
    ensure_layout()
    path = RESTRICTED_ROOT / "pseudonym.key"
    if not path.exists():
        ensure_not_source(path)
        path.write_bytes(secrets.token_bytes(32))
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
    key = path.read_bytes()
    if len(key) < 32:
        raise RuntimeError("Restricted pseudonym key is invalid")
    return key


def pseudonym(kind: str, raw_value: str, *, length: int = 20) -> str:
    digest = hmac.new(secret_key(), f"{kind}\x1f{raw_value}".encode("utf-8"), hashlib.sha256).hexdigest()
    return f"{kind.upper()}_{digest[:length]}"


def date_shift_days(patient_id: str) -> int:
    digest = hmac.new(secret_key(), f"date-shift\x1f{patient_id}".encode(), hashlib.sha256).digest()
    offset = int.from_bytes(digest[:2], "big") % 731 - 365
    return offset if offset != 0 else 1


def shifted_date(value: str | date | datetime | None, patient_id: str) -> str:
    if not value:
        return ""
    try:
        parsed = value if isinstance(value, (date, datetime)) else datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return ""
    shifted = parsed + timedelta(days=date_shift_days(patient_id))
    return shifted.isoformat()


def iter_source_files() -> Iterator[Path]:
    if not DATA_ROOT.exists():
        raise RuntimeError(f"Source directory not found: {DATA_ROOT}")
    for path in sorted(DATA_ROOT.rglob("*"), key=lambda item: item.as_posix().lower()):
        if path.is_file() and path.parent != DATA_ROOT:
            yield path


def parse_source_path(path: Path) -> dict[str, str]:
    relative = path.relative_to(DATA_ROOT)
    parts = relative.parts
    year_match = re.search(r"(20\d{2})", parts[0]) if parts else None
    year = year_match.group(1) if year_match else ""
    batch = parts[1] if len(parts) >= 3 else ""
    batch_match = re.match(r"batch_(\d{4}-\d{2}-\d{2})", batch)
    batch_date = batch_match.group(1) if batch_match else ""
    match = re.match(r"case_([0-9a-z]+)_(.+)$", path.stem, flags=re.IGNORECASE)
    case_id = match.group(1).lower() if match else ""
    tail = match.group(2).lower() if match else path.stem.lower()
    role = "other"
    matched_role = ""
    for candidate in ROLE_PATTERNS:
        if tail == candidate or tail.startswith(candidate + "_"):
            role = candidate
            matched_role = candidate
            break
    if role == "image":
        role = "primary_chart"
    if role == "intraoperative_event":
        role = "event"
    suffix = tail[len(matched_role):].lstrip("_") if matched_role else ""
    sequence_match = re.search(r"(?:^|_)(\d{1,2})(?:_|$)", suffix)
    laterality = "left" if "left" in suffix else "right" if "right" in suffix else ""
    return {
        "relative_path": relative.as_posix(),
        "year": year,
        "acquisition_batch": batch,
        "batch_date": batch_date,
        "source_case_id": case_id,
        "role": role,
        "role_suffix_raw": suffix,
        "sequence_raw": sequence_match.group(1) if sequence_match else "",
        "laterality_raw": laterality,
        "extension": path.suffix.lower(),
    }


def write_parquet(path: Path, rows: Sequence[Mapping[str, Any]], columns: Sequence[str] | None = None) -> None:
    ensure_not_source(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError("pyarrow is required for Parquet output; install requirements-core.txt") from exc
    selected_columns = list(columns) if columns else sorted({key for row in rows for key in row})
    materialized = [{column: row.get(column) for column in selected_columns} for row in rows]
    # PyArrow intentionally refuses ambiguous string/number columns.  Clinical
    # source exports occasionally contain such a mixture (for example a blank
    # locator plus a numeric token), so normalize it explicitly rather than
    # relying on order-dependent inference.
    for column in selected_columns:
        values = [row.get(column) for row in materialized if row.get(column) is not None]
        if not values:
            continue
        kinds = {
            "bool" if isinstance(value, bool)
            else "number" if isinstance(value, Number)
            else "text" if isinstance(value, str)
            else "json" if isinstance(value, (dict, list, tuple, set))
            else type(value).__name__
            for value in values
        }
        if "json" in kinds or ("text" in kinds and len(kinds) > 1):
            for row in materialized:
                value = row.get(column)
                if value is not None and not isinstance(value, str):
                    row[column] = str(serialize(value))
        elif kinds <= {"number"}:
            has_float = any(isinstance(value, float) for value in values)
            if has_float:
                for row in materialized:
                    if row.get(column) is not None:
                        row[column] = float(row[column])
    table = pa.Table.from_pylist(materialized)
    temp = path.with_suffix(path.suffix + ".tmp")
    pq.write_table(table, temp, compression="zstd")
    temp.replace(path)
