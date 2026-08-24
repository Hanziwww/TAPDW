from __future__ import annotations

import asyncio
import codecs
import gzip
import hashlib
import json
import random
import re
import shutil
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable, Mapping

import duckdb
import httpx
from openai import AsyncOpenAI

from .common import OUTPUT_ROOT, RELEASE_ROOT, atomic_write_json
from .llm import load_deepseek_api_key
from .repair import (
    RELEASE_TABLES,
    TRACE_TERMS,
    _export_table,
    _sha256_file,
    _sql_path,
    _trace_scan,
    validate_repaired_release,
)


HAN_PATTERN = re.compile(r"[\u3400-\u9fff]")
NUMBER_PATTERN = re.compile(r"\d[\d,]*(?:\.\d+)?")
TEN_THOUSAND_UNIT_PATTERN = re.compile(r"(\d+(?:\.\d+)?)\s*\u4e07\s*[uU]?")
DEFAULT_MODEL = "deepseek-v4-flash"
DEFAULT_CONCURRENCY = 15
DEFAULT_BATCH_SIZE = 30
FIXED_TRANSLATIONS = {
    "万u": "10,000 U",
    "次/分": "times/min",
    "支": "vial",
    "克": "g",
    "男": "Male",
    "备用": "Standby",
    "术后": "Postoperative",
    "0.9NS 100m1+\u4e4c\u53f8\u4ed6\u4e01120\u4e07u": "0.9% NS 100 ml + Ulinastatin 1,200,000 U",
    "\u5de6\u80ba\u4e0a\u53f6\u817a\u764c\u5e76\u7eb5\u9694\u6dcb\u5df4\u7ed3\u8f6c\u79fb\uff08T2N2MO IIIa\u671f\uff09": (
        "Left upper lobe adenocarcinoma with mediastinal lymph node metastasis (T2N2M0, stage IIIA)"
    ),
}


def _has_han(value: str) -> bool:
    return bool(HAN_PATTERN.search(value))


def _walk_strings(value: Any) -> Iterable[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, list):
        for item in value:
            yield from _walk_strings(item)
    elif isinstance(value, dict):
        for item in value.values():
            yield from _walk_strings(item)


def _decoded_cell(value: str) -> tuple[Any, bool]:
    try:
        return json.loads(value), True
    except (json.JSONDecodeError, TypeError):
        return value, False


def _collect_translation_units(database: Path) -> list[str]:
    connection = duckdb.connect(str(database), read_only=True)
    units: set[str] = set()
    try:
        tables = [
            row[0] for row in connection.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='main' ORDER BY table_name"
            ).fetchall()
        ]
        for table in tables:
            for _, column, data_type, *_ in connection.execute(f"PRAGMA table_info('{table}')").fetchall():
                if str(data_type).upper() not in {"VARCHAR", "JSON"}:
                    continue
                values = connection.execute(
                    f'SELECT DISTINCT CAST("{column}" AS VARCHAR) FROM "{table}" WHERE "{column}" IS NOT NULL'
                ).fetchall()
                for (cell,) in values:
                    if not cell or not _has_han(cell):
                        continue
                    decoded, _ = _decoded_cell(cell)
                    for text in _walk_strings(decoded):
                        if _has_han(text):
                            units.add(text)
    finally:
        connection.close()
    return sorted(units, key=lambda item: (len(item), item))


def _load_cache(path: Path) -> dict[str, str]:
    if not path.exists():
        return {}
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    if not isinstance(value, dict):
        return {}
    return {
        str(source): str(target)
        for source, target in value.items()
        if isinstance(source, str) and isinstance(target, str)
    }


def _valid_translation(source: str, target: str) -> bool:
    if source in FIXED_TRANSLATIONS:
        return target == FIXED_TRANSLATIONS[source]
    if not target.strip() or _has_han(target):
        return False
    def numeric_tokens(value: str) -> list[str]:
        def expand(match: re.Match[str]) -> str:
            expanded = Decimal(match.group(1)) * Decimal(10000)
            return format(expanded, "f").rstrip("0").rstrip(".") if "." in format(expanded, "f") else format(expanded, "f")

        normalized = TEN_THOUSAND_UNIT_PATTERN.sub(expand, value)
        return [token.replace(",", "") for token in NUMBER_PATTERN.findall(normalized)]

    if numeric_tokens(source) != numeric_tokens(target):
        return False
    # Plus signs are frequently medication-mixture delimiters; whitespace may
    # move around them, but the delimiter count itself must be retained.
    return source.count("+") == target.count("+")


def _parse_translation_response(content: str, identifiers: set[str]) -> dict[str, str]:
    text = content.strip()
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.IGNORECASE)
    payload = json.loads(text)
    def text_value(value: Any) -> str | None:
        if isinstance(value, str):
            return value
        if isinstance(value, dict):
            for key in ("english", "translation", "target", "text", "value", "result"):
                if key in value:
                    found = text_value(value[key])
                    if found is not None:
                        return found
            if len(value) == 1:
                return text_value(next(iter(value.values())))
        return None

    def find_identifier(value: Any, identifier: str) -> list[str]:
        found: list[str] = []
        if isinstance(value, dict):
            if identifier in value:
                direct = text_value(value[identifier])
                if direct is not None:
                    found.append(direct)
            if str(value.get("id", "")) == identifier:
                direct = text_value(value)
                if direct is not None:
                    found.append(direct)
            for nested in value.values():
                if isinstance(nested, (dict, list)):
                    found.extend(find_identifier(nested, identifier))
        elif isinstance(value, list):
            for nested in value:
                found.extend(find_identifier(nested, identifier))
        return list(dict.fromkeys(found))

    output: dict[str, str] = {}
    ordered_ids = sorted(identifiers)
    for identifier in ordered_ids:
        matches = find_identifier(payload, identifier)
        if len(matches) == 1:
            output[identifier] = matches[0]
    if len(output) != len(identifiers):
        sequence = payload
        if isinstance(payload, dict):
            for key in ("translations", "results", "items", "output", "data"):
                if isinstance(payload.get(key), list):
                    sequence = payload[key]
                    break
        if isinstance(sequence, list) and len(sequence) == len(ordered_ids):
            positional = [text_value(item) for item in sequence]
            if all(item is not None for item in positional):
                output = {identifier: str(value) for identifier, value in zip(ordered_ids, positional)}
    if len(identifiers) == 1 and not output:
        direct = text_value(payload)
        if direct is not None:
            output[ordered_ids[0]] = direct
    if set(output) != identifiers:
        raise ValueError("Translation response identifiers do not match the request")
    return output


async def _translate_batch(
    client: AsyncOpenAI,
    semaphore: asyncio.Semaphore,
    model: str,
    values: list[str],
) -> dict[str, str]:
    items = [{"id": f"t{index:04d}", "source": value} for index, value in enumerate(values)]
    identifiers = {item["id"] for item in items}
    system = (
        "Translate Chinese perioperative, thoracic-surgery, anesthesia, nursing, medication, and monitoring text "
        "into concise professional English. Preserve every Arabic number, decimal, sign, percent symbol, dose, unit, "
        "rate, time, delimiter, and plus sign. Use standard English generic drug names when certain. If a brand name "
        "has no certain standard English name, use Hanyu Pinyin rather than guessing. Replace any patient or staff "
        "personal name with [REDACTED]. Do not explain, summarize, add facts, or output Chinese characters. Return one "
        "JSON object with translations as an array of objects containing exactly id and english."
    )
    user = json.dumps({"items": items}, ensure_ascii=False, separators=(",", ":"))
    transport_attempt = 0
    format_attempt = 0
    last_content = ""
    while True:
        transport_attempt += 1
        try:
            async with semaphore:
                response = await client.chat.completions.create(
                    model=model,
                    messages=[{"role": "system", "content": system}, {"role": "user", "content": user}],
                    response_format={"type": "json_object"},
                    temperature=0,
                    max_tokens=8192,
                    extra_body={"thinking": {"type": "disabled"}},
                )
            content = response.choices[0].message.content or ""
            last_content = content
            parsed = _parse_translation_response(content, identifiers)
            translated = {item["source"]: parsed[item["id"]].strip() for item in items}
            invalid = [source for source, target in translated.items() if not _valid_translation(source, target)]
            if invalid:
                raise ValueError(f"Invalid translated items: {len(invalid)}")
            return translated
        except (ValueError, json.JSONDecodeError):
            format_attempt += 1
            if format_attempt > 3:
                if len(values) == 1:
                    source = values[0]
                    async with semaphore:
                        response = await client.chat.completions.create(
                            model=model,
                            messages=[
                                {"role": "system", "content": system},
                                {"role": "user", "content": (
                                    "Translate this single source string. Return exactly one JSON object with one "
                                    "key named english. Preserve all Arabic numbers exactly: " + source
                                )},
                            ],
                            response_format={"type": "json_object"},
                            temperature=0,
                            max_tokens=2048,
                            extra_body={"thinking": {"type": "disabled"}},
                        )
                    last_content = response.choices[0].message.content or ""
                    digest = hashlib.sha256(source.encode("utf-8")).hexdigest()[:16]
                    try:
                        parsed = _parse_translation_response(last_content, {"t0000"})
                        target = parsed["t0000"].strip()
                    except (ValueError, KeyError, json.JSONDecodeError) as exc:
                        raise ValueError(
                            f"Single translation response was unusable; source_sha256={digest}"
                        ) from exc
                    if _valid_translation(source, target):
                        return {source: target}
                    raise ValueError(f"Single translation failed validation; source_sha256={digest}")
                raise
            system += (
                " Previous output failed validation. Return all requested IDs, retain the exact sequence of Arabic "
                "numbers, and remove every Chinese character."
            )
        except (httpx.TimeoutException, httpx.NetworkError, httpx.HTTPStatusError, Exception) as exc:
            # OpenAI SDK status/connection exceptions do not share one stable base
            # class across versions, so status is inspected conservatively.
            status = getattr(exc, "status_code", None)
            retryable = status is None or status == 429 or (isinstance(status, int) and status >= 500)
            if not retryable or transport_attempt > 5:
                raise
            delay = min(30.0, 2 ** (transport_attempt - 1)) + random.random()
            await asyncio.sleep(delay)


async def _translate_units(
    units: list[str],
    *,
    cache_path: Path,
    model: str,
    concurrency: int,
    batch_size: int,
) -> dict[str, str]:
    cache = _load_cache(cache_path)
    cache.update({source: target for source, target in FIXED_TRANSLATIONS.items() if source in units})
    cache = {source: target for source, target in cache.items() if _valid_translation(source, target)}
    pending = [value for value in units if value not in cache]
    if not pending:
        return {value: cache[value] for value in units}
    batches = [pending[index:index + batch_size] for index in range(0, len(pending), batch_size)]
    limits = httpx.Limits(
        max_connections=max(concurrency * 2, 30),
        max_keepalive_connections=max(concurrency, 15),
        keepalive_expiry=60.0,
    )
    http_client = httpx.AsyncClient(limits=limits, timeout=httpx.Timeout(120.0))
    client = AsyncOpenAI(
        api_key=load_deepseek_api_key(),
        base_url="https://api.deepseek.com",
        http_client=http_client,
        max_retries=0,
        timeout=120.0,
    )
    semaphore = asyncio.Semaphore(concurrency)

    async def resilient_batch(batch: list[str]) -> dict[str, str]:
        try:
            return await _translate_batch(client, semaphore, model, batch)
        except (ValueError, json.JSONDecodeError):
            if len(batch) == 1:
                raise
            midpoint = len(batch) // 2
            left, right = await asyncio.gather(
                resilient_batch(batch[:midpoint]),
                resilient_batch(batch[midpoint:]),
            )
            return {**left, **right}

    try:
        tasks = [asyncio.create_task(resilient_batch(batch)) for batch in batches]
        completed = 0
        try:
            for task in asyncio.as_completed(tasks):
                result = await task
                cache.update(result)
                completed += len(result)
                atomic_write_json(cache_path, cache)
                print(f"translation_progress={min(len(pending), completed)}/{len(pending)}", flush=True)
        except BaseException:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
    finally:
        await client.close()
        await http_client.aclose()
    return {value: cache[value] for value in units}


def _replace_nested(value: Any, translations: Mapping[str, str]) -> Any:
    if isinstance(value, str):
        return translations.get(value, value)
    if isinstance(value, list):
        return [_replace_nested(item, translations) for item in value]
    if isinstance(value, dict):
        return {key: _replace_nested(item, translations) for key, item in value.items()}
    return value


def _translate_cell(value: str, translations: Mapping[str, str]) -> str:
    decoded, was_json = _decoded_cell(value)
    translated = _replace_nested(decoded, translations)
    output = json.dumps(translated, ensure_ascii=False, sort_keys=True, separators=(",", ":")) if was_json else str(translated)
    if _has_han(output):
        raise ValueError("Chinese text remains after cell translation")
    return output


def _translate_database(
    source_database: Path,
    target_database: Path,
    translations: Mapping[str, str],
) -> dict[str, int]:
    connection = duckdb.connect(str(target_database))
    connection.execute(f"ATTACH '{_sql_path(source_database)}' AS input (READ_ONLY)")
    source_counts: dict[str, int] = {}
    try:
        for table in RELEASE_TABLES:
            connection.execute(f'CREATE TABLE "{table}" AS SELECT * FROM input."{table}"')
            source_counts[table] = connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
        connection.execute("DETACH input")
        for table in RELEASE_TABLES:
            columns = connection.execute(f"PRAGMA table_info('{table}')").fetchall()
            for _, column, data_type, *_ in columns:
                if str(data_type).upper() not in {"VARCHAR", "JSON"}:
                    continue
                values = connection.execute(
                    f'SELECT DISTINCT CAST("{column}" AS VARCHAR) FROM "{table}" WHERE "{column}" IS NOT NULL'
                ).fetchall()
                mapping = []
                for (old_value,) in values:
                    if old_value and _has_han(old_value):
                        mapping.append((old_value, _translate_cell(old_value, translations)))
                if not mapping:
                    continue
                connection.execute("CREATE OR REPLACE TEMP TABLE cell_translation(old_value VARCHAR, new_value VARCHAR)")
                connection.executemany("INSERT INTO cell_translation VALUES (?, ?)", mapping)
                connection.execute(f'''
                    UPDATE "{table}" AS target
                    SET "{column}" = map.new_value
                    FROM cell_translation AS map
                    WHERE CAST(target."{column}" AS VARCHAR) = map.old_value
                ''')
        monitor_columns = {row[1] for row in connection.execute("PRAGMA table_info('monitor_codebook')").fetchall()}
        if "concept_label_zh" in monitor_columns:
            connection.execute('ALTER TABLE monitor_codebook RENAME COLUMN concept_label_zh TO concept_label')
        connection.execute("CHECKPOINT")
    finally:
        connection.close()
    return source_counts


def _scan_chinese(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    findings: list[dict[str, Any]] = []
    for table in RELEASE_TABLES:
        for _, column, data_type, *_ in connection.execute(f"PRAGMA table_info('{table}')").fetchall():
            if _has_han(str(column)):
                findings.append({"table": table, "column": column, "kind": "column"})
            if str(data_type).upper() not in {"VARCHAR", "JSON"}:
                continue
            values = connection.execute(
                f'SELECT DISTINCT CAST("{column}" AS VARCHAR) FROM "{table}" WHERE "{column}" IS NOT NULL'
            ).fetchall()
            count = sum(1 for (value,) in values if value and _has_han(value))
            if count:
                findings.append({"table": table, "column": column, "kind": "value", "distinct_count": count})
    return findings


def _csv_bom_failures(release_dir: Path) -> list[str]:
    failures: list[str] = []
    for path in sorted((release_dir / "csv").iterdir()):
        if path.suffix.lower() == ".gz":
            with gzip.open(path, "rb") as stream:
                prefix = stream.read(3)
        else:
            with path.open("rb") as stream:
                prefix = stream.read(3)
        if prefix != codecs.BOM_UTF8:
            failures.append(path.name)
    return failures


def _augment_validation(
    release_dir: Path,
    source_counts: Mapping[str, int],
) -> dict[str, Any]:
    validation = validate_repaired_release(release_dir)
    connection = duckdb.connect(str(release_dir / "warehouse.duckdb"), read_only=True)
    try:
        chinese_findings = _scan_chinese(connection)
        trace_findings = _trace_scan(connection)
        row_mismatches = {
            table: {
                "source": int(source_counts[table]),
                "release": int(connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]),
            }
            for table in RELEASE_TABLES
            if int(source_counts[table]) != int(connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
        }
    finally:
        connection.close()
    bom_failures = _csv_bom_failures(release_dir)
    extra_checks = [
        {"check": "english_only_text", "passed": not chinese_findings, "observed": chinese_findings, "expected": []},
        {"check": "csv_excel_encoding", "passed": not bom_failures, "observed": bom_failures, "expected": []},
        {"check": "row_count_preservation", "passed": not row_mismatches, "observed": row_mismatches, "expected": {}},
        {"check": "provenance_trace_scan_final", "passed": not trace_findings, "observed": trace_findings, "expected": []},
    ]
    validation["checks"].extend(extra_checks)
    validation["failed_checks"] = [item for item in validation["checks"] if not item["passed"]]
    validation["passed"] = not validation["failed_checks"]
    validation["language"] = "English"
    validation["csv_encoding"] = "UTF-8 with BOM"
    return validation


def translate_release(
    source_release_id: str,
    release_id: str,
    *,
    model: str = DEFAULT_MODEL,
    concurrency: int = DEFAULT_CONCURRENCY,
    batch_size: int = DEFAULT_BATCH_SIZE,
    cache_path: Path | None = None,
    force: bool = False,
) -> dict[str, Any]:
    source_dir = RELEASE_ROOT / source_release_id
    source_database = source_dir / "warehouse.duckdb"
    if not source_database.exists():
        raise RuntimeError(f"Source warehouse not found: {source_database}")
    release_dir = RELEASE_ROOT / release_id
    build_dir = RELEASE_ROOT / f".{release_id}.building"
    if release_dir.exists() and not force:
        raise RuntimeError(f"Release already exists: {release_dir}")
    if build_dir.exists():
        shutil.rmtree(build_dir)
    build_dir.mkdir(parents=True)
    cache = cache_path or (OUTPUT_ROOT.parent / ".translation_work" / "clinical_english_cache.json")

    units = _collect_translation_units(source_database)
    translations = asyncio.run(_translate_units(
        units,
        cache_path=cache,
        model=model,
        concurrency=concurrency,
        batch_size=batch_size,
    ))
    source_counts = _translate_database(source_database, build_dir / "warehouse.duckdb", translations)
    connection = duckdb.connect(str(build_dir / "warehouse.duckdb"))
    try:
        table_manifest = [_export_table(connection, build_dir, table) for table in RELEASE_TABLES]
    finally:
        connection.close()

    manifest = {
        "release_id": release_id,
        "created_at": __import__("datetime").datetime.now().astimezone().isoformat(),
        "input_database_sha256": _sha256_file(source_database),
        "language": "English",
        "csv_encoding": "UTF-8 with BOM",
        "contains_sensitive_identity_data": False,
        "identity_policy": "patient identifiers excluded and staff identifiers randomized",
        "date_policy": "consistent patient-level offsets retained",
        "curve_policy": "image regions indexed without curve digitization",
        "tables": table_manifest,
    }
    quality = {
        "translation_unit_count": len(units),
        "translated_unit_count": len(translations),
        "remaining_chinese_text_count": 0,
        "excel_compatible_csv_count": len(RELEASE_TABLES),
        "source_file_count": source_counts["source_files"],
        "encounter_count": source_counts["encounters"],
        "vital_row_count": source_counts["vitals_long"],
        "structured_field_count": source_counts["structured_fields"],
    }
    atomic_write_json(build_dir / "release_manifest.json", manifest)
    atomic_write_json(build_dir / "quality_report.json", quality)
    validation = _augment_validation(build_dir, source_counts)
    atomic_write_json(build_dir / "validation_report.json", validation)
    if not validation["passed"]:
        raise RuntimeError(
            "English release failed validation: "
            + ", ".join(item["check"] for item in validation["failed_checks"])
        )
    if release_dir.exists():
        shutil.rmtree(release_dir)
    build_dir.replace(release_dir)
    shutil.copy2(release_dir / "warehouse.duckdb", OUTPUT_ROOT / "warehouse.duckdb")
    return {
        "release_id": release_id,
        "release_dir": str(release_dir),
        "table_count": len(RELEASE_TABLES),
        "translation_unit_count": len(units),
        "csv_encoding": "UTF-8 with BOM",
        "validation_passed": True,
    }
