"""Asynchronous, evidence-bound DeepSeek structuring for perioperative data.

The module deliberately keeps credentials out of prompts, caches, exceptions,
and logs.  It uses an OpenAI-compatible client lazily so importing the rest of
the pipeline does not require the API dependencies or a configured secret.

The public convenience functions are :func:`structure_encounter` and
:func:`structure_encounters`.  Reusing :class:`DeepSeekStructurer` is preferred
for large batches because it also reuses the HTTP connection pool.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import random
import re
import tempfile
from dataclasses import asdict, dataclass
from datetime import date, datetime, time
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterable, Mapping, Sequence


DEFAULT_BASE_URL = "https://api.deepseek.com"
DEFAULT_MODEL = "deepseek-v4-flash"
DEFAULT_CONCURRENCY = 15
DEFAULT_PROMPT_VERSION = "periop-structuring-v1.1"
DEFAULT_MAX_TRANSPORT_RETRIES = 5
DEFAULT_MAX_REPAIR_ATTEMPTS = 2

# The three roles and all convenience-function calls share this default gate.
# Callers that explicitly choose another limit receive one gate for that
# structurer/batch, never one independent gate per role.
GLOBAL_API_SEMAPHORE = asyncio.Semaphore(DEFAULT_CONCURRENCY)


STRUCTURED_OUTPUT_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "periop-structured-fields-v1",
    "type": "object",
    "additionalProperties": False,
    "required": ["schema_version", "encounter_id", "fields", "quality_issues"],
    "properties": {
        "schema_version": {"const": "1.0"},
        "encounter_id": {"type": "string", "minLength": 1},
        "fields": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": [
                    "table_name",
                    "record_id",
                    "field_name",
                    "value",
                    "evidence_ids",
                    "confidence",
                    "resolution",
                ],
                "properties": {
                    "table_name": {"type": "string", "minLength": 1},
                    "record_id": {"type": "string"},
                    "field_name": {"type": "string", "minLength": 1},
                    "value": {},
                    "evidence_ids": {
                        "type": "array",
                        "items": {"type": "string", "minLength": 1},
                        "uniqueItems": True,
                    },
                    "confidence": {"type": "number", "minimum": 0, "maximum": 1},
                    "resolution": {
                        "type": "string",
                        "enum": ["selected", "conflict", "unresolved"],
                    },
                },
            },
        },
        "quality_issues": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": [
                    "table_name",
                    "record_id",
                    "field_name",
                    "issue_type",
                    "details",
                    "evidence_ids",
                ],
                "properties": {
                    "table_name": {"type": "string"},
                    "record_id": {"type": "string"},
                    "field_name": {"type": "string"},
                    "issue_type": {"type": "string", "minLength": 1},
                    "details": {"type": "string", "minLength": 1},
                    "evidence_ids": {
                        "type": "array",
                        "items": {"type": "string", "minLength": 1},
                        "uniqueItems": True,
                    },
                },
            },
        },
    },
}


# Version 2 groups fields by clinical record.  It preserves field-level
# evidence while avoiding the repeated table/record metadata that caused long
# v1 completions to hit provider output limits on dense medication pages.
COMPACT_OUTPUT_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "periop-structured-records-v2",
    "type": "object",
    "additionalProperties": False,
    "required": ["schema_version", "encounter_id", "records", "quality_issues"],
    "properties": {
        "schema_version": {"const": "2.0"},
        "encounter_id": {"type": "string", "minLength": 1},
        "records": {
            "type": "array",
            "maxItems": 160,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": [
                    "table_name", "record_id", "values", "field_evidence",
                    "field_confidence", "field_resolution",
                ],
                "properties": {
                    "table_name": {
                        "enum": [
                            "patients", "encounters", "diagnoses", "procedures",
                            "anesthesia_timeline", "medication_administrations",
                            "fluids_outputs", "clinical_events", "recovery_outcomes",
                            "staff_assignments",
                        ]
                    },
                    "record_id": {"type": "string", "minLength": 1},
                    "values": {
                        "type": "object",
                        "minProperties": 1,
                        "additionalProperties": {
                            "type": ["string", "number", "integer", "boolean", "null"]
                        },
                    },
                    "field_evidence": {
                        "type": "object",
                        "additionalProperties": {
                            "type": "array",
                            "items": {"type": "string", "minLength": 1},
                            "uniqueItems": True,
                        },
                    },
                    "field_confidence": {
                        "type": "object",
                        "additionalProperties": {
                            "type": "number", "minimum": 0, "maximum": 1
                        },
                    },
                    "field_resolution": {
                        "type": "object",
                        "additionalProperties": {
                            "enum": ["selected", "conflict", "unresolved"]
                        },
                    },
                },
            },
        },
        "quality_issues": STRUCTURED_OUTPUT_SCHEMA["properties"]["quality_issues"],
    },
}


# Version 2.1 uses record-level evidence/confidence for the common case.  Every
# compiled field inherits these direct bbox/file references, while optional
# field-level maps remain supported when a record mixes evidence sources.
COMPACT_RECORD_OUTPUT_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "periop-structured-records-v2.1",
    "type": "object",
    "additionalProperties": False,
    "required": ["schema_version", "encounter_id", "records", "quality_issues"],
    "properties": {
        "schema_version": {"const": "2.1"},
        "encounter_id": {"type": "string", "minLength": 1},
        "records": {
            "type": "array",
            "maxItems": 120,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": [
                    "table_name", "record_id", "values", "evidence_ids",
                    "confidence", "resolution",
                ],
                "properties": {
                    "table_name": COMPACT_OUTPUT_SCHEMA["properties"]["records"]["items"]["properties"]["table_name"],
                    "record_id": {"type": "string", "minLength": 1},
                    "values": {
                        "type": "object",
                        "minProperties": 1,
                        "maxProperties": 20,
                        "additionalProperties": {
                            "type": ["string", "number", "integer", "boolean"]
                        },
                    },
                    "evidence_ids": {
                        "type": "array",
                        "minItems": 1,
                        "items": {"type": "string", "minLength": 1},
                        "uniqueItems": True,
                    },
                    "confidence": {"type": "number", "minimum": 0, "maximum": 1},
                    "resolution": {"enum": ["selected", "conflict"]},
                    "field_evidence": COMPACT_OUTPUT_SCHEMA["properties"]["records"]["items"]["properties"]["field_evidence"],
                    "field_confidence": COMPACT_OUTPUT_SCHEMA["properties"]["records"]["items"]["properties"]["field_confidence"],
                    "field_resolution": COMPACT_OUTPUT_SCHEMA["properties"]["records"]["items"]["properties"]["field_resolution"],
                },
            },
        },
        "quality_issues": STRUCTURED_OUTPUT_SCHEMA["properties"]["quality_issues"],
    },
}


ROLE_INSTRUCTIONS = {
    "extractor": (
        "你是胸外科麻醉数据提取员。只根据证据包独立提取字段，不猜测、不补全，"
        "保留有临床意义的原始中文。每个非空值必须列出直接支持它的 evidence_id。"
    ),
    "blind_reviewer": (
        "你是与提取员隔离的胸外科麻醉数据盲审员。独立阅读原始证据并完整提取，"
        "不能假定存在另一份结果。每个非空值必须列出直接支持它的 evidence_id。"
    ),
    "judge": (
        "你是胸外科麻醉数据裁决员。比较两份独立结果，并以原始证据为唯一权威逐字段裁决。"
        "只能选择有 evidence_id 直接支持的值，不能创造新值；无法确定时 value 必须为 null、"
        "resolution 必须为 unresolved，并生成对应 quality_issues 项。"
    ),
}


ROLE_INSTRUCTIONS = {
    "extractor": (
        "You extract thoracic-surgery anesthesia data from one evidence packet. "
        "Work independently, never guess or complete missing facts, and preserve clinically meaningful raw Chinese text. "
        "Every non-null value must cite the evidence_ids that directly support it. "
        "Keep the result concise: deduplicate facts, do not emit one field per OCR block, and omit fields with no supported candidate value."
    ),
    "blind_reviewer": (
        "You are an isolated blind reviewer of thoracic-surgery anesthesia data. "
        "Read only the original evidence packet and independently produce a complete extraction without assuming another result exists. "
        "Every non-null value must cite the evidence_ids that directly support it. "
        "Keep the result concise: deduplicate facts, do not emit one field per OCR block, and omit fields with no supported candidate value."
    ),
    "judge": (
        "You adjudicate two independent thoracic-surgery anesthesia extractions field by field, using the original evidence as the only authority. "
        "Select only values directly supported by cited evidence_ids and never invent a value. "
        "If a value cannot be determined, set value to null, resolution to unresolved, and create the matching quality_issues item."
    ),
}


class LLMConfigurationError(RuntimeError):
    """The API client cannot be configured without unsafe guessing."""


class ModelOutputError(RuntimeError):
    """The model failed JSON, schema, or evidence validation after repairs."""


@dataclass(frozen=True)
class RoleRun:
    """Non-sensitive metadata for one role execution."""

    role: str
    model: str
    prompt_version: str
    evidence_hash: str
    cache_key: str
    cache_hit: bool
    repair_attempts: int
    transport_attempts: int
    usage: dict[str, Any]


def _json_default(value: Any) -> Any:
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, set):
        return sorted(value, key=str)
    model_dump = getattr(value, "model_dump", None)
    if callable(model_dump):
        return model_dump()
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def _canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=_json_default,
    )


def _sha256(value: str | bytes) -> str:
    if isinstance(value, str):
        value = value.encode("utf-8")
    return hashlib.sha256(value).hexdigest()


def _project_root() -> Path:
    # scripts/periop_pipeline/llm.py -> project root
    return Path(__file__).resolve().parents[2]


def _read_dotenv_value(path: Path, key: str) -> str | None:
    """Read one dotenv value without importing dotenv or mutating os.environ."""

    try:
        lines = path.read_text(encoding="utf-8-sig").splitlines()
    except FileNotFoundError:
        return None
    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = re.match(r"(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$", stripped)
        if not match or match.group(1) != key:
            continue
        value = match.group(2).strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        elif " #" in value:
            value = value.split(" #", 1)[0].rstrip()
        return value or None
    return None


def load_deepseek_api_key(env_path: str | Path | None = None) -> str:
    """Load the key from the process environment or the project ``.env``.

    The value is returned only to the in-memory client constructor and is never
    logged, cached, or written by this module.
    """

    key = os.environ.get("DEEPSEEK_API_KEY")
    if not key:
        path = Path(env_path) if env_path is not None else _project_root() / ".env"
        key = _read_dotenv_value(path, "DEEPSEEK_API_KEY")
    if not key:
        raise LLMConfigurationError(
            "DEEPSEEK_API_KEY is not configured in the environment or project .env"
        )
    return key


def _find_encounter_id(packet: Mapping[str, Any]) -> str:
    for key in ("encounter_id", "provisional_encounter_id", "candidate_encounter_id"):
        value = packet.get(key)
        if value is not None and str(value).strip():
            return str(value).strip()
    for key in ("encounter", "case_packet", "metadata"):
        nested = packet.get(key)
        if isinstance(nested, Mapping):
            found = _find_encounter_id(nested)
            if found:
                return found
    return ""


def collect_evidence_ids(packet: Any) -> set[str]:
    """Collect declared evidence identifiers from an arbitrary evidence packet."""

    found: set[str] = set()

    def visit(value: Any, parent_key: str = "") -> None:
        if isinstance(value, Mapping):
            # File-level evidence is valid alongside cell/bbox-level evidence.
            # Accept only IDs explicitly declared in the packet; never derive IDs.
            for id_key in ("evidence_id", "source_file_id", "candidate_source_file_id"):
                evidence_id = value.get(id_key)
                if isinstance(evidence_id, (str, int)) and str(evidence_id).strip():
                    found.add(str(evidence_id).strip())
            # Some producers use a dictionary keyed by evidence ID.
            if parent_key in {"evidence", "evidence_by_id", "field_evidence"}:
                for candidate in value:
                    if isinstance(candidate, (str, int)) and str(candidate).strip():
                        found.add(str(candidate).strip())
            for key, nested in value.items():
                visit(nested, str(key))
        elif isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
            for nested in value:
                visit(nested, parent_key)

    visit(packet)
    return found


def sanitize_unknown_evidence_ids(
    output: Any,
    allowed_evidence_ids: set[str],
) -> Any:
    """Conservatively discard values supported only by invented evidence IDs.

    Model repairs occasionally keep a record-level label or fabricated ID even
    after being given the exact allow-list.  A single such reference must not
    invalidate otherwise grounded records, and it must never enter Gold data.
    This pass filters references to the allow-list, removes only values left
    without direct evidence, and records an explicit quality issue.
    """

    if not isinstance(output, dict):
        return output

    issues = output.get("quality_issues")
    if not isinstance(issues, list):
        issues = []
        output["quality_issues"] = issues
    for issue in issues:
        if isinstance(issue, dict) and isinstance(issue.get("evidence_ids"), list):
            issue["evidence_ids"] = [
                str(item) for item in issue["evidence_ids"]
                if str(item) in allowed_evidence_ids
            ]

    records = output.get("records")
    if isinstance(records, list):
        retained_records: list[Any] = []
        for record in records:
            if not isinstance(record, dict):
                retained_records.append(record)
                continue
            values = record.get("values")
            if not isinstance(values, dict):
                retained_records.append(record)
                continue

            record_refs = record.get("evidence_ids")
            valid_record_refs = [
                str(item) for item in record_refs
                if str(item) in allowed_evidence_ids
            ] if isinstance(record_refs, list) else []
            if "evidence_ids" in record:
                record["evidence_ids"] = list(dict.fromkeys(valid_record_refs))

            field_evidence = record.get("field_evidence")
            if not isinstance(field_evidence, dict):
                field_evidence = {}
                if "field_evidence" in record:
                    record["field_evidence"] = field_evidence
            for field_name, refs in list(field_evidence.items()):
                if isinstance(refs, list):
                    field_evidence[field_name] = list(dict.fromkeys(
                        str(item) for item in refs
                        if str(item) in allowed_evidence_ids
                    ))

            removed_fields: list[str] = []
            for field_name in list(values):
                explicit_refs = field_evidence.get(field_name)
                effective_refs = explicit_refs if isinstance(explicit_refs, list) else valid_record_refs
                if not effective_refs:
                    removed_fields.append(str(field_name))
                    values.pop(field_name, None)
                    for map_name in ("field_evidence", "field_confidence", "field_resolution"):
                        field_map = record.get(map_name)
                        if isinstance(field_map, dict):
                            field_map.pop(field_name, None)

            if values:
                if "evidence_ids" in record and not record["evidence_ids"]:
                    inherited = {
                        ref
                        for field_name in values
                        for ref in field_evidence.get(field_name, [])
                    }
                    record["evidence_ids"] = sorted(inherited)
                retained_records.append(record)

            if removed_fields:
                issues.append({
                    "table_name": str(record.get("table_name", "")),
                    "record_id": str(record.get("record_id", "")),
                    "field_name": "*",
                    "issue_type": "discarded_unknown_evidence_reference",
                    "details": (
                        f"Discarded {len(removed_fields)} value(s) because no allowed "
                        "file, cell, or image-bbox evidence ID remained."
                    ),
                    "evidence_ids": [],
                })
        output["records"] = retained_records

    fields = output.get("fields")
    if isinstance(fields, list):
        for field in fields:
            if not isinstance(field, dict):
                continue
            refs = field.get("evidence_ids")
            valid_refs = [
                str(item) for item in refs
                if str(item) in allowed_evidence_ids
            ] if isinstance(refs, list) else []
            field["evidence_ids"] = list(dict.fromkeys(valid_refs))
            if field.get("value") is not None and not valid_refs:
                field["value"] = None
                field["resolution"] = "unresolved"
                issues.append({
                    "table_name": str(field.get("table_name", "")),
                    "record_id": str(field.get("record_id", "")),
                    "field_name": str(field.get("field_name", "")),
                    "issue_type": "discarded_unknown_evidence_reference",
                    "details": "Set value to NULL because no allowed evidence ID remained.",
                    "evidence_ids": [],
                })
    return output


def _type_matches(instance: Any, expected: str) -> bool:
    return {
        "null": instance is None,
        "object": isinstance(instance, Mapping),
        "array": isinstance(instance, list),
        "string": isinstance(instance, str),
        "number": isinstance(instance, (int, float)) and not isinstance(instance, bool),
        "integer": isinstance(instance, int) and not isinstance(instance, bool),
        "boolean": isinstance(instance, bool),
    }.get(expected, True)


def _minimal_schema_errors(instance: Any, schema: Mapping[str, Any], path: str = "$") -> list[str]:
    """Validate the JSON-Schema subset used by the default contract.

    If ``jsonschema`` is installed it is used instead; this fallback keeps the
    module functional in the lean OCR environment.
    """

    errors: list[str] = []
    if "const" in schema and instance != schema["const"]:
        errors.append(f"{path}: must equal {schema['const']!r}")
    if "enum" in schema and instance not in schema["enum"]:
        errors.append(f"{path}: value is not in enum")

    expected = schema.get("type")
    if expected:
        choices = [expected] if isinstance(expected, str) else list(expected)
        if not any(_type_matches(instance, item) for item in choices):
            errors.append(f"{path}: expected type {choices}")
            return errors

    for alternative_key in ("anyOf", "oneOf"):
        alternatives = schema.get(alternative_key)
        if alternatives:
            alternative_results = [
                _minimal_schema_errors(instance, alternative, path) for alternative in alternatives
            ]
            valid_count = sum(not result for result in alternative_results)
            required_count = 1 if alternative_key == "oneOf" else None
            if valid_count == 0 or (required_count is not None and valid_count != required_count):
                errors.append(f"{path}: does not satisfy {alternative_key}")
    for subschema in schema.get("allOf", []):
        errors.extend(_minimal_schema_errors(instance, subschema, path))

    if isinstance(instance, Mapping):
        required = schema.get("required", [])
        for key in required:
            if key not in instance:
                errors.append(f"{path}: missing required property {key!r}")
        properties = schema.get("properties", {})
        for key, value in instance.items():
            if key in properties:
                errors.extend(_minimal_schema_errors(value, properties[key], f"{path}.{key}"))
            elif schema.get("additionalProperties") is False:
                errors.append(f"{path}: unexpected property {key!r}")
            elif isinstance(schema.get("additionalProperties"), Mapping):
                errors.extend(
                    _minimal_schema_errors(value, schema["additionalProperties"], f"{path}.{key}")
                )
    elif isinstance(instance, list):
        if len(instance) < int(schema.get("minItems", 0)):
            errors.append(f"{path}: has too few items")
        if "maxItems" in schema and len(instance) > int(schema["maxItems"]):
            errors.append(f"{path}: has too many items")
        if schema.get("uniqueItems"):
            serialized = [_canonical_json(item) for item in instance]
            if len(serialized) != len(set(serialized)):
                errors.append(f"{path}: items must be unique")
        item_schema = schema.get("items")
        if isinstance(item_schema, Mapping):
            for index, item in enumerate(instance):
                errors.extend(_minimal_schema_errors(item, item_schema, f"{path}[{index}]"))
    elif isinstance(instance, str):
        if len(instance) < int(schema.get("minLength", 0)):
            errors.append(f"{path}: string is too short")
    elif isinstance(instance, (int, float)) and not isinstance(instance, bool):
        if "minimum" in schema and instance < schema["minimum"]:
            errors.append(f"{path}: value is below minimum")
        if "maximum" in schema and instance > schema["maximum"]:
            errors.append(f"{path}: value is above maximum")
    return errors


def validate_json_schema(instance: Any, schema: Mapping[str, Any]) -> list[str]:
    """Return concise validation errors rather than raising library exceptions."""

    try:
        from jsonschema import Draft202012Validator  # type: ignore
    except ImportError:
        return _minimal_schema_errors(instance, schema)
    validator = Draft202012Validator(schema)
    return [
        f"${''.join(f'[{part!r}]' for part in error.absolute_path)}: {error.message}"
        for error in sorted(validator.iter_errors(instance), key=lambda item: list(item.absolute_path))
    ]


def result_fields(output: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Flatten either v1 field rows or compact v2 clinical records."""

    legacy = output.get("fields")
    if isinstance(legacy, list):
        return [dict(field) for field in legacy if isinstance(field, Mapping)]
    flattened: list[dict[str, Any]] = []
    records = output.get("records")
    if not isinstance(records, list):
        return flattened
    for record in records:
        if not isinstance(record, Mapping):
            continue
        values = record.get("values")
        evidence = record.get("field_evidence")
        confidence = record.get("field_confidence")
        resolution = record.get("field_resolution")
        record_evidence = record.get("evidence_ids")
        record_confidence = record.get("confidence")
        record_resolution = record.get("resolution")
        if not isinstance(values, Mapping):
            continue
        evidence = evidence if isinstance(evidence, Mapping) else {}
        confidence = confidence if isinstance(confidence, Mapping) else {}
        resolution = resolution if isinstance(resolution, Mapping) else {}
        for field_name, value in values.items():
            flattened.append({
                "table_name": str(record.get("table_name", "")),
                "record_id": str(record.get("record_id", "")),
                "field_name": str(field_name),
                "value": value,
                "evidence_ids": list(evidence.get(field_name, record_evidence or []))
                if isinstance(evidence.get(field_name, record_evidence or []), list) else [],
                "confidence": confidence.get(field_name, record_confidence),
                "resolution": resolution.get(field_name, record_resolution),
            })
    return flattened


def validate_evidence_bindings(
    output: Mapping[str, Any],
    allowed_evidence_ids: set[str],
    *,
    role: str,
) -> list[str]:
    """Reject unsupported values and unknown evidence references."""

    errors: list[str] = []
    fields = result_fields(output)
    issues = output.get("quality_issues", [])
    issue_keys = {
        (
            str(issue.get("table_name", "")),
            str(issue.get("record_id", "")),
            str(issue.get("field_name", "")),
        )
        for issue in issues
        if isinstance(issue, Mapping)
    } if isinstance(issues, list) else set()

    for index, field in enumerate(fields):
        if not isinstance(field, Mapping):
            continue
        references = field.get("evidence_ids", [])
        refs = [str(item) for item in references] if isinstance(references, list) else []
        unknown = sorted(set(refs) - allowed_evidence_ids)
        if unknown:
            errors.append(f"fields[{index}]: unknown evidence_ids {unknown}")
        value = field.get("value")
        resolution = field.get("resolution")
        confidence = field.get("confidence")
        if not isinstance(confidence, (int, float)) or isinstance(confidence, bool):
            errors.append(f"fields[{index}]: confidence must be numeric")
        elif not 0 <= float(confidence) <= 1:
            errors.append(f"fields[{index}]: confidence must be between 0 and 1")
        if resolution not in {"selected", "conflict", "unresolved"}:
            errors.append(f"fields[{index}]: invalid or missing resolution")
        if value is not None and not refs:
            errors.append(f"fields[{index}]: non-null value has no evidence_id")
        if value is None and resolution != "unresolved":
            errors.append(f"fields[{index}]: null value must use resolution='unresolved'")
        if value is not None and resolution == "unresolved":
            errors.append(f"fields[{index}]: non-null value cannot be unresolved")
        if role == "judge" and value is None:
            key = (
                str(field.get("table_name", "")),
                str(field.get("record_id", "")),
                str(field.get("field_name", "")),
            )
            if key not in issue_keys:
                errors.append(f"fields[{index}]: unresolved judge value lacks quality_issues entry")

    if isinstance(issues, list):
        for index, issue in enumerate(issues):
            if not isinstance(issue, Mapping):
                continue
            references = issue.get("evidence_ids", [])
            refs = [str(item) for item in references] if isinstance(references, list) else []
            unknown = sorted(set(refs) - allowed_evidence_ids)
            if unknown:
                errors.append(f"quality_issues[{index}]: unknown evidence_ids {unknown}")
    return errors


def _parse_json_content(content: Any) -> Any:
    if isinstance(content, Mapping):
        return dict(content)
    if isinstance(content, list):
        fragments: list[str] = []
        for item in content:
            if isinstance(item, Mapping):
                fragments.append(str(item.get("text", "")))
            else:
                fragments.append(str(getattr(item, "text", item)))
        content = "".join(fragments)
    if not isinstance(content, str) or not content.strip():
        raise ValueError("model returned empty JSON content")
    text = content.strip()
    fenced = re.fullmatch(r"```(?:json)?\s*(.*?)\s*```", text, flags=re.DOTALL | re.IGNORECASE)
    if fenced:
        text = fenced.group(1)
    return json.loads(text)


def _response_content(response: Any) -> Any:
    try:
        return response.choices[0].message.content
    except (AttributeError, IndexError, KeyError, TypeError) as exc:
        raise ValueError("API response does not contain a completion message") from exc


def _usage_dict(response: Any) -> dict[str, Any]:
    usage = getattr(response, "usage", None)
    if usage is None:
        return {}
    model_dump = getattr(usage, "model_dump", None)
    if callable(model_dump):
        value = model_dump()
        return dict(value) if isinstance(value, Mapping) else {}
    if isinstance(usage, Mapping):
        return dict(usage)
    result: dict[str, Any] = {}
    for key in ("prompt_tokens", "completion_tokens", "total_tokens"):
        value = getattr(usage, key, None)
        if value is not None:
            result[key] = value
    return result


def _retryable_exception(exc: BaseException) -> bool:
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError, ConnectionError)):
        return True
    status = getattr(exc, "status_code", None)
    if status is None:
        response = getattr(exc, "response", None)
        status = getattr(response, "status_code", None)
    if status == 429 or (isinstance(status, int) and 500 <= status <= 599):
        return True
    name = type(exc).__name__.lower()
    return "timeout" in name or "connection" in name or "ratelimit" in name


class DiskJSONCache:
    """Atomic JSON cache stored under the restricted workspace by default."""

    def __init__(self, root: str | Path | None = None) -> None:
        self.root = Path(root) if root is not None else _project_root() / "structured_data" / "restricted" / "llm_cache"

    def path_for(self, role: str, key: str) -> Path:
        safe_role = re.sub(r"[^a-z0-9_-]+", "_", role.lower())
        return self.root / safe_role / key[:2] / f"{key}.json"

    def load(self, role: str, key: str) -> dict[str, Any] | None:
        path = self.path_for(role, key)
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (FileNotFoundError, OSError, json.JSONDecodeError):
            return None
        if not isinstance(value, dict) or value.get("cache_key") != key:
            return None
        return value

    def store(self, role: str, key: str, value: Mapping[str, Any]) -> None:
        path = self.path_for(role, key)
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = _canonical_json(dict(value))
        temp_name = ""
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                newline="\n",
                prefix=f".{key}.",
                suffix=".tmp",
                dir=path.parent,
                delete=False,
            ) as handle:
                temp_name = handle.name
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.chmod(temp_name, 0o600)
            except OSError:
                pass
            os.replace(temp_name, path)
        finally:
            if temp_name:
                try:
                    Path(temp_name).unlink(missing_ok=True)
                except OSError:
                    pass


class DeepSeekStructurer:
    """Connection-pooled client for the extractor/reviewer/judge workflow."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        env_path: str | Path | None = None,
        model: str = DEFAULT_MODEL,
        base_url: str = DEFAULT_BASE_URL,
        concurrency: int = DEFAULT_CONCURRENCY,
        cache_dir: str | Path | None = None,
        prompt_version: str = DEFAULT_PROMPT_VERSION,
        output_schema: Mapping[str, Any] | None = None,
        client: Any | None = None,
        semaphore: asyncio.Semaphore | None = None,
        max_transport_retries: int = DEFAULT_MAX_TRANSPORT_RETRIES,
        max_repair_attempts: int = DEFAULT_MAX_REPAIR_ATTEMPTS,
        request_timeout: float = 120.0,
        max_tokens: int = 32768,
        backoff_base: float = 1.0,
        backoff_cap: float = 30.0,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        jitter: Callable[[], float] = random.random,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be at least 1")
        if max_transport_retries < 0 or max_repair_attempts < 0:
            raise ValueError("retry counts cannot be negative")
        self.model = model
        self.base_url = base_url
        self.concurrency = concurrency
        self.prompt_version = prompt_version
        self.output_schema = dict(output_schema or COMPACT_RECORD_OUTPUT_SCHEMA)
        self.cache = DiskJSONCache(cache_dir)
        self.max_transport_retries = max_transport_retries
        self.max_repair_attempts = max_repair_attempts
        self.request_timeout = request_timeout
        self.max_tokens = max_tokens
        self.backoff_base = backoff_base
        self.backoff_cap = backoff_cap
        self._sleep = sleep
        self._jitter = jitter
        self._semaphore = semaphore or (
            GLOBAL_API_SEMAPHORE
            if concurrency == DEFAULT_CONCURRENCY
            else asyncio.Semaphore(concurrency)
        )
        self._client = client
        self._owns_client = client is None
        self._api_key = api_key
        self._env_path = env_path
        self._client_lock = asyncio.Lock()

    async def __aenter__(self) -> "DeepSeekStructurer":
        await self._get_client()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        await self.close()

    async def _get_client(self) -> Any:
        if self._client is not None:
            return self._client
        async with self._client_lock:
            if self._client is not None:
                return self._client
            try:
                import httpx  # type: ignore
                from openai import AsyncOpenAI  # type: ignore
            except ImportError as exc:
                raise LLMConfigurationError(
                    "The openai and httpx packages are required for DeepSeek API calls"
                ) from exc
            key = self._api_key or load_deepseek_api_key(self._env_path)
            limits = httpx.Limits(
                max_connections=max(self.concurrency * 2, 30),
                max_keepalive_connections=max(self.concurrency, 15),
                keepalive_expiry=60.0,
            )
            http_client = httpx.AsyncClient(
                limits=limits,
                timeout=httpx.Timeout(self.request_timeout),
            )
            try:
                self._client = AsyncOpenAI(
                    api_key=key,
                    base_url=self.base_url,
                    http_client=http_client,
                    max_retries=0,
                    timeout=self.request_timeout,
                )
            except BaseException:
                await http_client.aclose()
                raise
            finally:
                # Retain no second in-memory copy after client construction.
                key = ""
                self._api_key = None
            return self._client

    async def close(self) -> None:
        if not self._owns_client or self._client is None:
            return
        client, self._client = self._client, None
        close = getattr(client, "close", None)
        if callable(close):
            result = close()
            if hasattr(result, "__await__"):
                await result

    def _cache_key(self, role: str, evidence_hash: str, request_hash: str) -> str:
        return _sha256(
            _canonical_json(
                {
                    "model": self.model,
                    "role": role,
                    "prompt_version": self.prompt_version,
                    "evidence_hash": evidence_hash,
                    "request_hash": request_hash,
                }
            )
        )

    def _messages(
        self,
        role: str,
        encounter_id: str,
        evidence_packet: Mapping[str, Any],
        extractor: Mapping[str, Any] | None = None,
        blind_reviewer: Mapping[str, Any] | None = None,
        dense_mode: bool = False,
    ) -> list[dict[str, str]]:
        system = (
            ROLE_INSTRUCTIONS[role]
            + " 只输出一个合法 JSON 对象，不得使用 Markdown。必须严格满足下面的 JSON Schema：\n"
            + _canonical_json(self.output_schema)
        )
        material: dict[str, Any] = {
            "encounter_id": encounter_id,
            "evidence_packet": evidence_packet,
        }
        if role == "judge":
            material["extractor_result"] = extractor
            material["blind_reviewer_result"] = blind_reviewer
        user = (
            "根据以下材料返回 JSON。schema_version 固定为 1.0，encounter_id 必须原样返回。\n"
            + _canonical_json(material)
        )
        return [{"role": "system", "content": system}, {"role": "user", "content": user}]

    def _messages(
        self,
        role: str,
        encounter_id: str,
        evidence_packet: Mapping[str, Any],
        extractor: Mapping[str, Any] | None = None,
        blind_reviewer: Mapping[str, Any] | None = None,
        dense_mode: bool = False,
    ) -> list[dict[str, str]]:
        """Build UTF-8-safe, deterministic prompts for cacheable requests."""

        system = (
            ROLE_INSTRUCTIONS[role]
            + " Return exactly one valid JSON object with no Markdown. "
            + "Follow this JSON Schema strictly:\n"
            + _canonical_json(self.output_schema)
        )
        material: dict[str, Any] = {
            "encounter_id": encounter_id,
            "evidence_packet": evidence_packet,
        }
        if role == "judge":
            material["extractor_result"] = extractor
            material["blind_reviewer_result"] = blind_reviewer
        dense_instruction = (
            " Dense evidence-packet mode: return at most 100 distinct clinical records. "
            "Never emit page furniture, UI labels, repeated OCR text, empty table rows, or one record per OCR block. "
            "Deduplicate repeated representations of the same clinical entity, but preserve separately evidenced "
            "medication administrations, fluid/output entries, timeline events, procedures, and diagnoses."
            if dense_mode else ""
        )
        user = (
            "Return JSON from the following material. Group fields belonging to one clinical entity into one record. "
            "Use the record-level evidence_ids, confidence, and resolution for all values in that record; use optional field maps only when they differ. "
            "The label candidate_encounter is metadata only and is never an evidence_id; do not cite it. "
            "Every cited evidence_id must be copied exactly from a source_file_id, candidate_source_file_id, or evidence_id value in the evidence packet. "
            "Omit unsupported fields entirely and report unresolved candidates only in quality_issues."
            + dense_instruction + " "
            "schema_version must match the JSON Schema and encounter_id must be copied exactly.\n"
            + _canonical_json(material)
        )
        return [{"role": "system", "content": system}, {"role": "user", "content": user}]

    async def _request_with_retry(
        self,
        messages: list[dict[str, str]],
        *,
        role: str,
    ) -> tuple[Any, int]:
        client = await self._get_client()
        attempts = 0
        while True:
            attempts += 1
            kwargs: dict[str, Any] = {
                "model": self.model,
                "messages": messages,
                "response_format": {"type": "json_object"},
                "temperature": 0,
                "max_tokens": self.max_tokens,
            }
            if role == "judge":
                kwargs["reasoning_effort"] = "high"
                kwargs["extra_body"] = {"thinking": {"type": "enabled"}}
            else:
                kwargs["extra_body"] = {"thinking": {"type": "disabled"}}
            try:
                async with self._semaphore:
                    response = await client.chat.completions.create(**kwargs)
                return response, attempts
            except BaseException as exc:
                retry_number = attempts
                if not _retryable_exception(exc) or retry_number > self.max_transport_retries:
                    raise
                delay = min(self.backoff_cap, self.backoff_base * (2 ** (retry_number - 1)))
                delay += delay * 0.25 * max(0.0, min(1.0, self._jitter()))
                await self._sleep(delay)

    def _validate_output(
        self,
        output: Any,
        *,
        role: str,
        encounter_id: str,
        evidence_ids: set[str],
    ) -> list[str]:
        errors = validate_json_schema(output, self.output_schema)
        if not isinstance(output, Mapping):
            return errors or ["$: output must be an object"]
        if str(output.get("encounter_id", "")) != encounter_id:
            errors.append("$.encounter_id: does not match the requested encounter")
        errors.extend(validate_evidence_bindings(output, evidence_ids, role=role))
        return errors

    async def _run_role(
        self,
        role: str,
        *,
        encounter_id: str,
        evidence_packet: Mapping[str, Any],
        evidence_hash: str,
        evidence_ids: set[str],
        extractor: Mapping[str, Any] | None = None,
        blind_reviewer: Mapping[str, Any] | None = None,
        dense_mode: bool = False,
    ) -> tuple[dict[str, Any], RoleRun]:
        messages = self._messages(
            role,
            encounter_id,
            evidence_packet,
            extractor=extractor,
            blind_reviewer=blind_reviewer,
            dense_mode=dense_mode,
        )
        request_hash = _sha256(_canonical_json(messages))
        cache_key = self._cache_key(role, evidence_hash, request_hash)
        cached = self.cache.load(role, cache_key)
        if cached is not None:
            output = sanitize_unknown_evidence_ids(cached.get("result"), evidence_ids)
            validation_errors = self._validate_output(
                output,
                role=role,
                encounter_id=encounter_id,
                evidence_ids=evidence_ids,
            )
            if not validation_errors and isinstance(output, dict):
                run = RoleRun(
                    role=role,
                    model=self.model,
                    prompt_version=self.prompt_version,
                    evidence_hash=evidence_hash,
                    cache_key=cache_key,
                    cache_hit=True,
                    repair_attempts=0,
                    transport_attempts=0,
                    usage=dict(cached.get("usage", {})),
                )
                return output, run

        current_messages = list(messages)
        transport_attempts = 0
        combined_usage: dict[str, Any] = {}
        last_errors: list[str] = []
        for repair_attempt in range(self.max_repair_attempts + 1):
            response, attempts = await self._request_with_retry(current_messages, role=role)
            transport_attempts += attempts
            usage = _usage_dict(response)
            for key, value in usage.items():
                if isinstance(value, (int, float)):
                    combined_usage[key] = combined_usage.get(key, 0) + value
                else:
                    combined_usage[key] = value
            content = _response_content(response)
            try:
                output = _parse_json_content(content)
                output = sanitize_unknown_evidence_ids(output, evidence_ids)
                last_errors = self._validate_output(
                    output,
                    role=role,
                    encounter_id=encounter_id,
                    evidence_ids=evidence_ids,
                )
            except (ValueError, json.JSONDecodeError) as exc:
                output = None
                last_errors = [f"JSON parse error: {exc}"]
            if not last_errors and isinstance(output, dict):
                cache_payload = {
                    "cache_version": 1,
                    "cache_key": cache_key,
                    "model": self.model,
                    "role": role,
                    "prompt_version": self.prompt_version,
                    "evidence_hash": evidence_hash,
                    "request_hash": request_hash,
                    "usage": combined_usage,
                    "result": output,
                }
                self.cache.store(role, cache_key, cache_payload)
                run = RoleRun(
                    role=role,
                    model=self.model,
                    prompt_version=self.prompt_version,
                    evidence_hash=evidence_hash,
                    cache_key=cache_key,
                    cache_hit=False,
                    repair_attempts=repair_attempt,
                    transport_attempts=transport_attempts,
                    usage=combined_usage,
                )
                return output, run
            if repair_attempt >= self.max_repair_attempts:
                break
            previous = content if isinstance(content, str) else _canonical_json(content)
            current_messages = [
                *messages,
                {"role": "assistant", "content": previous},
                {
                    "role": "user",
                    "content": (
                        "上一个 JSON 无效。只修复格式、schema 和证据绑定问题，不添加无证据事实。"
                        "请重新输出完整 JSON。错误：\n" + "\n".join(last_errors[:30])
                    ),
                },
            ]
            current_messages[-1]["content"] = (
                "The previous JSON was invalid. Repair only JSON formatting, schema, and evidence-binding errors; "
                "do not add unsupported facts. Return one concise, complete JSON object; deduplicate facts and do not transcribe every OCR block. Errors:\n"
                + "\n".join(last_errors[:30])
                + "\nThe label candidate_encounter is metadata only; never use it as an evidence_id."
                + "\nAllowed evidence_ids (copy exactly; do not invent):\n"
                + _canonical_json(sorted(evidence_ids))
            )
            if any(error.startswith("JSON parse error:") for error in last_errors):
                # Regenerate from the original evidence. Feeding a large
                # malformed or truncated completion back wastes context and
                # makes a second truncation more likely.
                current_messages = [
                    *messages,
                    {"role": "user", "content": current_messages[-1]["content"]},
                ]
        concise = "; ".join(last_errors[:8]) or "unknown validation error"
        raise ModelOutputError(
            f"{role} output remained invalid after {self.max_repair_attempts} repairs: {concise}"
        )

    async def structure_encounter(
        self,
        evidence_packet: Mapping[str, Any],
        *,
        encounter_id: str | None = None,
    ) -> dict[str, Any]:
        """Run two isolated reviews in parallel, then the evidence-bound judge."""

        if not isinstance(evidence_packet, Mapping):
            raise TypeError("evidence_packet must be a mapping")
        selected_encounter_id = str(encounter_id or _find_encounter_id(evidence_packet)).strip()
        if not selected_encounter_id:
            raise ValueError("encounter_id is required or must be present in the evidence packet")
        canonical_evidence = _canonical_json(evidence_packet)
        evidence_hash = _sha256(canonical_evidence)
        evidence_ids = collect_evidence_ids(evidence_packet)
        ocr_blocks = evidence_packet.get("ocr_blocks")
        dense_packet = (
            isinstance(ocr_blocks, list) and len(ocr_blocks) >= 1000
        ) or len(canonical_evidence.encode("utf-8")) >= 1_000_000

        extractor_task = self._run_role(
            "extractor",
            encounter_id=selected_encounter_id,
            evidence_packet=evidence_packet,
            evidence_hash=evidence_hash,
            evidence_ids=evidence_ids,
            dense_mode=dense_packet,
        )
        reviewer_task = self._run_role(
            "blind_reviewer",
            encounter_id=selected_encounter_id,
            evidence_packet=evidence_packet,
            evidence_hash=evidence_hash,
            evidence_ids=evidence_ids,
        )
        (extractor, extractor_run), (reviewer, reviewer_run) = await asyncio.gather(
            extractor_task, reviewer_task
        )
        judge, judge_run = await self._run_role(
            "judge",
            encounter_id=selected_encounter_id,
            evidence_packet=evidence_packet,
            evidence_hash=evidence_hash,
            evidence_ids=evidence_ids,
            extractor=extractor,
            blind_reviewer=reviewer,
            dense_mode=dense_packet,
        )
        decisions = _build_review_decisions(extractor, reviewer, judge)
        return {
            "encounter_id": selected_encounter_id,
            "model": self.model,
            "prompt_version": self.prompt_version,
            "evidence_hash": evidence_hash,
            "extractor": extractor,
            "blind_reviewer": reviewer,
            "judge": judge,
            "final": judge,
            "llm_runs": [asdict(extractor_run), asdict(reviewer_run), asdict(judge_run)],
            "review_decisions": decisions,
        }


def _field_map(result: Mapping[str, Any]) -> dict[tuple[str, str, str], Mapping[str, Any]]:
    mapped: dict[tuple[str, str, str], Mapping[str, Any]] = {}
    for field in result_fields(result):
        key = (
            str(field.get("table_name", "")),
            str(field.get("record_id", "")),
            str(field.get("field_name", "")),
        )
        mapped[key] = field
    return mapped


def _build_review_decisions(
    extractor: Mapping[str, Any],
    reviewer: Mapping[str, Any],
    judge: Mapping[str, Any],
) -> list[dict[str, Any]]:
    left = _field_map(extractor)
    right = _field_map(reviewer)
    final = _field_map(judge)
    decisions: list[dict[str, Any]] = []
    for key in sorted(set(left) | set(right) | set(final)):
        extractor_value = left.get(key, {}).get("value")
        reviewer_value = right.get(key, {}).get("value")
        judge_field = final.get(key, {})
        judge_value = judge_field.get("value")
        decisions.append(
            {
                "table_name": key[0],
                "record_id": key[1],
                "field_name": key[2],
                "extractor_value": extractor_value,
                "blind_reviewer_value": reviewer_value,
                "judge_value": judge_value,
                "initial_agreement": extractor_value == reviewer_value,
                "judge_changed_both": (
                    judge_value != extractor_value and judge_value != reviewer_value
                ),
                "evidence_ids": list(judge_field.get("evidence_ids", [])),
                "resolution": judge_field.get("resolution", ""),
            }
        )
    return decisions


async def structure_encounter(
    evidence_packet: Mapping[str, Any],
    *,
    encounter_id: str | None = None,
    api_key: str | None = None,
    env_path: str | Path | None = None,
    model: str = DEFAULT_MODEL,
    base_url: str = DEFAULT_BASE_URL,
    concurrency: int = DEFAULT_CONCURRENCY,
    cache_dir: str | Path | None = None,
    prompt_version: str = DEFAULT_PROMPT_VERSION,
    output_schema: Mapping[str, Any] | None = None,
    client: Any | None = None,
    semaphore: asyncio.Semaphore | None = None,
    **client_options: Any,
) -> dict[str, Any]:
    """Convenience wrapper for one encounter.

    ``client`` is accepted for tests and dependency injection.  A supplied
    client is never closed by this function.
    """

    structurer = DeepSeekStructurer(
        api_key=api_key,
        env_path=env_path,
        model=model,
        base_url=base_url,
        concurrency=concurrency,
        cache_dir=cache_dir,
        prompt_version=prompt_version,
        output_schema=output_schema,
        client=client,
        semaphore=semaphore,
        **client_options,
    )
    try:
        return await structurer.structure_encounter(evidence_packet, encounter_id=encounter_id)
    finally:
        await structurer.close()


async def structure_encounters(
    evidence_packets: Iterable[Mapping[str, Any]],
    *,
    api_key: str | None = None,
    env_path: str | Path | None = None,
    model: str = DEFAULT_MODEL,
    base_url: str = DEFAULT_BASE_URL,
    concurrency: int = DEFAULT_CONCURRENCY,
    cache_dir: str | Path | None = None,
    prompt_version: str = DEFAULT_PROMPT_VERSION,
    output_schema: Mapping[str, Any] | None = None,
    client: Any | None = None,
    semaphore: asyncio.Semaphore | None = None,
    return_exceptions: bool = False,
    **client_options: Any,
) -> list[dict[str, Any]]:
    """Structure a batch concurrently while sharing one 15-request API gate.

    Results preserve input order.  When ``return_exceptions`` is true, failed
    items become non-sensitive error records so one bad encounter does not stop
    a resumable batch.
    """

    packets = list(evidence_packets)
    batch_semaphore = semaphore or (
        GLOBAL_API_SEMAPHORE
        if concurrency == DEFAULT_CONCURRENCY
        else asyncio.Semaphore(concurrency)
    )
    structurer = DeepSeekStructurer(
        api_key=api_key,
        env_path=env_path,
        model=model,
        base_url=base_url,
        concurrency=concurrency,
        cache_dir=cache_dir,
        prompt_version=prompt_version,
        output_schema=output_schema,
        client=client,
        semaphore=batch_semaphore,
        **client_options,
    )

    async def run(packet: Mapping[str, Any]) -> dict[str, Any]:
        try:
            return await structurer.structure_encounter(packet)
        except BaseException as exc:
            if not return_exceptions or isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            return {
                "encounter_id": _find_encounter_id(packet),
                "status": "error",
                "error_type": type(exc).__name__,
                "error": "encounter structuring failed; inspect restricted runtime diagnostics",
            }

    try:
        return list(await asyncio.gather(*(run(packet) for packet in packets)))
    finally:
        await structurer.close()


__all__ = [
    "DEFAULT_BASE_URL",
    "DEFAULT_CONCURRENCY",
    "DEFAULT_MODEL",
    "DEFAULT_PROMPT_VERSION",
    "GLOBAL_API_SEMAPHORE",
    "STRUCTURED_OUTPUT_SCHEMA",
    "DeepSeekStructurer",
    "DiskJSONCache",
    "LLMConfigurationError",
    "ModelOutputError",
    "collect_evidence_ids",
    "load_deepseek_api_key",
    "sanitize_unknown_evidence_ids",
    "structure_encounter",
    "structure_encounters",
    "validate_evidence_bindings",
    "validate_json_schema",
]
