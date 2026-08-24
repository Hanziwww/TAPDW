#!/usr/bin/env python
"""Fail closed when restricted or machine-specific material enters GitHub."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SKIP_DIRS = {".git", ".venv", "__pycache__", ".pytest_cache", ".pytest_tmp"}
BANNED_DIRS = {"structured_data", "restricted_data", "delivery"}
BANNED_SUFFIXES = {
    ".duckdb", ".db", ".sqlite", ".parquet", ".feather", ".xls", ".xlsx",
    ".rar", ".7z", ".zip", ".dcm", ".jpg", ".jpeg", ".png", ".tif",
    ".tiff", ".pdf",
}
BANNED_NAMES = {
    ".env", "pseudonym.key", "review_decisions.json", "reviewer_passwords.json",
}
TEXT_PATTERNS = {
    "API key": re.compile(r"\bsk-[A-Za-z0-9_-]{20,}\b"),
    "private key": re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    "Windows user path": re.compile(r"[A-Za-z]:\\Users\\[^\\\s]+", re.I),
    "POSIX home path": re.compile(r"/(?:Users|home)/[^/\s]+/"),
}
TEXT_SUFFIXES = {
    ".py", ".ps1", ".mjs", ".js", ".json", ".md", ".txt", ".toml",
    ".yml", ".yaml", ".cff", ".sql", ".csv", ".ipynb",
}
MAX_FILE_BYTES = 5 * 1024 * 1024


def repository_files() -> list[Path]:
    return sorted(
        path
        for path in ROOT.rglob("*")
        if path.is_file() and not (set(path.relative_to(ROOT).parts) & SKIP_DIRS)
    )


def scan() -> list[str]:
    findings: list[str] = []
    for path in repository_files():
        relative = path.relative_to(ROOT)
        parts = set(relative.parts)
        if parts & BANNED_DIRS:
            findings.append(f"banned directory: {relative}")
        if path.name.lower() in BANNED_NAMES:
            findings.append(f"banned file: {relative}")
        if path.suffix.lower() in BANNED_SUFFIXES:
            findings.append(f"banned artifact type: {relative}")
        if path.stat().st_size > MAX_FILE_BYTES:
            findings.append(f"file exceeds 5 MiB public limit: {relative}")
        if path.suffix.lower() not in TEXT_SUFFIXES:
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            findings.append(f"non-UTF-8 text file: {relative}")
            continue
        for label, pattern in TEXT_PATTERNS.items():
            if pattern.search(text):
                findings.append(f"{label}: {relative}")
        if path.suffix.lower() == ".ipynb":
            try:
                notebook = json.loads(text)
            except json.JSONDecodeError:
                findings.append(f"invalid notebook JSON: {relative}")
                continue
            for cell in notebook.get("cells", []):
                if cell.get("cell_type") == "code" and (
                    cell.get("outputs") or cell.get("execution_count") is not None
                ):
                    findings.append(f"notebook contains saved execution output: {relative}")
                    break
    return sorted(set(findings))


def main() -> int:
    findings = scan()
    if findings:
        print("Public repository boundary check failed:", file=sys.stderr)
        for finding in findings:
            print(f"- {finding}", file=sys.stderr)
        return 1
    print(f"Public repository boundary check passed ({len(repository_files())} files scanned).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
