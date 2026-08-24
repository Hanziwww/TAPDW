from __future__ import annotations

import os
from pathlib import Path


_DEFAULT_PROJECT_ROOT = Path(__file__).resolve().parents[2]
PROJECT_ROOT = Path(os.environ.get("TAPDW_PROJECT_ROOT", _DEFAULT_PROJECT_ROOT)).resolve()
DATABASE_PATH = Path(
    os.environ.get("TAPDW_DB_PATH", PROJECT_ROOT / "data" / "TAPDW_v1.0.duckdb")
).resolve()
METADATA_DIR = PROJECT_ROOT / "metadata"
SQL_DIR = PROJECT_ROOT / "sql"
OUTPUT_DIR = PROJECT_ROOT / "outputs"
TABLE_OUTPUT_DIR = OUTPUT_DIR / "tables"
FIGURE_OUTPUT_DIR = OUTPUT_DIR / "figures"
LOG_OUTPUT_DIR = OUTPUT_DIR / "logs"


def ensure_output_directories() -> None:
    for path in (TABLE_OUTPUT_DIR, FIGURE_OUTPUT_DIR, LOG_OUTPUT_DIR):
        path.mkdir(parents=True, exist_ok=True)
