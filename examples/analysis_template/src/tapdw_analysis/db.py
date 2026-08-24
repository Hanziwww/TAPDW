from __future__ import annotations

from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from .config import DATABASE_PATH


def connect_database(
    database_path: str | Path = DATABASE_PATH,
    *,
    read_only: bool = True,
) -> duckdb.DuckDBPyConnection:
    """Open TAPDW, read-only by default."""
    path = Path(database_path).resolve()
    if not path.is_file():
        raise FileNotFoundError(f"TAPDW database not found: {path}")
    return duckdb.connect(str(path), read_only=read_only)


def list_tables(connection: duckdb.DuckDBPyConnection | None = None) -> list[str]:
    owns_connection = connection is None
    connection = connection or connect_database()
    try:
        return [row[0] for row in connection.execute("SHOW TABLES").fetchall()]
    finally:
        if owns_connection:
            connection.close()


def table_columns(
    table_name: str,
    connection: duckdb.DuckDBPyConnection | None = None,
) -> pd.DataFrame:
    owns_connection = connection is None
    connection = connection or connect_database()
    safe_name = table_name.replace("'", "''")
    try:
        return connection.execute(f"PRAGMA table_info('{safe_name}')").df()
    finally:
        if owns_connection:
            connection.close()


def query_dataframe(
    sql: str,
    parameters: Sequence[Any] | dict[str, Any] | None = None,
    connection: duckdb.DuckDBPyConnection | None = None,
) -> pd.DataFrame:
    owns_connection = connection is None
    connection = connection or connect_database()
    try:
        relation = connection.execute(sql, parameters) if parameters is not None else connection.execute(sql)
        return relation.df()
    finally:
        if owns_connection:
            connection.close()


def execute_sql_file(
    path: str | Path,
    connection: duckdb.DuckDBPyConnection | None = None,
) -> pd.DataFrame:
    sql = Path(path).read_text(encoding="utf-8")
    return query_dataframe(sql, connection=connection)
