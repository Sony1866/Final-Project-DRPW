"""DuckDB connection helper (analytical storage)."""

from __future__ import annotations

import time
from contextlib import contextmanager
from pathlib import Path

import duckdb

from src.common.config import get_settings

SQL_DIR = Path(__file__).resolve().parents[2] / "sql"


def _open(path: Path, read_only: bool, timeout_s: float = 120.0) -> duckdb.DuckDBPyConnection:
    """DuckDB allows one writer process at a time. Parallel Airflow tasks (e.g. the two
    ingestion tasks writing audit rows) therefore wait for the file lock with backoff."""
    deadline = time.monotonic() + timeout_s
    delay = 0.2
    while True:
        try:
            return duckdb.connect(str(path), read_only=read_only and path.exists())
        except duckdb.IOException as exc:
            if "lock" not in str(exc).lower() or time.monotonic() > deadline:
                raise
            time.sleep(delay)
            delay = min(delay * 2, 5.0)


@contextmanager
def connect(read_only: bool = False):
    path = get_settings().warehouse_path
    path.parent.mkdir(parents=True, exist_ok=True)
    con = _open(path, read_only)
    try:
        yield con
    finally:
        con.close()


def run_sql_file(con: duckdb.DuckDBPyConnection, name: str, **params: str) -> None:
    sql = (SQL_DIR / name).read_text()
    for k, v in params.items():
        sql = sql.replace("{{" + k + "}}", v)
    con.execute(sql)
