"""Run/task audit trail stored in the warehouse (schema ``audit``).

Every pipeline step is wrapped with :func:`tracked`, which records start/end time,
status, row metrics and error message, and fires an alert on failure. These tables are
the basis of pipeline health monitoring and of lineage (which run produced which data).
"""

from __future__ import annotations

import functools
import json
import os
import time
import traceback
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

from src.common.alerting import send_alert
from src.common.db import connect, run_sql_file
from src.common.logging_utils import get_logger

log = get_logger("audit")


def ensure_audit_tables() -> None:
    with connect() as con:
        run_sql_file(con, "00_audit.sql")


def _record(
    run_id: str,
    task: str,
    status: str,
    started: datetime,
    ended: datetime | None,
    metrics: dict[str, Any] | None,
    error: str | None,
) -> None:
    ensure_audit_tables()
    with connect() as con:
        con.execute(
            "INSERT INTO audit.task_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [
                run_id,
                task,
                status,
                started,
                ended,
                (ended - started).total_seconds() if ended else None,
                json.dumps(metrics or {}, default=str),
                error,
            ],
        )


def tracked(task_name: str) -> Callable:
    def decorator(fn: Callable[..., dict[str, Any]]) -> Callable[..., dict[str, Any]]:
        @functools.wraps(fn)
        def wrapper(run_id: str, *args, **kwargs) -> dict[str, Any]:
            started = datetime.now(timezone.utc).replace(tzinfo=None)
            t0 = time.perf_counter()
            log.info("task=%s run_id=%s started", task_name, run_id)
            try:
                metrics = fn(run_id, *args, **kwargs) or {}
            except Exception as exc:
                ended = datetime.now(timezone.utc).replace(tzinfo=None)
                err = f"{type(exc).__name__}: {exc}"
                _record(run_id, task_name, "failed", started, ended, None, err)
                # Inside Airflow, on_retry_callback / on_failure_callback owns alerting so
                # transient retries don't spam ERROR alerts and final failures aren't doubled.
                if not os.getenv("AIRFLOW_CTX_TASK_ID"):
                    send_alert(
                        "ERROR",
                        f"Pipeline task '{task_name}' failed",
                        {"run_id": run_id, "error": err, "trace": traceback.format_exc()[-1500:]},
                    )
                raise
            ended = datetime.now(timezone.utc).replace(tzinfo=None)
            _record(run_id, task_name, "success", started, ended, metrics, None)
            log.info(
                "task=%s run_id=%s success in %.1fs metrics=%s",
                task_name,
                run_id,
                time.perf_counter() - t0,
                json.dumps(metrics, default=str)[:400],
            )
            return metrics

        return wrapper

    return decorator
