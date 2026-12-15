"""Run the dbt project (``dbt/``) that builds the analytical layer on top of the star schema.

``dbt build`` runs, in dependency order: the tests on the ``dw`` sources, the ``dw.v_sales``
view, the ``mart.*`` tables and the tests on every model (schema + singular tests).
A failing test stops the build of the models downstream of it and makes this step fail.

dbt is called as a separate process (``DBT_BIN``, default ``dbt`` on PATH): in the Docker
image it lives in its own virtualenv so its dependencies never clash with Airflow's.
Every test result is written to ``audit.dq_results`` (layer ``dbt``) like the other
quality checks, so dbt tests show up in the health report and are traceable to a run.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

from src.common.config import get_settings
from src.common.logging_utils import get_logger

log = get_logger("dbt")
DBT_PROJECT_DIR = Path(__file__).resolve().parents[2] / "dbt"


class DbtBuildError(Exception):
    pass


def _dbt_command() -> list[str]:
    explicit = os.environ.get("DBT_BIN")
    if explicit:
        return [explicit]
    found = shutil.which("dbt")
    if not found:
        raise DbtBuildError("dbt executable not found: install dbt-duckdb or set DBT_BIN")
    return [found]


def run_dbt_build(run_id: str) -> dict:
    s = get_settings()
    work = s.data_dir / "dbt"
    target, logs = work / "target", work / "logs"
    env = {
        **os.environ,
        "WAREHOUSE_PATH": str(s.warehouse_path),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    cmd = [
        *_dbt_command(),
        "build",
        "--project-dir", str(DBT_PROJECT_DIR),
        "--profiles-dir", str(DBT_PROJECT_DIR),
        "--target-path", str(target),
        "--log-path", str(logs),
        "--no-use-colors",
    ]  # fmt: skip
    log.info("running: %s", " ".join(cmd))
    proc = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=1800)
    for line in proc.stdout.splitlines():
        if line.strip():
            log.info("dbt | %s", line.rstrip())

    results_file = target / "run_results.json"
    if not results_file.exists():
        raise DbtBuildError(f"dbt did not produce run_results.json (exit {proc.returncode}): {proc.stderr[-2000:]}")
    results = json.loads(results_file.read_text())["results"]
    summary = _record_results(run_id, results)
    if proc.returncode != 0:
        failed = [r["unique_id"] for r in results if r["status"] in ("error", "fail")]
        raise DbtBuildError(f"dbt build failed (exit {proc.returncode}): {failed}")
    return summary


def _record_results(run_id: str, results: list[dict]) -> dict:
    from src.validation.contract import RuleResult
    from src.validation.run import record_dq

    tests = [r for r in results if r["unique_id"].startswith("test.")]
    models = [r for r in results if r["unique_id"].startswith("model.")]
    rule_results = [
        RuleResult(
            rule=r["unique_id"].split(".")[2],
            severity="error",
            failed=int(r.get("failures") or (0 if r["status"] == "pass" else 1)),
            total=1,
        )
        for r in tests
        if r["status"] != "skipped"  # not executed because an upstream node failed
    ]
    if rule_results:
        record_dq(run_id, "dbt", "all", rule_results)
    status = {}
    for r in results:
        status[r["status"]] = status.get(r["status"], 0) + 1
    log.info("dbt build: %d models, %d tests, status %s", len(models), len(tests), status)
    return {"dbt_models": len(models), "dbt_tests": len(tests), "dbt_status": status}
