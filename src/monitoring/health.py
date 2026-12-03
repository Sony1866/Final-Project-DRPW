"""Pipeline health monitoring.

Builds ``reports/pipeline_health.md`` + ``.json`` from the audit tables:
* last run status per task, durations and failures (last 7 days of runs);
* data-quality pass rates per rule;
* layer row counts & reconciliation (raw = validated + quarantine; staging = validated - dups);
* volume anomaly check: monthly fact volume vs. trailing 6-month median;
* freshness: hours since the last successful load.
Anomalies raise a WARNING alert (they do not stop the pipeline).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pandas as pd

from src.common.alerting import send_alert
from src.common.config import get_settings
from src.common.db import connect
from src.common.logging_utils import get_logger

log = get_logger("monitoring")
FRESHNESS_SLA_HOURS = 26  # daily schedule + 2h grace


def volume_anomalies(fact_counts: pd.DataFrame, low: float = 0.3, high: float = 3.0, window: int = 6) -> pd.DataFrame:
    """Flag months whose row volume is < low x or > high x the trailing median of the previous
    ``window`` months. Ratio bounds are wide enough to tolerate the strong Q4 seasonality
    (Nov is ~2x a normal month) but catch truncated or duplicated loads."""
    v = fact_counts["rows"].astype(float)
    baseline = v.shift(1).rolling(window, min_periods=3).median()
    ratio = (v / baseline).round(3)
    out = fact_counts.assign(baseline=baseline, ratio=ratio)
    return out[(ratio < low) | (ratio > high)]


def reconciliation(counts: pd.DataFrame) -> pd.DataFrame:
    """Per month, using the latest run that processed it: raw == validated + quarantine and
    staging == validated - duplicates_removed and fact == staging."""
    if counts.empty:
        return pd.DataFrame()
    latest = counts.sort_values("recorded_at").groupby(["invoice_month", "layer"]).tail(1)
    p = latest.pivot_table(index="invoice_month", columns="layer", values="row_count", aggfunc="last")
    for c in ("raw", "validated", "quarantine", "staging", "duplicates_removed", "fact"):
        if c not in p:
            p[c] = 0
    p = p.fillna(0).astype("int64")
    p["raw_balanced"] = p["raw"] == p["validated"] + p["quarantine"]
    p["staging_balanced"] = p["staging"] == p["validated"] - p["duplicates_removed"]
    p["fact_balanced"] = p["fact"] == p["staging"]
    return p.reset_index()


def build_health_report(run_id: str) -> dict:
    s = get_settings()
    with connect() as con:
        tasks = con.execute("SELECT * FROM audit.task_runs ORDER BY started_at DESC LIMIT 500").df()
        dq = con.execute(
            # latest result per (layer, batch); a JOIN instead of a row-value IN keeps DuckDB 1.x compatible
            """SELECT d.layer, d.rule, d.severity, sum(d.failed) AS failed, sum(d.total) AS total
               FROM audit.dq_results d
               JOIN (SELECT layer, batch, max(checked_at) AS checked_at
                     FROM audit.dq_results GROUP BY 1, 2) l USING (layer, batch, checked_at)
               GROUP BY 1, 2, 3 ORDER BY 1, 2"""
        ).df()
        counts = con.execute("SELECT * FROM audit.layer_counts").df()
        fact_counts = con.execute(
            "SELECT invoice_month, count(*) AS rows FROM dw.fact_sales GROUP BY 1 ORDER BY 1"
        ).df()
        last_load = con.execute(
            "SELECT max(ended_at) FROM audit.task_runs WHERE task='load_warehouse' AND status='success'"
        ).fetchone()[0]

    dq["pass_rate"] = 1 - dq["failed"] / dq["total"].where(dq["total"] > 0, 1)
    recon = reconciliation(counts)
    anomalies = volume_anomalies(fact_counts)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    freshness_h = round((now - last_load).total_seconds() / 3600, 2) if last_load is not None else None

    runs = (
        tasks.groupby("run_id")
        .agg(
            started=("started_at", "min"),
            ended=("ended_at", "max"),
            tasks=("task", "count"),
            failed=("status", lambda x: int((x == "failed").sum())),
        )
        .sort_values("started", ascending=False)
        .reset_index()
    )
    runs["status"] = runs["failed"].map(lambda f: "failed" if f else "success")

    unbalanced = (
        recon[~(recon["raw_balanced"] & recon["staging_balanced"] & recon["fact_balanced"])] if len(recon) else recon
    )
    issues = []
    if len(unbalanced):
        issues.append(f"{len(unbalanced)} month(s) not reconciled across layers")
    if len(anomalies):
        issues.append(f"volume anomaly in {anomalies['invoice_month'].tolist()}")
    if freshness_h is not None and freshness_h > FRESHNESS_SLA_HOURS:
        issues.append(f"warehouse stale: {freshness_h}h since last load")
    if issues:
        send_alert("WARNING", "Pipeline health check found issues", {"run_id": run_id, "issues": issues})

    report = {
        "generated_at": now.isoformat(timespec="seconds"),
        "run_id": run_id,
        "status": "degraded" if issues else "healthy",
        "issues": issues,
        "freshness_hours": freshness_h,
        "runs": json.loads(runs.head(15).to_json(orient="records", date_format="iso")),
        "task_durations_last_success": json.loads(
            tasks[tasks["status"] == "success"].groupby("task")["duration_s"].first().round(2).to_json()
        ),
        "failures": json.loads(
            tasks[tasks["status"] == "failed"][["run_id", "task", "started_at", "error"]]
            .head(20)
            .to_json(orient="records", date_format="iso")
        ),
        "dq": json.loads(dq.round(6).to_json(orient="records")),
        "reconciliation_ok": bool(len(unbalanced) == 0),
        "months_loaded": int(len(fact_counts)),
        "fact_rows": int(fact_counts["rows"].sum()) if len(fact_counts) else 0,
        "volume_anomalies": json.loads(anomalies.to_json(orient="records")),
    }
    (s.reports_dir / "pipeline_health.json").write_text(json.dumps(report, indent=2, default=str))
    (s.reports_dir / "pipeline_health.md").write_text(_markdown(report, recon))
    log.info("health: %s %s", report["status"], issues)
    return {"status": report["status"], "issues": issues, "fact_rows": report["fact_rows"]}


def _markdown(r: dict, recon: pd.DataFrame) -> str:
    lines = [
        "# Pipeline Health Report",
        "",
        f"- Generated: {r['generated_at']} UTC (run `{r['run_id']}`)",
        f"- Status: **{r['status'].upper()}**" + (f" – {'; '.join(r['issues'])}" if r["issues"] else ""),
        f"- Freshness: {r['freshness_hours']} h since last successful load (SLA {FRESHNESS_SLA_HOURS} h)",
        f"- Warehouse: {r['fact_rows']:,} fact rows in {r['months_loaded']} monthly partitions; "
        f"layer reconciliation {'OK' if r['reconciliation_ok'] else 'FAILED'}",
        "",
        "## Recent runs",
        "",
        "| run_id | started | tasks | failed | status |",
        "|---|---|---|---|---|",
    ]
    for run in r["runs"]:
        lines.append(
            f"| {run['run_id']} | {run['started'][:19]} | {run['tasks']} | {run['failed']} | {run['status']} |"
        )
    lines += ["", "## Task duration (last success, seconds)", "", "| task | seconds |", "|---|---|"]
    lines += [f"| {k} | {v} |" for k, v in r["task_durations_last_success"].items()]
    lines += ["", "## Failures (most recent first)", ""]
    lines += [f"- `{f['run_id']}` **{f['task']}**: {f['error']}" for f in r["failures"]] or ["- none"]
    lines += [
        "",
        "## Data-quality rules",
        "",
        "| layer | rule | severity | failed | pass rate |",
        "|---|---|---|---|---|",
    ]
    lines += [
        f"| {d['layer']} | {d['rule']} | {d['severity']} | {int(d['failed']):,} | {d['pass_rate']:.4%} |"
        for d in r["dq"]
    ]
    if len(recon):
        lines += [
            "",
            "## Layer reconciliation per month",
            "",
            "| month | raw | quarantine | validated | dups removed | staging | fact | balanced |",
            "|---|---|---|---|---|---|---|---|",
        ]
        for _, x in recon.iterrows():
            ok = x["raw_balanced"] and x["staging_balanced"] and x["fact_balanced"]
            lines.append(
                f"| {x['invoice_month']} | {x['raw']:,} | {x['quarantine']:,} | {x['validated']:,} | "
                f"{x['duplicates_removed']:,} | {x['staging']:,} | {x['fact']:,} | {'yes' if ok else 'NO'} |"
            )
    return "\n".join(lines) + "\n"
