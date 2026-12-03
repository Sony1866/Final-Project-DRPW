"""Validation step: raw partitions -> validated + quarantine partitions."""

from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd

from src.common import state
from src.common.config import get_settings
from src.common.db import connect
from src.common.io import list_partitions, read_partition, write_partition
from src.common.logging_utils import get_logger
from src.validation.contract import enforce_quality_gate, load_contract, validate_frame

log = get_logger("validation")
SOURCE = "online_retail"


def pending_months() -> list[str]:
    """Raw months not yet loaded into the warehouse (``loaded_until`` watermark)."""
    loaded = state.get_watermark(SOURCE, "loaded_until")
    months = list_partitions(get_settings().raw_dir / SOURCE)
    return [m for m in months if not loaded or m > loaded]


def record_dq(run_id: str, layer: str, batch: str, results) -> None:
    from src.common.audit import ensure_audit_tables

    ensure_audit_tables()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [(run_id, now, layer, batch, r.rule, r.severity, r.failed, r.total, r.pass_rate) for r in results]
    with connect() as con:
        con.execute("DELETE FROM audit.dq_results WHERE run_id = ? AND layer = ? AND batch = ?", [run_id, layer, batch])
        con.executemany("INSERT INTO audit.dq_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)


def record_layer_count(run_id: str, month: str, layer: str, rows: int) -> None:
    from src.common.audit import ensure_audit_tables

    ensure_audit_tables()
    with connect() as con:
        con.execute(
            "DELETE FROM audit.layer_counts WHERE run_id=? AND invoice_month=? AND layer=?", [run_id, month, layer]
        )
        con.execute(
            "INSERT INTO audit.layer_counts VALUES (?, ?, ?, ?, ?)",
            [run_id, month, layer, rows, datetime.now(timezone.utc).replace(tzinfo=None)],
        )


def validate_pending(run_id: str) -> dict:
    s = get_settings()
    contract = load_contract(s.contract_path)
    months = pending_months()
    totals = {"months": months, "rows_in": 0, "rows_valid": 0, "rows_quarantined": 0}
    reasons: dict[str, int] = {}
    for month in months:
        raw = read_partition(s.raw_dir / SOURCE, month)
        result = validate_frame(raw, contract)
        # results are persisted BEFORE the gate so a failing batch is still inspectable
        result.quarantine["_quarantined_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        result.quarantine["_run_id"] = run_id
        write_partition(result.quarantine, s.quarantine_dir / SOURCE, month)
        record_dq(run_id, "validated", month, result.rule_results)
        record_layer_count(run_id, month, "raw", len(raw))
        record_layer_count(run_id, month, "quarantine", len(result.quarantine))
        enforce_quality_gate(result, contract, month)
        write_partition(result.valid, s.validated_dir / SOURCE, month)
        record_layer_count(run_id, month, "validated", len(result.valid))

        totals["rows_in"] += len(raw)
        totals["rows_valid"] += len(result.valid)
        totals["rows_quarantined"] += len(result.quarantine)
        if len(result.quarantine):
            for r in result.quarantine["_reject_reasons"].str.split(";").explode():
                reasons[r] = reasons.get(r, 0) + 1
        log.info(
            "validated %s: %d valid / %d quarantined (%.2f%%)",
            month,
            len(result.valid),
            len(result.quarantine),
            100 * result.reject_rate,
        )
    totals["reject_reasons"] = dict(sorted(reasons.items(), key=lambda kv: -kv[1]))
    return totals


def load_quarantine_summary() -> pd.DataFrame:
    s = get_settings()
    base = s.quarantine_dir / SOURCE
    frames = [read_partition(base, m) for m in list_partitions(base)]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
