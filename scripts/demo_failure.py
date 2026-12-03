"""Failure-and-recovery demonstration (safe: only touches a raw partition that can be
re-created from the landing file).

Scenario: the upstream system delivers the November-2011 batch with a schema change
(column ``Price`` missing). Expected behaviour:
  1. the validate task rejects the batch (SchemaContractError) -> run fails;
  2. an ERROR alert is written to logs/alerts.jsonl (and the webhook, if configured) and
     the failure is recorded in audit.task_runs;
  3. the warehouse is untouched (no partial load; ``loaded_until`` does not move);
  4. recovery: re-ingest the months from the (fixed) source and re-run -> success, with
     exactly the same number of fact rows as before (no duplicates).

Run:  python scripts/demo_failure.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common import state  # noqa: E402
from src.common.config import get_settings  # noqa: E402
from src.common.db import connect  # noqa: E402
from src.common.io import read_partition, write_partition  # noqa: E402
from src.pipeline import rewind, run_all  # noqa: E402

MONTH = "2011-11"


def fact_rows() -> int:
    with connect(read_only=True) as con:
        return con.execute("SELECT count(*) FROM dw.fact_sales").fetchone()[0]


def banner(text: str) -> None:
    print("\n" + "=" * 90 + f"\n{text}\n" + "=" * 90, flush=True)


def main() -> None:
    s = get_settings()
    alerts_file = s.logs_dir / "alerts.jsonl"
    n_alerts = len(alerts_file.read_text().splitlines()) if alerts_file.exists() else 0
    before = fact_rows()
    banner(f"STEP 0  warehouse before: {before:,} fact rows, watermarks={state.load_state()['online_retail']}")

    banner(f"STEP 1  inject schema drift: drop column 'Price' from raw partition {MONTH}")
    raw_base = s.raw_dir / "online_retail"
    write_partition(read_partition(raw_base, MONTH).drop(columns=["Price"]), raw_base, MONTH)
    state.set_watermark("online_retail", "loaded_until", "2011-10")  # batch arrives as 'new'

    banner("STEP 2  run the pipeline -> must fail in 'validate'")
    try:
        run_all(run_id="demo_failure_run")
        raise SystemExit("unexpected: pipeline did not fail")
    except Exception as exc:
        print(f"pipeline failed as expected: {type(exc).__name__}: {exc}")

    banner("STEP 3  detection: alert + audit trail + warehouse untouched")
    new_alerts = alerts_file.read_text().splitlines()[n_alerts:]
    for a in new_alerts:
        a = json.loads(a)
        print(f"ALERT [{a['level']}] {a['title']} :: {a['details'].get('error')}")
    with connect(read_only=True) as con:
        for row in con.execute(
            "SELECT task, status, error FROM audit.task_runs WHERE run_id='demo_failure_run' ORDER BY started_at"
        ).fetchall():
            print("audit.task_runs:", row)
    after_fail = fact_rows()
    print(
        f"fact rows after failed run: {after_fail:,} (unchanged: {after_fail == before}); "
        f"loaded_until={state.get_watermark('online_retail', 'loaded_until')}"
    )

    banner(f"STEP 4  recovery: re-ingest months >= {MONTH} from landing and re-run")
    rewind(MONTH)
    run_all(run_id="demo_recovery_run")
    after = fact_rows()
    print(f"fact rows after recovery: {after:,} (identical to before: {after == before})")
    print(f"watermarks: {state.load_state()['online_retail']}")
    assert after == before, "recovery changed the row count"
    banner("DEMO OK: failure detected, alerted, isolated and recovered idempotently")


if __name__ == "__main__":
    main()
