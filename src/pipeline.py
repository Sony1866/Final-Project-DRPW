"""Pipeline steps (shared by the Airflow DAG and the command line runner).

Each step is wrapped with :func:`tracked` (audit trail + alert on failure) and is safe to
re-run. Usage::

    python -m src.pipeline run                     # whole pipeline, all available months
    python -m src.pipeline run --until 2010-12     # incremental: only up to a month
    python -m src.pipeline run --full-refresh      # rebuild every layer from the landing file
    python -m src.pipeline step validate           # a single step
"""

from __future__ import annotations

import argparse
import shutil
import sys
import uuid
from datetime import datetime, timedelta, timezone

from src.common import state
from src.common.audit import tracked
from src.common.config import get_settings
from src.common.logging_utils import get_logger

log = get_logger("pipeline")
SOURCE = "online_retail"


@tracked("ingest_retail")
def step_ingest_retail(run_id: str, until_month: str | None = None, force_download: bool = False) -> dict:
    from src.ingestion.retail_source import ingest_retail

    return ingest_retail(run_id, until_month=until_month, force_download=force_download)


@tracked("ingest_fx")
def step_ingest_fx(run_id: str) -> dict:
    from src.ingestion.fx_api import ingest_fx

    return ingest_fx(run_id)


@tracked("validate")
def step_validate(run_id: str) -> dict:
    from src.validation.run import validate_pending

    return validate_pending(run_id)


@tracked("transform")
def step_transform(run_id: str) -> dict:
    from src.transformation.clean import transform_months
    from src.validation.run import pending_months

    return transform_months(run_id, pending_months())


@tracked("load_warehouse")
def step_load_warehouse(run_id: str) -> dict:
    from src.modeling.warehouse import load_warehouse
    from src.validation.run import pending_months

    return load_warehouse(run_id, pending_months())


@tracked("warehouse_checks")
def step_warehouse_checks(run_id: str) -> dict:
    from src.modeling.warehouse import run_warehouse_checks

    return run_warehouse_checks(run_id)


@tracked("build_marts")
def step_build_marts(run_id: str) -> dict:
    from src.modeling.warehouse import build_marts

    return build_marts(run_id)


@tracked("segmentation")
def step_segmentation(run_id: str) -> dict:
    from src.analytics.segmentation import run_segmentation

    return run_segmentation(run_id)


@tracked("eda_report")
def step_eda(run_id: str) -> dict:
    from src.analytics.eda import run_eda

    return run_eda(run_id)


@tracked("health_report")
def step_health(run_id: str) -> dict:
    from src.monitoring.health import build_health_report

    return build_health_report(run_id)


STEPS = {
    "ingest_retail": step_ingest_retail,
    "ingest_fx": step_ingest_fx,
    "validate": step_validate,
    "transform": step_transform,
    "load_warehouse": step_load_warehouse,
    "warehouse_checks": step_warehouse_checks,
    "build_marts": step_build_marts,
    "segmentation": step_segmentation,
    "eda_report": step_eda,
    "health_report": step_health,
}


def full_refresh() -> None:
    """Drop every derived layer (landing file is kept) so the next run rebuilds everything."""
    s = get_settings()
    for d in (s.raw_dir, s.validated_dir, s.quarantine_dir, s.staging_dir):
        shutil.rmtree(d, ignore_errors=True)
    if s.warehouse_path.exists():
        s.warehouse_path.unlink()
    state.reset_source(SOURCE)
    state.reset_source("fx_rates")
    s.ensure_dirs()
    log.warning("full refresh: derived layers, warehouse and watermarks removed")


def rewind(from_month: str) -> None:
    """Recovery helper: the next run re-ingests (overwrites) and reloads months >= from_month."""
    prev = (datetime.strptime(from_month + "-01", "%Y-%m-%d").replace(day=1) - timedelta(days=1)).strftime("%Y-%m")
    for key in ("ingested_until", "loaded_until"):
        current = state.get_watermark(SOURCE, key)
        if current and current >= from_month:
            state.set_watermark(SOURCE, key, prev)
    log.warning("watermarks rewound to %s: months >= %s will be re-ingested and reloaded", prev, from_month)


def new_run_id() -> str:
    return f"manual__{datetime.now(timezone.utc):%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"


def run_all(until_month: str | None = None, force_download: bool = False, run_id: str | None = None) -> str:
    run_id = run_id or new_run_id()
    log.info("pipeline run %s started", run_id)
    step_ingest_retail(run_id, until_month=until_month, force_download=force_download)
    step_ingest_fx(run_id)
    for name in (
        "validate",
        "transform",
        "load_warehouse",
        "warehouse_checks",
        "build_marts",
        "segmentation",
        "eda_report",
        "health_report",
    ):
        STEPS[name](run_id)
    log.info("pipeline run %s finished successfully", run_id)
    return run_id


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m src.pipeline")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run the whole pipeline")
    r.add_argument("--until", help="ingest invoice months up to YYYY-MM (incremental demo)")
    r.add_argument("--full-refresh", action="store_true")
    r.add_argument("--force-download", action="store_true")
    st = sub.add_parser("step", help="run one step")
    st.add_argument("name", choices=list(STEPS))
    st.add_argument("--run-id")
    sub.add_parser("status", help="print watermarks")
    ri = sub.add_parser("reingest", help="rewind watermarks so months >= FROM are re-ingested from landing")
    ri.add_argument("from_month", help="YYYY-MM")
    args = p.parse_args(argv)

    if args.cmd == "run":
        if args.full_refresh:
            full_refresh()
        try:
            run_all(until_month=args.until, force_download=args.force_download)
        except Exception as exc:  # alert already sent by @tracked
            log.error("pipeline failed: %s", exc)
            return 1
    elif args.cmd == "step":
        STEPS[args.name](args.run_id or new_run_id())
    elif args.cmd == "reingest":
        rewind(args.from_month)
    elif args.cmd == "status":
        import json

        print(json.dumps(state.load_state(), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
