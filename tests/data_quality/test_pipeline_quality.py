"""Data-quality tests on the output of a real (sample) pipeline run.

They assert the guarantees the pipeline promises: nothing invalid reaches the warehouse,
every rejected row has a recorded reason, all layers reconcile, re-runs are idempotent and
analytics are traceable to a pipeline run."""

import duckdb
import pandas as pd
import pytest

from src.common import state
from src.common.config import get_settings
from src.common.io import list_partitions, read_partition
from src.modeling.warehouse import WAREHOUSE_CHECKS

pytestmark = pytest.mark.usefixtures("pipeline_run")


@pytest.fixture
def con(pipeline_run):
    c = duckdb.connect(str(get_settings().warehouse_path), read_only=True)
    yield c
    c.close()


def scalar(con, sql):
    return con.execute(sql).fetchone()[0]


@pytest.mark.parametrize("check", sorted(WAREHOUSE_CHECKS))
def test_warehouse_check_passes(con, check):
    assert scalar(con, WAREHOUSE_CHECKS[check]) == 0


def test_no_invalid_values_in_fact(con):
    assert scalar(con, "SELECT count(*) FROM dw.fact_sales WHERE unit_price_gbp <= 0") == 0
    assert scalar(con, "SELECT count(*) FROM dw.fact_sales WHERE quantity = 0") == 0
    assert scalar(con, "SELECT count(*) FROM dw.fact_sales WHERE NOT regexp_full_match(invoice_no, 'C?[0-9]{6}')") == 0
    assert (
        scalar(con, "SELECT count(*) FROM dw.fact_sales WHERE invoice_ts NOT BETWEEN '2009-12-01' AND '2012-01-01'")
        == 0
    )


def test_every_quarantined_row_has_a_reason():
    base = get_settings().quarantine_dir / "online_retail"
    q = pd.concat([read_partition(base, m) for m in list_partitions(base)])
    assert len(q) > 0  # the sample contains bad-debt / zero-price lines
    assert q["_reject_reasons"].fillna("").str.len().gt(0).all()
    assert q["Invoice"].str.startswith("A").sum() > 0


def test_quarantined_rows_never_reach_warehouse(con):
    base = get_settings().quarantine_dir / "online_retail"
    q = pd.concat([read_partition(base, m) for m in list_partitions(base)])
    keys = ("online_retail_II.csv:" + q["_source_row"].astype(str)).tolist()
    con.register("qkeys", pd.DataFrame({"k": keys}))
    assert scalar(con, "SELECT count(*) FROM dw.fact_sales WHERE sales_line_id IN (SELECT k FROM qkeys)") == 0


def test_layers_reconcile(con):
    rows = (
        con.execute(
            """SELECT invoice_month, layer, row_count FROM audit.layer_counts
           QUALIFY row_number() OVER (PARTITION BY invoice_month, layer ORDER BY recorded_at DESC) = 1"""
        )
        .df()
        .pivot(index="invoice_month", columns="layer", values="row_count")
        .fillna(0)
    )
    assert (rows["raw"] == rows["validated"] + rows["quarantine"]).all()
    assert (rows["staging"] == rows["validated"] - rows["duplicates_removed"]).all()
    assert (rows["fact"] == rows["staging"]).all()


def test_rerun_is_idempotent(con, pipeline_run):
    per_run = con.execute(
        "SELECT run_id, metrics->>'fact_rows' FROM audit.task_runs WHERE task='warehouse_checks' ORDER BY started_at"
    ).fetchall()
    second, third = per_run[-2][1], per_run[-1][1]
    assert second == third  # the no-op re-run did not add rows
    assert scalar(con, "SELECT count(*) FROM dw.fact_sales") == int(third)


def test_incremental_runs_loaded_disjoint_months(con):
    first = con.execute("SELECT DISTINCT _batch_id FROM dw.fact_sales WHERE invoice_month <= '2010-12'").fetchall()
    second = con.execute("SELECT DISTINCT _batch_id FROM dw.fact_sales WHERE invoice_month > '2010-12'").fetchall()
    assert first == [("test_run_1",)] and second == [("test_run_2",)]
    assert state.get_watermark("online_retail", "loaded_until") == "2011-12"


def test_segments_traceable_to_run(con):
    run_ids = {r[0] for r in con.execute("SELECT DISTINCT run_id FROM mart.customer_segments").fetchall()}
    assert run_ids == {"test_run_3"}
    assert scalar(con, "SELECT count(*) FROM audit.task_runs WHERE run_id='test_run_3' AND task='segmentation'") == 1
    # every scored customer exists in the customer dimension
    assert (
        scalar(con, "SELECT count(*) FROM mart.customer_segments s ANTI JOIN dw.dim_customer c USING (customer_id)")
        == 0
    )


def test_dq_results_recorded_for_every_month(con):
    months = {
        r[0] for r in con.execute("SELECT DISTINCT batch FROM audit.dq_results WHERE layer='validated'").fetchall()
    }
    assert len(months) == 25


def test_all_tasks_succeeded(con):
    assert scalar(con, "SELECT count(*) FROM audit.task_runs WHERE status <> 'success'") == 0
    assert scalar(con, "SELECT count(DISTINCT task) FROM audit.task_runs") == 10


def test_dbt_build_ran_and_all_tests_passed(con):
    rows = con.execute("SELECT rule, failed FROM audit.dq_results WHERE layer = 'dbt'").fetchall()
    assert len(rows) >= 40  # source, model and singular dbt tests are recorded per run
    assert [r for r in rows if r[1]] == []
    assert {"assert_marts_reconcile_with_fact", "unique_monthly_sales_year_month"} <= {r[0] for r in rows}


def test_dbt_marts_exist_and_are_not_empty(con):
    for t in ("monthly_sales", "country_sales", "product_sales"):
        assert scalar(con, f"SELECT count(*) FROM mart.{t}") > 0
    assert scalar(con, "SELECT count(*) FROM dw.v_sales") == scalar(con, "SELECT count(*) FROM dw.fact_sales")
