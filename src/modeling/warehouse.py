"""Load staging partitions into DuckDB and maintain the star schema.

Idempotency:
* staging & fact rows of the processed months are deleted before they are inserted again;
* dimensions keep their surrogate keys (new natural keys get max(key)+n), attributes are
  overwritten (SCD type 1) -> re-running produces exactly the same warehouse.
"""

from __future__ import annotations

from datetime import datetime, timezone

from src.common import state
from src.common.config import get_settings
from src.common.db import connect, run_sql_file
from src.common.io import partition_path
from src.common.logging_utils import get_logger
from src.validation.run import record_dq, record_layer_count

log = get_logger("warehouse")
SOURCE = "online_retail"

REGION = {
    "United Kingdom": "United Kingdom",
    "Channel Islands": "United Kingdom",
    "Ireland": "Western Europe",
    "France": "Western Europe",
    "Germany": "Western Europe",
    "Netherlands": "Western Europe",
    "Belgium": "Western Europe",
    "Switzerland": "Western Europe",
    "Austria": "Western Europe",
    "Denmark": "Northern Europe",
    "Sweden": "Northern Europe",
    "Norway": "Northern Europe",
    "Finland": "Northern Europe",
    "Iceland": "Northern Europe",
    "Lithuania": "Northern Europe",
    "Spain": "Southern Europe",
    "Portugal": "Southern Europe",
    "Italy": "Southern Europe",
    "Greece": "Southern Europe",
    "Malta": "Southern Europe",
    "Cyprus": "Southern Europe",
    "Poland": "Eastern Europe",
    "Czech Republic": "Eastern Europe",
    "Israel": "Middle East",
    "Lebanon": "Middle East",
    "Bahrain": "Middle East",
    "Saudi Arabia": "Middle East",
    "United Arab Emirates": "Middle East",
    "Japan": "Asia-Pacific",
    "Australia": "Asia-Pacific",
    "Singapore": "Asia-Pacific",
    "Hong Kong": "Asia-Pacific",
    "South Korea": "Asia-Pacific",
    "Thailand": "Asia-Pacific",
    "United States": "Americas",
    "Canada": "Americas",
    "Brazil": "Americas",
    "Bermuda": "Americas",
    "West Indies": "Americas",
    "South Africa": "Africa",
    "Nigeria": "Africa",
}


def ensure_schema() -> None:
    with connect() as con:
        run_sql_file(con, "00_audit.sql")
        run_sql_file(con, "01_star_schema.sql")


def load_staging(con, months: list[str]) -> int:
    s = get_settings()
    files = [str(partition_path(s.staging_dir / SOURCE, m)) for m in months]
    con.execute("DELETE FROM staging.stg_sales WHERE list_contains(?, invoice_month)", [months])
    con.execute(
        "INSERT INTO staging.stg_sales BY NAME SELECT * EXCLUDE (_dq_warnings), "
        "CAST(_dq_warnings AS VARCHAR) AS _dq_warnings FROM read_parquet(?)",
        [files],
    )
    return con.execute(
        "SELECT count(*) FROM staging.stg_sales WHERE list_contains(?, invoice_month)", [months]
    ).fetchone()[0]


def build_dim_date(con) -> None:
    con.execute("DELETE FROM dw.dim_date")
    con.execute(
        """
        INSERT INTO dw.dim_date
        SELECT CAST(strftime(d, '%Y%m%d') AS INTEGER), d::DATE, year(d), quarter(d), month(d),
               monthname(d), strftime(d, '%Y-%m'), day(d), isodow(d), dayname(d), weekofyear(d),
               isodow(d) >= 6
        FROM range(DATE '2009-12-01', DATE '2012-01-01', INTERVAL 1 DAY) t(d)
        """
    )


def upsert_dimensions(con) -> dict:
    con.execute("CREATE OR REPLACE TEMP TABLE region_map(country_name VARCHAR, region VARCHAR)")
    con.executemany("INSERT INTO region_map VALUES (?, ?)", list(REGION.items()))

    # ---- dim_country -------------------------------------------------------------
    con.execute(
        """
        INSERT INTO dw.dim_country
        SELECT (SELECT coalesce(max(country_key), 0) FROM dw.dim_country)
                   + row_number() OVER (ORDER BY s.country),
               s.country, coalesce(r.region, 'Other / Unknown'), s.country = 'United Kingdom'
        FROM (SELECT DISTINCT country FROM staging.stg_sales) s
        LEFT JOIN region_map r ON r.country_name = s.country
        WHERE s.country NOT IN (SELECT country_name FROM dw.dim_country)
        """
    )
    con.execute(
        """
        UPDATE dw.dim_country d SET region = coalesce(r.region, 'Other / Unknown')
        FROM (SELECT d2.country_name, r2.region FROM dw.dim_country d2
              LEFT JOIN region_map r2 USING (country_name)) r
        WHERE d.country_name = r.country_name
        """
    )

    # ---- dim_product (SCD1: most frequent description, service/merchandise type) -------
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE src_product AS
        WITH descs AS (
            SELECT stock_code, description, count(*) AS n FROM staging.stg_sales
            WHERE description IS NOT NULL GROUP BY 1, 2
            QUALIFY row_number() OVER (PARTITION BY stock_code ORDER BY n DESC, description) = 1
        )
        SELECT s.stock_code, any_value(d.description) AS description,
               CASE WHEN bool_or(s.is_non_product) THEN 'service' ELSE 'merchandise' END AS product_type,
               min(s.invoice_date) AS first_sold, max(s.invoice_date) AS last_sold
        FROM staging.stg_sales s LEFT JOIN descs d USING (stock_code)
        GROUP BY s.stock_code
        """
    )
    con.execute(
        """
        INSERT INTO dw.dim_product
        SELECT (SELECT coalesce(max(product_key), 0) FROM dw.dim_product)
                   + row_number() OVER (ORDER BY stock_code),
               stock_code, description, product_type, first_sold, last_sold
        FROM src_product WHERE stock_code NOT IN (SELECT stock_code FROM dw.dim_product)
        """
    )
    con.execute(
        """
        UPDATE dw.dim_product d SET description = s.description, product_type = s.product_type,
               first_sold_date = s.first_sold, last_sold_date = s.last_sold
        FROM src_product s WHERE d.stock_code = s.stock_code
        """
    )

    # ---- dim_customer (key 0 = guest) ----------------------------------------------
    con.execute(
        """
        INSERT INTO dw.dim_customer
        SELECT 0, NULL, 'Unknown', NULL, NULL, TRUE
        WHERE NOT EXISTS (SELECT 1 FROM dw.dim_customer WHERE customer_key = 0)
        """
    )
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE src_customer AS
        WITH home AS (
            SELECT customer_id, country, count(*) AS n FROM staging.stg_sales
            WHERE customer_id IS NOT NULL GROUP BY 1, 2
            QUALIFY row_number() OVER (PARTITION BY customer_id ORDER BY n DESC, country) = 1
        )
        SELECT s.customer_id, any_value(h.country) AS home_country,
               min(s.invoice_date) AS first_purchase, max(s.invoice_date) AS last_purchase
        FROM staging.stg_sales s JOIN home h USING (customer_id)
        GROUP BY s.customer_id
        """
    )
    con.execute(
        """
        INSERT INTO dw.dim_customer
        SELECT (SELECT coalesce(max(customer_key), 0) FROM dw.dim_customer)
                   + row_number() OVER (ORDER BY customer_id),
               customer_id, home_country, first_purchase, last_purchase, FALSE
        FROM src_customer WHERE customer_id NOT IN
             (SELECT customer_id FROM dw.dim_customer WHERE customer_id IS NOT NULL)
        """
    )
    con.execute(
        """
        UPDATE dw.dim_customer d SET home_country = s.home_country,
               first_purchase_date = s.first_purchase, last_purchase_date = s.last_purchase
        FROM src_customer s WHERE d.customer_id = s.customer_id
        """
    )
    build_dim_date(con)
    return {
        t: con.execute(f"SELECT count(*) FROM dw.{t}").fetchone()[0]
        for t in ("dim_date", "dim_country", "dim_product", "dim_customer")
    }


def load_fact(con, months: list[str]) -> int:
    con.execute("DELETE FROM dw.fact_sales WHERE list_contains(?, invoice_month)", [months])
    con.execute(
        """
        INSERT INTO dw.fact_sales
        SELECT s._source_file || ':' || s._source_row,
               s.invoice_no,
               CAST(strftime(s.invoice_date, '%Y%m%d') AS INTEGER),
               coalesce(c.customer_key, 0), p.product_key, co.country_key,
               s.invoice_ts, s.invoice_hour, s.quantity, s.unit_price, s.amount_gbp,
               s.amount_usd, s.amount_eur, s.fx_gbp_usd, s.fx_gbp_eur,
               s.is_cancellation, s.is_non_product, s.is_outlier, s.invoice_month,
               s._batch_id, ?
        FROM staging.stg_sales s
        LEFT JOIN dw.dim_customer c ON c.customer_id = s.customer_id
        JOIN dw.dim_product p ON p.stock_code = s.stock_code
        JOIN dw.dim_country co ON co.country_name = s.country
        WHERE list_contains(?, s.invoice_month)
        """,
        [datetime.now(timezone.utc).replace(tzinfo=None), months],
    )
    return con.execute("SELECT count(*) FROM dw.fact_sales WHERE list_contains(?, invoice_month)", [months]).fetchone()[
        0
    ]


def load_warehouse(run_id: str, months: list[str]) -> dict:
    ensure_schema()
    with connect() as con:
        staged = load_staging(con, months) if months else 0
        dims = upsert_dimensions(con)
        loaded = load_fact(con, months) if months else 0
        per_month = (
            con.execute(
                "SELECT invoice_month, count(*) FROM dw.fact_sales WHERE list_contains(?, invoice_month) GROUP BY 1",
                [months],
            ).fetchall()
            if months
            else []
        )
    for m, n in per_month:
        record_layer_count(run_id, m, "fact", n)
    if months:
        state.set_watermark(SOURCE, "loaded_until", max(months))
    log.info("warehouse load: staged=%d fact=%d dims=%s", staged, loaded, dims)
    return {"months": months, "staged_rows": staged, "fact_rows_loaded": loaded, **dims}


def build_marts(run_id: str) -> dict:
    """Build dw.v_sales and the mart.* tables with dbt (see dbt/), including dbt tests."""
    from src.modeling.dbt_runner import run_dbt_build

    summary = run_dbt_build(run_id)  # dbt holds the DuckDB write lock while it runs
    with connect(read_only=True) as con:
        summary.update(
            {
                t: con.execute(f"SELECT count(*) FROM mart.{t}").fetchone()[0]
                for t in ("monthly_sales", "country_sales", "product_sales")
            }
        )
    return summary


# --------------------------------------------------------------------------- post-load tests
WAREHOUSE_CHECKS = {
    "fact_pk_unique": "SELECT count(*) - count(DISTINCT sales_line_id) FROM dw.fact_sales",
    "fk_customer": "SELECT count(*) FROM dw.fact_sales f ANTI JOIN dw.dim_customer d USING (customer_key)",
    "fk_product": "SELECT count(*) FROM dw.fact_sales f ANTI JOIN dw.dim_product d USING (product_key)",
    "fk_country": "SELECT count(*) FROM dw.fact_sales f ANTI JOIN dw.dim_country d USING (country_key)",
    "fk_date": "SELECT count(*) FROM dw.fact_sales f ANTI JOIN dw.dim_date d USING (date_key)",
    "amount_consistency": "SELECT count(*) FROM dw.fact_sales "
    "WHERE abs(amount_gbp - round(quantity * unit_price_gbp, 2)) > 0.011",
    "fx_coverage": "SELECT count(*) FROM dw.fact_sales WHERE amount_usd IS NULL OR amount_eur IS NULL",
    "staging_fact_reconciliation": "SELECT abs((SELECT count(*) FROM staging.stg_sales) "
    "- (SELECT count(*) FROM dw.fact_sales))",
    "no_month_gaps": """
        WITH m AS (SELECT DISTINCT strptime(invoice_month, '%Y-%m') AS d FROM dw.fact_sales)
        SELECT count(*) FROM m WHERE d > (SELECT min(d) FROM m)
          AND d - INTERVAL 1 MONTH NOT IN (SELECT d FROM m)""",
    "dim_product_unique_code": "SELECT count(*) - count(DISTINCT stock_code) FROM dw.dim_product",
    "dim_customer_unique_id": "SELECT count(customer_id) - count(DISTINCT customer_id) FROM dw.dim_customer",
    "cancellation_sign": "SELECT count(*) FROM dw.fact_sales WHERE is_cancellation AND quantity > 0",
}


class WarehouseCheckError(Exception):
    pass


def run_warehouse_checks(run_id: str) -> dict:
    from src.validation.contract import RuleResult

    with connect() as con:
        total = con.execute("SELECT count(*) FROM dw.fact_sales").fetchone()[0]
        results = {name: int(con.execute(sql).fetchone()[0]) for name, sql in WAREHOUSE_CHECKS.items()}
    record_dq(run_id, "warehouse", "all", [RuleResult(n, "error", v, total) for n, v in results.items()])
    failed = {k: v for k, v in results.items() if v}
    if failed:
        raise WarehouseCheckError(f"warehouse checks failed: {failed}")
    return {"checks": len(results), "failed": 0, "fact_rows": total}
