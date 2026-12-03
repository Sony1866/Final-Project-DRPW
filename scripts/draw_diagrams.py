"""Render docs/architecture.png, docs/dag_graph.png and docs/star_schema.png (matplotlib only)."""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

OUT = Path(__file__).resolve().parents[1] / "docs"
BLUE, BLUE_L, ORANGE_L, GREEN_L, GREY_L, VIOLET_L = "#257de0", "#e3effc", "#fde9de", "#ddf3e2", "#f1f1f1", "#ebe7fb"
INK, INK2 = "#191919", "#555555"


def box(ax, x, y, w, h, title, body="", fc=BLUE_L, ec=BLUE, fs=9):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08", fc=fc, ec=ec, lw=1.2))
    ax.text(x + w / 2, y + h - 0.17, title, ha="center", va="top", fontsize=fs, weight="bold", color=INK)
    if body:
        ax.text(x + w / 2, y + h - 0.45, body, ha="center", va="top", fontsize=fs - 1.8, color=INK2, linespacing=1.35)


def arrow(ax, a, b, label="", color="#666", rad=0.0):
    ax.add_patch(
        FancyArrowPatch(
            a, b, arrowstyle="-|>", mutation_scale=11, lw=1.2, color=color, connectionstyle=f"arc3,rad={rad}"
        )
    )
    if label:
        ax.text((a[0] + b[0]) / 2, (a[1] + b[1]) / 2 + 0.08, label, ha="center", fontsize=6.5, color=INK2)


def architecture():
    fig, ax = plt.subplots(figsize=(13, 7.2))
    ax.set_xlim(0, 13)
    ax.set_ylim(0, 7.2)
    ax.axis("off")
    ax.text(0.1, 7.0, "Architecture & data flow – Online Retail II pipeline", fontsize=13, weight="bold", va="top")

    # sources
    box(
        ax,
        0.1,
        4.6,
        2.0,
        1.5,
        "Kaggle dataset",
        "mashlyn/online-retail-ii-uci\nCSV, 1.07M lines\n(UCI #502, CC BY 4.0)",
        fc=GREY_L,
        ec="#999",
    )
    box(
        ax,
        0.1,
        2.7,
        2.0,
        1.5,
        "Frankfurter API",
        "ECB daily FX rates\nGBP→USD/EUR (JSON)\npaged by year",
        fc=GREY_L,
        ec="#999",
    )
    # ingestion
    box(
        ax,
        2.6,
        2.7,
        2.1,
        3.4,
        "Ingestion",
        "Kaggle API download\n(UCI fallback)\nSHA-256 manifest\nskip if unchanged\n\nAPI: timeout, retry,\nexp. backoff, 429\nRetry-After, rate limit\n\nwatermarks:\ningested_until,\nfx last_date",
    )
    # lake layers
    lx = 5.2
    box(ax, lx, 5.25, 2.2, 0.95, "landing/", "original CSV + manifest", fc=ORANGE_L, ec="#e07a3a")
    box(
        ax,
        lx,
        4.15,
        2.2,
        0.95,
        "raw/  (Parquet)",
        "partition invoice_month=YYYY-MM\nsource text + lineage cols",
        fc=ORANGE_L,
        ec="#e07a3a",
    )
    box(
        ax,
        lx,
        2.65,
        2.2,
        1.35,
        "validate",
        "data contract (YAML)\nschema • types • ranges\nbusiness rules • gate",
        fc=VIOLET_L,
        ec="#6a4ce2",
    )
    box(ax, lx, 1.45, 1.05, 1.0, "validated/", "typed\nParquet", fc=ORANGE_L, ec="#e07a3a", fs=8)
    box(ax, lx + 1.15, 1.45, 1.05, 1.0, "quarantine/", "rejected rows\n+ reasons", fc="#fde2e2", ec="#ec4647", fs=8)
    box(
        ax,
        lx,
        0.15,
        2.2,
        1.1,
        "transform → staging/",
        "dedup • standardise • flags\noutliers • FX as-of join",
        fc=VIOLET_L,
        ec="#6a4ce2",
    )
    # warehouse
    box(
        ax,
        7.9,
        2.0,
        2.4,
        4.1,
        "DuckDB warehouse",
        "staging.stg_sales\n\ndw (star schema)\nfact_sales\ndim_date • dim_customer\ndim_product • dim_country\n\n"
        "mart.*  monthly / country /\nproduct / customer_segments\n\naudit.*  task_runs,\ndq_results, layer_counts",
        fc=GREEN_L,
        ec="#008a17",
    )
    # analytics + monitoring
    box(ax, 10.8, 4.4, 2.1, 1.7, "Analytics", "EDA figures\nRFM + K-Means\nsegmentation\n(model + metrics)")
    box(
        ax,
        10.8,
        2.0,
        2.1,
        2.1,
        "Monitoring",
        "health report\nfreshness • volume\nreconciliation\nalerts.jsonl + webhook",
        fc="#fdf3d8",
        ec="#f2a600",
    )
    box(
        ax,
        7.9,
        0.15,
        5.0,
        1.45,
        "Orchestration & delivery",
        "Airflow DAG: daily 02:00 + manual trigger, retries,\nexp. backoff, failure callbacks  •  GitHub Actions:\n"
        "ruff → pytest → docker build/smoke → GHCR  •  Compose",
        fc=GREY_L,
        ec="#999",
    )

    arrow(ax, (2.1, 5.35), (2.6, 5.35))
    arrow(ax, (2.1, 3.45), (2.6, 3.45))
    arrow(ax, (4.7, 5.7), (5.2, 5.7))
    arrow(ax, (4.7, 4.6), (5.2, 4.6))
    arrow(ax, (lx + 1.1, 4.15), (lx + 1.1, 4.0))
    arrow(ax, (lx + 0.5, 2.65), (lx + 0.5, 2.45))
    arrow(ax, (lx + 1.7, 2.65), (lx + 1.7, 2.45))
    arrow(ax, (lx + 0.5, 1.45), (lx + 0.5, 1.25))
    arrow(ax, (4.7, 3.0), (lx, 0.7), "FX rates", rad=0.25)
    arrow(ax, (lx + 2.2, 0.7), (7.9, 2.4), rad=-0.2)
    arrow(ax, (10.3, 5.2), (10.8, 5.2))
    arrow(ax, (10.3, 3.0), (10.8, 3.0))
    fig.savefig(OUT / "architecture.png", dpi=170, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def dag():
    fig, ax = plt.subplots(figsize=(13, 2.6))
    ax.set_xlim(0, 13)
    ax.set_ylim(0, 2.6)
    ax.axis("off")
    w, h = 1.05, 0.55
    nodes = {
        "prepare": (0.1, 1.0),
        "ingest_retail": (1.35, 1.65),
        "ingest_fx": (1.35, 0.35),
        "validate": (2.6, 1.0),
        "transform": (3.75, 1.0),
        "load_warehouse": (4.9, 1.0),
        "warehouse_checks": (6.05, 1.0),
        "build_marts": (7.2, 1.0),
        "segmentation": (8.35, 1.0),
        "eda_report": (9.5, 1.0),
        "health_report": (10.65, 1.0),
        "end": (11.8, 1.0),
    }
    for name, (x, y) in nodes.items():
        box(ax, x, y, w, h, name.replace("_", "_\n") if len(name) > 11 else name, fc=GREEN_L, ec="#008a17", fs=7)
    edges = [
        ("prepare", "ingest_retail"),
        ("prepare", "ingest_fx"),
        ("ingest_retail", "validate"),
        ("ingest_fx", "validate"),
        ("validate", "transform"),
        ("transform", "load_warehouse"),
        ("load_warehouse", "warehouse_checks"),
        ("warehouse_checks", "build_marts"),
        ("build_marts", "segmentation"),
        ("segmentation", "eda_report"),
        ("eda_report", "health_report"),
        ("health_report", "end"),
    ]
    for a, b in edges:
        (xa, ya), (xb, yb) = nodes[a], nodes[b]
        arrow(ax, (xa + w, ya + h / 2), (xb, yb + h / 2))
    ax.text(
        0.1,
        2.5,
        "Airflow DAG online_retail_pipeline – all tasks succeeded (green)",
        fontsize=11,
        weight="bold",
        va="top",
    )
    fig.savefig(OUT / "dag_graph.png", dpi=170, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def star():
    fig, ax = plt.subplots(figsize=(11, 6.2))
    ax.set_xlim(0, 11)
    ax.set_ylim(0, 6.2)
    ax.axis("off")
    box(
        ax,
        3.9,
        1.3,
        3.2,
        3.6,
        "dw.fact_sales",
        "grain: one invoice line\n\nPK sales_line_id (file:row)\nFK date_key, customer_key,\n    product_key, country_key\n"
        "invoice_no, invoice_ts, hour\nquantity, unit_price_gbp\namount_gbp / usd / eur\nfx_gbp_usd, fx_gbp_eur\n"
        "is_cancellation, is_non_product,\nis_outlier, invoice_month,\n_batch_id, _loaded_at",
        fc=GREEN_L,
        ec="#008a17",
    )
    dims = {
        "dw.dim_date": (
            (0.2, 3.6),
            "date_key (yyyymmdd)\nfull_date, year, quarter,\nmonth, year_month, day_name,\nweek_of_year, is_weekend",
        ),
        "dw.dim_customer": (
            (0.2, 0.4),
            "customer_key (0 = guest)\ncustomer_id, home_country,\nfirst/last_purchase_date,\nis_guest",
        ),
        "dw.dim_product": (
            (7.7, 3.6),
            "product_key, stock_code\ndescription (most frequent)\nproduct_type (merch/service)\nfirst/last_sold_date",
        ),
        "dw.dim_country": ((7.7, 0.4), "country_key, country_name\n(standardised), region,\nis_domestic"),
    }
    for name, ((x, y), body) in dims.items():
        box(ax, x, y, 3.0, 1.9, name, body)
        left = x < 3
        start = (x + 3.0, y + 0.95) if left else (x, y + 0.95)
        end = (3.9 if left else 7.1, 4.1 if y > 2 else 2.1)
        arrow(ax, start, end, color="#008a17")
    ax.text(
        0.2,
        6.1,
        "Star schema (DuckDB) – SCD1 dimensions with stable surrogate keys",
        fontsize=12,
        weight="bold",
        va="top",
    )
    fig.savefig(OUT / "star_schema.png", dpi=170, bbox_inches="tight", facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    architecture()
    dag()
    star()
