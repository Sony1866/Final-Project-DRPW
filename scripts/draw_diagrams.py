"""Gambar diagram laporan: docs/architecture.png, docs/dag_graph.png, docs/star_schema.png.

Gaya sederhana hitam-putih (kotak bergaris hitam, latar putih, font Times New Roman)
agar sesuai dengan format laporan praktikum.
"""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, Rectangle  # noqa: E402

OUT = Path(__file__).resolve().parents[1] / "docs"
plt.rcParams["font.family"] = "serif"
plt.rcParams["font.serif"] = ["Times New Roman", "Liberation Serif", "DejaVu Serif"]


def box(ax, x, y, w, h, title, body="", fs=10, bold=True, dashed=False):
    ax.add_patch(Rectangle((x, y), w, h, fc="white", ec="black", lw=1.0, ls="--" if dashed else "-"))
    if body:
        ax.text(x + w / 2, y + h - 0.14, title, ha="center", va="top", fontsize=fs,
                weight="bold" if bold else "normal")
        ax.text(x + w / 2, y + h - 0.42, body, ha="center", va="top", fontsize=fs - 1.5, linespacing=1.3)
    else:
        ax.text(x + w / 2, y + h / 2, title, ha="center", va="center", fontsize=fs,
                weight="bold" if bold else "normal")


def arrow(ax, a, b, label="", rad=0.0):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=10, lw=0.9, color="black",
                                 connectionstyle=f"arc3,rad={rad}"))
    if label:
        ax.text((a[0] + b[0]) / 2, (a[1] + b[1]) / 2 + 0.07, label, ha="center", fontsize=8, style="italic")


def architecture():
    fig, ax = plt.subplots(figsize=(12, 5.8))
    ax.set_xlim(0, 12)
    ax.set_ylim(0, 5.7)
    ax.axis("off")

    # sumber data
    box(ax, 0.1, 4.3, 1.9, 1.3, "Kaggle", "Online Retail II\n(CSV, 1,07 juta baris)")
    box(ax, 0.1, 2.5, 1.9, 1.3, "Frankfurter API", "kurs harian ECB\n(JSON)")
    # ingestion
    box(ax, 2.5, 2.5, 1.9, 3.1, "Ingestion",
        "download Kaggle API\n(cadangan: arsip UCI)\nmanifest SHA-256\n\nAPI: timeout, retry,\nbackoff, rate limit\n\nwatermark bulanan")
    # data lake
    lx = 4.9
    box(ax, lx, 4.75, 2.0, 0.85, "landing", "file asli + manifest")
    box(ax, lx, 3.7, 2.0, 0.85, "raw (Parquet)", "partisi per bulan")
    box(ax, lx, 2.45, 2.0, 1.05, "validasi", "kontrak data (YAML)")
    box(ax, lx, 1.25, 0.95, 0.95, "validated", "data valid", fs=9)
    box(ax, lx + 1.05, 1.25, 0.95, 0.95, "quarantine", "data ditolak\n+ alasan", fs=9)
    box(ax, lx, 0.1, 2.0, 0.95, "transformasi", "staging (Parquet)")
    # warehouse
    box(ax, 7.4, 1.8, 2.2, 3.8, "DuckDB",
        "staging.stg_sales\n\nstar schema (dw):\nfact_sales\ndim_date, dim_customer,\ndim_product, dim_country\n\n"
        "dbt: v_sales + mart.*\n(model SQL + tes dbt)\n\naudit.* (log run,\nhasil uji kualitas)")
    # hilir
    box(ax, 10.0, 4.0, 1.9, 1.6, "Analitik", "EDA\nsegmentasi RFM\n+ K-Means")
    box(ax, 10.0, 1.8, 1.9, 1.8, "Monitoring", "health report\nalert (log/webhook)")
    box(ax, 7.4, 0.1, 4.5, 1.2, "Orkestrasi dan CI/CD",
        "Apache Airflow (harian 02.00 + manual)\nGitHub Actions, Docker Compose", dashed=True)

    arrow(ax, (2.0, 4.95), (2.5, 4.95))
    arrow(ax, (2.0, 3.15), (2.5, 3.15))
    arrow(ax, (4.4, 5.17), (lx, 5.17))
    arrow(ax, (4.4, 4.12), (lx, 4.12))
    arrow(ax, (lx + 1.0, 3.7), (lx + 1.0, 3.5))
    arrow(ax, (lx + 0.47, 2.45), (lx + 0.47, 2.2))
    arrow(ax, (lx + 1.52, 2.45), (lx + 1.52, 2.2))
    arrow(ax, (lx + 0.47, 1.25), (lx + 0.47, 1.05))
    arrow(ax, (4.4, 2.7), (lx, 0.55), "kurs", rad=0.25)
    arrow(ax, (lx + 2.0, 0.55), (7.4, 2.2), "load", rad=-0.25)
    arrow(ax, (9.6, 4.8), (10.0, 4.8))
    arrow(ax, (9.6, 2.7), (10.0, 2.7))
    fig.savefig(OUT / "architecture.png", dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def dag():
    fig, ax = plt.subplots(figsize=(11.3, 2.2))
    ax.set_xlim(0, 11.3)
    ax.set_ylim(0, 2.2)
    ax.axis("off")
    w, h = 0.92, 0.5
    nodes = {"prepare": (0.05, 0.85), "ingest_retail": (1.15, 1.55), "ingest_fx": (1.15, 0.15),
             "validate": (2.25, 0.85), "transform": (3.25, 0.85), "load_warehouse": (4.25, 0.85),
             "warehouse_checks": (5.25, 0.85), "build_marts": (6.25, 0.85), "segmentation": (7.25, 0.85),
             "eda_report": (8.25, 0.85), "health_report": (9.25, 0.85), "end": (10.25, 0.85)}
    for name, (x, y) in nodes.items():
        label = name.replace("_", "_\n", 1) if len(name) > 10 else name
        if name == "build_marts":
            label = "build_marts\n(dbt build)"
        box(ax, x, y, w, h, label, fs=7.5, bold=False)
    edges = [("prepare", "ingest_retail"), ("prepare", "ingest_fx"), ("ingest_retail", "validate"),
             ("ingest_fx", "validate"), ("validate", "transform"), ("transform", "load_warehouse"),
             ("load_warehouse", "warehouse_checks"), ("warehouse_checks", "build_marts"),
             ("build_marts", "segmentation"), ("segmentation", "eda_report"), ("eda_report", "health_report"),
             ("health_report", "end")]
    for a, b in edges:
        (xa, ya), (xb, yb) = nodes[a], nodes[b]
        arrow(ax, (xa + w, ya + h / 2), (xb, yb + h / 2))
    fig.savefig(OUT / "dag_graph.png", dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def star():
    fig, ax = plt.subplots(figsize=(10, 5.0))
    ax.set_xlim(0, 10)
    ax.set_ylim(0.3, 5.0)
    ax.axis("off")
    box(ax, 3.6, 1.0, 2.8, 3.6, "fact_sales",
        "sales_line_id (PK)\ndate_key (FK)\ncustomer_key (FK)\nproduct_key (FK)\ncountry_key (FK)\n"
        "invoice_no, invoice_ts\nquantity, unit_price_gbp\namount_gbp, amount_usd,\namount_eur\n"
        "is_cancellation, is_outlier,\nis_non_product, invoice_month")
    dims = {
        "dim_date": ((0.1, 3.3), "date_key (PK)\nfull_date, year, quarter,\nmonth, day_name, is_weekend"),
        "dim_customer": ((0.1, 0.4), "customer_key (PK)\ncustomer_id, home_country,\nfirst/last_purchase_date"),
        "dim_product": ((7.1, 3.3), "product_key (PK)\nstock_code, description,\nproduct_type"),
        "dim_country": ((7.1, 0.4), "country_key (PK)\ncountry_name, region,\nis_domestic"),
    }
    for name, ((x, y), body) in dims.items():
        box(ax, x, y, 2.8, 1.6, name, body)
        left = x < 3
        start = (x + 2.8, y + 0.8) if left else (x, y + 0.8)
        end = (3.6 if left else 6.4, 3.9 if y > 2 else 1.7)
        ax.plot([start[0], end[0]], [start[1], end[1]], color="black", lw=0.9)
    fig.savefig(OUT / "star_schema.png", dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    architecture()
    dag()
    star()
