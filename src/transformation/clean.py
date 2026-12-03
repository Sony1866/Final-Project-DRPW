"""Cleaning & transformation: validated -> staging (analysis-ready, FX-enriched) partitions.

Decisions (their effect on the analysis is quantified in reports/final_report):
1. exact duplicate lines are removed (the Kaggle CSV concatenates the two UCI sheets, which
   overlap in December 2010, and the till sometimes double-scans lines);
2. text standardisation: trimmed/upper-cased stock codes and descriptions, harmonised
   country names (EIRE -> Ireland, RSA -> South Africa, USA -> United States, ...);
3. flags instead of deletion: ``is_cancellation`` (returns), ``is_non_product`` (postage,
   fees, manual adjustments), ``is_outlier`` (extreme quantity / price), ``has_customer``;
4. missing Customer ID is kept (revenue analysis) but mapped to the "guest" customer;
5. revenue is converted to USD/EUR with the ECB rate of the invoice day (as-of join:
   weekends/holidays use the last published rate).
"""

from __future__ import annotations

import pandas as pd

from src.common.config import get_settings
from src.common.io import read_partition, write_partition
from src.common.logging_utils import get_logger
from src.ingestion.fx_api import raw_path as fx_raw_path

log = get_logger("transformation")
SOURCE = "online_retail"

BUSINESS_KEY = [
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "invoice_ts",
    "unit_price",
    "customer_id",
    "country",
]

SERVICE_CODES = {
    "POST",
    "DOT",
    "M",
    "C2",
    "C3",
    "D",
    "S",
    "B",
    "BANK CHARGES",
    "ADJUST",
    "ADJUST2",
    "AMAZONFEE",
    "CRUK",
    "PADS",
    "TEST001",
    "TEST002",
    "GIFT",
    "SP1002",
}

COUNTRY_MAP = {
    "EIRE": "Ireland",
    "RSA": "South Africa",
    "USA": "United States",
    "Korea": "South Korea",
    "Unspecified": "Unknown",
    "European Community": "Unknown (EU)",
}

OUTLIER_QTY = 5000  # |quantity| above this is far beyond any wholesale pattern (p99.99)
OUTLIER_PRICE = 5000.0  # unit price above this are manual/fee lines, not merchandise


def standardise(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["invoice_no"] = df["invoice_no"].str.strip().str.upper()
    df["stock_code"] = df["stock_code"].str.strip().str.upper()
    df["description"] = df["description"].str.strip().str.replace(r"\s+", " ", regex=True).str.upper()
    df["country"] = df["country"].str.strip().replace(COUNTRY_MAP)
    return df


def remove_duplicates(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    before = len(df)
    out = df.drop_duplicates(subset=BUSINESS_KEY, keep="first")
    return out, before - len(out)


def add_flags(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["is_cancellation"] = df["invoice_no"].str.startswith("C").astype(bool)
    df["is_non_product"] = (df["stock_code"].isin(SERVICE_CODES) | df["stock_code"].str.startswith("GIFT_")).astype(
        bool
    )
    df["is_outlier"] = ((df["quantity"].abs() > OUTLIER_QTY) | (df["unit_price"] > OUTLIER_PRICE)).astype(bool)
    df["has_customer"] = df["customer_id"].notna()
    return df


def load_fx_wide() -> pd.DataFrame:
    fx = pd.read_parquet(fx_raw_path())
    fx = fx[(fx["rate"] > 0)]  # FX contract: strictly positive rates
    wide = fx.pivot_table(index="rate_date", columns="currency", values="rate", aggfunc="last")
    wide.columns = [f"fx_gbp_{c.lower()}" for c in wide.columns]
    wide = wide.reset_index()
    wide["rate_date"] = pd.to_datetime(wide["rate_date"]).astype("datetime64[ns]")
    return wide.sort_values("rate_date")


def enrich_fx(df: pd.DataFrame, fx_wide: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["invoice_date"] = df["invoice_ts"].dt.normalize().astype("datetime64[ns]")
    # pandas 2 uses ns, pandas 3 may infer us: align resolutions for merge_asof
    fx_wide = fx_wide.assign(rate_date=fx_wide["rate_date"].astype("datetime64[ns]"))
    order = df.index
    merged = (
        pd.merge_asof(
            df.sort_values("invoice_date").reset_index(),
            fx_wide,
            left_on="invoice_date",
            right_on="rate_date",
            direction="backward",
        )
        .set_index("index")
        .loc[order]
    )
    merged = merged.drop(columns=["rate_date"])
    merged.index.name = None
    for cur in ("usd", "eur"):
        merged[f"amount_{cur}"] = (merged["amount_gbp"] * merged[f"fx_gbp_{cur}"]).round(2)
    return merged


def transform_frame(valid: pd.DataFrame, fx_wide: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    df = standardise(valid)
    df, dups = remove_duplicates(df)
    df = add_flags(df)
    df["amount_gbp"] = (df["quantity"].astype("float64") * df["unit_price"]).round(2)
    df["invoice_hour"] = df["invoice_ts"].dt.hour.astype("int16")
    df["invoice_month"] = df["invoice_ts"].dt.strftime("%Y-%m")
    df = enrich_fx(df, fx_wide)
    missing_fx = int(df["fx_gbp_usd"].isna().sum())
    if missing_fx:
        raise ValueError(f"{missing_fx} rows without FX rate – FX source incomplete")
    stats = {
        "duplicates_removed": dups,
        "cancellations": int(df["is_cancellation"].sum()),
        "non_product_lines": int(df["is_non_product"].sum()),
        "outliers": int(df["is_outlier"].sum()),
        "missing_customer": int((~df["has_customer"]).sum()),
    }
    cols = [
        "invoice_no",
        "stock_code",
        "description",
        "quantity",
        "invoice_ts",
        "invoice_date",
        "invoice_hour",
        "invoice_month",
        "unit_price",
        "amount_gbp",
        "fx_gbp_usd",
        "fx_gbp_eur",
        "amount_usd",
        "amount_eur",
        "customer_id",
        "country",
        "is_cancellation",
        "is_non_product",
        "is_outlier",
        "has_customer",
        "_dq_warnings",
        "_batch_id",
        "_source_file",
        "_source_row",
    ]
    df["_source_row"] = pd.to_numeric(df["_source_row"]).astype("int64")
    return df[cols].reset_index(drop=True), stats


def transform_months(run_id: str, months: list[str]) -> dict:
    from src.validation.run import record_layer_count

    s = get_settings()
    fx_wide = load_fx_wide()
    agg = {
        "months": months,
        "rows_out": 0,
        "duplicates_removed": 0,
        "cancellations": 0,
        "non_product_lines": 0,
        "outliers": 0,
        "missing_customer": 0,
    }
    for month in months:
        valid = read_partition(s.validated_dir / SOURCE, month)
        out, stats = transform_frame(valid, fx_wide)
        write_partition(out, s.staging_dir / SOURCE, month)
        record_layer_count(run_id, month, "staging", len(out))
        record_layer_count(run_id, month, "duplicates_removed", stats["duplicates_removed"])
        agg["rows_out"] += len(out)
        for k, v in stats.items():
            agg[k] += v
        log.info("transformed %s: %d rows, %s", month, len(out), stats)
    return agg
