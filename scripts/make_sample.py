"""Create the shareable sample (CC BY 4.0 allows redistribution with attribution) used by
CI tests and for the offline demo: ~2% of lines per month, plus every 'A' (bad-debt)
invoice, some zero-price and duplicate lines so the quality rules are exercised."""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
src = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "data/landing/online_retail/online_retail_II.csv"
df = pd.read_csv(src, dtype=str, keep_default_na=False)
month = pd.to_datetime(df["InvoiceDate"]).dt.strftime("%Y-%m")
sample = df.groupby(month, group_keys=False).sample(frac=0.02, random_state=7)
dirty = pd.concat(
    [
        df[df["Invoice"].str.startswith("A")],
        df[df["Price"] == "0.0"].sample(60, random_state=7),
        df[df.duplicated(keep=False)].head(40),
    ]
)
out = pd.concat([sample, dirty]).sort_index(kind="stable")
out.to_csv(ROOT / "data/sample/online_retail_sample.csv", index=False)

fx = pd.read_parquet(ROOT / "data/raw/fx_rates/fx_rates.parquet")[["rate_date", "base", "currency", "rate"]]
fx.to_csv(ROOT / "data/sample/fx_rates_gbp.csv", index=False)
print(f"sample rows: {len(out)}, fx rows: {len(fx)}")
