"""Partitioned Parquet helpers (one file per invoice_month partition, overwrite = idempotent)."""

from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd


def partition_path(base: Path, month: str) -> Path:
    return base / f"invoice_month={month}" / "part-0.parquet"


def write_partition(df: pd.DataFrame, base: Path, month: str) -> Path:
    path = partition_path(base, month)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    df.to_parquet(tmp, index=False)
    tmp.replace(path)  # atomic overwrite -> re-running never duplicates rows
    return path


def read_partition(base: Path, month: str) -> pd.DataFrame:
    return pd.read_parquet(partition_path(base, month))


def list_partitions(base: Path) -> list[str]:
    if not base.exists():
        return []
    return sorted(
        p.name.split("=", 1)[1]
        for p in base.iterdir()
        if p.is_dir() and p.name.startswith("invoice_month=") and (p / "part-0.parquet").exists()
    )


def drop_partition(base: Path, month: str) -> None:
    shutil.rmtree(base / f"invoice_month={month}", ignore_errors=True)
