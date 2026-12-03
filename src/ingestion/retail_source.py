"""Ingestion of the Online Retail II dataset.

* Downloads the dataset from Kaggle (``mashlyn/online-retail-ii-uci``) with the Kaggle API;
  if no Kaggle credentials are available it falls back to the original UCI archive.
* The download is skipped when the landing file already exists (idempotent), and a
  manifest with SHA-256, source URL, licence and download time is written next to it.
* The CSV is split by invoice month and written as raw Parquet partitions
  (``data/raw/online_retail/invoice_month=YYYY-MM``). Only months after the
  ``ingested_until`` watermark are written (incremental loading); re-writing a partition
  overwrites it, so a re-run never creates duplicates.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

from src.common import state
from src.common.config import get_settings
from src.common.io import list_partitions, write_partition
from src.common.logging_utils import get_logger

log = get_logger("ingestion.retail")

SOURCE = "online_retail"
SOURCE_COLUMNS = ["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country"]
LICENSE = "CC BY 4.0"


def sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while block := fh.read(chunk):
            h.update(block)
    return h.hexdigest()


def _download_kaggle(dest_dir: Path) -> Path:
    from kaggle.api.kaggle_api_extended import KaggleApi  # imported lazily: needs credentials

    s = get_settings()
    api = KaggleApi()
    api.authenticate()
    api.dataset_download_file(s.kaggle_dataset, s.kaggle_file, path=str(dest_dir), quiet=True)
    target = dest_dir / s.kaggle_file
    zipped = dest_dir / f"{s.kaggle_file}.zip"
    if zipped.exists():  # Kaggle API zips single files larger than a threshold
        with zipfile.ZipFile(zipped) as zf:
            zf.extractall(dest_dir)
        zipped.unlink()
    if not target.exists():
        raise FileNotFoundError(f"Kaggle download did not produce {target}")
    return target


def _download_uci(dest_dir: Path) -> Path:
    """Fallback: original UCI archive (xlsx with one sheet per year range)."""
    s = get_settings()
    resp = requests.get(s.uci_url, timeout=300)
    resp.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        xlsx_name = next(n for n in zf.namelist() if n.endswith(".xlsx"))
        sheets = pd.read_excel(zf.open(xlsx_name), sheet_name=None, dtype=str)
    df = pd.concat(sheets.values(), ignore_index=True)
    target = dest_dir / s.kaggle_file
    df.to_csv(target, index=False)
    return target


def download_source(force: bool = False) -> tuple[Path, dict]:
    s = get_settings()
    dest_dir = s.landing_dir / SOURCE
    dest_dir.mkdir(parents=True, exist_ok=True)
    target = dest_dir / s.kaggle_file
    manifest_path = dest_dir / "_manifest.json"

    if target.exists() and manifest_path.exists() and not force:
        manifest = json.loads(manifest_path.read_text())
        log.info("landing file present (sha256=%s...), download skipped", manifest["sha256"][:12])
        return target, manifest

    local = os.getenv("RETAIL_LOCAL_FILE")
    if local:  # offline mode (CI / demo): use the committed sample instead of downloading
        shutil.copyfile(local, target)
        origin, url = "local-sample", f"file://{Path(local).name}"
    elif target.exists() and not force:
        origin, url = "kaggle", f"https://www.kaggle.com/datasets/{s.kaggle_dataset}"
        log.info("landing file present without manifest, registering it")
    else:
        try:
            log.info("downloading Kaggle dataset %s", s.kaggle_dataset)
            target = _download_kaggle(dest_dir)
            origin, url = "kaggle", f"https://www.kaggle.com/datasets/{s.kaggle_dataset}"
        except Exception as exc:  # no credentials / Kaggle down -> public UCI mirror
            log.warning("Kaggle download failed (%s); falling back to UCI archive", exc)
            target = _download_uci(dest_dir)
            origin, url = "uci", s.uci_url

    manifest = {
        "source": origin,
        "url": url,
        "publisher": "UCI Machine Learning Repository (Daqing Chen, London South Bank University)",
        "license": LICENSE,
        "file": target.name,
        "bytes": target.stat().st_size,
        "sha256": sha256_file(target),
        "downloaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    manifest_path.write_text(json.dumps(manifest, indent=2))
    return target, manifest


def read_source_csv(path: Path) -> pd.DataFrame:
    # Everything is read as text: the raw layer keeps the source values untouched,
    # typing happens in the validation layer against the data contract.
    df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8")
    df["_source_row"] = range(2, len(df) + 2)  # line number in the source file (lineage)
    return df


def split_by_month(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    ts = pd.to_datetime(df["InvoiceDate"], errors="coerce", format="%Y-%m-%d %H:%M:%S")
    month = ts.dt.strftime("%Y-%m").fillna("unparsable")
    return {m: g for m, g in df.groupby(month, sort=True)}


def ingest_retail(run_id: str, until_month: str | None = None, force_download: bool = False) -> dict:
    s = get_settings()
    path, manifest = download_source(force=force_download)

    previous_sha = state.get_watermark(SOURCE, "source_sha256")
    if previous_sha and previous_sha != manifest["sha256"]:
        log.warning("source file changed (sha256 differs) -> full re-ingestion")
        state.reset_source(SOURCE)
    state.set_watermark(SOURCE, "source_sha256", manifest["sha256"])

    watermark = state.get_watermark(SOURCE, "ingested_until")
    df = read_source_csv(path)
    missing = [c for c in SOURCE_COLUMNS if c not in df.columns]
    if missing:
        from src.validation.contract import SchemaContractError

        raise SchemaContractError(f"source file is missing columns {missing}")

    batches = split_by_month(df)
    ingested_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    raw_base = s.raw_dir / SOURCE
    written, rows = [], 0
    for month, batch in batches.items():
        if month == "unparsable":
            # cannot be partitioned: quarantine straight away with a recorded reason
            batch = batch.assign(_reject_reasons="type_invoice_ts", _batch_id=run_id)
            write_partition(batch, s.quarantine_dir / SOURCE, "unparsable")
            log.warning("%d rows with unparsable InvoiceDate quarantined", len(batch))
            continue
        if watermark and month <= watermark:
            continue
        if until_month and month > until_month:
            continue
        batch = batch.assign(
            _batch_id=run_id,
            _source_file=manifest["file"],
            _source_sha256=manifest["sha256"],
            _ingested_at=ingested_at,
        )
        write_partition(batch, raw_base, month)
        written.append(month)
        rows += len(batch)

    if written:
        state.set_watermark(SOURCE, "ingested_until", max(written))
    log.info("raw partitions written: %s (rows=%d)", written or "none (up to date)", rows)
    return {
        "source": manifest["source"],
        "source_sha256": manifest["sha256"][:16],
        "months_written": written,
        "rows_written": rows,
        "raw_partitions_total": len(list_partitions(raw_base)),
        "ingested_until": state.get_watermark(SOURCE, "ingested_until"),
    }
