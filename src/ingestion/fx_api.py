"""Ingestion of daily GBP exchange rates from the public Frankfurter API (ECB reference rates).

Reliability features required for API sources:
* **pagination** – the date range is requested in chunks (one page per calendar year);
* **rate limiting** – a minimum interval between requests and honouring ``Retry-After`` on 429;
* **timeout** on every request;
* **retry with exponential backoff + jitter** on network errors, 429 and 5xx;
* **incremental loading** – only dates after the ``fx_rates.last_date`` watermark are fetched;
* **graceful degradation** – if the API is unreachable but a cached raw file exists, the
  cached rates are used and a WARNING alert is raised instead of failing the run.
"""

from __future__ import annotations

import os
import random
import time
from datetime import date, datetime, timedelta, timezone

import pandas as pd
import requests

from src.common import state
from src.common.alerting import send_alert
from src.common.config import get_settings
from src.common.logging_utils import get_logger

log = get_logger("ingestion.fx")

SOURCE = "fx_rates"
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class ApiError(Exception):
    pass


class RateLimitedSession:
    """requests wrapper with timeout, retry/backoff and a simple client-side rate limit."""

    def __init__(
        self,
        timeout: float,
        max_retries: int,
        backoff_base: float,
        min_interval: float,
        session: requests.Session | None = None,
        sleep=time.sleep,
    ):
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.min_interval = min_interval
        self.session = session or requests.Session()
        self._sleep = sleep
        self._last_call = 0.0

    def get_json(self, url: str, params: dict | None = None) -> dict:
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            wait = self.min_interval - (time.monotonic() - self._last_call)
            if wait > 0:
                self._sleep(wait)
            self._last_call = time.monotonic()
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout)
                if resp.status_code in RETRYABLE_STATUS:
                    retry_after = resp.headers.get("Retry-After")
                    raise _Retryable(f"HTTP {resp.status_code}", float(retry_after) if retry_after else None)
                if resp.status_code >= 400:
                    raise ApiError(f"HTTP {resp.status_code} for {url}: {resp.text[:200]}")
                return resp.json()
            except (requests.ConnectionError, requests.Timeout, _Retryable) as exc:
                last_exc = exc
                if attempt == self.max_retries:
                    break
                delay = getattr(exc, "retry_after", None) or self.backoff_base * 2 ** (attempt - 1)
                delay += random.uniform(0, self.backoff_base / 2)
                log.warning(
                    "request failed (%s), attempt %d/%d, retrying in %.1fs", exc, attempt, self.max_retries, delay
                )
                self._sleep(delay)
        raise ApiError(f"giving up after {self.max_retries} attempts: {last_exc}")


class _Retryable(Exception):
    def __init__(self, msg: str, retry_after: float | None = None):
        super().__init__(msg)
        self.retry_after = retry_after


def date_chunks(start: date, end: date) -> list[tuple[date, date]]:
    """Split [start, end] into calendar-year pages."""
    chunks, cur = [], start
    while cur <= end:
        page_end = min(date(cur.year, 12, 31), end)
        chunks.append((cur, page_end))
        cur = page_end + timedelta(days=1)
    return chunks


def parse_timeseries(payload: dict) -> pd.DataFrame:
    rows = [
        {"rate_date": d, "base": payload["base"], "currency": cur, "rate": float(r)}
        for d, rates in payload.get("rates", {}).items()
        for cur, r in rates.items()
    ]
    df = pd.DataFrame(rows, columns=["rate_date", "base", "currency", "rate"])
    df["rate_date"] = pd.to_datetime(df["rate_date"]).dt.date
    return df


def raw_path():
    return get_settings().raw_dir / SOURCE / "fx_rates.parquet"


def ingest_fx(run_id: str, client: RateLimitedSession | None = None) -> dict:
    s = get_settings()
    client = client or RateLimitedSession(s.http_timeout, s.http_max_retries, s.http_backoff_base, s.http_min_interval)
    path = raw_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    existing = pd.read_parquet(path) if path.exists() else pd.DataFrame()

    last = state.get_watermark(SOURCE, "last_date")
    start = (date.fromisoformat(last) + timedelta(days=1)) if last else date.fromisoformat(s.fx_start_date)
    end = date.fromisoformat(s.fx_end_date)
    if start > end:
        log.info("fx rates up to date (watermark %s)", last)
        return {"pages": 0, "rows_new": 0, "rows_total": len(existing), "last_date": last}

    frames, pages = [], 0
    local = os.getenv("FX_LOCAL_FILE")
    try:
        if local:  # offline mode (CI / demo): rates exported earlier from the same API
            fx = pd.read_csv(local)
            fx["rate_date"] = pd.to_datetime(fx["rate_date"]).dt.date
            frames.append(fx[(fx["rate_date"] >= start) & (fx["rate_date"] <= end)])
        else:
            for a, b in date_chunks(start, end):
                payload = client.get_json(
                    f"{s.fx_api_url}/{a.isoformat()}..{b.isoformat()}",
                    params={"base": s.fx_base, "symbols": ",".join(s.fx_symbols)},
                )
                pages += 1
                frames.append(parse_timeseries(payload))
    except ApiError as exc:
        if len(existing):
            send_alert(
                "WARNING",
                "FX API unavailable – using cached rates",
                {"run_id": run_id, "error": str(exc), "cached_rows": len(existing)},
            )
            return {"pages": pages, "rows_new": 0, "rows_total": len(existing), "degraded": True}
        raise

    new = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if len(new):
        new["_batch_id"] = run_id
        new["_ingested_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        combined = pd.concat([existing, new], ignore_index=True) if len(existing) else new
        # idempotent upsert on the natural key
        combined = combined.drop_duplicates(["rate_date", "base", "currency"], keep="last")
        combined = combined.sort_values(["rate_date", "currency"]).reset_index(drop=True)
        tmp = path.with_suffix(".tmp")
        combined.to_parquet(tmp, index=False)
        tmp.replace(path)
        # the API returns every business day in the requested range, so the whole range
        # is complete once all pages succeeded -> watermark = end of requested range
        state.set_watermark(SOURCE, "last_date", end.isoformat())
    else:
        combined = existing
    log.info("fx ingestion: %d pages, %d new rows", pages, len(new))
    return {
        "pages": pages,
        "rows_new": len(new),
        "rows_total": len(combined),
        "last_date": state.get_watermark(SOURCE, "last_date"),
    }
