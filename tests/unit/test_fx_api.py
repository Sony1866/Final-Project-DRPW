from datetime import date

import pandas as pd
import pytest
import requests

from src.common import state
from src.ingestion import fx_api
from src.ingestion.fx_api import ApiError, RateLimitedSession, date_chunks, ingest_fx, parse_timeseries


class FakeResp:
    def __init__(self, status=200, payload=None, headers=None):
        self.status_code = status
        self._payload = payload or {}
        self.headers = headers or {}
        self.text = str(payload)

    def json(self):
        return self._payload


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params, timeout))
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


PAYLOAD = {"base": "GBP", "rates": {"2010-12-01": {"USD": 1.56, "EUR": 1.19}, "2010-12-02": {"USD": 1.55, "EUR": 1.18}}}


def client(responses, sleeps):
    return RateLimitedSession(
        timeout=5, max_retries=3, backoff_base=1, min_interval=0, session=FakeSession(responses), sleep=sleeps.append
    )


def test_retry_with_backoff_then_success():
    sleeps = []
    c = client([requests.ConnectionError("boom"), FakeResp(503), FakeResp(200, PAYLOAD)], sleeps)
    assert c.get_json("http://x")["base"] == "GBP"
    assert len(c.session.calls) == 3
    assert all(call[2] == 5 for call in c.session.calls)  # timeout always passed
    assert 1 <= sleeps[0] < 1.5 and 2 <= sleeps[1] < 2.5  # exponential backoff


def test_rate_limit_honours_retry_after():
    sleeps = []
    c = client([FakeResp(429, headers={"Retry-After": "7"}), FakeResp(200, PAYLOAD)], sleeps)
    c.get_json("http://x")
    assert sleeps[0] >= 7


def test_gives_up_after_max_retries():
    c = client([requests.Timeout()] * 3, [])
    with pytest.raises(ApiError, match="giving up after 3"):
        c.get_json("http://x")


def test_client_error_is_not_retried():
    c = client([FakeResp(404)], [])
    with pytest.raises(ApiError, match="HTTP 404"):
        c.get_json("http://x")
    assert len(c.session.calls) == 1


def test_date_chunks_paginate_by_year():
    chunks = date_chunks(date(2009, 11, 1), date(2011, 12, 31))
    assert chunks[0] == (date(2009, 11, 1), date(2009, 12, 31))
    assert chunks[-1] == (date(2011, 1, 1), date(2011, 12, 31))
    assert len(chunks) == 3


def test_parse_timeseries():
    df = parse_timeseries(PAYLOAD)
    assert len(df) == 4 and set(df["currency"]) == {"USD", "EUR"}


def test_incremental_and_idempotent_ingest(isolated_env, monkeypatch):
    monkeypatch.delenv("FX_LOCAL_FILE")
    monkeypatch.setenv("FX_START_DATE", "2010-12-01")
    monkeypatch.setenv("FX_END_DATE", "2010-12-02")
    c = client([FakeResp(200, PAYLOAD)], [])
    out = ingest_fx("r1", client=c)
    assert out["rows_new"] == 4 and state.get_watermark("fx_rates", "last_date") == "2010-12-02"
    # second run: watermark reached -> no request at all
    c2 = client([], [])
    out2 = ingest_fx("r2", client=c2)
    assert out2["pages"] == 0 and c2.session.calls == []
    assert len(pd.read_parquet(fx_api.raw_path())) == 4


def test_api_down_falls_back_to_cache_with_alert(isolated_env, monkeypatch):
    monkeypatch.delenv("FX_LOCAL_FILE")
    monkeypatch.setenv("FX_START_DATE", "2010-12-01")
    monkeypatch.setenv("FX_END_DATE", "2010-12-02")
    ingest_fx("r1", client=client([FakeResp(200, PAYLOAD)], []))
    monkeypatch.setenv("FX_END_DATE", "2010-12-10")  # new dates requested, API is down
    out = ingest_fx("r2", client=client([requests.ConnectionError()] * 3, []))
    assert out["degraded"] is True
    alerts = (isolated_env / "logs" / "alerts.jsonl").read_text()
    assert "FX API unavailable" in alerts


def test_api_down_without_cache_fails(isolated_env, monkeypatch):
    monkeypatch.delenv("FX_LOCAL_FILE")
    with pytest.raises(ApiError):
        ingest_fx("r1", client=client([requests.ConnectionError()] * 3, []))
