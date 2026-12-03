import json

import pandas as pd

from src.common.alerting import send_alert
from src.monitoring.health import reconciliation, volume_anomalies


def test_volume_anomaly_tolerates_seasonality_but_flags_truncation():
    rows = [40000, 41000, 39000, 42000, 80000, 40000, 5000]  # Nov-like peak, then truncated load
    df = pd.DataFrame({"invoice_month": [f"m{i}" for i in range(len(rows))], "rows": rows})
    flagged = volume_anomalies(df)
    assert flagged["invoice_month"].tolist() == ["m6"]


def test_reconciliation_detects_lost_rows():
    ts = pd.Timestamp("2026-01-01")
    counts = pd.DataFrame(
        [
            ("r", "2010-01", "raw", 100, ts),
            ("r", "2010-01", "validated", 95, ts),
            ("r", "2010-01", "quarantine", 5, ts),
            ("r", "2010-01", "duplicates_removed", 2, ts),
            ("r", "2010-01", "staging", 93, ts),
            ("r", "2010-01", "fact", 90, ts),
        ],
        columns=["run_id", "invoice_month", "layer", "row_count", "recorded_at"],
    )
    rec = reconciliation(counts).iloc[0]
    assert rec["raw_balanced"] and rec["staging_balanced"] and not rec["fact_balanced"]


def test_alert_written_and_webhook_called(isolated_env, monkeypatch):
    sent = {}

    class Resp:
        ok = True

    def fake_post(url, json=None, timeout=None):
        sent.update(url=url, body=json)
        return Resp()

    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://hooks.example.invalid/x")
    monkeypatch.setattr("src.common.alerting.requests.post", fake_post)
    alert = send_alert("ERROR", "task failed", {"run_id": "r1"})
    assert alert["delivered_webhook"] is True
    assert "task failed" in sent["body"]["text"]
    line = (isolated_env / "logs" / "alerts.jsonl").read_text().strip().splitlines()[-1]
    assert json.loads(line)["title"] == "task failed"
