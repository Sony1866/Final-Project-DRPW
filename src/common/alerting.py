"""Failure notification: always written to logs/alerts.jsonl + error log, and optionally
POSTed to a webhook (Slack/Discord/Teams compatible JSON) when ALERT_WEBHOOK_URL is set."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import requests

from src.common.config import get_settings
from src.common.logging_utils import get_logger

log = get_logger("alerting")


def send_alert(level: str, title: str, details: dict[str, Any] | None = None) -> dict[str, Any]:
    settings = get_settings()
    alert = {
        "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "level": level.upper(),
        "title": title,
        "details": details or {},
        "delivered_webhook": False,
    }
    if settings.alert_webhook_url:
        try:
            text = f"[{alert['level']}] {title}\n" + json.dumps(alert["details"], default=str)[:3000]
            resp = requests.post(settings.alert_webhook_url, json={"text": text, "content": text}, timeout=10)
            alert["delivered_webhook"] = resp.ok
        except requests.RequestException as exc:  # alerting must never crash the pipeline
            alert["webhook_error"] = str(exc)
    with open(settings.logs_dir / "alerts.jsonl", "a", encoding="utf-8") as fh:
        fh.write(json.dumps(alert, default=str) + "\n")
    (log.error if alert["level"] in {"ERROR", "CRITICAL"} else log.warning)(
        "ALERT %s: %s %s", alert["level"], title, json.dumps(alert["details"], default=str)[:500]
    )
    return alert
