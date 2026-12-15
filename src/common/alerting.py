"""Failure notification: always written to logs/alerts.jsonl + error log, and optionally
delivered to Telegram Bot API (TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID) and/or a webhook
(Slack/Discord/Teams compatible JSON) when ALERT_WEBHOOK_URL is set."""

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
    alert: dict[str, Any] = {
        "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "level": level.upper(),
        "title": title,
        "details": details or {},
        "delivered_webhook": False,
        "delivered_telegram": False,
    }
    header = f"[{alert['level']}] {title}\n"
    body = json.dumps(alert["details"], default=str)

    if settings.alert_webhook_url:
        try:
            slack_text = (header + body)[:3000]
            discord_text = (header + body)[:1950]  # Discord rejects content > 2000 chars
            resp = requests.post(
                settings.alert_webhook_url,
                json={"text": slack_text, "content": discord_text},
                timeout=10,
            )
            alert["delivered_webhook"] = resp.ok
        except requests.RequestException as exc:  # alerting must never crash the pipeline
            alert["webhook_error"] = str(exc)

    if settings.telegram_bot_token and settings.telegram_chat_id:
        token = settings.telegram_bot_token
        try:
            tg_text = (header + body)[:4000]  # Telegram limit is 4096 chars
            resp = requests.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json={"chat_id": settings.telegram_chat_id, "text": tg_text},
                timeout=10,
            )
            alert["delivered_telegram"] = resp.ok
            if not resp.ok:
                alert["telegram_error"] = f"HTTP {resp.status_code}: {resp.text[:200].replace(token, '<redacted>')}"
        except requests.RequestException as exc:  # alerting must never crash the pipeline
            alert["telegram_error"] = str(exc).replace(token, "<redacted>")

    with open(settings.logs_dir / "alerts.jsonl", "a", encoding="utf-8") as fh:
        fh.write(json.dumps(alert, default=str) + "\n")
    (log.error if alert["level"] in {"ERROR", "CRITICAL"} else log.warning)(
        "ALERT %s: %s %s", alert["level"], title, body[:500]
    )
    return alert
