"""Structured logging shared by all pipeline modules."""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone

from src.common.config import get_settings


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        extra = getattr(record, "ctx", None)
        if extra:
            payload["ctx"] = extra
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


_configured = False


def get_logger(name: str) -> logging.Logger:
    """Human-readable logs on stdout (picked up by Airflow) + JSON lines in logs/pipeline.jsonl."""
    global _configured
    if not _configured:
        root = logging.getLogger("pipeline")
        root.setLevel(logging.INFO)
        root.propagate = True
        if not any(isinstance(h, logging.StreamHandler) for h in root.handlers):
            sh = logging.StreamHandler(sys.stdout)
            sh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s [%(name)s] %(message)s"))
            root.addHandler(sh)
        try:
            fh = logging.FileHandler(get_settings().logs_dir / "pipeline.jsonl")
            fh.setFormatter(JsonFormatter())
            root.addHandler(fh)
        except OSError:  # read-only FS etc. — stdout logging is still available
            pass
        _configured = True
    return logging.getLogger(f"pipeline.{name}")
