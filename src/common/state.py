"""Watermark store (JSON file). Used for incremental loading and safe re-runs.

Two watermarks are kept for the retail source:
* ``ingested_until`` – last invoice month written to the raw layer;
* ``loaded_until``   – last invoice month successfully loaded into the warehouse.
Months in (loaded_until, ingested_until] are *pending* and are (re)processed by the
downstream tasks. Because ``loaded_until`` only moves after a successful load, a failed
run is recovered simply by re-running the pipeline.
"""

from __future__ import annotations

import json
import os
import tempfile
from typing import Any

from src.common.config import get_settings


def _path():
    return get_settings().state_dir / "watermarks.json"


def load_state() -> dict[str, Any]:
    p = _path()
    if not p.exists():
        return {}
    return json.loads(p.read_text())


def save_state(state: dict[str, Any]) -> None:
    p = _path()
    # atomic write: never leave a half-written state file behind
    fd, tmp = tempfile.mkstemp(dir=p.parent, suffix=".tmp")
    with os.fdopen(fd, "w") as fh:
        json.dump(state, fh, indent=2, sort_keys=True)
    os.replace(tmp, p)


def get_watermark(source: str, key: str, default: Any = None) -> Any:
    return load_state().get(source, {}).get(key, default)


def set_watermark(source: str, key: str, value: Any) -> None:
    state = load_state()
    state.setdefault(source, {})[key] = value
    save_state(state)


def reset_source(source: str) -> None:
    state = load_state()
    state.pop(source, None)
    save_state(state)
