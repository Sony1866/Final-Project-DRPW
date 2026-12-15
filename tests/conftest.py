"""Test fixtures. Every test runs against an isolated temporary data directory, so the real
warehouse is never touched. The end-to-end fixture runs the full pipeline on the committed
sample (offline: RETAIL_LOCAL_FILE / FX_LOCAL_FILE)."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_TMP = Path(tempfile.mkdtemp(prefix="dpw-tests-"))
os.environ.setdefault("PIPELINE_LOG_DIR", str(_TMP / "logs"))


def _point_env_to(monkeypatch, base: Path) -> None:
    monkeypatch.setenv("DATA_DIR", str(base / "data"))
    monkeypatch.delenv("WAREHOUSE_PATH", raising=False)
    monkeypatch.setenv("REPORTS_DIR", str(base / "reports"))
    monkeypatch.setenv("PIPELINE_LOG_DIR", str(base / "logs"))
    monkeypatch.setenv("RETAIL_LOCAL_FILE", str(ROOT / "data/sample/online_retail_sample.csv"))
    monkeypatch.setenv("FX_LOCAL_FILE", str(ROOT / "data/sample/fx_rates_gbp.csv"))
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.delenv("TELEGRAM_CHAT_ID", raising=False)


@pytest.fixture
def isolated_env(tmp_path, monkeypatch):
    _point_env_to(monkeypatch, tmp_path)
    return tmp_path


@pytest.fixture(scope="session")
def pipeline_run(tmp_path_factory):
    """Run the complete pipeline once on the sample data (two incremental runs + one no-op
    re-run) and return the run ids and the directory."""
    mp = pytest.MonkeyPatch()
    base = tmp_path_factory.mktemp("e2e")
    _point_env_to(mp, base)
    from src.pipeline import run_all

    first = run_all(until_month="2010-12", run_id="test_run_1")
    second = run_all(run_id="test_run_2")
    rerun = run_all(run_id="test_run_3")
    yield {"base": base, "runs": [first, second, rerun]}
    mp.undo()
