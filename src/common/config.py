"""Central configuration. Every value can be overridden through environment variables
so the same code runs locally, in CI and inside the Airflow containers."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _load_dotenv() -> None:
    """Load key=value pairs from PROJECT_ROOT/.env for local CLI runs (Docker Compose
    loads .env itself). Skipped under pytest; never overrides already-set env vars."""
    if os.getenv("PYTEST_CURRENT_TEST"):
        return
    env_file = PROJECT_ROOT / ".env"
    if not env_file.is_file():
        return
    for raw in env_file.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key:
            os.environ.setdefault(key, val)


def _env_path(name: str, default: Path) -> Path:
    value = os.getenv(name)
    return Path(value).resolve() if value else default


@dataclass(frozen=True)
class Settings:
    project_root: Path = PROJECT_ROOT
    data_dir: Path = field(default_factory=lambda: _env_path("DATA_DIR", PROJECT_ROOT / "data"))
    warehouse_path: Path = field(
        default_factory=lambda: _env_path(
            "WAREHOUSE_PATH", _env_path("DATA_DIR", PROJECT_ROOT / "data") / "warehouse" / "retail.duckdb"
        )
    )
    contract_path: Path = field(
        default_factory=lambda: _env_path("CONTRACT_PATH", PROJECT_ROOT / "config" / "data_contract.yml")
    )
    reports_dir: Path = field(default_factory=lambda: _env_path("REPORTS_DIR", PROJECT_ROOT / "reports"))
    logs_dir: Path = field(default_factory=lambda: _env_path("PIPELINE_LOG_DIR", PROJECT_ROOT / "logs"))

    # Source: Kaggle dataset (mirror of UCI Online Retail II, CC BY 4.0)
    kaggle_dataset: str = field(default_factory=lambda: os.getenv("KAGGLE_DATASET", "mashlyn/online-retail-ii-uci"))
    kaggle_file: str = field(default_factory=lambda: os.getenv("KAGGLE_FILE", "online_retail_II.csv"))
    # Fallback source when Kaggle credentials are not available
    uci_url: str = field(
        default_factory=lambda: os.getenv(
            "UCI_URL", "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"
        )
    )

    # Source: Frankfurter public FX API (European Central Bank reference rates)
    fx_api_url: str = field(default_factory=lambda: os.getenv("FX_API_URL", "https://api.frankfurter.dev/v1"))
    fx_base: str = field(default_factory=lambda: os.getenv("FX_BASE", "GBP"))
    fx_symbols: tuple[str, ...] = field(default_factory=lambda: tuple(os.getenv("FX_SYMBOLS", "USD,EUR").split(",")))
    fx_start_date: str = field(default_factory=lambda: os.getenv("FX_START_DATE", "2009-11-01"))
    fx_end_date: str = field(default_factory=lambda: os.getenv("FX_END_DATE", "2011-12-31"))
    http_timeout: float = field(default_factory=lambda: float(os.getenv("HTTP_TIMEOUT", "20")))
    http_max_retries: int = field(default_factory=lambda: int(os.getenv("HTTP_MAX_RETRIES", "5")))
    http_backoff_base: float = field(default_factory=lambda: float(os.getenv("HTTP_BACKOFF_BASE", "1.0")))
    http_min_interval: float = field(default_factory=lambda: float(os.getenv("HTTP_MIN_INTERVAL", "0.5")))

    # Monitoring / alerting
    alert_webhook_url: str | None = field(default_factory=lambda: os.getenv("ALERT_WEBHOOK_URL") or None)
    telegram_bot_token: str | None = field(default_factory=lambda: os.getenv("TELEGRAM_BOT_TOKEN") or None)
    telegram_chat_id: str | None = field(default_factory=lambda: os.getenv("TELEGRAM_CHAT_ID") or None)

    # Analytics
    random_state: int = field(default_factory=lambda: int(os.getenv("RANDOM_STATE", "42")))

    # ---- derived layer locations -------------------------------------------------
    @property
    def landing_dir(self) -> Path:
        return self.data_dir / "landing"

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def validated_dir(self) -> Path:
        return self.data_dir / "validated"

    @property
    def quarantine_dir(self) -> Path:
        return self.data_dir / "quarantine"

    @property
    def staging_dir(self) -> Path:
        return self.data_dir / "staging"

    @property
    def state_dir(self) -> Path:
        return self.data_dir / "state"

    @property
    def models_dir(self) -> Path:
        return self.data_dir / "models"

    @property
    def figures_dir(self) -> Path:
        return self.reports_dir / "figures"

    def ensure_dirs(self) -> None:
        for p in (
            self.landing_dir,
            self.raw_dir,
            self.validated_dir,
            self.quarantine_dir,
            self.staging_dir,
            self.state_dir,
            self.models_dir,
            self.warehouse_path.parent,
            self.figures_dir,
            self.logs_dir,
        ):
            p.mkdir(parents=True, exist_ok=True)


def get_settings() -> Settings:
    """Settings are re-read on each call so tests can monkeypatch env vars."""
    _load_dotenv()
    s = Settings()
    s.ensure_dirs()
    return s
