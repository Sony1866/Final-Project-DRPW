"""Capture real input/output evidence for the report as terminal-style screenshots.

Every image is produced by actually running the command shown in it (nothing is typed by
hand): the raw CSV, a live Frankfurter API response, the pytest suite, ``dbt build`` and
queries on the DuckDB warehouse. The raw text is kept next to the image in
reports/screens/*.txt so the figure can be checked against it.

Usage: python scripts/capture_outputs.py [name ...]   (default: all)
Run it after the pipeline, then rebuild the report with scripts/build_report.py.
"""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib import font_manager  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
FIG = ROOT / "reports" / "figures"
TXT = ROOT / "reports" / "screens"
PY = sys.executable
DB = "data/warehouse/retail.duckdb"


def sql(query: str, max_width: int = 118) -> tuple[str, str]:
    """(prompt shown in the image, command that runs the query on the warehouse)."""
    code = (
        f"import duckdb; con = duckdb.connect('{DB}', read_only=True); "
        f"con.sql({query!r}).show(max_width={max_width}, max_rows=40)"
    )
    shown = "retail.duckdb> " + "\n               ".join(textwrap.wrap(query, 95))
    return shown, f'{PY} -c "{code}"'


def dbt_env() -> dict:
    return {
        "WAREHOUSE_PATH": str(ROOT / DB),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }


SCREENS: dict[str, dict] = {
    "input_raw_csv": {
        "shown": "$ head -n 11 data/landing/online_retail/online_retail_II.csv",
        "cmd": "head -n 11 data/landing/online_retail/online_retail_II.csv",
    },
    "input_fx_api": {
        "shown": '$ curl -s "https://api.frankfurter.dev/v1/2011-11-01..2011-11-04'
        '?base=GBP&symbols=USD,EUR" | python -m json.tool',
        "cmd": 'curl -s -m 30 "https://api.frankfurter.dev/v1/2011-11-01..2011-11-04'
        f'?base=GBP&symbols=USD,EUR" | {PY} -m json.tool',
    },
    "output_pytest": {
        "shown": "$ pytest -v tests/ | tail -n 24",
        "cmd": f"{PY} -m pytest -v -p no:cacheprovider tests/ 2>&1 | tail -n 24",
        "timeout": 900,
    },
    "output_dbt_build": {
        "shown": "$ dbt build --project-dir dbt --profiles-dir dbt | tail -n 30",
        "cmd": "dbt build --project-dir dbt --profiles-dir dbt --no-use-colors "
        "--target-path data/dbt/target --log-path data/dbt/logs 2>&1 | tail -n 30",
        "env": dbt_env(),
        "timeout": 600,
    },
    "output_fact_sales": sql(
        "SELECT invoice_no, invoice_ts, quantity, unit_price_gbp, amount_gbp, amount_usd, "
        "is_cancellation AS is_cancel, invoice_month FROM dw.fact_sales "
        "ORDER BY invoice_ts, sales_line_id LIMIT 8;"
    ),
    "output_monthly_sales": sql(
        "SELECT year_month, net_revenue_gbp, net_revenue_usd, orders, active_customers, "
        "round(avg_order_value_gbp, 2) AS aov_gbp, round(cancellation_rate, 3) AS cancel_rate "
        "FROM mart.monthly_sales ORDER BY year_month DESC LIMIT 12;"
    ),
    "output_customer_segments": sql(
        "SELECT customer_id, recency_days, frequency, round(monetary_gbp, 2) AS monetary_gbp, "
        "country, segment, model_version, snapshot_date FROM mart.customer_segments "
        "ORDER BY monetary_gbp DESC LIMIT 10;",
        max_width=150,
    ),
}
for k, v in list(SCREENS.items()):
    if isinstance(v, tuple):
        SCREENS[k] = {"shown": v[0], "cmd": v[1]}


def run(spec: dict) -> str:
    env = {**os.environ, **spec.get("env", {})}
    res = subprocess.run(
        spec["cmd"], shell=True, cwd=ROOT, env=env, capture_output=True, text=True,
        timeout=spec.get("timeout", 120),
    )  # fmt: skip
    out = (res.stdout + res.stderr).rstrip("\n")
    if not out.strip():
        raise RuntimeError(f"no output from: {spec['cmd']}")
    return out


def mono_font() -> str:
    for name in ("DejaVu Sans Mono", "Noto Sans Mono", "Liberation Mono"):
        if any(f.name == name for f in font_manager.fontManager.ttflist):
            return name
    return "monospace"


def render(prompt: str, output: str, path: Path) -> None:
    lines = prompt.splitlines() + output.splitlines()
    n_prompt = len(prompt.splitlines())
    width = max(len(s) for s in lines)
    fs = 9.0
    char_w, line_h = fs * 0.6 / 72, fs * 1.2 / 72  # inches
    pad, bar = 0.18, 0.30
    w = max(width * char_w + 2 * pad, 6.0)
    h = len(lines) * line_h + 2 * pad + bar
    fig = plt.figure(figsize=(w, h))
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_xlim(0, w)
    ax.set_ylim(h, 0)
    ax.axis("off")
    fig.patch.set_facecolor("#1e1e1e")
    ax.add_patch(plt.Rectangle((0, 0), w, bar, color="#323232"))
    for i, c in enumerate(("#ff5f56", "#ffbd2e", "#27c93f")):
        ax.add_patch(plt.Circle((0.2 + i * 0.2, bar / 2), 0.055, color=c))
    ax.text(w / 2, bar / 2, "Terminal - Final Project DPW", color="#bbbbbb", ha="center",
            va="center", fontsize=8, family="sans-serif")  # fmt: skip
    font = mono_font()
    for i, s in enumerate(lines):
        ax.text(pad, bar + pad + (i + 0.5) * line_h, s, family=font, fontsize=fs, va="center",
                color="#7ee787" if i < n_prompt else "#e6e6e6")  # fmt: skip
    fig.savefig(path, dpi=200, facecolor=fig.get_facecolor())
    plt.close(fig)


def main(names: list[str]) -> None:
    FIG.mkdir(parents=True, exist_ok=True)
    TXT.mkdir(parents=True, exist_ok=True)
    for name in names or SCREENS:
        spec = SCREENS[name]
        print(f"[capture] {name}: {spec['cmd'][:90]}", flush=True)
        out = run(spec)
        (TXT / f"{name}.txt").write_text(spec["shown"] + "\n" + out + "\n")
        render(spec["shown"], out, FIG / f"screen_{name}.png")


if __name__ == "__main__":
    main(sys.argv[1:])
