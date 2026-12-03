"""Exploratory analysis on the warehouse + quantified impact of the cleaning decisions."""

from __future__ import annotations

import json

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

from src.analytics.style import PALETTE, SEQUENTIAL, apply_style, savefig  # noqa: E402
from src.common.config import get_settings  # noqa: E402
from src.common.db import connect  # noqa: E402
from src.common.logging_utils import get_logger  # noqa: E402

log = get_logger("analytics.eda")


def cleaning_impact(con) -> list[dict]:
    """Compare headline numbers on the raw layer vs. after each cleaning decision."""
    s = get_settings()
    raw_glob = str(s.raw_dir / "online_retail" / "*" / "*.parquet")
    raw = con.execute(
        f"""
        SELECT count(*) AS lines,
               round(sum(TRY_CAST("Quantity" AS DOUBLE) * TRY_CAST("Price" AS DOUBLE)), 0) AS revenue,
               count(DISTINCT nullif("Customer ID", '')) AS customers
        FROM read_parquet('{raw_glob}')
        """
    ).fetchone()
    steps = [("Raw (as downloaded)", *raw)]
    q = """SELECT count(*), round(sum(amount_gbp), 0),
                  count(DISTINCT customer_id) FILTER (WHERE NOT is_guest) FROM dw.v_sales WHERE {w}"""
    steps.append(("After validation + de-duplication", *con.execute(q.format(w="TRUE")).fetchone()))
    steps.append(
        ("Excluding service lines (postage, fees)", *con.execute(q.format(w="product_type = 'merchandise'")).fetchone())
    )
    steps.append(
        (
            "Excluding extreme outliers",
            *con.execute(q.format(w="product_type = 'merchandise' AND NOT is_outlier")).fetchone(),
        )
    )
    steps.append(
        (
            "Identified customers only (segmentation input)",
            *con.execute(q.format(w="product_type = 'merchandise' AND NOT is_outlier AND NOT is_guest")).fetchone(),
        )
    )
    return [{"step": a, "lines": int(b), "net_revenue_gbp": float(c), "customers": int(d)} for a, b, c, d in steps]


def run_eda(run_id: str) -> dict:
    s = get_settings()
    apply_style()
    with connect() as con:
        monthly = con.execute("SELECT * FROM mart.monthly_sales ORDER BY year_month").df()
        country = con.execute("SELECT * FROM mart.country_sales").df()
        product = con.execute("SELECT * FROM mart.product_sales LIMIT 10").df()
        heat = con.execute(
            """SELECT day_of_week, invoice_hour, sum(amount_gbp) AS revenue FROM dw.v_sales
               WHERE product_type='merchandise' AND NOT is_outlier AND NOT is_cancellation
               GROUP BY ALL"""
        ).df()
        order_values = con.execute(
            """SELECT invoice_no, sum(amount_gbp) AS order_value FROM dw.v_sales
               WHERE product_type='merchandise' AND NOT is_outlier AND NOT is_cancellation
               GROUP BY 1"""
        ).df()
        guest_share = con.execute(
            """SELECT round(sum(amount_gbp) FILTER (WHERE is_guest) / sum(amount_gbp), 4)
               FROM dw.v_sales WHERE product_type='merchandise' AND NOT is_outlier"""
        ).fetchone()[0]
        impact = cleaning_impact(con)
        quarantine = con.execute(
            """SELECT rule, sum(failed) AS failed FROM audit.dq_results
               WHERE layer='validated' AND severity='reject' AND failed > 0
               AND run_id IN (SELECT DISTINCT run_id FROM audit.dq_results) GROUP BY 1 ORDER BY 2 DESC"""
        ).df()

    # 1. monthly revenue trend
    fig, ax = plt.subplots(figsize=(9, 3.4))
    x = np.arange(len(monthly))
    ax.plot(x, monthly["net_revenue_gbp"] / 1e3, marker="o", ms=4, color=PALETTE[0])
    ax.set_xticks(x[::2])
    ax.set_xticklabels(monthly["year_month"].iloc[::2], rotation=45, ha="right")
    ax.set_ylabel("Net revenue (GBP thousand)")
    ax.set_title("Monthly net revenue (merchandise, after returns)")
    peak = int(monthly["net_revenue_gbp"].idxmax())
    ax.annotate(
        f"peak {monthly['year_month'][peak]}: £{monthly['net_revenue_gbp'][peak] / 1e6:.2f}M",
        (peak, monthly["net_revenue_gbp"][peak] / 1e3),
        xytext=(-110, -5),
        textcoords="offset points",
        fontsize=8,
        color="#444",
    )
    if monthly["year_month"].iloc[-1] == "2011-12":
        ax.annotate(
            "Dec 2011: partial month (to 9 Dec)",
            (x[-1], monthly["net_revenue_gbp"].iloc[-1] / 1e3),
            xytext=(-160, 10),
            textcoords="offset points",
            fontsize=8,
            color="#444",
        )
    savefig(fig, "eda_monthly_revenue.png")

    # 2. countries (excluding UK, shown separately in the title because it dominates)
    uk = country[country["country_name"] == "United Kingdom"]["net_revenue_gbp"].sum()
    share_uk = uk / country["net_revenue_gbp"].sum()
    top = country[country["country_name"] != "United Kingdom"].head(10).iloc[::-1]
    fig, ax = plt.subplots(figsize=(7, 3.6))
    ax.barh(top["country_name"], top["net_revenue_gbp"] / 1e3, color=PALETTE[0], height=0.6)
    ax.set_xlabel("Net revenue (GBP thousand)")
    ax.set_title(f"Top-10 export countries (UK = {share_uk:.0%} of revenue, not shown)")
    ax.grid(axis="y", visible=False)
    savefig(fig, "eda_top_countries.png")

    # 3. products
    tp = product.iloc[::-1]
    fig, ax = plt.subplots(figsize=(7, 3.6))
    ax.barh(tp["description"].str.slice(0, 34), tp["net_revenue_gbp"] / 1e3, color=PALETTE[0], height=0.6)
    ax.set_xlabel("Net revenue (GBP thousand)")
    ax.set_title("Top-10 products by net revenue")
    ax.grid(axis="y", visible=False)
    savefig(fig, "eda_top_products.png")

    # 4. weekday x hour heatmap (sequential single hue)
    from matplotlib.colors import LinearSegmentedColormap

    pivot = heat.pivot_table(index="day_of_week", columns="invoice_hour", values="revenue", fill_value=0)
    cmap = LinearSegmentedColormap.from_list("seq", ["#f4f8fd"] + SEQUENTIAL)
    fig, ax = plt.subplots(figsize=(9, 2.8))
    im = ax.imshow(pivot.values / 1e3, aspect="auto", cmap=cmap)
    days = {1: "Mon", 2: "Tue", 3: "Wed", 4: "Thu", 5: "Fri", 6: "Sat", 7: "Sun"}
    ax.set_yticks(range(len(pivot.index)))
    ax.set_yticklabels([days[d] for d in pivot.index])
    ax.set_xticks(range(len(pivot.columns)))
    ax.set_xticklabels([f"{h:02d}" for h in pivot.columns])
    ax.set_xlabel("Hour of day")
    ax.grid(False)
    ax.set_title("When is revenue generated? (GBP thousand, all months)")
    fig.colorbar(im, ax=ax, fraction=0.025)
    savefig(fig, "eda_weekday_hour.png")

    # 5. order value distribution
    ov = order_values["order_value"]
    fig, ax = plt.subplots(figsize=(7, 3.2))
    ax.hist(np.log10(ov[ov > 0]), bins=60, color=PALETTE[0], edgecolor="white", linewidth=0.5)
    ax.set_xticks([0, 1, 2, 3, 4])
    ax.set_xticklabels(["£1", "£10", "£100", "£1k", "£10k"])
    ax.set_xlabel("Order value (log scale)")
    ax.set_ylabel("Orders")
    ax.set_title(f"Order value distribution (median £{ov.median():.0f})")
    savefig(fig, "eda_order_value.png")

    # 6. cancellation rate
    fig, ax = plt.subplots(figsize=(9, 2.8))
    ax.plot(x, monthly["cancellation_rate"] * 100, marker="o", ms=4, color=PALETTE[0])
    ax.set_xticks(x[::2])
    ax.set_xticklabels(monthly["year_month"].iloc[::2], rotation=45, ha="right")
    ax.set_ylabel("% of invoices")
    ax.set_title("Share of invoices that are cancellations")
    savefig(fig, "eda_cancellation_rate.png")

    # 7. quarantine reasons
    if len(quarantine):
        qd = quarantine.iloc[::-1]
        fig, ax = plt.subplots(figsize=(7, 2.6))
        ax.barh(qd["rule"], qd["failed"], color=PALETTE[0], height=0.6)
        ax.set_xlabel("Rows failing rule (a row may fail several)")
        ax.set_title("Quarantine reasons (data contract, reject rules)")
        ax.grid(axis="y", visible=False)
        savefig(fig, "dq_quarantine_reasons.png")

    yoy = None
    m = monthly.set_index("year_month")["net_revenue_gbp"]
    if "2010-11" in m and "2011-11" in m:
        yoy = round(float(m["2011-11"] / m["2010-11"] - 1), 4)
    summary = {
        "run_id": run_id,
        "months": int(len(monthly)),
        "net_revenue_gbp_total": round(float(monthly["net_revenue_gbp"].sum()), 2),
        "net_revenue_usd_total": round(float(monthly["net_revenue_usd"].sum()), 2),
        "orders_total": int(monthly["orders"].sum()),
        "uk_revenue_share": round(float(share_uk), 4),
        "guest_revenue_share": float(guest_share or 0),
        "median_order_value_gbp": round(float(ov.median()), 2),
        "avg_cancellation_rate": round(float(monthly["cancellation_rate"].mean()), 4),
        "peak_month": monthly["year_month"][peak],
        "nov_yoy_growth": yoy,
        "top_countries_ex_uk": top.iloc[::-1][["country_name", "net_revenue_gbp"]].to_dict("records"),
        "top_products": product[["stock_code", "description", "net_revenue_gbp"]].to_dict("records"),
        "busiest_hour": int(heat.groupby("invoice_hour")["revenue"].sum().idxmax()),
        "cleaning_impact": impact,
        "monthly": monthly.to_dict("records"),
    }
    (s.reports_dir / "eda_summary.json").write_text(json.dumps(summary, indent=2, default=str))
    log.info("EDA written: %d months, total net revenue £%.0f", len(monthly), summary["net_revenue_gbp_total"])
    return {k: summary[k] for k in ("months", "net_revenue_gbp_total", "orders_total", "peak_month")}
