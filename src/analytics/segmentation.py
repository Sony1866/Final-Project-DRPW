"""Main analytical output: RFM customer segmentation with K-Means.

Business question: *which groups of customers exist, how valuable are they and how should
marketing treat each group?*

Input is ``dw.v_sales`` (warehouse output of the pipeline) restricted to identified
customers, merchandise lines and non-outlier lines; returns (cancellations) are netted in
monetary value. Every customer row written to ``mart.customer_segments`` carries the
pipeline ``run_id`` and model version, so results are traceable to the dataset version.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import joblib
import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.metrics import adjusted_rand_score, davies_bouldin_score, silhouette_score
from sklearn.preprocessing import StandardScaler

from src.common.config import get_settings
from src.common.db import connect
from src.common.logging_utils import get_logger

log = get_logger("analytics.segmentation")
MODEL_VERSION = "rfm-kmeans-1.0"
K_RANGE = range(2, 9)

RFM_SQL = """
SELECT customer_id,
       date_diff('day', max(full_date) FILTER (WHERE NOT is_cancellation), ?::DATE) AS recency_days,
       count(DISTINCT invoice_no) FILTER (WHERE NOT is_cancellation)          AS frequency,
       round(sum(amount_gbp), 2)                                              AS monetary_gbp,
       round(sum(amount_gbp) FILTER (WHERE is_cancellation) * -1, 2)          AS returned_gbp,
       min(full_date)                                                         AS first_purchase,
       max(full_date)                                                         AS last_purchase,
       any_value(country_name)                                                AS country
FROM dw.v_sales
WHERE NOT is_guest AND product_type = 'merchandise' AND NOT is_outlier
GROUP BY customer_id
"""


def build_rfm(con) -> tuple[pd.DataFrame, pd.Timestamp, dict]:
    max_date = con.execute("SELECT max(full_date) FROM dw.v_sales").fetchone()[0]
    snapshot = pd.Timestamp(max_date) + pd.Timedelta(days=1)
    rfm = con.execute(RFM_SQL, [snapshot.date()]).df()
    n_all = len(rfm)
    # customers with only returns, or net value <= 0, cannot be scored meaningfully
    rfm = rfm[(rfm["frequency"] > 0) & (rfm["monetary_gbp"] > 0)].reset_index(drop=True)
    rfm["returned_gbp"] = rfm["returned_gbp"].fillna(0.0)
    return rfm, snapshot, {"customers_total": n_all, "customers_excluded_non_positive": n_all - len(rfm)}


def rfm_features(rfm: pd.DataFrame) -> np.ndarray:
    """log1p reduces the heavy right skew of F and M; standardise so each has equal weight."""
    X = np.column_stack(
        [
            np.log1p(rfm["recency_days"].astype(float)),
            np.log1p(rfm["frequency"].astype(float)),
            np.log1p(rfm["monetary_gbp"].astype(float)),
        ]
    )
    return StandardScaler().fit_transform(X)


def select_k(X: np.ndarray, random_state: int) -> tuple[int, pd.DataFrame]:
    rows = []
    sample = min(len(X), 5000)
    for k in K_RANGE:
        km = KMeans(n_clusters=k, n_init=10, random_state=random_state).fit(X)
        rows.append(
            {
                "k": k,
                "inertia": km.inertia_,
                "silhouette": silhouette_score(X, km.labels_, sample_size=sample, random_state=random_state),
                "davies_bouldin": davies_bouldin_score(X, km.labels_),
            }
        )
    scores = pd.DataFrame(rows)
    # business constraint: at least 4 segments to be actionable; pick best silhouette among k>=4
    candidates = scores[scores["k"] >= 4]
    best_k = int(candidates.loc[candidates["silhouette"].idxmax(), "k"])
    return best_k, scores


def name_segments(profile: pd.DataFrame, overall: pd.Series) -> dict[int, str]:
    """Business names from cluster medians vs. the overall customer medians.

    The cluster with the best combined RFM rank is "Champions"; every other cluster is
    named by two questions: did it buy recently (recency below the overall median)? does it
    buy often (frequency above the overall median)?
    """
    score = -profile["recency_days"].rank() + profile["frequency"].rank() + profile["monetary_gbp"].rank()
    best = score.idxmax()
    mapping: dict[int, str] = {best: "Champions"}
    for cl, row in profile.drop(index=best).sort_values("monetary_gbp", ascending=False).iterrows():
        recent = row["recency_days"] < overall["recency_days"]
        frequent = row["frequency"] > overall["frequency"]
        name = {
            (True, True): "Loyal Customers",
            (True, False): "New / Promising",
            (False, True): "At Risk",
            (False, False): "Lost / Hibernating",
        }[(bool(recent), bool(frequent))]
        while name in mapping.values():
            name += " (2)"
        mapping[cl] = name
    return mapping


def stability(X: np.ndarray, k: int, random_state: int, n_boot: int = 10) -> float:
    """Mean ARI between the reference model and models fitted on bootstrap samples."""
    ref = KMeans(n_clusters=k, n_init=10, random_state=random_state).fit(X)
    rng = np.random.default_rng(random_state)
    scores = []
    for i in range(n_boot):
        idx = rng.choice(len(X), size=len(X), replace=True)
        km = KMeans(n_clusters=k, n_init=10, random_state=random_state + i + 1).fit(X[idx])
        scores.append(adjusted_rand_score(ref.predict(X), km.predict(X)))
    return float(np.mean(scores))


def rule_based_rfm(rfm: pd.DataFrame) -> pd.Series:
    """Classic quintile RFM score (baseline to compare the clustering against)."""
    r = pd.qcut(rfm["recency_days"].rank(method="first"), 5, labels=[5, 4, 3, 2, 1]).astype(int)
    f = pd.qcut(rfm["frequency"].rank(method="first"), 5, labels=[1, 2, 3, 4, 5]).astype(int)
    m = pd.qcut(rfm["monetary_gbp"].rank(method="first"), 5, labels=[1, 2, 3, 4, 5]).astype(int)
    return r.astype(str) + f.astype(str) + m.astype(str)


def run_segmentation(run_id: str) -> dict:
    s = get_settings()
    with connect() as con:
        rfm, snapshot, excl = build_rfm(con)
    X = rfm_features(rfm)
    best_k, scores = select_k(X, s.random_state)
    km = KMeans(n_clusters=best_k, n_init=20, random_state=s.random_state).fit(X)
    rfm["cluster"] = km.labels_

    profile = rfm.groupby("cluster")[["recency_days", "frequency", "monetary_gbp"]].median()
    overall = rfm[["recency_days", "frequency", "monetary_gbp"]].median()
    mapping = name_segments(profile, overall)
    rfm["segment"] = rfm["cluster"].map(mapping)
    rfm["rfm_score"] = rule_based_rfm(rfm)

    ari = stability(X, best_k, s.random_state)
    sil = float(silhouette_score(X, km.labels_, sample_size=min(len(X), 5000), random_state=s.random_state))
    dbi = float(davies_bouldin_score(X, km.labels_))

    summary = (
        rfm.groupby("segment")
        .agg(
            customers=("customer_id", "count"),
            recency_median=("recency_days", "median"),
            frequency_median=("frequency", "median"),
            monetary_median=("monetary_gbp", "median"),
            monetary_total=("monetary_gbp", "sum"),
        )
        .sort_values("monetary_total", ascending=False)
    )
    summary["customer_share"] = summary["customers"] / summary["customers"].sum()
    summary["revenue_share"] = summary["monetary_total"] / summary["monetary_total"].sum()

    # ---- persist (traceable to pipeline run) ------------------------------------
    out = rfm.assign(
        run_id=run_id,
        model_version=MODEL_VERSION,
        snapshot_date=snapshot.date(),
        scored_at=datetime.now(timezone.utc).replace(tzinfo=None),
    )
    with connect() as con:
        con.register("seg_df", out)
        con.execute("CREATE OR REPLACE TABLE mart.customer_segments AS SELECT * FROM seg_df")
        con.register("seg_sum", summary.reset_index())
        con.execute("CREATE OR REPLACE TABLE mart.segment_summary AS SELECT * FROM seg_sum")
        con.register("k_scores", scores)
        con.execute("CREATE OR REPLACE TABLE mart.segmentation_k_selection AS SELECT * FROM k_scores")
    joblib.dump({"model": km, "mapping": mapping, "version": MODEL_VERSION}, s.models_dir / "rfm_kmeans.joblib")

    metrics = {
        "run_id": run_id,
        "model_version": MODEL_VERSION,
        "snapshot_date": str(snapshot.date()),
        "customers_scored": int(len(rfm)),
        **excl,
        "k": best_k,
        "silhouette": round(sil, 4),
        "davies_bouldin": round(dbi, 4),
        "bootstrap_ari": round(ari, 4),
        "k_selection": scores.round(4).to_dict(orient="records"),
        "segments": json.loads(summary.round(4).reset_index().to_json(orient="records")),
    }
    (s.reports_dir / "segmentation_metrics.json").write_text(json.dumps(metrics, indent=2))
    _plots(rfm, scores, summary, best_k)
    log.info("segmentation: k=%d silhouette=%.3f ARI=%.3f", best_k, sil, ari)
    return {k: metrics[k] for k in ("customers_scored", "k", "silhouette", "davies_bouldin", "bootstrap_ari")}


def _plots(rfm: pd.DataFrame, scores: pd.DataFrame, summary: pd.DataFrame, best_k: int) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    from src.analytics.style import PALETTE, apply_style, savefig

    apply_style()
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9, 3.2))
    ax1.plot(scores["k"], scores["inertia"], marker="o", ms=5, color=PALETTE[0])
    ax1.set_title("Elbow: inertia")
    ax2.plot(scores["k"], scores["silhouette"], marker="o", ms=5, color=PALETTE[0])
    ax2.set_title(f"Silhouette (selected k = {best_k})")
    for ax in (ax1, ax2):
        ax.axvline(best_k, color="#888", ls="--", lw=1)
        ax.set_xlabel("Number of clusters k")
    savefig(fig, "seg_k_selection.png")

    segs = summary.index.tolist()
    colors = {sname: PALETTE[i % len(PALETTE)] for i, sname in enumerate(segs)}
    fig, axes = plt.subplots(1, 2, figsize=(10, 4))
    for sname in segs:
        d = rfm[rfm["segment"] == sname]
        axes[0].scatter(d["recency_days"], d["monetary_gbp"], s=6, alpha=0.5, color=colors[sname], label=sname)
        axes[1].scatter(d["frequency"], d["monetary_gbp"], s=6, alpha=0.5, color=colors[sname])
    for ax, xl in zip(axes, ["Recency (days since last purchase)", "Frequency (orders)"], strict=False):
        ax.set_yscale("log")
        ax.set_xlabel(xl)
        ax.set_ylabel("Monetary (GBP, log scale)")
    axes[1].set_xscale("log")
    axes[0].legend(markerscale=3, fontsize=8, frameon=False)
    fig.suptitle("Customer segments in RFM space")
    savefig(fig, "seg_scatter.png")

    fig, ax = plt.subplots(figsize=(8, 3.6))
    x = np.arange(len(segs))
    ax.bar(x - 0.2, summary["customer_share"] * 100, width=0.4, color=PALETTE[0], label="% of customers")
    ax.bar(x + 0.2, summary["revenue_share"] * 100, width=0.4, color=PALETTE[1], label="% of net revenue")
    ax.set_xticks(x)
    ax.set_xticklabels(segs, rotation=15, ha="right")
    ax.set_ylabel("%")
    ax.set_title("Segment size vs. revenue contribution")
    ax.legend(frameon=False)
    savefig(fig, "seg_share.png")
