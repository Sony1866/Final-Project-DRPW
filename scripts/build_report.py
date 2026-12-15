"""Build reports/final_report.md and reports/Laporan_Akhir.pdf from the report template.

Numbers in the report are NOT typed by hand: ``{{name}}`` placeholders are filled from the
pipeline outputs (reports/*.json and the DuckDB audit/mart tables), so the report is
traceable to a concrete pipeline run.

Usage: python scripts/build_report.py
"""

from __future__ import annotations

import json
import re
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from reportlab.lib import colors  # noqa: E402
from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY  # noqa: E402
from reportlab.lib.pagesizes import A4  # noqa: E402
from reportlab.lib.styles import ParagraphStyle  # noqa: E402
from reportlab.lib.units import cm  # noqa: E402
from reportlab.pdfbase import pdfmetrics  # noqa: E402
from reportlab.pdfbase.ttfonts import TTFont  # noqa: E402
from reportlab.platypus import (  # noqa: E402
    Image,
    KeepTogether,
    ListFlowable,
    ListItem,
    PageBreak,
    Paragraph,
    Preformatted,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)
from reportlab.platypus.tableofcontents import TableOfContents  # noqa: E402

from src.common.db import connect  # noqa: E402

REPORTS = ROOT / "reports"
TEMPLATE = REPORTS / "final_report.template.md"


# ----------------------------------------------------------------------------- values
def fmt_int(x) -> str:
    return f"{int(x):,}".replace(",", ".")


def fmt_num(x, d=2) -> str:
    s = f"{float(x):,.{d}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


def pct(x, d=1) -> str:
    return fmt_num(100 * float(x), d) + "%"


def md_table(header: list[str], rows: list[list]) -> str:
    out = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


STEP_ID = {
    "Raw (as downloaded)": "Data mentah (hasil unduhan)",
    "After validation + de-duplication": "Setelah validasi dan penghapusan duplikat",
    "Excluding service lines (postage, fees)": "Tanpa baris jasa (ongkos kirim, biaya)",
    "Excluding extreme outliers": "Tanpa outlier ekstrem",
    "Identified customers only (segmentation input)": "Hanya pelanggan ber-ID (input segmentasi)",
}


def collect() -> dict[str, str]:
    eda = json.loads((REPORTS / "eda_summary.json").read_text())
    seg = json.loads((REPORTS / "segmentation_metrics.json").read_text())
    health = json.loads((REPORTS / "pipeline_health.json").read_text())
    manifest = json.loads((ROOT / "data/landing/online_retail/_manifest.json").read_text())
    v: dict[str, str] = {}

    with connect(read_only=True) as con:
        q = lambda sql: con.execute(sql).fetchone()[0]  # noqa: E731
        # latest count per (month, layer); correlated subquery works on DuckDB 1.x and 2.x
        latest = """lc.recorded_at = (SELECT max(l2.recorded_at) FROM audit.layer_counts l2
                      WHERE l2.invoice_month = lc.invoice_month AND l2.layer = lc.layer)"""
        layers = dict(
            con.execute(f"SELECT layer, sum(row_count) FROM audit.layer_counts lc WHERE {latest} GROUP BY 1").fetchall()
        )
        v["raw_rows"] = fmt_int(layers["raw"])
        v["quarantine_rows"] = fmt_int(layers["quarantine"])
        v["quarantine_pct"] = pct(layers["quarantine"] / layers["raw"], 2)
        v["validated_rows"] = fmt_int(layers["validated"])
        v["dups_removed"] = fmt_int(layers["duplicates_removed"])
        v["fact_rows"] = fmt_int(q("SELECT count(*) FROM dw.fact_sales"))
        v["guest_rows"] = fmt_int(q("SELECT count(*) FROM dw.fact_sales WHERE customer_key = 0"))
        v["cancel_rows"] = fmt_int(q("SELECT count(*) FROM dw.fact_sales WHERE is_cancellation"))
        v["service_rows"] = fmt_int(q("SELECT count(*) FROM dw.fact_sales WHERE is_non_product"))
        v["outlier_rows"] = fmt_int(q("SELECT count(*) FROM dw.fact_sales WHERE is_outlier"))
        for t in ("dim_date", "dim_customer", "dim_product", "dim_country"):
            v[t] = fmt_int(q(f"SELECT count(*) FROM dw.{t}"))
        rej = con.execute(
            f"""SELECT invoice_month, max(CASE WHEN layer='quarantine' THEN row_count END)::DOUBLE
                       / max(CASE WHEN layer='raw' THEN row_count END)
                FROM audit.layer_counts lc WHERE {latest} GROUP BY 1 ORDER BY 2 DESC LIMIT 1"""
        ).fetchone()
        v["max_month_reject"] = f"{pct(rej[1], 2)} ({rej[0]})"

        dq = con.execute(
            """SELECT d.rule, d.severity, sum(d.failed) FROM audit.dq_results d
               JOIN (SELECT batch, max(checked_at) AS checked_at FROM audit.dq_results
                     WHERE layer='validated' GROUP BY 1) l USING (batch, checked_at)
               WHERE d.layer='validated'
               GROUP BY 1, 2 ORDER BY 3 DESC, 1"""
        ).fetchall()
        named = [r for r in dq if not r[0].startswith(("type_", "required_"))]
        implicit_fail = sum(r[2] for r in dq if r[0].startswith(("type_", "required_")))
        rows = [[r, s, fmt_int(n), pct(n / layers["raw"], 3)] for r, s, n in named]
        rows.append(["type_* dan required_* (dari skema)", "reject", fmt_int(implicit_fail), pct(0, 3)])
        v["table:dq_rules"] = md_table(["Aturan", "Tingkat", "Baris gagal", "Persentase"], rows)

        wh = con.execute(
            """SELECT rule, failed FROM audit.dq_results WHERE layer='warehouse'
               AND checked_at = (SELECT max(checked_at) FROM audit.dq_results WHERE layer='warehouse')"""
        ).fetchall()
        v["warehouse_checks_n"] = str(len(wh))
        v["warehouse_checks_failed"] = str(sum(1 for _, f in wh if f))
        v["table:warehouse_checks"] = md_table(
            ["Pengecekan", "Jumlah pelanggaran"], [[r, fmt_int(f)] for r, f in wh]
        )

        # dbt build (analytics layer): models built and tests of the latest build_marts run
        dbt = con.execute(
            """SELECT count(*), count(*) FILTER (WHERE failed > 0) FROM audit.dq_results WHERE layer='dbt'
               AND checked_at = (SELECT max(checked_at) FROM audit.dq_results WHERE layer='dbt')"""
        ).fetchone()
        v["dbt_tests"], v["dbt_tests_failed"] = str(dbt[0]), str(dbt[1])
        v["dbt_models"] = str(
            q(
                """SELECT (metrics->>'dbt_models')::INT FROM audit.task_runs
                   WHERE task='build_marts' AND status='success' ORDER BY started_at DESC LIMIT 1"""
            )
        )

        # runtime of the two incremental full-processing runs
        runs = con.execute(
            """SELECT run_id, min(started_at) FROM audit.task_runs
               WHERE task='validate' AND status='success' AND (metrics->>'rows_in')::BIGINT > 100000
               GROUP BY 1 ORDER BY 2 LIMIT 2"""
        ).fetchall()
        tasks = [
            "ingest_retail",
            "ingest_fx",
            "validate",
            "transform",
            "load_warehouse",
            "warehouse_checks",
            "build_marts",
            "segmentation",
            "eda_report",
            "health_report",
        ]
        dur = {}
        for rid, _ in runs:
            dur[rid] = dict(
                con.execute(
                    "SELECT task, duration_s FROM audit.task_runs WHERE run_id=? AND status='success'", [rid]
                ).fetchall()
            )
        rows_in = [
            q(f"SELECT (metrics->>'rows_in')::BIGINT FROM audit.task_runs WHERE run_id='{rid}' AND task='validate'")
            for rid, _ in runs
        ]
        trows = [[t] + [fmt_num(dur[rid].get(t, 0), 1) for rid, _ in runs] for t in tasks]
        trows.append(["Total"] + [fmt_num(sum(dur[rid].values()), 1) for rid, _ in runs])
        v["table:durations"] = md_table(
            [
                "Task",
                f"Run 1: s.d. 2010-12 ({fmt_int(rows_in[0])} baris)",
                f"Run 2: 2011 ({fmt_int(rows_in[1])} baris)",
            ],
            trows,
        )
        v["throughput"] = fmt_int(sum(rows_in) / sum(sum(d.values()) for d in dur.values()))
        v["rerun_noop_s"] = fmt_num(
            q(
                """SELECT sum(duration_s) FROM audit.task_runs WHERE run_id = (
                 SELECT run_id FROM audit.task_runs WHERE task='load_warehouse' AND status='success'
                 AND (metrics->>'fact_rows_loaded')::BIGINT = 0 ORDER BY started_at LIMIT 1)"""
            ),
            1,
        )
        runs_total = q("SELECT count(DISTINCT run_id) FROM audit.task_runs")
        v["runs_total"] = str(runs_total)

        monthly = con.execute("SELECT year_month, net_revenue_gbp FROM mart.monthly_sales").fetchall()
        m = dict(monthly)
        v["rev_nov10"] = fmt_num(m["2010-11"] / 1e6, 2)
        v["rev_nov11"] = fmt_num(m["2011-11"] / 1e6, 2)
        q4_share = (m["2011-09"] + m["2011-10"] + m["2011-11"]) / sum(m[k] for k in m if k.startswith("2011"))
        v["q4_share_2011"] = pct(q4_share, 0)
        ireland = con.execute(
            "SELECT customers, net_revenue_gbp FROM mart.country_sales WHERE country_name='Ireland'"
        ).fetchone()
        v["ireland_customers"] = str(ireland[0])
        v["ireland_rev"] = fmt_num(ireland[1] / 1e3, 0)
        v["countries"] = str(q("SELECT count(*) FROM mart.country_sales"))

    v.update(
        {
            "today": date.today().strftime("%d-%m-%Y"),
            "sha": manifest["sha256"][:16],
            "downloaded_at": manifest["downloaded_at"][:10],
            "source_bytes": fmt_num(manifest["bytes"] / 1e6, 1),
            "net_rev": fmt_num(eda["net_revenue_gbp_total"] / 1e6, 2),
            "net_rev_usd": fmt_num(eda["net_revenue_usd_total"] / 1e6, 2),
            "orders": fmt_int(eda["orders_total"]),
            "uk_share": pct(eda["uk_revenue_share"], 1),
            "guest_share": pct(eda["guest_revenue_share"], 1),
            "median_order": fmt_num(eda["median_order_value_gbp"], 0),
            "cancel_rate": pct(eda["avg_cancellation_rate"], 1),
            "peak_month": eda["peak_month"],
            "nov_yoy": pct(eda["nov_yoy_growth"], 1),
            "busiest_hour": f"{eda['busiest_hour']:02d}.00",
            "k": str(seg["k"]),
            "silhouette": fmt_num(seg["silhouette"], 3),
            "dbi": fmt_num(seg["davies_bouldin"], 3),
            "ari": fmt_num(seg["bootstrap_ari"], 3),
            "customers_scored": fmt_int(seg["customers_scored"]),
            "customers_excluded": fmt_int(seg["customers_excluded_non_positive"]),
            "snapshot": seg["snapshot_date"],
            "seg_run_id": seg["run_id"],
            "model_version": seg["model_version"],
            "health_status": health["status"].upper(),
        }
    )
    imp = eda["cleaning_impact"]
    base = imp[0]
    v["table:cleaning_impact"] = md_table(
        ["Tahap", "Jumlah baris", "Pendapatan bersih (£)", "Perubahan terhadap data mentah", "Pelanggan"],
        [
            [
                STEP_ID.get(i["step"], i["step"]),
                fmt_int(i["lines"]),
                fmt_num(i["net_revenue_gbp"], 0),
                pct(i["net_revenue_gbp"] / base["net_revenue_gbp"] - 1, 1),
                fmt_int(i["customers"]),
            ]
            for i in imp
        ],
    )
    v["raw_rev"] = fmt_num(base["net_revenue_gbp"] / 1e6, 2)
    v["seg_input_rev"] = fmt_num(imp[-1]["net_revenue_gbp"] / 1e6, 2)

    v["table:k_selection"] = md_table(
        ["k", "Inertia", "Silhouette", "Davies-Bouldin"],
        [
            [r["k"], fmt_num(r["inertia"], 0), fmt_num(r["silhouette"], 3), fmt_num(r["davies_bouldin"], 3)]
            for r in seg["k_selection"]
        ],
    )
    v["table:segments"] = md_table(
        [
            "Segmen",
            "Pelanggan",
            "% pelanggan",
            "Recency median (hari)",
            "Frequency median",
            "Monetary median (£)",
            "% pendapatan",
        ],
        [
            [
                s["segment"],
                fmt_int(s["customers"]),
                pct(s["customer_share"], 1),
                fmt_num(s["recency_median"], 0),
                fmt_num(s["frequency_median"], 1),
                fmt_num(s["monetary_median"], 0),
                pct(s["revenue_share"], 1),
            ]
            for s in seg["segments"]
        ],
    )
    segs = {s["segment"]: s for s in seg["segments"]}
    for name, key in (
        ("Champions", "champ"),
        ("At Risk", "risk"),
        ("New / Promising", "new"),
        ("Lost / Hibernating", "lost"),
    ):
        s = segs.get(name)
        if s:
            v[f"{key}_cust_pct"] = pct(s["customer_share"], 0)
            v[f"{key}_rev_pct"] = pct(s["revenue_share"], 0)
            v[f"{key}_n"] = fmt_int(s["customers"])
            v[f"{key}_rec"] = fmt_num(s["recency_median"], 0)
            v[f"{key}_freq"] = fmt_num(s["frequency_median"], 0)
            v[f"{key}_mon"] = fmt_num(s["monetary_median"], 0)
    v["risk_rev_abs"] = fmt_num(segs["At Risk"]["monetary_total"] / 1e6, 2) if "At Risk" in segs else "-"
    v["top_products"] = ", ".join(p["description"].title() for p in eda["top_products"][:3])
    v["top_countries"] = ", ".join(c["country_name"] for c in eda["top_countries_ex_uk"][:4])

    tests = (REPORTS / "test_results.txt").read_text() if (REPORTS / "test_results.txt").exists() else ""
    mt = re.search(r"(\d+) passed", tests)
    v["tests_passed"] = mt.group(1) if mt else "?"
    return v


def render_markdown() -> str:
    values = collect()
    text = TEMPLATE.read_text()

    def sub(m):
        key = m.group(1)
        if key not in values:
            raise KeyError(f"template placeholder {{{{{key}}}}} has no value")
        return values[key]

    return re.sub(r"\{\{([a-z0-9_:]+)\}\}", sub, text)


# ----------------------------------------------------------------------------- PDF
FONT_DIR = Path("/usr/share/fonts/truetype/msttcorefonts")


def register_fonts() -> tuple[str, str, str, str, str]:
    """Times New Roman for text, Courier New for code (fallback: Liberation/DejaVu)."""
    try:
        pdfmetrics.registerFont(TTFont("TNR", str(FONT_DIR / "Times_New_Roman.ttf")))
        pdfmetrics.registerFont(TTFont("TNR-B", str(FONT_DIR / "Times_New_Roman_Bold.ttf")))
        pdfmetrics.registerFont(TTFont("TNR-I", str(FONT_DIR / "Times_New_Roman_Italic.ttf")))
        pdfmetrics.registerFont(TTFont("TNR-BI", str(FONT_DIR / "Times_New_Roman_Bold_Italic.ttf")))
        pdfmetrics.registerFont(TTFont("CN", str(FONT_DIR / "Courier_New.ttf")))
        pdfmetrics.registerFontFamily("TNR", normal="TNR", bold="TNR-B", italic="TNR-I", boldItalic="TNR-BI")
        return "TNR", "TNR-B", "TNR-I", "TNR-BI", "CN"
    except Exception:  # pragma: no cover
        return "Times-Roman", "Times-Bold", "Times-Italic", "Times-BoldItalic", "Courier"


BODY, BOLD, ITALIC, BOLDITALIC, MONO = register_fonts()
BLACK = colors.black
S = {
    "body": ParagraphStyle("body", fontName=BODY, fontSize=12, leading=18, alignment=TA_JUSTIFY,
                           firstLineIndent=1.0 * cm, spaceAfter=6),
    "bodyni": ParagraphStyle("bodyni", fontName=BODY, fontSize=12, leading=18, alignment=TA_JUSTIFY,
                             spaceAfter=4),
    "h1": ParagraphStyle("h1", fontName=BOLD, fontSize=14, leading=20, alignment=TA_CENTER, spaceAfter=18),
    "h2": ParagraphStyle("h2", fontName=BOLD, fontSize=12, leading=18, spaceBefore=10, spaceAfter=4, keepWithNext=True),
    "h3": ParagraphStyle("h3", fontName=BOLD, fontSize=12, leading=18, spaceBefore=6, spaceAfter=2, keepWithNext=True),
    "cell": ParagraphStyle("cell", fontName=BODY, fontSize=10, leading=12.5),
    "cellh": ParagraphStyle("cellh", fontName=BOLD, fontSize=10, leading=12.5, alignment=TA_CENTER),
    "caption": ParagraphStyle("caption", fontName=BODY, fontSize=11, leading=14, alignment=TA_CENTER,
                              spaceBefore=4, spaceAfter=10),
    "tcaption": ParagraphStyle("tcaption", fontName=BODY, fontSize=11, leading=14, alignment=TA_CENTER,
                               spaceBefore=8, spaceAfter=4, keepWithNext=True),
    "code": ParagraphStyle("code", fontName=MONO, fontSize=8.5, leading=11, leftIndent=0.3 * cm,
                           spaceBefore=4, spaceAfter=10),
    "toc0": ParagraphStyle("toc0", fontName=BOLD, fontSize=12, leading=20),
    "toc1": ParagraphStyle("toc1", fontName=BODY, fontSize=12, leading=18, leftIndent=0.9 * cm),
    "toc2": ParagraphStyle("toc2", fontName=BODY, fontSize=12, leading=18, leftIndent=0.9 * cm),
}


def inline(text: str) -> str:
    text = text.replace("\\|", "|").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    codes: list[str] = []

    def stash(m):
        codes.append(m.group(1))
        return f"\x00{len(codes) - 1}\x00"

    text = re.sub(r"`([^`]+)`", stash, text)
    text = re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", text)
    text = re.sub(r"(?<![*\w])\*([^*]+)\*(?!\w)", r"<i>\1</i>", text)
    text = re.sub(r"\[([^\]]+)\]\((https?://[^)]+)\)", r'<link href="\2">\1</link>', text)
    return re.sub(
        r"\x00(\d+)\x00",
        lambda m: f'<font face="{MONO}" size="10.5">{codes[int(m.group(1))]}</font>',
        text,
    )


def toc_label(page: int) -> str:
    # daftar isi digambar sebelum BAB I pada pass yang sama, jadi pakai posisi BAB I dari pass sebelumnya
    return page_label(page, prev=True)


class ListOf(TableOfContents):
    """Daftar Tabel / Daftar Gambar: a TOC that listens to its own notification kind."""

    def __init__(self, kind: str):
        super().__init__()
        self.kind = kind
        self.formatter = toc_label
        self.levelStyles = [S["toc2"]]
        self.dotsMinLevel = 0

    def notify(self, kind, stuff):
        if kind == self.kind:
            self.addEntry(*stuff)


BODY_START = {"page": None, "prev": None}


def roman(n: int) -> str:
    out = ""
    for v, r in [(10, "x"), (9, "ix"), (5, "v"), (4, "iv"), (1, "i")]:
        while n >= v:
            out += r
            n -= v
    return out


def page_label(page: int, prev: bool = False) -> str:
    start = BODY_START["prev" if prev else "page"]
    return str(page - start + 1) if start and page >= start else roman(page)


class Doc(SimpleDocTemplate):
    def handle_documentBegin(self):
        BODY_START["prev"], BODY_START["page"] = BODY_START["page"], None
        super().handle_documentBegin()

    def handle_pageEnd(self):
        if self.page > 1:  # sampul tanpa nomor
            self.canv.saveState()
            self.canv.setFont(BODY, 11)
            self.canv.drawCentredString(self.leftMargin + self.width / 2, 1.8 * cm, page_label(self.page))
            self.canv.restoreState()
        super().handle_pageEnd()

    def afterFlowable(self, flowable):
        if not isinstance(flowable, Paragraph):
            return
        name = flowable.style.name
        if name not in ("h1", "h2", "caption", "tcaption"):
            return
        raw = getattr(flowable, "text", None) or flowable.getPlainText()
        text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", raw)).strip()
        text = text.replace("&amp;", "&").replace("&lt;", "<").replace("&gt;", ">")
        key = f"k{id(flowable)}"
        if name in ("h1", "h2"):
            level = 0 if name == "h1" else 1
            if name == "h1" and text.startswith("BAB I ") and BODY_START["page"] is None:
                BODY_START["page"] = self.page
            self.canv.bookmarkPage(key)
            self.canv.addOutlineEntry(text, key, level=level, closed=level > 0)
            if not flowable.__dict__.get("_no_toc"):
                self.notify("TOCEntry", (level, text, self.page, key))
        elif name in ("caption", "tcaption") and re.match(r"^(Gambar|Tabel) \d", text):
            self.canv.bookmarkPage(key)
            self.notify("FIG" if text.startswith("Gambar") else "TAB", (0, text, self.page, key))


def table_flowable(lines: list[str], width: float) -> Table:
    from reportlab.pdfbase.pdfmetrics import stringWidth

    rows = [[c.strip() for c in ln.strip().strip("|").split("|")] for ln in lines]
    rows = [r for r in rows if not all(re.fullmatch(r":?-+:?", c) for c in r)]
    ncol = len(rows[0])
    data = [[Paragraph(inline(c), S["cellh"] if i == 0 else S["cell"]) for c in r] for i, r in enumerate(rows)]

    def plain(c: str) -> str:
        c = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", c)
        return re.sub(r"[`*]", "", c).replace("\\|", "|")

    def w(txt: str, header: bool) -> float:
        return stringWidth(txt, BOLD if header else BODY, 10) + 10

    nat = [max(w(plain(r[j]), i == 0) for i, r in enumerate(rows) if j < len(r)) for j in range(ncol)]
    minw = [max(max((w(t, i == 0) for t in plain(r[j]).split()), default=10) for i, r in enumerate(rows)
                if j < len(r)) for j in range(ncol)]
    if sum(nat) <= width:
        widths = nat
    else:
        cap = width * 0.52
        minw = [min(m, cap) for m in minw]
        if sum(minw) > width:  # kata/URL panjang: perkecil proporsional, Paragraph memecah kata
            minw = [m * width / sum(minw) for m in minw]
        spare = max(width - sum(minw), 0)
        extra = [max(n - m, 0) for n, m in zip(nat, minw, strict=True)]
        widths = [m + spare * e / (sum(extra) or 1) for m, e in zip(minw, extra, strict=True)]
    t = Table(data, colWidths=widths, repeatRows=1, hAlign="CENTER")
    t.setStyle(TableStyle([
        ("GRID", (0, 0), (-1, -1), 0.6, BLACK),
        ("BACKGROUND", (0, 0), (-1, -1), colors.white),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("TOPPADDING", (0, 0), (-1, -1), 3),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
        ("LEFTPADDING", (0, 0), (-1, -1), 4),
        ("RIGHTPADDING", (0, 0), (-1, -1), 4),
    ]))
    return t


def code_flowable(block: list[str], width: float):
    """Render a fenced code block so long lines never overflow the right margin."""
    from reportlab.pdfbase.pdfmetrics import stringWidth

    avail = width - S["code"].leftIndent - 2
    longest = max((ln for ln in block), key=len, default="")
    font_size = S["code"].fontSize
    if longest:
        while font_size > 7.0 and stringWidth(longest, MONO, font_size) > avail:
            font_size = round(font_size - 0.5, 1)
    char_w = stringWidth("M", MONO, font_size) or (font_size * 0.6)
    max_chars = max(int(avail // char_w), 40)
    style = ParagraphStyle(
        f"code_{font_size}",
        parent=S["code"],
        fontSize=font_size,
        leading=round(font_size * 1.3, 1),
    )
    flow = Preformatted("\n".join(block), style, maxLineLength=max_chars)
    return KeepTogether([flow]) if len(block) <= 20 else flow


def image_flowable(path: Path, caption: str, width: float) -> KeepTogether:
    from reportlab.lib.utils import ImageReader

    iw, ih = ImageReader(str(path)).getSize()
    w = width
    h = w * ih / iw
    max_h = 10.5 * cm
    if h > max_h:
        h, w = max_h, max_h * iw / ih
    return KeepTogether([Spacer(1, 4), Image(str(path), width=w, height=h), Paragraph(inline(caption), S["caption"])])


def cover(meta: dict[str, str]) -> list:
    c = lambda name, font, size, lead=17: ParagraphStyle(name, fontName=font, fontSize=size,  # noqa: E731
                                                        leading=lead, alignment=TA_CENTER)
    out = [
        Spacer(1, 0.6 * cm),
        Paragraph("LAPORAN AKHIR PRAKTIKUM", c("c1", BOLDITALIC, 14, 20)),
        Paragraph(inline(meta["title"]), c("c2", BOLD, 14, 20)),
        Spacer(1, 0.15 * cm),
        Paragraph(f"Dosen Pengampu : {meta['dosen']}", c("c3", BODY, 12)),
        Spacer(1, 2.0 * cm),
    ]
    logo = ROOT / "docs/pens_logo.png"
    if logo.exists():
        out.append(Image(str(logo), width=5.2 * cm, height=5.2 * cm * 158 / 167))
    out += [
        Spacer(1, 2.2 * cm),
        Paragraph("Disusun untuk Memenuhi Tugas", c("c4", BOLD, 12)),
        Paragraph("Mata Kuliah:", c("c5", BOLD, 12)),
        Paragraph(meta["matkul"], c("c6", BODY, 12)),
        Spacer(1, 1.2 * cm),
        Paragraph("Oleh:", c("c7", BOLD, 12)),
        Paragraph(meta["nama"], c("c8", BODY, 12)),
        Paragraph(f"NRP. {meta['nrp']}", c("c9", BODY, 12)),
        Spacer(1, 2.0 * cm),
        Paragraph(meta["prodi"], c("c10", BOLD, 12, 17)),
        PageBreak(),
    ]
    return out


def build_pdf(md: str, out: Path) -> None:
    doc = Doc(str(out), pagesize=A4, leftMargin=4 * cm, rightMargin=3 * cm, topMargin=3 * cm,
              bottomMargin=3 * cm, title="Laporan Akhir Praktikum Data Processing Workflow",
              subject="Praktikum Data Processing Workflow")
    width = A4[0] - doc.leftMargin - doc.rightMargin

    meta_match = re.search(r"<!--cover\n(.*?)\n-->", md, re.S)
    meta: dict[str, str] = {}
    for ln in meta_match.group(1).splitlines():
        k, _, val = ln.partition(":")
        meta[k.strip()] = val.strip()
    md = md.replace(meta_match.group(0), "")

    story = cover(meta)
    lines = md.splitlines()
    i, para = 0, []

    def flush():
        if para:
            story.append(Paragraph(inline(" ".join(para)), S["body"]))
            para.clear()

    def heading(text: str, style: str, toc: bool = True):
        p = Paragraph(inline(text), S[style])
        if not toc:
            p._no_toc = True
        story.append(p)

    while i < len(lines):
        s = lines[i].strip()
        if s.startswith("```"):
            flush()
            j = i + 1
            block = []
            while j < len(lines) and not lines[j].strip().startswith("```"):
                block.append(lines[j])
                j += 1
            story.append(code_flowable(block, width))
            i = j + 1
            continue
        if s in ("[[DAFTAR_ISI]]", "[[DAFTAR_TABEL]]", "[[DAFTAR_GAMBAR]]"):
            flush()
            if s == "[[DAFTAR_ISI]]":
                toc = TableOfContents()
                toc.levelStyles = [S["toc0"], S["toc1"]]
                toc.formatter = toc_label
                story.append(toc)
            else:
                story.append(ListOf("TAB" if s == "[[DAFTAR_TABEL]]" else "FIG"))
        elif s.startswith("# "):
            flush()
            if len(story) and not isinstance(story[-1], PageBreak):
                story.append(PageBreak())
            title = s[2:]
            m = re.match(r"^(BAB [IVX]+) (.*)$", title)
            if m:  # "BAB I" and the chapter title on two centred lines
                p = Paragraph(f"{m.group(1)}<br/>{inline(m.group(2))}", S["h1"])
                story.append(p)
            else:
                heading(title, "h1", toc=title not in ("DAFTAR ISI",))
        elif s.startswith("## "):
            flush()
            heading(s[3:], "h2")
        elif s.startswith("### "):
            flush()
            heading(s[4:], "h3")
        elif s.startswith("!["):
            flush()
            m = re.match(r"!\[(.*?)\]\((.*?)\)", s)
            story.append(image_flowable((REPORTS / m.group(2)).resolve(), m.group(1), width))
        elif re.match(r"^Tabel \d+\.\d+ ", s):
            flush()
            story.append(Paragraph(inline(s), S["tcaption"]))
        elif s.startswith("|"):
            flush()
            block = []
            while i < len(lines) and lines[i].strip().startswith("|"):
                block.append(lines[i])
                i += 1
            story += [table_flowable(block, width), Spacer(1, 10)]
            continue
        elif re.match(r"^(- |\d+\. )", s):
            flush()
            ordered = bool(re.match(r"^\d+\. ", s))
            items = []
            while i < len(lines) and re.match(r"^\s*(- |\d+\. )", lines[i]):
                txt = re.sub(r"^\s*(- |\d+\. )", "", lines[i])
                i += 1
                while (i < len(lines) and lines[i].startswith("  ") and lines[i].strip()
                       and not re.match(r"^\s*(- |\d+\. )", lines[i])):
                    txt += " " + lines[i].strip()
                    i += 1
                items.append(ListItem(Paragraph(inline(txt), S["bodyni"]), leftIndent=18))
            story.append(ListFlowable(items, bulletType="1" if ordered else "bullet",
                                      start=1 if ordered else None, bulletFontName=BODY, bulletFontSize=12,
                                      leftIndent=18, bulletFormat="%s." if ordered else None))
            continue
        elif s.startswith("> "):  # right-aligned closing lines (kata pengantar)
            flush()
            story.append(Paragraph(inline(s[2:]), ParagraphStyle("r", parent=S["bodyni"], alignment=2)))
        elif not s:
            flush()
        else:
            para.append(s)
        i += 1
    flush()

    doc.multiBuild(story)


def main() -> None:
    md = render_markdown()
    md_clean = re.sub(r"<!--cover\n.*?\n-->\n?", "", md, flags=re.S)
    md_clean = re.sub(
        r"# DAFTAR (?:ISI|TABEL|GAMBAR)\n+\[\[DAFTAR_(?:ISI|TABEL|GAMBAR)\]\]\n+",
        "",
        md_clean,
    )
    (REPORTS / "final_report.md").write_text(md_clean)
    build_pdf(md, REPORTS / "Laporan_Akhir.pdf")
    print("written reports/final_report.md and reports/Laporan_Akhir.pdf")


if __name__ == "__main__":
    main()
