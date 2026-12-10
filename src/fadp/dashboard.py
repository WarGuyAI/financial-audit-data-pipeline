"""Static executive dashboard generated from the gold tables (self-contained HTML, inline SVG, no CDN).

    python -m fadp.dashboard --root data/lake --out docs/dashboard.html

Every number on the page is read from a gold table. Anomaly sections are labelled as review prompts.
"""
from __future__ import annotations

import argparse
import html
import json
from decimal import Decimal

from .config import Config
from .lake import Lake
from .spark_session import get_spark

CSS = """
:root{--bg:#f7f8fa;--card:#fff;--ink:#1b2430;--mut:#5b6675;--line:#e3e7ee;--a:#2457c5;--b:#8aa4d6;--warn:#b4530a;--ok:#1d7a4a}
@media (prefers-color-scheme:dark){:root{--bg:#10151c;--card:#171e28;--ink:#e6ebf2;--mut:#9aa6b6;--line:#263041;--a:#6d9bff;--b:#3f5f9c;--warn:#f0a35e;--ok:#5fcf97}}
a{color:var(--a)}*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.5 system-ui,-apple-system,Segoe UI,sans-serif}
main{max-width:1100px;margin:0 auto;padding:24px 16px 48px}h1{font-size:22px;margin:0 0 4px}h2{font-size:16px;margin:0 0 10px}
.sub{color:var(--mut);margin:0 0 20px}.grid{display:grid;gap:14px}.kpis{grid-template-columns:repeat(auto-fit,minmax(170px,1fr))}
.two{grid-template-columns:repeat(auto-fit,minmax(340px,1fr))}.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px}
.k{font-size:24px;font-weight:650}.l{color:var(--mut);font-size:13px}table{width:100%;border-collapse:collapse;font-size:13px}
th,td{padding:6px 8px;border-bottom:1px solid var(--line);text-align:left}th{color:var(--mut);font-weight:600}td.n,th.n{text-align:right;font-variant-numeric:tabular-nums}
.note{border-left:3px solid var(--warn);padding:8px 12px;background:var(--card);margin:0 0 14px;color:var(--mut);font-size:13px}
svg{width:100%;height:auto;display:block}.axis{fill:var(--mut);font-size:11px}
"""


def money(v) -> str:
    return f"${Decimal(v):,.0f}" if v is not None else "n/a"


def bars(labels, series, colors, width=520, height=220) -> str:
    """Grouped vertical bars. series: list of lists of numbers."""
    pad_l, pad_b, pad_t = 52, 26, 10
    mx = float(max([max(s) for s in series if s] + [1]))
    n = len(labels)
    gw = (width - pad_l) / max(n, 1)
    bw = gw / (len(series) + 1)
    out = [f'<svg viewBox="0 0 {width} {height}" role="img">']
    for i in range(0, 5):
        y = pad_t + (height - pad_b - pad_t) * i / 4
        out.append(f'<line x1="{pad_l}" x2="{width}" y1="{y:.1f}" y2="{y:.1f}" stroke="var(--line)"/>')
        out.append(f'<text class="axis" x="{pad_l - 6}" y="{y + 4:.1f}" text-anchor="end">{mx * (4 - i) / 4 / 1000:,.0f}k</text>')
    for j, lab in enumerate(labels):
        x0 = pad_l + j * gw + bw / 2
        for k, s in enumerate(series):
            h = (height - pad_b - pad_t) * float(s[j]) / mx
            out.append(f'<rect x="{x0 + k * bw:.1f}" y="{height - pad_b - h:.1f}" width="{bw * 0.9:.1f}" height="{h:.1f}" fill="{colors[k]}"/>')
        out.append(f'<text class="axis" x="{x0 + bw:.1f}" y="{height - 8}" text-anchor="middle">{html.escape(lab)}</text>')
    return "".join(out) + "</svg>"


def hbars(rows, width=520, row_h=24) -> str:
    mx = max([float(v) for _, v in rows] + [1])
    height = row_h * len(rows) + 6
    out = [f'<svg viewBox="0 0 {width} {height}" role="img">']
    for i, (lab, v) in enumerate(rows):
        w = (width - 270) * float(v) / mx
        y = i * row_h + 3
        out.append(f'<text class="axis" x="0" y="{y + 15}">{html.escape(lab[:26])}</text>')
        out.append(f'<rect x="180" y="{y + 3}" width="{w:.1f}" height="14" fill="var(--a)"/>')
        out.append(f'<text class="axis" x="{184 + w:.1f}" y="{y + 15}">{money(v)}</text>')
    return "".join(out) + "</svg>"


def table(headers, rows, num=()) -> str:
    th = "".join(f'<th class="{"n" if i in num else ""}">{html.escape(h)}</th>' for i, h in enumerate(headers))
    body = "".join("<tr>" + "".join(f'<td class="{"n" if i in num else ""}">{html.escape(str(c))}</td>'
                                    for i, c in enumerate(r)) + "</tr>" for r in rows)
    return f"<table><tr>{th}</tr>{body}</table>"


def build_html(lake: Lake) -> str:
    sp = lake.spark
    es = sp.sql("select * from gold.executive_summary").first().asDict()
    trends = sp.sql("select date_format(month,'MMM') m, invoiced_total, paid_total from gold.monthly_trends order by month").collect()
    vendors = sp.sql("select vendor_name, invoiced_total from gold.vendor_analytics order by invoiced_total desc limit 8").collect()
    aging = sp.sql("select aging_bucket b, count(*) n, sum(balance) s from gold.outstanding_balances group by 1 "
                   "order by case b when 'CURRENT' then 0 when '1-30' then 1 when '31-60' then 2 else 3 end").collect()
    bva = sp.sql("select cost_center, sum(budget_amount) b, sum(actual_amount) a from gold.budget_vs_actual group by 1 order by 1").collect()
    exc = sp.sql("select exception_type t, count(*) n, sum(amount) s from gold.reconciliation_exceptions group by 1 order by 2 desc").collect()
    ind = sp.sql("select indicator_type, reference_id, amount_at_risk, detail from gold.duplicate_payment_indicators "
                 "order by amount_at_risk desc limit 8").collect()
    dq = sp.sql("select entity, batch_id, rows_in, duplicates_removed, rows_quarantined, status from gold.data_quality_metrics "
                "order by batch_id, entity").collect()
    kp = [("Total invoiced", money(es["total_invoiced"])), ("Total paid", money(es["total_paid"])),
          ("Outstanding", money(es["outstanding"])), ("Reconciliation exceptions", es["reconciliation_exceptions"]),
          ("Duplicate indicators (for review)", es["duplicate_indicators_for_review"]),
          ("Rows quarantined", f'{es["quarantined_rows"]} of {es["rows_received"]}')]
    cards = "".join(f'<div class="card"><div class="k">{html.escape(str(v))}</div><div class="l">{html.escape(k)}</div></div>' for k, v in kp)
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Financial Audit Pipeline Dashboard (synthetic data)</title><style>{CSS}</style></head><body><main>
<h1>Financial Audit &amp; AI Data Pipeline: executive view</h1>
<p class="sub">All data is synthetic and generated for this demonstration. Data as of {es["as_of"]}. Figures read from Delta gold tables. <a href="https://github.com/WarGuyAI/financial-audit-data-pipeline">Source code and tests</a>.</p>
<div class="grid kpis">{cards}</div><br>
<div class="grid two">
<div class="card"><h2>Monthly invoiced vs paid (USD)</h2>{bars([r["m"] for r in trends], [[r["invoiced_total"] for r in trends], [r["paid_total"] for r in trends]], ["var(--a)", "var(--b)"])}
<div class="l">Dark: invoiced. Light: paid.</div></div>
<div class="card"><h2>Top vendors by invoiced amount</h2>{hbars([(r["vendor_name"], r["invoiced_total"]) for r in vendors])}</div>
<div class="card"><h2>Budget vs actual by cost center</h2>{bars([r["cost_center"].replace("CC-", "") for r in bva], [[r["b"] for r in bva], [r["a"] for r in bva]], ["var(--b)", "var(--a)"])}
<div class="l">Light: budget. Dark: actual (GL transactions).</div></div>
<div class="card"><h2>Outstanding balances by aging</h2>{table(["Bucket", "Invoices", "Balance"], [(r["b"], r["n"], money(r["s"])) for r in aging], num=(1, 2))}</div>
</div><br>
<div class="note">The items below are control indicators for human review. They are not findings of error or wrongdoing; most have ordinary explanations such as re-sent invoices or timing.</div>
<div class="grid two">
<div class="card"><h2>Reconciliation exceptions</h2>{table(["Type", "Count", "Amount"], [(r["t"], r["n"], money(r["s"])) for r in exc], num=(1, 2))}</div>
<div class="card"><h2>Duplicate-payment indicators</h2>{table(["Type", "Ref", "At risk"], [(r["indicator_type"], r["reference_id"][:24], money(r["amount_at_risk"])) for r in ind], num=(2,))}</div>
</div><br>
<div class="card"><h2>Data quality by batch</h2>{table(["Entity", "Batch", "Rows in", "Dupes removed", "Quarantined", "Gate"], [(r["entity"], r["batch_id"], r["rows_in"], r["duplicates_removed"], r["rows_quarantined"], r["status"]) for r in dq], num=(2, 3, 4))}</div>
</main></body></html>"""


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--root", default="data/lake")
    ap.add_argument("--out", default="docs/dashboard.html")
    a = ap.parse_args(argv)
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    lake = Lake(spark, Config(root=a.root))
    page = build_html(lake)          # build fully first so a failure never leaves a truncated file
    with open(a.out, "w") as fh:
        fh.write(page)
    print("wrote", a.out)


if __name__ == "__main__":
    main()
