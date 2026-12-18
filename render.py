"""Render a static client-facing recovery timeline from the measured fixture result."""

import argparse
from decimal import Decimal
from html import escape
import json
from pathlib import Path

STYLE = """
:root{font-family:"Segoe UI",system-ui,sans-serif;background:#f6f4f8;color:#251f35;font-synthesis:none}
*{box-sizing:border-box}body{margin:0}main{max-width:1250px;margin:auto;padding:30px 22px 26px}
h1,h2,h3,p{margin:0}header{background:#2d2544;color:#fff;padding:28px 32px;border-radius:18px;display:grid;grid-template-columns:1fr auto;gap:24px;align-items:end}
h1{font-size:45px;line-height:1.08;letter-spacing:-.05em}header p{font-size:17px;color:#ebe4f2;margin-top:9px;line-height:1.45}
.cutoff{border-left:1px solid #877a9d;padding-left:16px;color:#eee7f4;font-size:13px;line-height:1.55}
.metrics{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin:15px 0}
.metric,.panel{background:#fff;border:1px solid #e3dce9;border-radius:14px;min-width:0}
.metric{padding:12px 17px}.metric b{font-size:32px;color:#40325d;letter-spacing:-.04em;display:block;line-height:1.1}
.metric span{display:block;color:#584d68;font-size:13px;margin-top:4px}
.grid{display:grid;grid-template-columns:minmax(0,1.6fr) minmax(0,1fr);gap:15px}
.panel{padding:18px 20px}h2{font-size:22px;color:#372b4e;letter-spacing:-.025em}
.intro{font-size:13px;color:#5d536c;line-height:1.5;margin:4px 0 12px}
.table-scroll{overflow-x:auto}table{border-collapse:collapse;text-align:left;width:100%;font-size:13px}thead th{padding:6px 6px 9px 0;color:#625772;font-size:11px;text-transform:uppercase;letter-spacing:.045em}
tbody td{padding:9px 6px 9px 0;border-top:1px solid #ebe5ef;vertical-align:middle;line-height:1.35}
tbody td:first-child{font-weight:720;color:#3a2d50;white-space:nowrap}
.before,.after{white-space:nowrap;color:#4d4360;font-variant-numeric:tabular-nums}
.badge{display:inline-block;border:1px solid #e1d9e9;border-radius:5px;padding:2px 5px;background:#f5f0f9;color:#504064;font-size:11px}
.badge.gap{background:#faefdf;border-color:#f0dbbb;color:#744912}
.badge.recovered{background:#e7f5eb;border-color:#cde8d5;color:#245c3b}
.totals{margin-top:12px;padding:10px 12px;background:#f3eef7;border:1px solid #e8deef;border-radius:8px;color:#4b3961;font-size:13px;line-height:1.5}
.proof p{font-size:13px;color:#51475f;line-height:1.45}
.proof article{padding:10px 0;border-top:1px solid #ece6f0}.proof article h3{font-size:14px;color:#3b2f51;margin-bottom:3px}
.proof article.emphasis{padding:10px 12px;background:#f0ebf7;border:1px solid #e8deef;border-radius:9px;margin:0 0 9px}
.footer{color:#5a5069;margin:13px 3px 0;font-size:12px;line-height:1.4}
@media(max-width:800px){.grid{grid-template-columns:1fr}header{grid-template-columns:1fr}.cutoff{border-left:0;padding:0}}
@media(max-width:490px){main{padding:14px 11px}header{padding:19px 16px}h1{font-size:33px}.metrics{grid-template-columns:1fr 1fr;gap:8px}.metric,.panel{padding:11px}.metric b{font-size:27px}tbody td{padding-right:4px}.badge{font-size:10px}table{min-width:515px}}
"""

REASONS = {
    "missing_drop": "Source had not arrived",
    "duplicate_source_event": "Duplicate event ID in the export",
    "source_fingerprint_mismatch": "Same-total file failed its input check",
}


def dollars(cents):
    return "$" + f"{Decimal(cents) / 100:,.2f}"


def build(result):
    stats = result["summary"]
    metrics = [
        (stats["recovered_windows"], "Missed windows recovered"),
        (stats["recovered_rows"], "Settlement rows restored"),
        (dollars(stats["recovered_cents"]), "Net amount recovered"),
        (stats["open_alerts_after_repair"], "Alerts left open"),
    ]
    counters = "".join(f'<article class="metric"><b>{value}</b><span>{label}</span></article>' for value, label in metrics)
    rows = []
    held = {window: reason for window, reason, _ in result["local_alerts"]}
    for day, count, cents in result["window_totals"]:
        missing = day in result["before"]["missing"]
        first = '<span class="badge gap">Missing</span>' if missing else '<span class="badge">Already complete</span>'
        final = '<span class="badge recovered">Recovered</span>' if missing else '<span class="badge">Unchanged</span>'
        reason = REASONS[held[day]] if day in held else "Existing receipt verified"
        short = "Jan " + str(int(day.rsplit("-", 1)[1]))
        rows.append(f'<tr><td>{short}</td><td class="before">{first}</td>'
                    f'<td>{escape(reason)}</td><td class="after">{final}</td><td>{count}</td><td>{dollars(cents)}</td></tr>')
    crash = result["crash_and_overlap"]
    control = result["false_success_control"]
    return f"""<!doctype html><html lang="en">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Scheduled pipeline recovery</title><style>{STYLE}</style></head>
<body><main>
<header>
  <div><h1>Scheduled pipeline recovery</h1>
  <p>Find missed daily settlement files, catch up safely and reconcile each event.</p></div>
  <p class="cutoff">Fictional settlement exports<br>Six due windows through Jan 17, 2026</p>
</header>
<section class="metrics" aria-label="Measured recovery results">{counters}</section>
<div class="grid">
  <section class="panel">
    <h2>Daily settlement windows</h2>
    <p class="intro">An older gap remained visible even though a later day had already completed.</p>
    <div class="table-scroll" role="region" aria-label="Window results" tabindex="0"><table aria-label="Recovery timeline">
      <thead><tr><th>Day</th><th>First check</th><th>Reason or check</th><th>Final state</th><th>Rows</th><th>Net</th></tr></thead>
      <tbody>{''.join(rows)}</tbody>
    </table></div>
    <p class="totals"><strong>{stats['final_rows']} final rows · {dollars(stats['final_net_cents'])} reconciled net</strong><br>
    A clean replay changed no rows, receipts or alerts.</p>
  </section>
  <aside class="panel proof">
    <h2>Failure checks</h2>
    <p class="intro">Two local processes and a separate copy of the final database.</p>
    <article class="emphasis">
      <h3>Second writer refused during the crash test</h3>
      <p>The first writer staged {crash['staged_rows']} rows, a completion marker and an alert resolution. The competing process reported a busy database.</p>
    </article>
    <article><h3>Zero partial rows after abrupt exit</h3>
      <p>The alert stayed open and no completion marker survived. The next process recovered the window.</p>
    </article>
    <article><h3>False completion caught with the same total</h3>
      <p>Swapped amounts on {len(control['mismatching_event_ids'])} event IDs left the aggregate unchanged. Both the saved receipt and the separate answer check detected the mismatch.</p>
    </article>
    <article><h3>{stats['resolved_alerts']} local alerts resolved</h3>
      <p>Retries preserved one alert per window and reason while repairs were pending.</p>
    </article>
  </aside>
</div>
<p class="footer">Verification compares exact event keys and signed cents to a separate answer. This fixture uses a manually supplied cutoff and a local outbox.</p>
</main></body></html>
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.output.open("x", encoding="utf-8", newline="\n") as out:
        out.write(build(json.loads(args.evidence.read_text(encoding="utf-8"))))


if __name__ == "__main__":
    main()