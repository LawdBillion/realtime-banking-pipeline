"""Self-contained monitoring dashboard (one HTML page, inline SVG, no JavaScript, no CDN) + a tiny stdlib HTTP server.

Reads the lake tables (`ops.batch_metrics`, `dlq.failed_events`, `stream.minute_volume`, `validated.transactions`).
The page reflects the data present when it was rendered; `serve` re-renders on every request and sets a refresh header,
so it follows a running stream. It is a monitoring view of THIS simulated pipeline, not a Power BI / Grafana export.
"""

from __future__ import annotations

import html
import json
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pandas as pd

from rtpipeline import tables as T
from rtpipeline.config import Settings
from rtpipeline.delta_store import DeltaStore
from rtpipeline.monitoring import health as H

CSS = """
:root{--bg:#f6f7f9;--card:#fff;--ink:#14181f;--mute:#5b6573;--line:#dfe3e9;--blue:#2459c9;--red:#c43d2e;--amber:#b7791f;--green:#1f8a4c;--grey:#8a93a1}
@media (prefers-color-scheme:dark){:root{--bg:#0f1318;--card:#171c23;--ink:#e8ebf0;--mute:#9aa4b2;--line:#2a313b;--blue:#6e9bff;--red:#ff7b6b;--amber:#e0b050;--green:#4cc27f;--grey:#6b7685}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.45 system-ui,sans-serif}
main{max-width:1100px;margin:0 auto;padding:20px 16px 40px}h1{font-size:20px;margin:0 0 2px}h2{font-size:13px;margin:0 0 8px;color:var(--mute);font-weight:600;text-transform:uppercase;letter-spacing:.04em}
.sub{color:var(--mute);margin-bottom:16px}.grid{display:grid;gap:12px}.kpis{grid-template-columns:repeat(auto-fit,minmax(150px,1fr))}.two{grid-template-columns:repeat(auto-fit,minmax(320px,1fr));margin-top:12px}
.card{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:12px 14px}.kpi b{display:block;font-size:22px}.kpi span{color:var(--mute);font-size:12px}
.banner{border-radius:8px;padding:10px 14px;margin-bottom:12px;font-weight:600;border:1px solid var(--line);background:var(--card)}
.b-OK{border-left:6px solid var(--green)}.b-WARN{border-left:6px solid var(--amber)}.b-CRITICAL{border-left:6px solid var(--red)}
table{width:100%;border-collapse:collapse;font-size:13px}th,td{text-align:left;padding:4px 6px;border-bottom:1px solid var(--line)}th{color:var(--mute);font-weight:600}td.n{text-align:right;font-variant-numeric:tabular-nums}
.tag{font-weight:700}.t-OK{color:var(--green)}.t-WARN{color:var(--amber)}.t-CRITICAL{color:var(--red)}svg{width:100%;height:auto;display:block}.note{color:var(--mute);font-size:12px;margin-top:14px}
svg text{fill:var(--mute);font-size:10px}.ax{stroke:var(--line)}
"""


def _line(vals: list[float], color: str, unit: str = "", w: int = 420, h: int = 110) -> str:
    vals = [0.0 if v is None or v != v else float(v) for v in vals]
    if len(vals) < 2:
        return '<svg viewBox="0 0 420 110"><text x="10" y="55">not enough batches yet</text></svg>'
    top = max(max(vals), 1e-9) * 1.1
    pts = " ".join(f"{30 + i * (w - 40) / (len(vals) - 1):.1f},{h - 18 - v / top * (h - 30):.1f}" for i, v in enumerate(vals))
    return (f'<svg viewBox="0 0 {w} {h}" role="img" aria-label="trend, latest {vals[-1]:.3g}{unit}"><line class="ax" x1="30" y1="{h - 18}" x2="{w - 10}" y2="{h - 18}"/>'
            f'<polyline fill="none" stroke="var(--{color})" stroke-width="2" points="{pts}"/>'
            f'<text x="2" y="12">{top / 1.1:.3g}{unit}</text><text x="2" y="{h - 20}">0</text>'
            f'<text x="{w - 10}" y="{h - 4}" text-anchor="end">latest {vals[-1]:.3g}{unit}</text></svg>')


def _bars(labels: list[str], vals: list[float], color: str = "blue", w: int = 420) -> str:
    if not vals:
        return '<svg viewBox="0 0 420 40"><text x="10" y="24">nothing to show</text></svg>'
    top, row = max(max(vals), 1), 20
    out = [f'<svg viewBox="0 0 {w} {row * len(vals) + 6}" role="img">']
    for i, (lab, v) in enumerate(zip(labels, vals, strict=True)):
        y, bw = 4 + i * row, v / top * (w - 190)
        out.append(f'<text x="0" y="{y + 12}">{html.escape(lab[:30])}</text><rect x="165" y="{y + 2}" width="{max(bw, 1):.1f}" height="12" fill="var(--{color})" rx="2"/>'
                   f'<text x="{170 + bw:.1f}" y="{y + 12}">{int(v)}</text>')
    out.append("</svg>")
    return "".join(out)


def collect(store: DeltaStore, settings: Settings, expect_running: bool = False) -> dict:
    checks = H.run_checks(store, settings, expect_running=expect_running)
    m = store.read(T.BATCH_METRICS).sort_values("processed_at")
    failed = store.read(T.FAILED)
    return {"generated_at": datetime.now(UTC).isoformat(), "overall": H.overall(checks), "checks": H.as_dicts(checks),
            "totals": {"events_in": int(m["rows_in"][~m["is_retry"].astype(bool)].sum()) if len(m) else 0,
                       "valid": int(store.count(T.VALIDATED)), "failed_open": int(failed["status"].isin(["PENDING", "PARKED"]).sum()),
                       "failed_resolved": int((failed["status"] == "RESOLVED").sum()),
                       "duplicates": int(m["rows_duplicate"].sum()) if len(m) else 0, "late": int(m["rows_late"].sum()) if len(m) else 0,
                       "batches": int(len(m))},
            "batches": m.tail(200).assign(processed_at=lambda d: d["processed_at"].astype(str), max_event_time=lambda d: d["max_event_time"].astype(str))
            .to_dict("records") if len(m) else [], "failed": failed}


def render_html(store: DeltaStore, settings: Settings, expect_running: bool = False, refresh_s: int = 0) -> str:
    d = collect(store, settings, expect_running)
    m = pd.DataFrame(d["batches"])
    ordinary = m[~m["is_retry"].astype(bool)].tail(40) if len(m) else m
    f = d["failed"]
    t = d["totals"]
    kp = [("Events received", t["events_in"]), ("Validated", t["valid"]), ("Failed (open)", t["failed_open"]),
          ("Failed (resolved)", t["failed_resolved"]), ("Duplicates dropped", t["duplicates"]), ("Late-flagged", t["late"])]
    kpis = "".join(f'<div class="card kpi"><b>{v:,}</b><span>{html.escape(k)}</span></div>' for k, v in kp)
    checks = "".join(f'<tr><td>{html.escape(c["name"])}</td><td class="tag t-{c["status"]}">{c["status"]}</td><td>{html.escape(c["value"])}</td><td>{html.escape(c["detail"])}</td></tr>' for c in d["checks"])
    if len(f):
        op = f[f["status"].isin(["PENDING", "PARKED"])].groupby("reasons").size().sort_values(ascending=False)
        reasons_svg = _bars(list(op.index), list(op.values), "red")
        st = f.groupby("status").size()
        status_svg = _bars(list(st.index), list(st.values), "grey")
    else:
        reasons_svg = status_svg = _bars([], [])
    mv = store.read(T.MINUTE_VOLUME).sort_values("window_start").tail(40)
    rows = ""
    if len(m):
        for r in m.tail(12).iloc[::-1].itertuples():
            rows += (f"<tr><td>{html.escape(str(r.batch_key)[:24])}</td><td>{html.escape(r.source)}</td><td class='n'>{r.rows_in:,}</td><td class='n'>{r.rows_valid:,}</td>"
                     f"<td class='n'>{r.rows_failed:,}</td><td class='n'>{r.rows_duplicate:,}</td><td class='n'>{r.rows_late:,}</td><td class='n'>{r.throughput_eps:,.0f}</td>"
                     f"<td class='n'>{'' if pd.isna(r.latency_p95_s) else f'{r.latency_p95_s:.1f}s'}</td></tr>")
    refresh = f'<meta http-equiv="refresh" content="{refresh_s}">' if refresh_s else ""
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">{refresh}
<title>Real-Time Banking Pipeline - Monitoring</title><style>{CSS}</style></head><body><main>
<h1>Real-Time Banking Pipeline - monitoring</h1>
<div class="sub">Rendered {d['generated_at'][:19]} UTC &middot; SYNTHETIC simulated transactions &middot; {t['batches']} batches in the metrics table</div>
<div class="banner b-{d['overall']}">Overall status: <span class="t-{d['overall']}">{d['overall']}</span></div>
<div class="grid kpis">{kpis}</div>
<div class="grid two"><div class="card"><h2>Throughput (events/s per batch)</h2>{_line(list(ordinary['throughput_eps']) if len(ordinary) else [], 'blue')}</div>
<div class="card"><h2>Error rate (failed / received, %)</h2>{_line([v * 100 for v in ordinary['error_rate']] if len(ordinary) else [], 'red', '%')}</div>
<div class="card"><h2>Latency p95 (s, produced &rarr; processed)</h2>{_line(list(ordinary['latency_p95_s']) if len(ordinary) else [], 'amber', 's')}</div>
<div class="card"><h2>Stream volume per minute (Query B, operational view)</h2>{_line(list(mv['txn_count']), 'green')}</div>
<div class="card"><h2>Open failed events by reason</h2>{reasons_svg}</div>
<div class="card"><h2>Failed events by status</h2>{status_svg}</div></div>
<div class="card" style="margin-top:12px"><h2>Health checks</h2><table><tr><th>Check</th><th>Status</th><th>Value</th><th>Rule</th></tr>{checks}</table></div>
<div class="card" style="margin-top:12px"><h2>Recent batches</h2><table><tr><th>Batch</th><th>Source</th><th>In</th><th>Valid</th><th>Failed</th><th>Dup</th><th>Late</th><th>ev/s</th><th>p95</th></tr>{rows}</table></div>
<p class="note">Latency is measured from the event's own <code>produced_at</code> to batch processing time, so draining a backlog (availableNow) shows high values by design.
Consumer lag against a real Kafka broker is not measured here (not wired up in this project); use Kafka's own tooling or exporter for that.</p>
</main></body></html>"""


def serve(store: DeltaStore, settings: Settings, host: str = "127.0.0.1", port: int = 8050, expect_running: bool = True,
          refresh_s: int = 5) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def _send(self, code: int, body: bytes, ctype: str):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):   # noqa: N802
            try:
                path = self.path.split("?")[0]
                if path in ("/", "/index.html"):
                    self._send(200, render_html(store, settings, expect_running, refresh_s).encode(), "text/html; charset=utf-8")
                elif path == "/api/health":
                    d = collect(store, settings, expect_running)
                    self._send(200, json.dumps({"overall": d["overall"], "checks": d["checks"]}).encode(), "application/json")
                elif path == "/api/metrics":
                    d = collect(store, settings, expect_running)
                    self._send(200, json.dumps({"totals": d["totals"], "batches": d["batches"]}, default=str).encode(), "application/json")
                elif path == "/healthz":   # liveness-style: 200 unless CRITICAL
                    o = collect(store, settings, expect_running)["overall"]
                    self._send(503 if o == "CRITICAL" else 200, o.encode(), "text/plain")
                else:
                    self._send(404, b"not found", "text/plain")
            except Exception as e:   # noqa: BLE001
                self._send(500, f"error: {e}".encode(), "text/plain")

        def log_message(self, *a):
            pass

    return ThreadingHTTPServer((host, port), Handler)
