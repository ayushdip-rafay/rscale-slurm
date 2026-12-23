"""report.html: one self-contained page per run (no external assets)."""
from __future__ import annotations

import html
import json
from pathlib import Path

CSS = """
body{font:14px/1.45 -apple-system,Segoe UI,Roboto,sans-serif;margin:32px auto;max-width:1100px;color:#1f2328;padding:0 16px}
h1{font-size:22px;margin:0 0 4px}h2{font-size:17px;margin:28px 0 8px;border-bottom:1px solid #d0d7de;padding-bottom:4px}
.meta{color:#59636e}table{border-collapse:collapse;width:100%;margin:8px 0}th,td{border:1px solid #d0d7de;padding:5px 8px;text-align:right}
th:first-child,td:first-child{text-align:left}th{background:#f6f8fa}.pass{color:#1a7f37;font-weight:600}.fail{color:#cf222e;font-weight:600}
.badge{display:inline-block;padding:2px 10px;border-radius:12px;color:#fff;font-weight:600}.bp{background:#1a7f37}.bf{background:#cf222e}
"""


def _n(v, digits=1):
    if v is None:
        return "–"
    if isinstance(v, float):
        return f"{v:.{digits}f}"
    return html.escape(str(v))


def _bar_chart(steps: list[dict]) -> str:
    """p50 and p95 time-to-RUNNING per step, as horizontal bars."""
    rows = [(s["step"], s["load"], s["time_to_running_s"].get("p50"), s["time_to_running_s"].get("p95")) for s in steps]
    rows = [r for r in rows if r[3] is not None]
    if not rows:
        return ""
    top = max(r[3] for r in rows) or 1
    w, lh, left = 760, 26, 150
    h = lh * len(rows) + 30
    parts = [f'<svg viewBox="0 0 {w} {h}" width="100%" role="img" aria-label="Time to RUNNING per step">']
    for i, (step, load, p50, p95) in enumerate(rows):
        y = 10 + i * lh
        scale = (w - left - 70) / top
        parts.append(f'<text x="0" y="{y + 14}" font-size="12">step {html.escape(str(step))} (load {html.escape(str(load))})</text>')
        parts.append(f'<rect x="{left}" y="{y + 2}" width="{p95 * scale:.1f}" height="16" fill="#9ec5fe"/>')
        parts.append(f'<rect x="{left}" y="{y + 2}" width="{(p50 or 0) * scale:.1f}" height="16" fill="#0969da"/>')
        parts.append(f'<text x="{left + p95 * scale + 6:.1f}" y="{y + 14}" font-size="12">p50 {_n(p50, 0)}s · p95 {_n(p95, 0)}s</text>')
    parts.append(f'<text x="{left}" y="{h - 4}" font-size="11" fill="#59636e">dark = p50, light = p95, seconds from create request to RUNNING</text>')
    parts.append("</svg>")
    return "".join(parts)


def _stats_row(label, d, digits=1):
    return f"<tr><td>{html.escape(label)}</td>" + "".join(f"<td>{_n(d.get(k), digits)}</td>" for k in ("n", "p50", "p95", "p99", "max")) + "</tr>"


def render(summary: dict, env: dict, out: Path) -> Path:
    passed = summary.get("passed")
    p = [f"<!doctype html><html><head><meta charset='utf-8'><title>{html.escape(summary['run_id'])}</title><style>{CSS}</style></head><body>",
         f"<h1>{html.escape(summary['scenario'])} <span class='badge {'bp' if passed else 'bf'}'>{'PASS' if passed else 'FAIL'}</span></h1>",
         f"<div class='meta'>run {html.escape(summary['run_id'])} · type {html.escape(summary['type'])} · "
         f"controller {html.escape(env.get('controller', {}).get('console_url', ''))} · host {html.escape(str(env.get('host', {}).get('cluster', '')))} "
         f"({_n(env.get('host', {}).get('nodes'))} nodes)</div>"]

    p.append("<h2>Thresholds</h2><table><tr><th>Check</th><th>Limit</th><th>Actual</th><th>Result</th></tr>")
    for c in summary.get("thresholds", []):
        p.append(f"<tr><td>{html.escape(c['name'])}</td><td>{html.escape(str(c['limit']))}</td><td>{_n(c['actual'])}</td>"
                 f"<td class='{'pass' if c['pass'] else 'fail'}'>{'pass' if c['pass'] else 'fail'}</td></tr>")
    p.append("</table>")
    if summary.get("knee"):
        k = summary["knee"]
        p.append(f"<p><b>Knee:</b> step {html.escape(str(k['step']))} (load {html.escape(str(k['load']))}): {html.escape(k['reason'])}</p>")

    steps = summary.get("steps", [])
    if steps:
        p.append("<h2>Time to RUNNING</h2>" + _bar_chart(steps))
        p.append("<h2>Steps</h2><table><tr><th>Step</th><th>Load</th><th>Instances</th><th>Running</th><th>Refused</th><th>Failed</th>"
                 "<th>Timed out</th><th>Unexpected errors</th><th>Create p95 (ms)</th><th>Scheduled p95 (s)</th><th>Running p50 (s)</th>"
                 "<th>Running p95 (s)</th><th>Queue wait p95 (s)</th><th>Creates/s</th></tr>")
        for s in steps:
            if s.get("skipped"):
                p.append(f"<tr><td>{html.escape(s['step'])}</td><td>{_n(s['load'])}</td><td colspan='12'>skipped: {html.escape(str(s['skipped']))}</td></tr>")
                continue
            p.append("<tr>" + "".join(f"<td>{_n(v)}</td>" for v in (
                s["step"], s["load"], s["instances"], s["running"], s["refused"], s["failed"], s["timed_out"], s["unexpected_errors"],
                s["create_latency_ms"].get("p95"), s["time_to_scheduled_s"].get("p95"), s["time_to_running_s"].get("p50"),
                s["time_to_running_s"].get("p95"), s["queue_wait_s"].get("p95"), s["achieved_creates_per_s"])) + "</tr>")
        p.append("</table>")
        p.append("<h2>Create steps (all instances)</h2><table><tr><th>Step</th><th>n</th><th>p50</th><th>p95</th><th>p99</th><th>max</th></tr>")
        merged: dict[str, list] = {}
        for s in steps:
            for name, d in s.get("step_durations_s", {}).items():
                merged.setdefault(name, []).append(d)
        for name, ds in merged.items():
            worst = max(ds, key=lambda d: d.get("p95") or 0)
            p.append(_stats_row(name, worst))
        p.append("</table><p class='meta'>Worst step of the run shown per row, in seconds.</p>")

    if summary.get("phases_warm"):
        p.append("<h2>Lifecycle phases (warm repeats)</h2><table><tr><th>Phase</th><th>n</th><th>p50</th><th>p95</th><th>p99</th><th>max</th></tr>")
        for name, d in summary["phases_warm"].items():
            p.append(_stats_row(name, d))
        p.append("</table>")

    if summary.get("sizing"):
        p.append(f"<h2>Calibration</h2><pre>{html.escape(json.dumps(summary['sizing'], indent=2))}</pre>")
    if summary.get("controller"):
        p.append("<h2>Rafay control plane (run window)</h2><table><tr><th>Metric</th><th>Container</th><th>Avg</th><th>Peak</th></tr>")
        for metric, series in summary["controller"].items():
            if "error" in series:
                p.append(f"<tr><td>{metric}</td><td colspan='3'>{html.escape(series['error'])}</td></tr>")
                continue
            for cont, v in series.items():
                p.append(f"<tr><td>{metric}</td><td>{html.escape(cont)}</td><td>{_n(v['avg'], 3)}</td><td>{_n(v['peak'], 3)}</td></tr>")
        p.append("</table>")
    host = summary.get("host") or {}
    p.append("<h2>Host and leftovers</h2>")
    p.append(f"<p>Component restarts during run: {html.escape(json.dumps(host.get('restart_delta', {})))}<br>"
             f"Node pressure seen: {html.escape(json.dumps(host.get('pressure_seen', {})))}<br>"
             f"Leftovers: {html.escape(json.dumps(summary.get('leftovers', {})))}</p>")

    bad = [r for r in summary.get("instances", []) if r.get("final_state") not in ("RUNNING", "DELETED")]
    if bad:
        p.append("<h2>Instances that did not finish</h2><table><tr><th>Name</th><th>Step</th><th>State</th><th>HTTP</th><th>Detail</th></tr>")
        for r in bad[:200]:
            p.append(f"<tr><td>{html.escape(r['name'])}</td><td>{html.escape(r['step'])}</td><td>{_n(r.get('final_state'))}</td>"
                     f"<td>{_n(r.get('http_status'))}</td><td style='text-align:left'>{html.escape(str(r.get('error') or r.get('detail') or ''))[:300]}</td></tr>")
        p.append("</table>")
    p.append("</body></html>")
    out.write_text("".join(p))
    return out
