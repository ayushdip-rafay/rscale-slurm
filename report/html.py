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


def _large_html(lg: dict) -> str:
    p = ["<h2>Cluster size (S2 part A)</h2><table><tr><th>Nodes</th><th>Runs</th><th>Running</th><th>Time to RUNNING p50 (s)</th>"
         "<th>max (s)</th><th>% of op limit</th>" + "".join(f"<th>{n} p50 (s)</th>" for n in ("placement", "storage", "slinky-crs", "await-ready"))
         + "<th>States</th></tr>"]
    for x in lg.get("sizes", []):
        if x.get("skipped"):
            p.append(f"<tr><td>{x['nodes']}</td><td colspan='9'>skipped: {html.escape(str(x['skipped']))}</td></tr>")
            continue
        t = x.get("time_to_running_s") or {}
        share = x.get("share_of_op_limit")
        p.append("<tr>" + "".join(f"<td>{_n(v)}</td>" for v in (
            x["nodes"], x["runs"], x["running"], t.get("p50"), t.get("max"), None if share is None else share * 100,
            *[(x["create_steps_s"].get(k) or {}).get("p50") for k in ("placement", "storage", "slinky-crs", "await-ready")],
            ", ".join(x["states"]))) + "</tr>")
    p.append(f"</table><p class='meta'>% of op limit: slowest run against the {_n(lg.get('operation_timeout_s'), 0)} s operation timeout.</p>")
    if lg.get("scaleups"):
        p.append("<h2>Scale-up steps (S2 part B)</h2><table><tr><th>Repeat</th><th>From</th><th>To</th><th>Seconds</th><th>Op total (s)</th>"
                 "<th>Op queue wait (s)</th><th>Result</th><th>Detail</th></tr>")
        for x in lg["scaleups"]:
            p.append("<tr>" + "".join(f"<td>{_n(v)}</td>" for v in (x["repeat"], x["from"], x["to"], x["s"], x["op_total_s"], x["op_queue_wait_s"]))
                     + f"<td class='{'pass' if x['ok'] else 'fail'}'>{'ok' if x['ok'] else 'failed'}</td>"
                     f"<td style='text-align:left'>{html.escape(str(x.get('detail') or ''))[:200]}</td></tr>")
        p.append("</table>")
    return "".join(p)


def _day2_html(d: dict) -> str:
    p = [f"<h2>Day-2 changes (S3)</h2><p>{d['clusters']} clusters · {d['changes']} changes · {d['changes_ok']} succeeded · "
         f"{d['busy_refusals']} refused as busy · {d['unexpected_errors']} 5xx · success "
         f"{_n(None if d['change_success_rate'] is None else d['change_success_rate'] * 100)}%</p>",
         "<table><tr><th>Action</th><th>Count</th><th>OK</th><th>Busy</th><th>Failed</th><th>p50 (s)</th><th>p95 (s)</th><th>max (s)</th>"
         "<th>HTTP</th><th>Operation</th></tr>"]
    for name, a in d["actions"].items():
        sec = a["seconds"]
        p.append("<tr>" + "".join(f"<td>{_n(v)}</td>" for v in (name, a["count"], a["ok"], a["busy_refused"], a["failed"],
                                                                 sec.get("p50"), sec.get("p95"), sec.get("max")))
                 + f"<td>{html.escape(json.dumps(a['http_statuses']))}</td><td>{html.escape(json.dumps(a['op_types']))}</td></tr>")
    p.append("</table><p class='meta'>Seconds from the request to the cluster being back in its state (operation finished). "
             "Times are for successful changes only.</p>")
    p.append("<table><tr><th>Operations opened by the changes</th><th>n</th><th>p50</th><th>p95</th><th>p99</th><th>max</th></tr>")
    p.append(_stats_row("queue wait (s)", d["op_queue_wait_s"]) + _stats_row("total (s)", d["op_total_s"]) + "</table>")
    c = d.get("concurrent_scale")
    if c:
        ok = c["accepted"] == 1 and c["busy"] == c["requests"] - 1
        p.append(f"<p><b>{c['requests']} scale requests at once on one cluster:</b> {c['accepted']} accepted, {c['busy']} refused as busy, "
                 f"{len(c['other'])} other ({html.escape('; '.join(c['other'])[:300])}) "
                 f"<span class='{'pass' if ok else 'fail'}'>{'as expected' if ok else 'unexpected'}</span>. "
                 f"HTTP statuses: {html.escape(json.dumps(c['statuses']))}</p>")
    if d.get("drains"):
        p.append("<p><b>Drains during a scale:</b> " + html.escape("; ".join(
            f"{x['instance']} node {x.get('node') or '–'}: drain {x.get('drain_status', '–')}{' (busy)' if x.get('drain_busy') else ''}, "
            f"resume {x.get('resume_status', '–')}" for x in d["drains"])) + "</p>")
    p.append(f"<p>Final states: {html.escape(json.dumps(d['final_states']))}. Half-changed clusters: "
             f"{html.escape(json.dumps(d['half_changed'])) if d['half_changed'] else 'none'}.</p>")
    return "".join(p)


def _fleet_html(f: dict) -> str:
    iv = f.get("watcher_interval_s", 30)
    p = ["<h2>Fleet size and watcher (S4)</h2><table><tr><th>Clusters</th><th>Running</th><th>Hold (s)</th>"
         "<th>Watcher period (s)</th><th>From execs (s)</th><th>Execs/s</th><th>Slinky LISTs/s</th><th>API requests/s</th>"
         "<th>List p50 (s)</th><th>List p95 (s)</th><th>Not RUNNING</th><th>Watcher log passes</th></tr>"]
    for x in f.get("levels", []):
        w, r, ls = x["watcher"], x["rates"], x["list_s"]
        log = x.get("controller_log") or {}
        log_txt = (f"{log['cycles']} passes, max {max(log['duration_ms'])} ms" if log.get("duration_ms")
                   else (log.get("note") or log.get("error") or "not read"))
        slow = (w.get("from_nodeset_lists_s") or 0) > 1.2 * iv
        p.append("<tr>" + "".join(f"<td>{_n(v)}</td>" for v in (x["level"], x["running"], x["hold_s"]))
                 + f"<td class='{'fail' if slow else ''}'>{_n(w.get('from_nodeset_lists_s'))}</td>"
                 + "".join(f"<td>{_n(v, 2)}</td>" for v in (w.get("from_execs_s"), r.get("execs_per_s"), r.get("slinky_lists_per_s"),
                                                           r.get("requests_per_s"), ls.get("p50"), ls.get("p95")))
                 + f"<td>{len(x.get('not_running') or {})}</td><td style='text-align:left'>{html.escape(log_txt)}</td></tr>")
    p.append(f"</table><p class='meta'>Watcher period: seconds between two observations of the same cluster, from the host API "
             f"server's request counters during the hold (clusters ÷ nodeset LISTs per second). It equals the {iv} s interval "
             f"while a pass fits; above it, passes run back to back and the period is the pass time.</p>")
    fz = f.get("freeze")
    if fz:
        if fz.get("skipped"):
            p.append(f"<p><b>Frozen controller:</b> skipped ({html.escape(fz['skipped'])})</p>")
        else:
            wf = fz.get("watcher_frozen") or {}
            p.append(f"<h2>Frozen controller</h2><p>{html.escape(fz['instance'])}'s slurmctld frozen for {fz['freeze_s']} s "
                     f"({html.escape(fz['freeze'].get('method', ''))}; {'verified frozen' if fz.get('frozen') else '<b>the freeze did not take</b>'}). "
                     f"Shown not RUNNING after: <b>{_n(fz.get('detected_after_s'))}</b> s · back to RUNNING after the thaw: "
                     f"<b>{_n(fz.get('recovered_after_s'))}</b> s · watcher period while frozen: <b>{_n(wf.get('from_nodeset_lists_s'))}</b> s.</p>")
    return "".join(p)


def _users_html(u: dict) -> str:
    p = ["<h2>Users (S6)</h2><table><tr><th>Part</th><th>Mode</th><th>Clusters</th><th>Orgs</th><th>Users</th><th>Accepted</th><th>Busy</th>"
         "<th>Failed</th><th>Calls/s</th><th>Call p50 (ms)</th><th>Call p95 (ms)</th><th>Synced</th><th>To synced p50 (s)</th>"
         "<th>p95 (s)</th><th>All synced after (s)</th></tr>"]
    for x in u.get("parts", []):
        t = x["time_to_synced_s"]
        p.append("<tr>" + "".join(f"<td>{_n(v)}</td>" for v in (
            x["part"], x.get("mode", "per_user"), x["clusters"], ", ".join(x["orgs"]), x["users"], x["accepted"], x["busy"], x["failed"],
            x["achieved_calls_per_s"], x["call_ms"].get("p50"), x["call_ms"].get("p95"), f"{x['synced']}/{x['accepted']}",
            t.get("p50"), t.get("p95"), x["all_synced_after_s"])) + "</tr>")
    p.append("</table><p class='meta'>Synced: the login nodes have the user (the user list's synced flag). Busy: refused because "
             "another change was running (a per-user call waits up to 30 s for the organization's lock first).</p>")
    calls = [c for x in u.get("parts", []) for c in x.get("apply_calls") or []]
    if calls:
        p.append("<h2>Bulk user applies (S6)</h2><table><tr><th>Cluster</th><th>Users</th><th>HTTP</th><th>Call (ms)</th>"
                 "<th>Operation</th><th>Op total (s)</th><th>Op queue wait (s)</th><th>Slowest steps (s)</th></tr>")
        for c in calls:
            steps = sorted(((k, v) for k, v in (c.get("op_steps_s") or {}).items() if v is not None), key=lambda kv: -kv[1])[:3]
            p.append("<tr>" + "".join(f"<td>{_n(v)}</td>" for v in (
                c["cluster"], c["users"], c["status"], c["ms"], f"{c.get('op_type', '')} {c.get('op_state', '')}".strip() or None,
                c.get("op_total_s"), c.get("op_queue_wait_s"))) + "<td style='text-align:left'>"
                + html.escape(", ".join(f"{k} {v:.1f}" for k, v in steps) or (c.get("error") or "")) + "</td></tr>")
        p.append("</table><p class='meta'>One declarative apply (UpdateSlurmCluster) per cluster carrying every user it should have; "
                 "it opens one UPDATE operation, followed until it ended.</p>")
    errs = [e for x in u.get("parts", []) for e in x.get("errors_sample", [])]
    if errs:
        p.append("<p>Errors seen: " + html.escape("; ".join(errs)[:600]) + "</p>")
    sess = u.get("sessions") or []
    if sess:
        if sess[0].get("skipped"):
            p.append(f"<p><b>SSH sessions:</b> skipped ({html.escape(sess[0]['skipped'])})</p>")
        else:
            p.append("<h2>SSH sessions (S6)</h2><table><tr><th>Sessions</th><th>Connected</th><th>Completed</th><th>Dropped</th>"
                     "<th>Connect p95 (s)</th><th>squeue p50 (ms)</th><th>squeue p95 (ms)</th><th>sacct p50 (ms)</th>"
                     "<th>sacct p95 (ms)</th><th>Errors (sq / sa)</th><th>slurmctld threads</th><th>Pod restarts</th></tr>")
            for x in sess:
                p.append("<tr>" + "".join(f"<td>{_n(v)}</td>" for v in (
                    x["level"], x["connected"], x["completed"], x["dropped"], x["connect_s"].get("p95"),
                    x["squeue_ms"].get("p50"), x["squeue_ms"].get("p95"), x["sacct_ms"].get("p50"), x["sacct_ms"].get("p95"),
                    f"{x['squeue_errors']} / {x['sacct_errors']}", (x.get("sdiag") or {}).get("server_threads"),
                    sum((x.get("pod_restarts") or {}).values()))) + "</tr>")
            p.append("</table><p class='meta'>Times are measured on the login node by each session's own loop. A dropped session "
                     "logged in but did not last the level (sshd, the login pod or its memory limit cut it off).</p>")
            for x in sess:
                if x.get("pods_peak"):
                    peaks = ", ".join(f"{k}: {v['mem_peak_mib']:.0f} MiB / {v['cpu_peak']:.2f} cores" for k, v in sorted(x["pods_peak"].items()))
                    rpcs = ", ".join(f"{r['rpc']} {r['calls']} ({r['ave_ms_after']} ms avg)" for r in x.get("rpcs") or [])
                    p.append(f"<p class='meta'><b>{x['level']} sessions</b> · pod peaks: {html.escape(peaks)}"
                             + (f" · slurmctld RPCs: {html.escape(rpcs)}" if rpcs else "") + "</p>")
                if x.get("errors_sample"):
                    p.append(f"<p class='meta'>ssh errors at {x['level']}: {html.escape('; '.join(x['errors_sample']))}</p>")
    return "".join(p)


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

    if summary.get("large"):
        p.append(_large_html(summary["large"]))
    if summary.get("day2"):
        p.append(_day2_html(summary["day2"]))
    if summary.get("fleet"):
        p.append(_fleet_html(summary["fleet"]))
    if summary.get("users"):
        p.append(_users_html(summary["users"]))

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
