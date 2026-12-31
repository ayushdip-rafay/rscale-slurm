"""Builds summary.json from timelines, operation records and collector samples.

The schema is shared by every workload type (see the PodAAS scale test framework doc):
  run_id, scenario, type, steps[], phases, knee, thresholds[], leftovers, host, controller, sizing
"""
from __future__ import annotations

from collections import defaultdict
from typing import Any

from collectors.operations import create_operation, step_end, summarize_operation

from .stats import describe

SCHEDULED_STEP = "slinky-crs"   # control plane has handed the cluster to Kubernetes


def enrich(tl: dict, ops: list[dict]) -> dict:
    """One instance's derived numbers (seconds)."""
    req = (tl.get("requested_at") or 0) / 1000.0
    out = {
        "name": tl["name"], "step": str(tl.get("step")), "repeat": int(tl.get("repeat") or 1),
        "final_state": tl.get("final_state"), "http_status": tl.get("http_status"), "error": tl.get("error"),
        "detail": tl.get("detail"),
        "create_latency_ms": ((tl["accepted_at"] - tl["requested_at"]) if tl.get("accepted_at") else None),
        "time_to_running_s": ((tl["running_at"] / 1000.0 - req) if tl.get("running_at") else None),
        "phases": {p["phase"]: {"s": (p["end"] - p["start"]) / 1000.0, "ok": p["ok"], "detail": p.get("detail", "")}
                   for p in tl.get("phases") or []},
    }
    # Only the timeline that sent the create owns its stats (S3's churn timelines reuse the setup's clusters).
    op = create_operation(ops) if tl.get("accepted_at") else None
    if op:
        s = summarize_operation(op)
        out["create_op"] = s
        sched = step_end(op, SCHEDULED_STEP)
        out["time_to_scheduled_s"] = (sched - req) if sched else None
        out["queue_wait_s"] = s["queue_wait_s"]
    out["other_ops"] = [summarize_operation(o) for o in ops if o is not op] if tl.get("accepted_at") or tl.get("changes") else []
    for key in ("changes", "concurrency", "drain", "expected_nodes", "final_nodes"):
        if key in tl:
            out[key] = tl[key]
    return out


def unexpected_error(status: Any) -> bool:
    """409 and 5xx are failures; 412 (not enough capacity) is a correct refusal."""
    try:
        code = int(status)
    except (TypeError, ValueError):
        return False
    return code == 409 or code >= 500


def step_summary(step: str, load: Any, rows: list[dict], wall_clock_s: float | None) -> dict:
    accepted = [r for r in rows if r.get("create_latency_ms") is not None]
    running = [r for r in rows if r.get("time_to_running_s") is not None]
    by_step: dict[str, list[float]] = defaultdict(list)
    for r in rows:
        for st in (r.get("create_op") or {}).get("steps", []):
            if st.get("duration_s") is not None:
                by_step[st["name"]].append(st["duration_s"])
    repeats = sorted({r["repeat"] for r in rows})
    return {
        "step": step,
        "load": load,
        "instances": len(rows),
        "accepted": len(accepted),
        "running": len(running),
        "refused": sum(1 for r in rows if r.get("final_state") == "REFUSED"),
        "failed": sum(1 for r in rows if r.get("final_state") not in (None, "RUNNING", "DELETED", "REFUSED", "TIMEOUT")),
        "timed_out": sum(1 for r in rows if r.get("final_state") == "TIMEOUT"),
        "unexpected_errors": sum(1 for r in rows if unexpected_error(r.get("http_status"))),
        # None for a step that created nothing (S3's churn step works on clusters the setup step made).
        "success_rate": (round(len(running) / len(rows), 4)
                         if rows and any(r.get("http_status") is not None for r in rows) else None),
        "create_latency_ms": describe(r.get("create_latency_ms") for r in rows),
        "time_to_scheduled_s": describe(r.get("time_to_scheduled_s") for r in rows),
        "time_to_running_s": describe(r.get("time_to_running_s") for r in rows),
        "queue_wait_s": describe(r.get("queue_wait_s") for r in rows),
        "step_durations_s": {k: describe(v) for k, v in by_step.items()},
        "per_repeat_p95_running_s": {rep: describe(r.get("time_to_running_s") for r in rows if r["repeat"] == rep).get("p95")
                                     for rep in repeats},
        "wall_clock_s": wall_clock_s,
        "achieved_creates_per_s": (round(len(accepted) / wall_clock_s, 3) if wall_clock_s else None),
    }


def phase_summary(rows: list[dict], exclude_repeats: set[int] | None = None) -> dict:
    by_phase: dict[str, list[float]] = defaultdict(list)
    for r in rows:
        if exclude_repeats and r["repeat"] in exclude_repeats:
            continue
        for name, p in r["phases"].items():
            if p["ok"]:
                by_phase[name].append(p["s"])
    return {k: describe(v) for k, v in by_phase.items()}


def find_knee(steps: list[dict], baseline_p95: float | None, factor: float, min_success: float) -> dict | None:
    """First step where success drops below min_success or p95 time-to-running exceeds factor x baseline."""
    ref = baseline_p95 or (steps[0]["time_to_running_s"].get("p95") if steps else None)
    for s in steps:
        p95 = s["time_to_running_s"].get("p95")
        if s["success_rate"] is not None and s["success_rate"] < min_success:
            return {"step": s["step"], "load": s["load"], "reason": f"success {s['success_rate']:.2%} < {min_success:.0%}"}
        if ref and p95 and p95 > factor * ref:
            return {"step": s["step"], "load": s["load"], "reason": f"time_to_running p95 {p95:.0f}s > {factor}x {ref:.0f}s"}
    return None


# --- S2: large cluster ---------------------------------------------------------------------------

STEP_NAMES_OF_INTEREST = ("placement", "storage", "slinky-crs", "await-ready")


def _nodes_of(load: Any) -> int | None:
    text = str(load or "")
    return int(text.split()[0]) if text.endswith(" nodes") and text.split()[0].isdigit() else None


def large_section(steps: list[dict], rows: list[dict], op_timeout_s: float) -> dict:
    """Part A: time to RUNNING and the slow create steps per node count. Part B: time of each scale-up step."""
    sizes = []
    for st in steps:
        nodes = _nodes_of(st.get("load"))
        if nodes is None:
            continue
        mine = [r for r in rows if r["step"] == st["step"]]
        sizes.append({
            "nodes": nodes, "step": st["step"], "skipped": st.get("skipped"),
            "runs": len(mine), "running": st.get("running"),
            "time_to_running_s": st.get("time_to_running_s"),
            "create_steps_s": {k: st.get("step_durations_s", {}).get(k, {}) for k in STEP_NAMES_OF_INTEREST},
            "states": sorted({str(r.get("final_state")) for r in mine}),
            "share_of_op_limit": (round(st["time_to_running_s"]["max"] / op_timeout_s, 3)
                                  if st.get("time_to_running_s", {}).get("max") else None),
        })
    scaleups = []
    for r in rows:
        changes = [c for c in r.get("changes") or [] if str(c.get("action", "")).startswith("scale_")]
        if not changes:
            continue
        updates = sorted((o for o in r.get("other_ops") or [] if o.get("type") == "UPDATE"),
                         key=lambda o: o.get("total_s") is None)
        by_id = {o.get("id"): o for o in updates}
        for c in changes:
            op = by_id.get(c.get("op_id")) or {}
            scaleups.append({
                "instance": r["name"], "repeat": r["repeat"], "from": c.get("from_nodes"), "to": c.get("to_nodes"),
                "s": c.get("s"), "ok": c.get("ok"), "detail": c.get("detail"),
                "op_total_s": op.get("total_s"), "op_queue_wait_s": op.get("queue_wait_s"),
                "op_steps_s": {x["name"]: x["duration_s"] for x in op.get("steps") or []},
            })
    return {"sizes": sizes, "scaleups": scaleups, "operation_timeout_s": op_timeout_s}


# --- S3: day-2 under load ----------------------------------------------------------------------------

def day2_section(rows: list[dict]) -> dict:
    churn = [r for r in rows if r["step"] == "day2"]
    by_action: dict[str, list[dict]] = defaultdict(list)
    for r in churn:
        for c in r.get("changes") or []:
            by_action[c["action"]].append(c)
    actions = {}
    for name, cs in sorted(by_action.items()):
        actions[name] = {
            "count": len(cs), "ok": sum(1 for c in cs if c["ok"]),
            "busy_refused": sum(1 for c in cs if c.get("busy")),
            "failed": sum(1 for c in cs if not c["ok"] and not c.get("busy")),
            "seconds": describe(c["s"] for c in cs if c["ok"]),
            "http_statuses": dict(sorted(_count(str(c.get("http_status")) for c in cs).items())),
            "op_types": dict(sorted(_count(c.get("op_type") or "" for c in cs).items())),
        }
    all_changes = [c for cs in by_action.values() for c in cs]
    # Queue wait and total of the operations the changes opened, from the platform's own records.
    ops_by_id = {o.get("id"): o for r in churn for o in r.get("other_ops") or []}
    opened = [ops_by_id[c["op_id"]] for c in all_changes if c.get("op_id") in ops_by_id]
    conc = next((r["concurrency"] for r in churn if r.get("concurrency")), None)
    mismatched = [{"instance": r["name"], "expected": r.get("expected_nodes"), "actual": r.get("final_nodes")}
                  for r in churn if r.get("final_state") == "NODE_MISMATCH"]
    return {
        "clusters": len(churn),
        "changes": len(all_changes),
        "changes_ok": sum(1 for c in all_changes if c["ok"]),
        "busy_refusals": sum(1 for c in all_changes if c.get("busy")),
        "unexpected_errors": sum(1 for c in all_changes if unexpected_error(c.get("http_status")) and not c.get("busy")),
        "change_success_rate": (round(sum(1 for c in all_changes if c["ok"]) / len(all_changes), 4) if all_changes else None),
        "change_seconds": describe(c["s"] for c in all_changes if c["ok"]),
        "op_queue_wait_s": describe(o.get("queue_wait_s") for o in opened),
        "op_total_s": describe(o.get("total_s") for o in opened),
        "actions": actions,
        "concurrent_scale": conc,
        "drains": [dict(r["drain"], instance=r["name"]) for r in churn if r.get("drain")],
        "half_changed": mismatched,
        "final_states": dict(sorted(_count(str(r.get("final_state")) for r in churn).items())),
    }


def _count(values) -> dict:
    out: dict[str, int] = defaultdict(int)
    for v in values:
        out[v] += 1
    return dict(out)


def evaluate(summary: dict, th: dict, baseline_p95: float | None) -> list[dict]:
    """Threshold checks. Each: {name, limit, actual, pass}."""
    checks = []

    def add(name, limit, actual, ok):
        checks.append({"name": name, "limit": limit, "actual": actual, "pass": bool(ok)})

    steps = summary["steps"]
    # Always checked: every instance finished what its profile asked of it (a failed scale/stop/start fails the run).
    ok_states = ("DELETED",) if summary.get("profile") == "lifecycle" else ("RUNNING", "DELETED")
    unfinished = [r["name"] for r in summary.get("instances", []) if r.get("final_state") not in ok_states
                  and r.get("final_state") != "REFUSED"]
    add("instances_completed", "all", f"{len(unfinished)} unfinished", not unfinished)
    if "create_success_rate_min" in th:
        worst = min((s["success_rate"] for s in steps if s["success_rate"] is not None), default=None)
        add("create_success_rate", f">= {th['create_success_rate_min']}", worst,
            worst is not None and worst >= th["create_success_rate_min"])
    if "unexpected_errors_max" in th:
        n = sum(s["unexpected_errors"] for s in steps)
        add("unexpected_errors", f"<= {th['unexpected_errors_max']}", n, n <= th["unexpected_errors_max"])
    if "time_to_running_p95_max_s" in th:
        p95 = summary.get("warm_time_to_running_s", {}).get("p95")
        add("time_to_running_p95_warm_s", f"<= {th['time_to_running_p95_max_s']}", p95,
            p95 is not None and p95 <= th["time_to_running_p95_max_s"])
    if "time_to_running_p95_vs_baseline_max" in th and baseline_p95:
        limit = th["time_to_running_p95_vs_baseline_max"] * baseline_p95
        cap = summary.get("tested_limit_step")
        within = [s for s in steps if cap is None or s["step"] == cap]
        worst = max((s["time_to_running_s"].get("p95") or 0 for s in within), default=None)
        add("time_to_running_p95_vs_baseline_s", f"<= {limit:.0f} ({th['time_to_running_p95_vs_baseline_max']}x {baseline_p95:.0f})",
            worst, worst is not None and worst <= limit)
    # S2
    large = summary.get("large") or {}
    if "time_to_running_max_s" in th and large:
        worst = max((x["time_to_running_s"].get("max") or 0 for x in large["sizes"] if not x.get("skipped")), default=None)
        add("time_to_running_max_s (every size)", f"<= {th['time_to_running_max_s']}", worst,
            worst is not None and worst <= th["time_to_running_max_s"])
    if "scale_step_max_s" in th and large.get("scaleups"):
        worst = max((x["s"] or 0) for x in large["scaleups"])
        failed = [x for x in large["scaleups"] if not x["ok"]]
        add("scale_step_max_s", f"<= {th['scale_step_max_s']}, none failed", f"{worst:.0f}s, {len(failed)} failed",
            worst <= th["scale_step_max_s"] and not failed)
    # S3
    d2 = summary.get("day2") or {}
    if d2:
        if "change_success_rate_min" in th:
            add("change_success_rate", f">= {th['change_success_rate_min']}", d2["change_success_rate"],
                d2["change_success_rate"] is not None and d2["change_success_rate"] >= th["change_success_rate_min"])
        if "change_p95_max_s" in th:
            p95 = d2["change_seconds"].get("p95")
            add("change_p95_s", f"<= {th['change_p95_max_s']}", p95, p95 is not None and p95 <= th["change_p95_max_s"])
        if "busy_refusals_max" in th:
            add("busy_refusals (outside the concurrent test)", f"<= {th['busy_refusals_max']}", d2["busy_refusals"],
                d2["busy_refusals"] <= th["busy_refusals_max"])
        if "change_unexpected_errors_max" in th:
            add("change_unexpected_errors (5xx)", f"<= {th['change_unexpected_errors_max']}", d2["unexpected_errors"],
                d2["unexpected_errors"] <= th["change_unexpected_errors_max"])
        if th.get("concurrent_scale_exactly_one"):
            c = d2.get("concurrent_scale")
            actual = None if not c else f"{c['accepted']} accepted, {c['busy']} busy, {len(c['other'])} other"
            add("concurrent_scale_exactly_one", "1 accepted, rest busy", actual,
                bool(c) and c["accepted"] == 1 and c["busy"] == c["requests"] - 1)
        if "half_changed_max" in th:
            add("half_changed", f"<= {th['half_changed_max']}", len(d2["half_changed"]), len(d2["half_changed"]) <= th["half_changed_max"])
    # S4
    fleet = summary.get("fleet") or {}
    if fleet.get("levels"):
        lv = fleet["levels"]
        if "watcher_period_max_s" in th:
            worst = max((x["watcher"].get("from_nodeset_lists_s") or 0 for x in lv), default=None)
            add("watcher_period_s (every level)", f"<= {th['watcher_period_max_s']}", worst,
                bool(worst) and worst <= th["watcher_period_max_s"])
        if "list_p95_max_s" in th:
            worst = max((x["list_s"].get("p95") or 0 for x in lv), default=None)
            add("list_p95_s (every level)", f"<= {th['list_p95_max_s']}", worst, worst is not None and worst <= th["list_p95_max_s"])
        if "not_running_during_hold_max" in th:
            n = len({k for x in lv for k in x.get("not_running", {})})
            add("not_running_during_hold", f"<= {th['not_running_during_hold_max']}", n, n <= th["not_running_during_hold_max"])
        fz = fleet.get("freeze")
        if fz and "freeze_detected_max_s" in th:
            if fz.get("skipped") or not fz.get("frozen"):
                add("freeze_detected_s", f"<= {th['freeze_detected_max_s']}",
                    "freeze did not take" if not fz.get("skipped") else "skipped", False)
            else:
                d = fz.get("detected_after_s")
                add("freeze_detected_s", f"<= {th['freeze_detected_max_s']}", d if d is not None else "never",
                    d is not None and d <= th["freeze_detected_max_s"])
        if fz and fz.get("detected_after_s") is not None and "freeze_recovery_max_s" in th:
            r = fz.get("recovered_after_s")
            add("freeze_recovery_s", f"<= {th['freeze_recovery_max_s']}", r if r is not None else "not recovered",
                r is not None and r <= th["freeze_recovery_max_s"])
    # S6
    us = summary.get("users") or {}
    parts = us.get("parts") or []
    sess = [x for x in us.get("sessions") or [] if not x.get("skipped")]
    for pt in parts:
        tag = f" ({pt['part']}: {pt['clusters']} cluster(s), {len(pt['orgs'])} org(s))"
        if "user_accept_rate_min" in th:
            rate = round(pt["accepted"] / pt["users"], 4) if pt["users"] else None
            add("user_accept_rate" + tag, f">= {th['user_accept_rate_min']}", rate, rate is not None and rate >= th["user_accept_rate_min"])
        if "user_call_p95_max_s" in th:
            p95 = pt["call_ms"].get("p95")
            p95 = round(p95 / 1000, 2) if p95 is not None else None
            add("user_call_p95_s" + tag, f"<= {th['user_call_p95_max_s']}", p95, p95 is not None and p95 <= th["user_call_p95_max_s"])
        if "user_apply_op_max_s" in th and pt.get("apply_calls"):
            worst = max((c.get("op_total_s") or 0) for c in pt["apply_calls"])
            bad = [c for c in pt["apply_calls"] if not c.get("ok") or (c.get("op_state") and "SUCCEEDED" not in c["op_state"])]
            add("user_apply_operation_s" + tag, f"<= {th['user_apply_op_max_s']}, all succeeded",
                f"{worst:.0f}s, {len(bad)} not succeeded", worst <= th["user_apply_op_max_s"] and not bad)
        if "identity_sync_max_s" in th:
            v = pt["all_synced_after_s"]
            add("all_users_synced_s" + tag, f"<= {th['identity_sync_max_s']}",
                v if v is not None else f"{pt['synced']}/{pt['accepted']} synced", v is not None and v <= th["identity_sync_max_s"])
    if sess and "session_connect_rate_min" in th:
        worst = min(x["connected"] / x["sessions"] for x in sess)
        add("session_connect_rate (every level)", f">= {th['session_connect_rate_min']}", round(worst, 4), worst >= th["session_connect_rate_min"])
    if sess and "sessions_dropped_max" in th:
        n = sum(x["dropped"] for x in sess)
        add("sessions_dropped", f"<= {th['sessions_dropped_max']}", n, n <= th["sessions_dropped_max"])
    for key, field_ in (("squeue_p95_max_ms", "squeue_ms"), ("sacct_p95_max_ms", "sacct_ms")):
        if sess and key in th:
            worst = max((x[field_].get("p95") or 0) for x in sess)
            add(f"{field_[:-3]}_p95_ms (every level)", f"<= {th[key]}", worst, worst <= th[key])
    if sess and "cluster_pod_restarts_max" in th:
        n = sum(sum((x.get("pod_restarts") or {}).values()) for x in sess)
        add("cluster_pod_restarts during sessions", f"<= {th['cluster_pod_restarts_max']}", n, n <= th["cluster_pod_restarts_max"])
    if "leftovers_max" in th:
        lo = summary.get("leftovers") or {}
        n = len(lo.get("instances", [])) + len(lo.get("dedicated_nodes", []))
        add("leftovers", f"<= {th['leftovers_max']}", n, n <= th["leftovers_max"])
    if "host_restarts_max" in th:
        n = sum((summary.get("host") or {}).get("restart_delta", {}).values())
        add("host_component_restarts", f"<= {th['host_restarts_max']}", n, n <= th["host_restarts_max"])
    return checks


def build(run_id: str, sc, timelines: list[dict], ops: dict[str, list[dict]], step_meta: list[dict],
          extras: dict, baseline_p95: float | None) -> dict:
    rows = [enrich(tl, ops.get(tl["name"], [])) for tl in timelines]
    steps = []
    for meta in step_meta:
        step_rows = [r for r in rows if r["step"] == str(meta["step"])]
        if step_rows or meta.get("skipped"):
            s = step_summary(str(meta["step"]), meta.get("load"), step_rows, meta.get("wall_clock_s"))
            s["skipped"] = meta.get("skipped")
            steps.append(s)
    cold = {1} if sc.profile == "lifecycle" and sc.repeats > 1 else set()
    summary = {
        "run_id": run_id,
        "scenario": sc.name,
        "type": sc.workload,
        "profile": sc.profile,
        "steps": steps,
        "phases_warm": phase_summary(rows, exclude_repeats=cold),
        "phases_all": phase_summary(rows),
        "warm_time_to_running_s": describe(r.get("time_to_running_s") for r in rows if r["repeat"] not in cold),
        "instances": rows,
    }
    if sc.profile == "large":
        summary["large"] = large_section(steps, rows, float((sc.thresholds or {}).get("operation_timeout_s", 1800)))
    if sc.profile == "day2":
        summary["day2"] = day2_section(rows)
    summary.update(extras)
    th = sc.thresholds or {}
    summary["knee"] = find_knee(steps, baseline_p95, float(th.get("knee_factor", 2.0)), float(th.get("create_success_rate_min", 0.99)))
    summary["baseline_p95_running_s"] = baseline_p95
    summary["thresholds"] = evaluate(summary, th, baseline_p95)
    summary["passed"] = all(c["pass"] for c in summary["thresholds"])
    return summary
