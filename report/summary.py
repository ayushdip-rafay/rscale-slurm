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
    op = create_operation(ops)
    if op:
        s = summarize_operation(op)
        out["create_op"] = s
        sched = step_end(op, SCHEDULED_STEP)
        out["time_to_scheduled_s"] = (sched - req) if sched else None
        out["queue_wait_s"] = s["queue_wait_s"]
    out["other_ops"] = [summarize_operation(o) for o in ops if o is not op]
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
        "success_rate": round(len(running) / len(rows), 4) if rows else None,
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
    summary.update(extras)
    th = sc.thresholds or {}
    summary["knee"] = find_knee(steps, baseline_p95, float(th.get("knee_factor", 2.0)), float(th.get("create_success_rate_min", 0.99)))
    summary["baseline_p95_running_s"] = baseline_p95
    summary["thresholds"] = evaluate(summary, th, baseline_p95)
    summary["passed"] = all(c["pass"] for c in summary["thresholds"])
    return summary
