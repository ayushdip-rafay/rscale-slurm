"""How long the api-server's Slurm watcher takes per pass, measured from the outside.

The watcher exports no metric (it logs its pass duration at debug level only), but every pass makes the same
calls to the host's Kubernetes API for each RUNNING or UNHEALTHY cluster (podaas-api-server internal/slurm/watcher.go,
observe and slurmRegistered):
  - LIST nodesets, loginsets, accountings, controllers (slinky.slurm.net), once each;
  - LIST pods in the cluster's namespace (to find slurmctld);
  - two execs into slurmctld: `scontrol show nodes --json`, then `squeue --json` (squeue is skipped when scontrol fails).
The host API server counts every request (apiserver_request_total), so with nothing else changing the clusters,
  watcher period = clusters observed / (nodeset LISTs per second).
The period is the watcher interval (30 s) while a pass fits in it; past that, ticks are dropped and the period is the
pass time itself. That is the number S4 needs.
"""
from __future__ import annotations

import re
import time
from typing import Any

_LINE = re.compile(r'^apiserver_request_total\{([^}]*)\}\s+([0-9.eE+-]+)\s*$')
_LABEL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')

SLINKY = "slinky.slurm.net"

# Series summed from apiserver_request_total, by labels.
SERIES = {
    "nodeset_lists": lambda l: l.get("group") == SLINKY and l.get("resource") == "nodesets" and l.get("verb") == "LIST",
    "slinky_lists": lambda l: l.get("group") == SLINKY and l.get("verb") == "LIST",
    "pod_lists": lambda l: l.get("resource") == "pods" and not l.get("subresource") and l.get("verb") == "LIST",
    "execs": lambda l: l.get("resource") == "pods" and l.get("subresource") == "exec",
    "requests": lambda l: True,
}


def parse_metrics(text: str) -> dict[str, float]:
    """Sums of apiserver_request_total per SERIES key from a /metrics page."""
    out = {k: 0.0 for k in SERIES}
    for line in text.splitlines():
        m = _LINE.match(line)
        if not m:
            continue
        labels = dict(_LABEL.findall(m.group(1)))
        value = float(m.group(2))
        for key, match in SERIES.items():
            if match(labels):
                out[key] += value
    return out


def sample(host) -> dict[str, float]:
    """The counters now, with the time they were read (`t`)."""
    text = host.kubectl("get", "--raw", "/metrics")
    return dict(parse_metrics(text), t=time.time())


def rates(a: dict[str, float], b: dict[str, float]) -> dict[str, float]:
    """Per-second rates between two samples. A counter that went down (API server restarted) reads as None."""
    dt = b["t"] - a["t"]
    out: dict[str, Any] = {"seconds": round(dt, 1)}
    for k in SERIES:
        d = b.get(k, 0.0) - a.get(k, 0.0)
        out[f"{k}_per_s"] = round(d / dt, 4) if dt > 0 and d >= 0 else None
    return out


def watcher_period(clusters: int, r: dict[str, Any]) -> dict[str, Any]:
    """Seconds between two observations of the same cluster, two ways (they should agree)."""
    nl, ex = r.get("nodeset_lists_per_s"), r.get("execs_per_s")
    return {
        "clusters": clusters,
        "from_nodeset_lists_s": round(clusters / nl, 1) if clusters and nl else None,
        # 2 execs per healthy cluster per pass; 1 when scontrol fails (squeue skipped).
        "from_execs_s": round(2 * clusters / ex, 1) if clusters and ex else None,
    }


# --- optional: the watcher's own debug line ---------------------------------------------------------

_CYCLE = re.compile(r"cycle complete")
_NUM = {k: re.compile(rf'"?{k}"?\s*[:=]\s*"?(\d+)') for k in ("duration_ms", "observed", "rows")}


def parse_cycles(text: str) -> list[dict[str, int]]:
    """`slurm watcher: cycle complete` lines (JSON or logfmt) -> [{duration_ms, observed, rows}]."""
    out = []
    for line in text.splitlines():
        if not _CYCLE.search(line):
            continue
        rec = {}
        for k, rx in _NUM.items():
            m = rx.search(line)
            if m:
                rec[k] = int(m.group(1))
        if "duration_ms" in rec:
            out.append(rec)
    return out


def controller_cycles(env, since_s: int) -> dict[str, Any] | None:
    """Reads the api-server's logs on the controller when KUBECONFIG_CONTROLLER is set. Needs debug log level;
    an empty result usually means the level is info."""
    kube = env.get("KUBECONFIG_CONTROLLER")
    if not kube:
        return None
    from .host import Host
    ctl = Host(kube)
    ns = env.get("CONTROLLER_NAMESPACE", "rafay-core")
    sel = env.get("CONTROLLER_LOG_SELECTOR", "app=podaas-api-server")
    try:
        text = ctl.kubectl("logs", "-n", ns, "-l", sel, "--since", f"{max(1, int(since_s))}s", "--tail", "-1",
                           "--max-log-requests", "10", check=False)
    except Exception as e:  # noqa: BLE001 - optional evidence, never fails the run
        return {"error": str(e)[:200]}
    cycles = parse_cycles(text)
    return {"cycles": len(cycles), "duration_ms": [c["duration_ms"] for c in cycles],
            "observed": [c.get("observed") for c in cycles],
            "note": "" if cycles else "no 'cycle complete' lines: the api-server logs at info level (set debug to get them)"}
