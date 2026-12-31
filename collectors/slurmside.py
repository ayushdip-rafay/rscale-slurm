"""Inside one Slurm cluster, read from the host with kubectl (S6): its pods' CPU, memory and restarts, and
slurmctld's own load from `sdiag` (server threads, agent queue, RPCs by type)."""
from __future__ import annotations

import re
import threading
import time
from typing import Any

from .host import cpu_cores, mem_mib

CTLD = "slurmctld"

_SDIAG_NUM = {
    "server_threads": re.compile(r"Server thread count:\s*(\d+)"),
    "agent_queue": re.compile(r"Agent queue size:\s*(\d+)"),
    "dbd_agent_queue": re.compile(r"DBD Agent queue size:\s*(\d+)"),
}
# e.g. "	REQUEST_JOB_INFO                        ( 2003) count:4310   ave_time:1520   total_time:6551200"
_RPC = re.compile(r"^\s*([A-Z_]+)\s+\(\s*\d+\)\s+count:(\d+)\s+ave_time:(\d+)", re.M)


def parse_sdiag(text: str) -> dict[str, Any]:
    out: dict[str, Any] = {k: (int(m.group(1)) if (m := rx.search(text)) else None) for k, rx in _SDIAG_NUM.items()}
    rpcs: dict[str, dict[str, int]] = {}
    for name, count, ave in _RPC.findall(text):
        if name not in rpcs:   # the first table is by message type; the per-user table repeats no type names
            rpcs[name] = {"count": int(count), "ave_us": int(ave)}
    out["rpcs"] = rpcs
    return out


def rpc_delta(a: dict[str, Any], b: dict[str, Any], top: int = 6) -> list[dict[str, Any]]:
    """RPC types by calls made between two sdiag readings, busiest first, with slurmctld's average time after."""
    ra, rb = a.get("rpcs") or {}, b.get("rpcs") or {}
    rows = [{"rpc": k, "calls": v["count"] - ra.get(k, {}).get("count", 0), "ave_ms_after": round(v["ave_us"] / 1000, 2)}
            for k, v in rb.items()]
    return sorted((r for r in rows if r["calls"] > 0), key=lambda r: -r["calls"])[:top]


class ClusterProbe:
    def __init__(self, host, cluster: str):
        self.host, self.cluster = host, cluster
        nss = sorted(n for n in host.namespaces() if n.startswith(f"slurm-{cluster}-"))
        if not nss:
            raise RuntimeError(f"no namespace slurm-{cluster}-* on the host")
        self.ns = nss[0]

    def pods(self) -> list[dict]:
        return self.host.json("get", "pods", "-n", self.ns)["items"]

    def restarts(self) -> dict[str, int]:
        return {p["metadata"]["name"]: sum(cs.get("restartCount", 0) for cs in p["status"].get("containerStatuses") or [])
                for p in self.pods()}

    def controller_pod(self) -> str:
        for p in self.pods():
            if CTLD in [c["name"] for c in p["spec"].get("containers", [])]:
                return p["metadata"]["name"]
        return ""

    def sdiag(self) -> dict[str, Any]:
        pod = self.controller_pod()
        if not pod:
            return {"error": "no slurmctld pod"}
        text = self.host.kubectl("exec", "-n", self.ns, pod, "-c", CTLD, "--", "sdiag", check=False, timeout=60)
        return parse_sdiag(text)

    def top(self) -> dict[str, dict[str, float]]:
        text = self.host.kubectl("top", "pods", "-n", self.ns, "--no-headers", check=False)
        out = {}
        for line in text.splitlines():
            parts = line.split()
            if len(parts) >= 3:
                out[parts[0]] = {"cpu": cpu_cores(parts[1]), "mem_mib": mem_mib(parts[2])}
        return out


class Sampler:
    """Samples a cluster's pods every interval_s on a background thread while a level runs."""

    def __init__(self, probe: ClusterProbe, interval_s: int = 30):
        self.probe, self.interval_s = probe, interval_s
        self.samples: list[dict] = []
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.samples.append({"t": time.time(), "pods": self.probe.top()})
            except Exception:  # noqa: BLE001 - a missed sample is not a failed run
                pass
            self._stop.wait(self.interval_s)

    def __enter__(self):
        self._t.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._t.join(10)

    def peaks(self) -> dict[str, dict[str, float]]:
        """Per pod: peak CPU (cores) and memory (MiB) over the samples."""
        out: dict[str, dict[str, float]] = {}
        for s in self.samples:
            for pod, v in s["pods"].items():
                cur = out.setdefault(pod, {"cpu_peak": 0.0, "mem_peak_mib": 0.0})
                cur["cpu_peak"] = max(cur["cpu_peak"], v["cpu"])
                cur["mem_peak_mib"] = max(cur["mem_peak_mib"], v["mem_mib"])
        return out
