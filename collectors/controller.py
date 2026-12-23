"""Rafay control-plane resources from the controller's Prometheus (optional: skipped when PROM_URL is unset)."""
from __future__ import annotations

from typing import Any

import requests

# Containers that carry the PodAAS control plane for Slurm.
CONTAINERS = "podaas-api-server|podaas-worker|rafay-hub|admin-api|rafay-sentry"

QUERIES = {
    "cpu_cores": f'sum by (container) (rate(container_cpu_usage_seconds_total{{container=~"{CONTAINERS}"}}[1m]))',
    "mem_mib": f'sum by (container) (container_memory_working_set_bytes{{container=~"{CONTAINERS}"}}) / 1048576',
    "restarts": f'sum by (container) (kube_pod_container_status_restarts_total{{container=~"{CONTAINERS}"}})',
    "pg_connections": 'sum(pg_stat_activity_count)',
}


class Controller:
    def __init__(self, url: str, token: str = "", verify: bool = True):
        self.url = url.rstrip("/")
        self.s = requests.Session()
        if token:
            self.s.headers["Authorization"] = f"Bearer {token}"
        self.verify = verify

    def range(self, query: str, start: float, end: float, step: int = 15) -> list[dict[str, Any]]:
        r = self.s.get(f"{self.url}/api/v1/query_range", params={"query": query, "start": start, "end": end, "step": step},
                       timeout=60, verify=self.verify)
        r.raise_for_status()
        return r.json().get("data", {}).get("result", [])

    def window(self, start: float, end: float) -> dict[str, Any]:
        """{metric: {series_label: {avg, peak, first, last}}} for the run window. Errors are recorded, not raised."""
        out: dict[str, Any] = {}
        for name, q in QUERIES.items():
            try:
                series = self.range(q, start, end)
            except Exception as e:  # noqa: BLE001 - a missing metric must not fail the run
                out[name] = {"error": str(e)[:200]}
                continue
            out[name] = {}
            for s in series:
                label = s["metric"].get("container") or "total"
                vals = [float(v) for _, v in s.get("values", [])]
                if vals:
                    out[name][label] = {"avg": sum(vals) / len(vals), "peak": max(vals), "first": vals[0], "last": vals[-1]}
        return out


def from_env(env) -> Controller | None:
    url = env.get("PROM_URL")
    if not url:
        return None
    return Controller(url, env.get("PROM_TOKEN"), env.get("TLS_VERIFY", "true").lower() != "false")
