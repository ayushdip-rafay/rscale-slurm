"""Checks before a run: the API key works, the SKU is visible with free nodes, the host is healthy, no leftovers."""
from __future__ import annotations

from collectors.host import Host

from .api import SlurmAPI, cluster_name
from .naming import SUITE_PREFIX


class PreflightError(SystemExit):
    pass


def run(api: SlurmAPI, host: Host | None, need_nodes: int, allow_leftovers: bool = False) -> dict:
    api.check_auth()
    free = api.free_nodes()
    if free is None:
        raise PreflightError(f"SKU {api.sku!r} with node class {api.node_class!r} not found in the project catalog "
                             f"(is it published and shared with project {api.project!r}?)")
    if free < need_nodes:
        raise PreflightError(f"only {free} free {api.node_class} nodes; this run needs {need_nodes}")

    stale = sorted(n for n in (cluster_name(c) for c in api.list_clusters()) if n.startswith(SUITE_PREFIX))
    if stale and not allow_leftovers:
        raise PreflightError(f"{len(stale)} clusters from earlier runs still exist ({', '.join(stale[:5])}...). "
                             f"Run: ./run.sh cleanup --all-runs")

    report = {"free_nodes": free, "stale_instances": stale}
    if host is not None:
        health = host.node_health()
        if health["ready"] != health["nodes"]:
            raise PreflightError(f"host: {health['nodes'] - health['ready']} nodes not Ready")
        if health["pressure"]:
            raise PreflightError(f"host: nodes under pressure {health['pressure']}")
        report["host"] = health
    return report
