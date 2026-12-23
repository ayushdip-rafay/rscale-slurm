"""S0 calibration: how much one cluster costs on the host, and how many fit on this VM."""
from __future__ import annotations

import math


def cluster_footprint(top_pods: list[dict], new_namespaces: set[str]) -> dict:
    """Sum the pods in namespaces that appeared with the cluster (its controller, login, accounting, slurmd...)."""
    pods = [p for p in top_pods if p["namespace"] in new_namespaces]
    return {
        "namespaces": sorted(new_namespaces),
        "pods": len(pods),
        "mem_mib": round(sum(p["mem_mib"] for p in pods), 1),
        "cpu_cores": round(sum(p["cpu"] for p in pods), 3),
    }


def max_clusters(capacity_mib: float, used_mib: float, per_cluster_mib: float, headroom: float,
                 free_nodes: int | None, nodes_per_cluster: int = 1) -> dict:
    """Clusters that still fit: memory (keeping `headroom` of the VM free) and free nodes, whichever is lower."""
    if per_cluster_mib <= 0:
        raise ValueError("per-cluster footprint must be > 0 (is metrics-server running?)")
    budget = capacity_mib * (1 - headroom) - used_mib
    by_memory = max(0, math.floor(budget / per_cluster_mib))
    by_nodes = (free_nodes // nodes_per_cluster) if free_nodes is not None else by_memory
    # +1: the calibration cluster itself is counted in used_mib and its node is not free while it runs.
    return {
        "by_memory": by_memory + 1,
        "by_nodes": by_nodes + 1 if free_nodes is not None else by_memory + 1,
        "limit": min(by_memory, by_nodes) + 1,
        "budget_mib": round(budget, 1),
    }
