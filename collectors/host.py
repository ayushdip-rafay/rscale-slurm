"""Reads the host cluster (scale-test-1) with kubectl: node health, footprints, leftovers."""
from __future__ import annotations

import json
import os
import subprocess
from typing import Any

DEDICATED_KEY = "slurm-dedicated"   # podaas.envmgmt.io/slurm-dedicated label and taint on claimed nodes
WATCHED_NAMESPACES = ("slurm-system", "rafay-system", "csi-nfs", "slurm-home-nfs", "fake-gpu-operator")

_UNITS = {"Ki": 1 / 1024, "Mi": 1, "Gi": 1024, "Ti": 1024 * 1024,
          "K": 1e3 / 1024 ** 2, "M": 1e6 / 1024 ** 2, "G": 1e9 / 1024 ** 2}


def mem_mib(q: str) -> float:
    """Kubernetes memory quantity -> MiB ('512Mi', '2Gi', '1048576Ki', '1G', plain bytes)."""
    q = str(q).strip()
    for unit in ("Ki", "Mi", "Gi", "Ti", "K", "M", "G"):
        if q.endswith(unit):
            return float(q[: -len(unit)]) * _UNITS[unit]
    return float(q) / 1024 ** 2 if q else 0.0


def cpu_cores(q: str) -> float:
    q = str(q).strip()
    if q.endswith("m"):
        return float(q[:-1]) / 1000
    if q.endswith("n"):
        return float(q[:-1]) / 1e9
    return float(q) if q else 0.0


class Host:
    def __init__(self, kubeconfig: str = ""):
        self.kubeconfig = os.path.expanduser(kubeconfig) if kubeconfig else ""

    def kubectl(self, *args: str, check: bool = True, timeout: int = 120) -> str:
        cmd = ["kubectl"] + (["--kubeconfig", self.kubeconfig] if self.kubeconfig else []) + list(args)
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        if check and r.returncode != 0:
            raise RuntimeError(f"{' '.join(cmd)}: {r.stderr.strip()[:300]}")
        return r.stdout

    def json(self, *args: str) -> Any:
        return json.loads(self.kubectl(*args, "-o", "json"))

    # --- state -------------------------------------------------------------------------------
    def nodes(self) -> list[dict]:
        return self.json("get", "nodes")["items"]

    def node_health(self) -> dict:
        """{nodes, ready, pressure: {node: [conditions]}, capacity_mem_mib}"""
        items = self.nodes()
        pressure, ready = {}, 0
        for n in items:
            conds = {c["type"]: c["status"] for c in n["status"].get("conditions", [])}
            if conds.get("Ready") == "True":
                ready += 1
            bad = [t for t in ("DiskPressure", "MemoryPressure", "PIDPressure") if conds.get(t) == "True"]
            if bad:
                pressure[n["metadata"]["name"]] = bad
        cap = mem_mib(items[0]["status"]["capacity"]["memory"]) if items else 0.0
        return {"nodes": len(items), "ready": ready, "pressure": pressure, "capacity_mem_mib": cap}

    def namespaces(self) -> set[str]:
        return {i["metadata"]["name"] for i in self.json("get", "namespaces")["items"]}

    def dedicated_nodes(self) -> list[str]:
        """Nodes still labelled or tainted as dedicated to a Slurm cluster."""
        out = []
        for n in self.nodes():
            labels = n["metadata"].get("labels") or {}
            taints = n["spec"].get("taints") or []
            if any(DEDICATED_KEY in k for k in labels) or any(DEDICATED_KEY in t.get("key", "") for t in taints):
                out.append(n["metadata"]["name"])
        return sorted(out)

    def top_pods(self) -> list[dict]:
        """[{namespace, pod, cpu, mem_mib}] from metrics-server (empty when metrics are unavailable)."""
        text = self.kubectl("top", "pods", "-A", "--no-headers", check=False)
        rows = []
        for line in text.splitlines():
            parts = line.split()
            if len(parts) >= 4:
                rows.append({"namespace": parts[0], "pod": parts[1], "cpu": cpu_cores(parts[2]), "mem_mib": mem_mib(parts[3])})
        return rows

    def top_nodes_mem_mib(self) -> float:
        """Memory in use across all nodes. On kind/k3d every node is a container on one VM, so the sum is the VM's use."""
        text = self.kubectl("top", "nodes", "--no-headers", check=False)
        total = 0.0
        for line in text.splitlines():
            parts = line.split()
            if len(parts) >= 4:
                total += mem_mib(parts[3])
        return total

    def restarts(self, namespaces: tuple[str, ...] = WATCHED_NAMESPACES) -> dict[str, int]:
        out = {}
        for ns in namespaces:
            try:
                pods = self.json("get", "pods", "-n", ns)["items"]
            except RuntimeError:
                continue
            for p in pods:
                n = sum(cs.get("restartCount", 0) for cs in p["status"].get("containerStatuses") or [])
                out[f"{ns}/{p['metadata']['name']}"] = n
        return out

    def snapshot(self) -> dict:
        return {"health": self.node_health(), "restarts": self.restarts(), "dedicated_nodes": self.dedicated_nodes()}


def restart_delta(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    """Pods whose restart count went up between two snapshots (new pods count from 0)."""
    return {k: v - before.get(k, 0) for k, v in after.items() if v - before.get(k, 0) > 0}
