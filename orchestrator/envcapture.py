"""env.json: everything needed to know what a result was measured against."""
from __future__ import annotations

import platform
import subprocess
from datetime import datetime, timezone

from collectors.host import Host

from .config import ROOT, Env, Scenario

HOST_IMAGES = {
    "slurm-operator": ("slurm-system", "deploy/slurm-operator"),
    "fake-gpu-status-updater": ("fake-gpu-operator", "deploy/status-updater"),
}


def _cmd(*args: str) -> str:
    try:
        return subprocess.run(list(args), capture_output=True, text=True, timeout=30).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""


def capture(env: Env, sc: Scenario, run_id: str, host: Host | None) -> dict:
    out = {
        "run_id": run_id,
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "scenario": sc.raw,
        "controller": {"console_url": env["CONSOLE_URL"], "project": env["PROJECT"], "sku": env["SKU"],
                       "node_class": env["NODE_CLASS"], "build": env.get("CONTROLLER_BUILD", "unknown")},
        "runner": {"host": platform.node(), "k6": _cmd("k6", "version"),
                   "suite_commit": _cmd("git", "-C", str(ROOT), "rev-parse", "--short", "HEAD")},
        "vm": {"shape": env.get("VM_SHAPE", "unknown")},
    }
    if host is not None:
        nodes = host.nodes()
        info = nodes[0]["status"]["nodeInfo"] if nodes else {}
        out["host"] = {
            "cluster": env.get("HOST_CLUSTER", "unknown"),
            "nodes": len(nodes),
            "kubelet": info.get("kubeletVersion"),
            "os_image": info.get("osImage"),
            "container_runtime": info.get("containerRuntimeVersion"),
            "health": host.node_health(),
            "images": {},
        }
        for label, (ns, obj) in HOST_IMAGES.items():
            out["host"]["images"][label] = host.kubectl(
                "-n", ns, "get", obj, "-o", "jsonpath={.spec.template.spec.containers[*].image}", check=False).strip()
    return out
