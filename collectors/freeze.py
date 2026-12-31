"""Freezes one Slurm cluster's slurmctld (SIGSTOP) and thaws it (SIGCONT), for S4's frozen-controller check.

A frozen slurmctld still has a Ready pod, so Kubernetes sees nothing wrong; only the watcher's exec notices
(scontrol hangs until the exec's 20 s timeout). The default freeze signals slurmctld from inside its own
container. That cannot stop it when slurmctld is the container's PID 1 (the kernel ignores SIGSTOP to a
namespace's init from inside it), so the freeze is always verified with `scontrol ping`, and FREEZE_CMD /
THAW_CMD can replace it. They are shell commands with {namespace}, {pod} and {node} filled in, for example run
on the VM:  docker exec {node} pkill -STOP -x slurmctld   /   docker exec {node} pkill -CONT -x slurmctld
"""
from __future__ import annotations

import subprocess
from typing import Any

CTLD = "slurmctld"   # the controller container's name (slinky.ContainerCtld)

_SIGNAL = ("for p in /proc/[0-9]*; do [ \"$(cat $p/comm 2>/dev/null)\" = slurmctld ] && kill -{sig} ${{p#/proc/}} "
           "&& echo ${{p#/proc/}}; done; true")


class Freezer:
    def __init__(self, host, env):
        self.host = host
        self.freeze_cmd = env.get("FREEZE_CMD")
        self.thaw_cmd = env.get("THAW_CMD")

    def locate(self, cluster: str) -> dict[str, str]:
        """{namespace, pod, node} of the cluster's slurmctld. Namespaces are slurm-<cluster>-<suffix>."""
        nss = sorted(n for n in self.host.namespaces() if n.startswith(f"slurm-{cluster}-"))
        if not nss:
            raise RuntimeError(f"no namespace slurm-{cluster}-* on the host")
        for ns in nss:
            for p in self.host.json("get", "pods", "-n", ns)["items"]:
                names = [c["name"] for c in p["spec"].get("containers", [])]
                if CTLD in names and p["status"].get("phase") == "Running":
                    return {"namespace": ns, "pod": p["metadata"]["name"], "node": p["spec"].get("nodeName", "")}
        raise RuntimeError(f"no running {CTLD} pod in {', '.join(nss)}")

    def _run(self, template: str | None, sig: str, where: dict[str, str]) -> dict[str, Any]:
        if template:
            cmd = template.format(**where)
            r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=60)
            return {"method": "command", "command": cmd, "exit": r.returncode, "output": (r.stdout + r.stderr).strip()[:300]}
        out = self.host.kubectl("exec", "-n", where["namespace"], where["pod"], "-c", CTLD, "--", "sh", "-c",
                                _SIGNAL.format(sig=sig), check=False)
        pids = out.split()
        return {"method": "signal in container", "pids": pids,
                "note": "slurmctld is PID 1 in its container; SIGSTOP from inside is ignored" if pids == ["1"] else ""}

    def freeze(self, where: dict[str, str]) -> dict[str, Any]:
        return self._run(self.freeze_cmd, "STOP", where)

    def thaw(self, where: dict[str, str]) -> dict[str, Any]:
        return self._run(self.thaw_cmd, "CONT", where)

    def responsive(self, where: dict[str, str], timeout_s: int = 15) -> bool:
        """True when `scontrol ping` answers within timeout_s (a frozen slurmctld never answers)."""
        try:
            out = self.host.kubectl("exec", "-n", where["namespace"], where["pod"], "-c", CTLD, "--",
                                    "scontrol", "ping", check=False, timeout=timeout_s)
        except subprocess.TimeoutExpired:
            return False
        return "UP" in out.upper()
