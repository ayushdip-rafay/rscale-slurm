"""A stand-in for the host cluster's kubectl, for offline S4 runs: node health, namespaces per mock cluster,
API-server request counters that grow like the watcher's calls, and a slurmctld that can be frozen."""
from __future__ import annotations

import json
import time

from collectors.host import Host


class FakeHost(Host):
    def __init__(self, state, period_s: float = 30.0):
        super().__init__("")
        self.state, self.period_s = state, period_s
        self.t0 = time.time()
        self.lists = 0.0
        self.execs = 0.0
        self.last = self.t0
        self.frozen: set[str] = set()

    def _tick(self) -> None:
        """Advance the counters: each RUNNING cluster gets one nodeset LIST and 2 execs per period (1 when frozen)."""
        now = time.time()
        dt, self.last = now - self.last, now
        running = [n for n, c in self.state.clusters.items() if c["status"] in ("RUNNING", "UNHEALTHY")]
        self.lists += dt * len(running) / self.period_s
        self.execs += dt * sum(1 if n in self.frozen else 2 for n in running) / self.period_s

    def kubectl(self, *args: str, check: bool = True, timeout: int = 120) -> str:
        a = list(args)
        if a[:3] == ["get", "--raw", "/metrics"]:
            self._tick()
            return "\n".join([
                "# HELP apiserver_request_total x",
                f'apiserver_request_total{{code="200",group="slinky.slurm.net",resource="nodesets",verb="LIST",version="v1beta1"}} {self.lists}',
                f'apiserver_request_total{{code="200",group="slinky.slurm.net",resource="controllers",verb="LIST",version="v1beta1"}} {self.lists}',
                f'apiserver_request_total{{code="101",group="",resource="pods",subresource="exec",verb="CONNECT",version="v1"}} {self.execs}',
                f'apiserver_request_total{{code="200",group="",resource="pods",verb="LIST",version="v1"}} {self.lists}',
            ])
        if a[:2] == ["get", "nodes"]:
            return json.dumps({"items": [{"metadata": {"name": f"n{i}", "labels": {}}, "spec": {},
                                          "status": {"conditions": [{"type": "Ready", "status": "True"}],
                                                     "capacity": {"memory": "64Gi"}, "nodeInfo": {}}} for i in range(3)]})
        if a[:2] == ["get", "namespaces"]:
            return json.dumps({"items": [{"metadata": {"name": f"slurm-{n}-abcd1234"}} for n in self.state.clusters]})
        if a[:2] == ["get", "pods"]:
            ns = a[a.index("-n") + 1]
            name = ns[len("slurm-"):-len("-abcd1234")] if ns.startswith("slurm-") else ""
            items = []
            if name in self.state.clusters:
                items.append({"metadata": {"name": f"{name}-controller-0"}, "status": {"phase": "Running"},
                              "spec": {"nodeName": "n0", "containers": [{"name": "slurmctld"}]}})
            return json.dumps({"items": items})
        if a and a[0] == "exec":
            pod = a[a.index("-n") + 2]
            name = pod[: -len("-controller-0")]
            if "scontrol" in a:
                return "Slurmctld(primary) at x is DOWN" if name in self.frozen else "Slurmctld(primary) at x is UP"
            script = a[-1]
            c = self.state.clusters.get(name)
            if "kill -STOP" in script:
                self.frozen.add(name)
                if c:
                    c["status"] = "UNHEALTHY"   # the mock platform notices at once
            elif "kill -CONT" in script:
                self.frozen.discard(name)
                if c:
                    c["status"] = "RUNNING"
            return "4242\n"
        return json.dumps({"items": []}) if "-o" in a else ""
