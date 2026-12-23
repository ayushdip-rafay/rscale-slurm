"""Runs one scenario end to end: preflight, env capture, k6 steps, collection, cleanup, summary, report."""
from __future__ import annotations

import glob
import json
import time
from pathlib import Path

from collectors import controller as ctrl
from collectors.host import Host, restart_delta
from collectors.operations import collect
from collectors.sizing import cluster_footprint, max_clusters
from report import html as html_report
from report import summary as summary_mod

from . import cleanup, envcapture, k6runner, preflight
from .api import SlurmAPI
from .config import ROOT, Env, Scenario
from .naming import run_id as make_run_id, run_prefix, run_tag, step_prefix


class Run:
    def __init__(self, env: Env, sc: Scenario, keep: bool = False, limit_override: int | None = None):
        self.env, self.sc, self.keep = env, sc, keep
        self.api = SlurmAPI(env)
        kube = env.get("KUBECONFIG_HOST")
        self.host = Host(kube) if kube else None
        self.prom = ctrl.from_env(env)
        self.tag = run_tag()
        self.prefix = run_prefix(sc.short, self.tag)
        self.run_id = make_run_id(sc.name)
        self.out = ROOT / "results" / self.run_id
        self.out.mkdir(parents=True, exist_ok=True)
        self.timelines: list[dict] = []
        self.ops: dict[str, list[dict]] = {}
        self.step_meta: list[dict] = []
        self.pressure_seen: dict[str, list[str]] = {}
        self.sizing: dict | None = None
        self.limit_override = limit_override
        self.ns_before: set[str] = set()

    # --- helpers -----------------------------------------------------------------------------
    def log(self, msg: str) -> None:
        print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)

    def sizing_limit(self) -> int:
        if self.limit_override:
            return self.limit_override
        path = self.sc.sizing_file
        if not path:
            found = sorted(glob.glob(str(ROOT / "results" / "*s0*" / "sizing.json")))
            if not found:
                raise SystemExit("this scenario uses 'sizing' but no S0 sizing.json exists; run S0 first or pass --limit N")
            path = found[-1]
        data = json.loads(Path(path).read_text())
        self.log(f"sizing limit {data['limit']['limit']} from {path}")
        return int(data["limit"]["limit"])

    def resolve(self, value) -> int:
        return self.sizing_limit() if value == "sizing" else int(value)

    def baseline_p95(self) -> float | None:
        if not self.sc.baseline:
            return None
        path = Path(self.sc.baseline)
        path = path / "summary.json" if path.is_dir() else path
        if not path.exists():
            found = sorted(glob.glob(str(ROOT / "results" / "*s0*" / "summary.json")))
            if not found:
                return None
            path = Path(found[-1])
        return json.loads(path.read_text()).get("warm_time_to_running_s", {}).get("p95")

    def sample_host(self) -> None:
        if not self.host:
            return
        for node, conds in self.host.node_health()["pressure"].items():
            self.pressure_seen.setdefault(node, sorted(set(self.pressure_seen.get(node, []) + conds)))

    def k6(self, profile: str, step: str, repeat: int, extra: dict, label: str, on_milestone=None) -> tuple[list[dict], float]:
        envvars = k6runner.k6_env(self.env, self.sc, self.run_id, step, repeat, extra)
        t0 = time.time()
        tls, code = k6runner.run_profile(profile, envvars, self.out, label, on_milestone)
        if code not in (0, 99):  # 99 = k6 thresholds crossed; pass/fail is decided in summary.json
            self.log(f"k6 exited {code}; see {self.out / 'k6' / (label + '.log')}")
        self.timelines.extend(tls)
        return tls, time.time() - t0

    def collect_ops(self, names: list[str]) -> None:
        self.ops.update({n: o for n, o in collect(self.api, names).items() if o})

    def clean_step(self, sp: str, want_free: int | None) -> None:
        res = cleanup.delete_all(self.api, sp, self.sc.delete_timeout_s)
        self.log(f"cleanup {sp}: deleted {res['deleted']} in {res['seconds']}s"
                 + (f", refused {res['refused']}" if res["refused"] else "")
                 + (f", still present {res['still_present']}" if res["still_present"] else ""))
        if want_free:
            free = cleanup.wait_free_nodes(self.api, want_free, self.sc.free_nodes_timeout_s)
            self.log(f"free nodes back: {free}")
        if self.sc.settle_s:
            time.sleep(self.sc.settle_s)

    # --- calibration (S0) ----------------------------------------------------------------------
    def calibrate(self, name: str) -> None:
        if not self.host:
            self.log("calibration skipped: KUBECONFIG_HOST not set")
            return
        time.sleep(min(45, max(5, self.sc.hold_s // 2)))  # let metrics-server collect samples
        new_ns = self.host.namespaces() - self.ns_before
        fp = cluster_footprint(self.host.top_pods(), new_ns)
        health = self.host.node_health()
        used = self.host.top_nodes_mem_mib()
        try:
            free = self.api.free_nodes()
        except Exception as e:  # noqa: BLE001 - size by memory alone rather than lose the calibration
            self.log(f"calibration: free-node count unavailable ({type(e).__name__}); sizing by memory only")
            free = None
        try:
            lim = max_clusters(health["capacity_mem_mib"], used, fp["mem_mib"], self.sc.memory_headroom, free,
                               self.sc.node_count)
        except ValueError as e:
            self.log(f"calibration failed: {e}")
            return
        self.sizing = {"instance": name, "footprint": fp, "vm_capacity_mem_mib": health["capacity_mem_mib"],
                       "vm_used_mem_mib": round(used, 1), "free_nodes": free, "headroom": self.sc.memory_headroom,
                       "limit": lim}
        (self.out / "sizing.json").write_text(json.dumps(self.sizing, indent=2))
        self.log(f"calibration: one cluster ~{fp['mem_mib']:.0f} MiB over {fp['pods']} pods; "
                 f"about {lim['limit']} clusters fit (memory {lim['by_memory']}, nodes {lim['by_nodes']})")

    # --- profiles ------------------------------------------------------------------------------
    def run_lifecycle(self) -> None:
        sc = self.sc
        for rep in range(1, sc.repeats + 1):
            sp = step_prefix(self.prefix, 1, rep)
            calibrate_now = sc.calibrate and rep == 1

            def hook(m, sp=sp, calibrate_now=calibrate_now):
                if m.get("milestone") == "RUNNING" and calibrate_now:
                    self.calibrate(m["name"])
                if m.get("milestone") == "PRE_DELETE":
                    self.collect_ops([m["name"]])

            extra = {"NAME_PREFIX": sp, "SCALE_TO": sc.scale_to, "HOLD_S": sc.hold_s if calibrate_now else 0,
                     "PRE_DELETE_HOLD_S": 8}
            self.log(f"S0 repeat {rep}/{sc.repeats}: {sp}")
            _, wall = self.k6("lifecycle", "1", rep, extra, f"lifecycle-r{rep}", hook)
            self.step_meta_add("1", sc.node_count, wall)
            self.sample_host()
            self.clean_step(sp, None)

    def step_meta_add(self, step: str, load, wall: float | None, skipped: str | None = None) -> None:
        for m in self.step_meta:
            if m["step"] == step and not skipped:
                m["wall_clock_s"] = max(m.get("wall_clock_s") or 0, wall or 0)
                return
        self.step_meta.append({"step": step, "load": load, "wall_clock_s": wall, "skipped": skipped})

    def run_steps(self, loads: list[tuple[str, int, dict]], profile: str) -> None:
        """loads: (step label, instances, extra env) per step."""
        sc = self.sc
        baseline_free = self.api.free_nodes()
        for idx, (label, n, extra) in enumerate(loads, start=1):
            need = n * sc.node_count
            free = cleanup.wait_free_nodes(self.api, need, sc.free_nodes_timeout_s)
            if free is not None and free < need:
                self.log(f"step {label}: needs {need} free nodes, {free} free; skipped")
                self.step_meta_add(str(idx), label, None, skipped=f"{free} free nodes < {need}")
                continue
            for rep in range(1, sc.repeats + 1):
                sp = step_prefix(self.prefix, idx, rep)
                self.log(f"step {idx} ({label}), repeat {rep}/{sc.repeats}: {n} instances as {sp}-NNN")
                tls, wall = self.k6(profile, str(idx), rep, dict(extra, NAME_PREFIX=sp, N=n), f"{profile}-s{idx}-r{rep}")
                self.step_meta_add(str(idx), label, wall)
                self.collect_ops([t["name"] for t in tls])
                self.sample_host()
                self.clean_step(sp, baseline_free)

    # --- main ----------------------------------------------------------------------------------
    def execute(self) -> int:
        sc = self.sc
        if sc.profile == "lifecycle":
            need = max(sc.node_count, sc.scale_to)
            loads = []
        elif sc.profile == "burst":
            loads = [(str(self.resolve(v)), self.resolve(v), {}) for v in sc.steps]
            need = max(n for _, n, _ in loads) * sc.node_count
        else:
            n = self.resolve(sc.count)
            loads = [(f"1 every {i}s", n, {"INTERVAL_S": i}) for i in sc.intervals_s]
            need = n * sc.node_count

        self.log(f"run {self.run_id} (instances named {self.prefix}-*) -> {self.out}")
        pre = preflight.run(self.api, self.host, need_nodes=sc.node_count)
        if pre["free_nodes"] < need:
            self.log(f"note: {pre['free_nodes']} free nodes now, largest step needs {need}; steps that do not fit are skipped")
        env_info = envcapture.capture(self.env, sc, self.run_id, self.host)
        (self.out / "env.json").write_text(json.dumps(env_info, indent=2))
        before = self.host.snapshot() if self.host else {}
        self.ns_before = self.host.namespaces() if self.host else set()

        t_start = time.time()
        try:
            if sc.profile == "lifecycle":
                self.run_lifecycle()
            else:
                self.run_steps(loads, sc.profile)
        finally:
            if not self.keep:
                res = cleanup.delete_all(self.api, self.prefix, sc.delete_timeout_s)
                if res["deleted"] or res["still_present"]:
                    self.log(f"final sweep: {res}")
        t_end = time.time()
        return self.finish(env_info, before, t_start, t_end)

    def finish(self, env_info: dict, before: dict, t_start: float, t_end: float) -> int:
        after = self.host.snapshot() if self.host else {}
        extras = {
            "window": {"start": t_start, "end": t_end},
            "sizing": self.sizing,
            "leftovers": cleanup.leftovers(self.api, self.host, self.prefix) if not self.keep else {"kept": True},
            "host": {"restart_delta": restart_delta(before.get("restarts", {}), after.get("restarts", {})),
                     "pressure_seen": self.pressure_seen} if self.host else {},
            "controller": self.prom.window(t_start, t_end) if self.prom else None,
        }
        with open(self.out / "timelines.jsonl", "w") as f:
            for tl in self.timelines:
                f.write(json.dumps(tl) + "\n")
        (self.out / "operations").mkdir(exist_ok=True)
        for name, ops in self.ops.items():
            (self.out / "operations" / f"{name}.json").write_text(json.dumps(ops, indent=2))
        summary = summary_mod.build(self.run_id, self.sc, self.timelines, self.ops, self.step_meta, extras, self.baseline_p95())
        (self.out / "summary.json").write_text(json.dumps(summary, indent=2, default=str))
        html_report.render(summary, env_info, self.out / "report.html")
        self.log(f"{'PASS' if summary['passed'] else 'FAIL'}: {self.out / 'report.html'}")
        for c in summary["thresholds"]:
            self.log(f"  {'ok  ' if c['pass'] else 'FAIL'} {c['name']}: {c['actual']} (limit {c['limit']})")
        return 0 if summary["passed"] else 1
