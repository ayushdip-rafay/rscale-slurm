"""Runs one scenario end to end: preflight, env capture, k6 steps, collection, cleanup, summary, report."""
from __future__ import annotations

import glob
import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from collectors import controller as ctrl
from collectors import watcher as watch
from collectors.freeze import Freezer
from collectors.sessions import run_sessions
from collectors.slurmside import ClusterProbe, Sampler, rpc_delta
from collectors.host import Host, restart_delta
from collectors.operations import collect, summarize_operation as op_summary
from collectors.sizing import cluster_footprint, max_clusters
from report import html as html_report
from report import summary as summary_mod
from report.stats import describe

from . import cleanup, envcapture, k6runner, preflight
from .api import SlurmAPI, cluster_name
from .config import ROOT, Env, Scenario
from .naming import belongs_to, run_id as make_run_id, run_prefix, run_tag, step_prefix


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
        self.fleet: dict | None = None
        self.users: dict | None = None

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

    def k6(self, profile: str, step: str, repeat: int, extra: dict, label: str, on_milestone=None,
           env: Env | None = None, records: list | None = None) -> tuple[list[dict], float]:
        envvars = k6runner.k6_env(env or self.env, self.sc, self.run_id, step, repeat, extra)
        t0 = time.time()
        tls, code = k6runner.run_profile(profile, envvars, self.out, label, on_milestone, records)
        if code not in (0, 99):  # 99 = k6 thresholds crossed; pass/fail is decided in summary.json
            self.log(f"k6 exited {code}; see {self.out / 'k6' / (label + '.log')}")
        self.timelines.extend(tls)
        return tls, time.time() - t0

    def collect_ops(self, names: list[str], limit: int = 50) -> None:
        self.ops.update({n: o for n, o in collect(self.api, names, limit).items() if o})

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

    def run_steps(self, loads: list[tuple], profile: str, first_idx: int = 1) -> None:
        """loads: (step label, instances, extra env[, nodes per instance]) per step."""
        sc = self.sc
        baseline_free = self.api.free_nodes()
        for idx, load in enumerate(loads, start=first_idx):
            label, n, extra = load[0], load[1], load[2]
            nodes = load[3] if len(load) > 3 else sc.node_count
            need = n * nodes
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

    # --- S2: large cluster ------------------------------------------------------------------------
    def size_of(self, value, free: int | None) -> int:
        if value == "max":
            if free is None:
                raise SystemExit("'max' needs the free-node count from the catalog, which is unavailable")
            return free
        return int(value)

    def run_large(self, free: int | None) -> None:
        sc = self.sc
        # Part A: one create per size, smallest first. Same size twice ('max' equal to a listed size) runs once.
        sizes = sorted({self.size_of(v, free) for v in sc.sizes})
        loads = [(f"{n} nodes", 1, {"NODE_COUNT": n}, n) for n in sizes if n > 0]
        if loads:
            self.log(f"S2 part A: one cluster at each of {[l[3] for l in loads]} nodes")
            self.run_steps(loads, "burst")
        # Part B: scale one cluster up step by step.
        if sc.scale_from:
            top = self.size_of(sc.scale_to_max, free)
            idx = len(loads) + 1
            label = f"scale {sc.scale_from}->{top} by {sc.scale_step}"
            if top <= sc.scale_from:
                self.log(f"S2 part B skipped: top size {top} is not above scale_from {sc.scale_from}")
                self.step_meta_add(str(idx), label, None, skipped=f"top size {top} <= scale_from {sc.scale_from}")
                return
            baseline_free = self.api.free_nodes()
            got = cleanup.wait_free_nodes(self.api, top, sc.free_nodes_timeout_s)
            if got is not None and got < top:
                self.log(f"S2 part B: needs {top} free nodes, {got} free; skipped")
                self.step_meta_add(str(idx), label, None, skipped=f"{got} free nodes < {top}")
                return
            for rep in range(1, sc.repeats + 1):
                sp = step_prefix(self.prefix, idx, rep)
                self.log(f"S2 part B ({label}), repeat {rep}/{sc.repeats}: {sp}-001")
                tls, wall = self.k6("scaleup", str(idx), rep,
                                    {"NAME_PREFIX": sp, "SCALE_FROM": sc.scale_from, "SCALE_STEP": sc.scale_step, "SCALE_TO": top},
                                    f"scaleup-s{idx}-r{rep}")
                self.step_meta_add(str(idx), label, wall)
                self.collect_ops([t["name"] for t in tls], limit=100)
                self.sample_host()
                self.clean_step(sp, baseline_free)

    # --- S3: day-2 under load ----------------------------------------------------------------------
    def day2_clusters(self, free: int | None) -> int:
        sc = self.sc
        if sc.clusters != "fit":
            return int(sc.clusters)
        if free is None:
            raise SystemExit("clusters: fit needs the free-node count from the catalog, which is unavailable")
        # Every cluster may hold node_count + 1 nodes while it scales.
        return max(0, min(sc.clusters_max, free // (sc.node_count + 1)))

    def run_day2(self, free: int | None) -> None:
        sc = self.sc
        n = self.day2_clusters(free)
        if n < 1:
            self.log(f"S3: no cluster fits ({free} free nodes, {sc.node_count + 1} per cluster while scaling)")
            self.step_meta_add("1", "setup", None, skipped=f"{free} free nodes")
            return
        for rep in range(1, sc.repeats + 1):
            sp = step_prefix(self.prefix, 1, rep)
            self.log(f"S3 repeat {rep}/{sc.repeats}: setup {n} clusters of {sc.node_count} nodes, one every {sc.create_interval_s}s")
            tls, wall = self.k6("ramp", "setup", rep, {"NAME_PREFIX": sp, "N": n, "INTERVAL_S": sc.create_interval_s},
                                f"day2-setup-r{rep}")
            self.step_meta_add("setup", f"{n} clusters", wall)
            running = [t["name"] for t in tls if t.get("final_state") == "RUNNING"]
            if len(running) < n:
                self.log(f"S3: {n - len(running)} of {n} clusters did not reach RUNNING; churning the {len(running)} that did")
            if running:
                self.log(f"S3 repeat {rep}: churn {len(running)} clusters for {sc.duration_s}s, one change each every "
                         f"{sc.change_interval_s}s")
                extra = {"NAME_PREFIX": sp, "NAMES": ",".join(running), "DURATION_S": sc.duration_s,
                         "CHANGE_INTERVAL_S": sc.change_interval_s, "USERS_PER_CLUSTER": sc.users_per_cluster,
                         "IMAGE_CLUSTERS": sc.image_clusters, "IMAGE": sc.image, "DRAIN_CLUSTERS": sc.drain_clusters,
                         "CONCURRENT_SCALE": sc.concurrent_scale, "USER_SYNC_WAIT_S": sc.user_sync_wait_s,
                         "OP_APPEAR_S": sc.op_appear_s}
                _, wall = self.k6("day2", "day2", rep, extra, f"day2-churn-r{rep}")
                self.step_meta_add("day2", f"{len(running)} clusters", wall)
            # Generous limit: 30 min of churn is about 40 operations per cluster.
            self.collect_ops([t["name"] for t in tls], limit=200)
            self.sample_host()
            self.clean_step(sp, free)

    # --- S4: fleet size and watcher -----------------------------------------------------------------
    @staticmethod
    def _status(item: dict) -> str:
        st = item.get("status") or {}
        return str(st.get("workload_status") or st.get("workloadStatus") or "").upper() or "UNKNOWN"

    def fleet_statuses(self) -> tuple[dict[str, str], float]:
        """{name: status} of this run's clusters from one list call (all pages), and how long the call took."""
        t = time.time()
        items = self.api.list_clusters()
        dt = time.time() - t
        return {cluster_name(i): self._status(i) for i in items if belongs_to(cluster_name(i), self.prefix)}, dt

    def hold(self, level: int, running: list[str]) -> dict:
        """Hold the fleet: only list calls every list_interval_s. The watcher period comes from the host API server's
        counters across the hold; the list calls give the API's latency and every cluster's status."""
        sc = self.sc
        self.log(f"S4 level {level}: holding {sc.hold_s}s with {len(running)} running, list every {sc.list_interval_s}s")
        c0, t0 = watch.sample(self.host), time.time()
        lists, not_running = [], {}
        while True:
            statuses, dt = self.fleet_statuses()
            bad = {n: s for n, s in statuses.items() if n in running and s != "RUNNING"}
            not_running.update(bad)
            lists.append({"at_s": round(time.time() - t0, 1), "s": round(dt, 3), "clusters": len(statuses),
                          "not_running": len(bad)})
            left = sc.hold_s - (time.time() - t0)
            if left <= 0:
                break
            time.sleep(min(sc.list_interval_s, left))
        c1 = watch.sample(self.host)
        r = watch.rates(c0, c1)
        period = watch.watcher_period(len(running), r)
        cycles = watch.controller_cycles(self.env, int(time.time() - t0) + 5)
        self.log(f"S4 level {level}: watcher period ~{period['from_nodeset_lists_s']}s (execs say {period['from_execs_s']}s); "
                 f"list p95 {describe(l['s'] for l in lists).get('p95')}s; not RUNNING: {len(not_running)}")
        return {"level": level, "running": len(running), "hold_s": sc.hold_s, "rates": r, "watcher": period,
                "list_s": describe(l["s"] for l in lists), "lists": lists,
                "not_running": not_running, "controller_log": cycles}

    def freeze_one(self, running: list[str]) -> dict:
        """Freeze one cluster's slurmctld for freeze_s: how soon it shows UNHEALTHY, what it does to the watcher's
        period for everyone else, and how soon it is RUNNING again after the thaw."""
        sc = self.sc
        name = running[0]
        out: dict = {"instance": name, "freeze_s": sc.freeze_s}
        fz = Freezer(self.host, self.env)
        try:
            where = fz.locate(name)
        except Exception as e:  # noqa: BLE001
            self.log(f"S4 freeze skipped: {e}")
            return dict(out, skipped=str(e)[:300])
        out["where"] = where
        c0 = watch.sample(self.host)
        t0 = time.time()
        out["freeze"] = fz.freeze(where)
        out["frozen"] = not fz.responsive(where)
        self.log(f"S4 freeze {name} ({where['namespace']}/{where['pod']}): "
                 f"{'frozen' if out['frozen'] else 'STILL RESPONDS: the freeze did not take'} via {out['freeze']['method']}")
        first_bad, c1 = None, None
        states: list[dict] = []
        try:
            while time.time() - t0 < sc.freeze_s:
                st = self._status(self.api.get(name) or {})
                states.append({"at_s": round(time.time() - t0, 1), "status": st})
                if first_bad is None and st != "RUNNING":
                    first_bad = time.time() - t0
                    self.log(f"S4 freeze: {name} shows {st} after {first_bad:.0f}s")
                time.sleep(sc.freeze_poll_s)
            c1 = watch.sample(self.host)
        finally:
            out["thaw"] = fz.thaw(where)
        t_thaw = time.time()
        if c1:
            out["rates_frozen"] = watch.rates(c0, c1)
            out["watcher_frozen"] = watch.watcher_period(len(running), out["rates_frozen"])
        out["detected_after_s"] = round(first_bad, 1) if first_bad is not None else None
        recovered = None
        if first_bad is not None:
            while time.time() - t_thaw < sc.recovery_timeout_s:
                st = self._status(self.api.get(name) or {})
                states.append({"at_s": round(time.time() - t0, 1), "status": st})
                if st == "RUNNING":
                    recovered = time.time() - t_thaw
                    break
                time.sleep(sc.freeze_poll_s)
        out["recovered_after_s"] = round(recovered, 1) if recovered is not None else None
        out["responsive_after_thaw"] = fz.responsive(where)
        out["states"] = states
        self.log(f"S4 freeze: detected {'after %.0fs' % first_bad if first_bad is not None else 'never'} in {sc.freeze_s}s; "
                 f"recovered {'after %.0fs' % recovered if recovered is not None else ('n/a' if first_bad is None else 'not in time')}")
        return out

    def run_fleet(self, free: int | None) -> None:
        sc = self.sc
        if not self.host:
            raise SystemExit("S4 measures the watcher from the host's API server: set KUBECONFIG_HOST in .env")
        top = (free or 0) // max(1, sc.node_count)
        levels = sorted({min(self.size_of(v, top), top) for v in sc.levels} - {0})
        self.log(f"S4 levels {levels} (free nodes {free}, {sc.node_count} per cluster)")
        self.fleet = {"levels": [], "freeze": None, "watcher_interval_s": sc.watcher_interval_s}
        created: list[str] = []
        running: list[str] = []
        batch = 0
        for li, level in enumerate(levels, start=1):
            label = f"L{li}"
            new: list[str] = []
            while len(created) < level:
                n = min(sc.batch_size, level - len(created))
                batch += 1
                sp = step_prefix(self.prefix, batch, 1)
                self.log(f"S4 level {level}: batch {batch}, {n} clusters at one every {sc.create_interval_s}s as {sp}-NNN")
                tls, wall = self.k6("ramp", label, 1, {"NAME_PREFIX": sp, "N": n, "INTERVAL_S": sc.create_interval_s},
                                    f"fleet-{label}-b{batch}")
                self.step_meta_add(label, f"{level} clusters", wall)
                names = [t["name"] for t in tls] or [f"{sp}-{i:03d}" for i in range(1, n + 1)]
                created += names
                new += names
                running += [t["name"] for t in tls if t.get("final_state") == "RUNNING"]
            self.collect_ops(new)
            self.sample_host()
            rec = self.hold(level, running)
            if li == len(levels) and sc.freeze_s and running:
                rec["freeze"] = self.fleet["freeze"] = self.freeze_one(running)
            self.fleet["levels"].append(rec)

    # --- S6: users and sessions ----------------------------------------------------------------------
    def org_targets(self) -> list[dict]:
        """The default organization plus every `orgs` entry: {label, env, api}."""
        out = [{"label": "default", "env": self.env, "api": self.api}]
        for o in self.sc.orgs:
            key = self.env.get(o["api_key_env"])
            if not key:
                raise SystemExit(f"orgs: {o['api_key_env']} is not set in .env")
            e = Env(dict(self.env.values, API_KEY=key, PROJECT=o["project"], SKU=o.get("sku") or self.env["SKU"],
                         NODE_CLASS=o.get("node_class") or self.env["NODE_CLASS"]))
            out.append({"label": o.get("name") or o["project"], "env": e, "api": SlurmAPI(e)})
        return out

    def create_in(self, org: dict, step: str, idx: int, n: int) -> tuple[str, list[str]]:
        """n clusters of node_count nodes in one organization, created at once. Returns (prefix, RUNNING names)."""
        sp = step_prefix(self.prefix, idx, 1)
        self.log(f"S6 {step}: {n} cluster(s) of {self.sc.node_count} nodes in {org['label']} as {sp}-NNN")
        tls, wall = self.k6("burst", step, 1, {"NAME_PREFIX": sp, "N": n}, f"users-{step}-{idx}", env=org["env"])
        self.step_meta_add(step, f"{n} clusters", wall)
        return sp, [t["name"] for t in tls if t.get("final_state") == "RUNNING"]

    def _send_per_user(self, part: str, groups: list[tuple[dict, list[str]]], user_prefix: str):
        """users_total ApplySlurmUser calls at user_rate/s, one k6 per organization, all at once."""
        sc = self.sc
        n_clusters = sum(len(c) for _, c in groups)
        jobs, first = [], 0
        for gi, (org, clusters) in enumerate(groups):
            share = len(clusters) / n_clusters
            users = round(sc.users_total * share) if gi < len(groups) - 1 else sc.users_total - first
            jobs.append((org, clusters, users, first, max(0.1, sc.user_rate * share)))
            first += users
        self.log(f"S6 {part}: {sc.users_total} users, one call each at {sc.user_rate}/s, over {n_clusters} cluster(s)")

        def one(job):
            org, clusters, users, start, rate = job
            recs: list[dict] = []
            self.k6("users", f"{part}-users", 1, {"NAMES": ",".join(clusters), "USERS": users, "RATE": rate,
                                                 "USER_PREFIX": user_prefix, "FIRST_INDEX": start},
                    f"users-{part}-{org['label']}", env=org["env"], records=recs)
            for r in recs:
                r["org"] = org["label"]
            return recs

        with ThreadPoolExecutor(max_workers=len(jobs)) as ex:
            records = [r for recs in ex.map(one, jobs) for r in recs]
        calls = [{"cluster": r["cluster"], "users": 1, "ms": r.get("ms"), "status": r.get("status"), "ok": r.get("ok"),
                  "busy": r.get("busy"), "error": r.get("error")} for r in records]
        return records, calls

    def _send_bulk(self, part: str, groups: list[tuple[dict, list[str]]], user_prefix: str):
        """One declarative apply per cluster carrying every user it should have (UpdateSlurmCluster). Each call opens
        one UPDATE operation, followed here until it ends."""
        sc = self.sc
        clusters = [(org, c) for org, cs in groups for c in cs]
        key = self.env.ssh_public_key
        records, calls = [], []
        self.log(f"S6 {part}: {sc.users_total} users in one apply call per cluster ({len(clusters)} cluster(s))")
        for ci, (org, cluster) in enumerate(clusters):
            names = [f"{user_prefix}{i:04d}" for i in range(sc.users_total) if i % len(clusters) == ci]
            before = (org["api"].operations(cluster, limit=1) or [{}])[0].get("id")
            body = org["api"].apply_body(cluster, [{"username": u, "ssh_public_keys": [key] if key else []} for u in names],
                                         node_group=self.env.get("NODE_GROUP", "gpu"), node_count=sc.node_count,
                                         base_user=self.env.get("SLURM_USER", "scaleuser"), base_key=key)
            at = time.time()
            status, ms, err = org["api"].apply(body)
            ok = status < 300
            busy = status == 409 or (400 <= status < 500 and "already in progress" in err.lower())
            call = {"cluster": cluster, "org": org["label"], "users": len(names), "ms": round(ms, 1), "status": status,
                    "ok": ok, "busy": busy, "error": "" if ok else err[:300]}
            if ok:
                op = self.follow_operation(org["api"], cluster, before)
                if op:
                    s_ = op_summary(op)
                    call.update(op_type=s_["type"], op_state=s_["state"], op_total_s=s_["total_s"],
                                op_queue_wait_s=s_["queue_wait_s"],
                                op_steps_s={x["name"]: x["duration_s"] for x in s_["steps"]})
                else:
                    call.update(op_type="NONE")
            self.log(f"S6 {part}: apply of {len(names)} users to {cluster}: HTTP {status} in {ms:.0f} ms"
                     + (f"; {call.get('op_type')} {call.get('op_state', '')} in {call.get('op_total_s')}s" if ok else f": {err[:160]}"))
            calls.append(call)
            records += [{"cluster": cluster, "org": org["label"], "user": u, "at": at * 1000, "ms": ms, "status": status,
                         "ok": ok, "busy": busy, "error": call["error"]} for u in names]
        return records, calls

    def follow_operation(self, api: SlurmAPI, cluster: str, before_id: str | None) -> dict | None:
        """The operation a change opened, once it ends (None if no new operation shows up within op_appear_s)."""
        sc = self.sc
        t0 = time.time()
        while True:
            ops = api.operations(cluster, limit=1)
            op = ops[0] if ops else None
            fresh = op is not None and op.get("id") != before_id
            if fresh and str(op.get("state") or "").upper() not in ("QUEUED", "IN_PROGRESS", ""):
                return op
            if not fresh and time.time() - t0 > sc.op_appear_s:
                return None
            if time.time() - t0 > sc.max_wait_s:
                return op
            time.sleep(sc.poll_s)

    def apply_users(self, part: str, groups: list[tuple[dict, list[str]]], user_prefix: str) -> dict:
        """Adds users_total users to the clusters in groups ((org, clusters) pairs), in one apply call per cluster
        (user_mode: bulk) or one call per user (per_user); then waits until every accepted user shows synced (the login
        nodes have it) and times that per user."""
        sc = self.sc
        apis = {c: org["api"] for org, cs in groups for c in cs}
        t0 = time.time()
        records, calls = (self._send_bulk if sc.user_mode == "bulk" else self._send_per_user)(part, groups, user_prefix)
        sent_s = time.time() - t0
        want: dict[str, dict[str, float]] = {}
        for r in records:
            if r.get("ok"):
                want.setdefault(r["cluster"], {})[r["user"]] = r["at"] / 1000.0
        seen: dict[str, float] = {}
        deadline = time.time() + sc.sync_timeout_s
        while want and time.time() < deadline:
            pending = 0
            for cluster, users in want.items():
                if all(u in seen for u in users):
                    continue
                listed = apis[cluster].list_users(cluster) or []
                now = time.time()
                for u in listed:
                    if u["synced"] and u["username"] in users and u["username"] not in seen:
                        seen[u["username"]] = now
                pending += sum(1 for u in users if u not in seen)
            if not pending:
                break
            time.sleep(sc.sync_poll_s)
        to_sync = [seen[u] - at for c in want.values() for u, at in c.items() if u in seen]
        accepted = sum(len(c) for c in want.values())
        all_synced = len(to_sync) == accepted and accepted > 0
        last = max(seen.values()) if seen else None
        res = {
            "part": part, "mode": sc.user_mode, "clusters": len(apis), "orgs": [g[0]["label"] for g in groups],
            "users": len(records), "accepted": accepted, "calls": len(calls),
            "busy": sum(1 for c in calls if c.get("busy")),
            "failed": sum(1 for c in calls if not c.get("ok") and not c.get("busy")),
            "http_statuses": dict(sorted(summary_mod._count(str(c.get("status")) for c in calls).items())),
            "errors_sample": sorted({str(c.get("error"))[:160] for c in calls if not c.get("ok")})[:5],
            "call_ms": describe(c.get("ms") for c in calls),
            "sent_s": round(sent_s, 1),
            "achieved_calls_per_s": round(len(calls) / sent_s, 2) if sent_s else None,
            "synced": len(to_sync), "all_synced": all_synced,
            "time_to_synced_s": describe(to_sync),
            "all_synced_after_s": round(last - t0, 1) if all_synced and last else None,
        }
        if sc.user_mode == "bulk":
            res["apply_calls"] = calls
        self.log(f"S6 {part}: {accepted}/{len(records)} users accepted in {len(calls)} call(s) ({res['busy']} busy), "
                 f"call p95 {res['call_ms'].get('p95')} ms; {len(to_sync)} synced, all after {res['all_synced_after_s']}s")
        return dict(res, synced_users=sorted(seen))

    def session_levels(self, cluster: str, users: list[str]) -> list[dict]:
        sc = self.sc
        endpoint = self.env.get("SSH_ENDPOINT") or self.api.ssh_endpoint(cluster)
        key = self.env.get("SSH_PRIVATE_KEY_PATH") or self.env.get("SSH_PUBLIC_KEY_PATH", "").removesuffix(".pub")
        if not endpoint or not key or not users:
            why = "no SSH endpoint" if not endpoint else ("no private key (SSH_PRIVATE_KEY_PATH)" if not key else "no synced users")
            self.log(f"S6 sessions skipped: {why}")
            return [{"skipped": why}]
        probe = None
        if self.host:
            try:
                probe = ClusterProbe(self.host, cluster)
            except Exception as e:  # noqa: BLE001 - sessions still run, without the cluster-side view
                self.log(f"S6: cluster-side probe unavailable ({e})")
        out = []
        for n in sc.sessions:
            self.log(f"S6 sessions: {n} at once to {endpoint} for {sc.session_s}s")
            before = probe.sdiag() if probe else {}
            r0 = probe.restarts() if probe else {}
            if probe:
                with Sampler(probe, sc.sample_interval_s) as smp:
                    res = run_sessions(endpoint, users, key, n, sc.session_s, sc.squeue_every_s, sc.sacct_every_s,
                                       sc.session_open_per_s, self.env.get("SSH_JUMP"), self.env.get("SSH_JUMP_KEY"), self.log)
                res["pods_peak"] = smp.peaks()
                after = probe.sdiag()
                res["sdiag"] = {k: after.get(k) for k in ("server_threads", "agent_queue", "dbd_agent_queue")}
                res["rpcs"] = rpc_delta(before, after)
                r1 = probe.restarts()
                res["pod_restarts"] = {k: v - r0.get(k, 0) for k, v in r1.items() if v - r0.get(k, 0) > 0}
            else:
                res = run_sessions(endpoint, users, key, n, sc.session_s, sc.squeue_every_s, sc.sacct_every_s,
                                   sc.session_open_per_s, self.env.get("SSH_JUMP"), self.env.get("SSH_JUMP_KEY"), self.log)
            res["level"] = n
            self.log(f"S6 sessions {n}: {res['connected']} connected, {res['completed']} completed, {res['dropped']} dropped; "
                     f"squeue p95 {res['squeue_ms'].get('p95')} ms, sacct p95 {res['sacct_ms'].get('p95')} ms")
            out.append(res)
        return out

    def run_users(self, free: int | None) -> None:
        sc = self.sc
        self.users = {"parts": [], "sessions": []}
        orgs = self.org_targets()
        extra_prefixes: list[tuple[dict, str]] = []
        try:
            # Part A: one cluster, one organization, all users.
            sp, names = self.create_in(orgs[0], "A-setup", 1, 1)
            if not names:
                self.log("S6: the part A cluster did not reach RUNNING; stopping")
                return
            a = self.apply_users("A", [(orgs[0], names)], f"rsa{self.tag}u")
            self.users["parts"].append({k: v for k, v in a.items() if k != "synced_users"})
            self.collect_ops(names, limit=200)
            if sc.sessions:
                self.users["sessions"] = self.session_levels(names[0], a["synced_users"])
            self.sample_host()
            self.clean_step(sp, free)
            # Part B: the same users spread over spread_clusters clusters, round-robin over the organizations.
            if sc.spread_clusters:
                per_org: dict[int, int] = {}
                for i in range(sc.spread_clusters):
                    per_org[i % len(orgs)] = per_org.get(i % len(orgs), 0) + 1
                groups = []
                for gi, n in sorted(per_org.items()):
                    psp, pnames = self.create_in(orgs[gi], "B-setup", 2 + gi, n)
                    extra_prefixes.append((orgs[gi], psp))
                    if pnames:
                        groups.append((orgs[gi], pnames))
                if groups:
                    b = self.apply_users("B", groups, f"rsb{self.tag}u")
                    self.users["parts"].append({k: v for k, v in b.items() if k != "synced_users"})
                    for _, pnames in groups:
                        self.collect_ops(pnames, limit=200)
        finally:
            for org, psp in extra_prefixes:
                res = cleanup.delete_all(org["api"], psp, sc.delete_timeout_s)
                self.log(f"cleanup {psp} in {org['label']}: {res}")

    # --- main ----------------------------------------------------------------------------------
    def execute(self) -> int:
        sc = self.sc
        if sc.profile == "lifecycle":
            need = max(sc.node_count, sc.scale_to)
            loads = []
        elif sc.profile == "burst":
            loads = [(str(self.resolve(v)), self.resolve(v), {}) for v in sc.steps]
            need = max(n for _, n, _ in loads) * sc.node_count
        elif sc.profile == "ramp":
            n = self.resolve(sc.count)
            loads = [(f"1 every {i}s", n, {"INTERVAL_S": i}) for i in sc.intervals_s]
            need = n * sc.node_count
        else:  # large, day2: sized from the free nodes at the start
            loads, need = [], sc.node_count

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
            elif sc.profile == "large":
                self.run_large(pre["free_nodes"])
            elif sc.profile == "day2":
                self.run_day2(pre["free_nodes"])
            elif sc.profile == "fleet":
                self.run_fleet(pre["free_nodes"])
            elif sc.profile == "users":
                self.run_users(pre["free_nodes"])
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
            "fleet": self.fleet,
            "users": self.users,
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
