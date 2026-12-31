import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from collectors.host import cpu_cores, mem_mib, restart_delta
from collectors.operations import create_operation, step_end, summarize_operation, ts
from collectors.sizing import cluster_footprint, max_clusters
from orchestrator.config import Scenario, load_dotenv, load_scenario
from orchestrator.k6runner import parse_line
from orchestrator.naming import belongs_to, run_prefix, step_prefix
from report.compare import compare
from report.stats import describe, percentile
from report.summary import build, find_knee, unexpected_error

FIX = Path(__file__).parent / "fixtures"
ROOT = Path(__file__).parent.parent


def test_percentile_matches_linear_interpolation():
    assert percentile([1, 2, 3, 4], 50) == 2.5
    assert percentile([10], 95) == 10
    assert percentile([], 50) is None
    assert describe([None, 1, 3])["avg"] == 2


def test_timestamps_with_nanoseconds_and_z():
    a = ts("2026-12-22T10:00:00.123456789Z")
    b = ts("2026-12-22T10:00:01Z")
    assert round(b - a, 3) == 0.877
    assert ts(None) is None and ts("garbage") is None


def test_operation_summary_queue_wait_steps_and_gaps():
    op = json.loads((FIX / "operation_create.json").read_text())
    s = summarize_operation(op)
    assert s["type"] == "CREATE"
    assert s["queue_wait_s"] == 4.0
    assert [st["name"] for st in s["steps"]][:2] == ["preflight", "placement"]
    assert s["steps"][0]["duration_s"] == 1.0
    assert s["gaps_between_steps_s"] == 10.0  # parked 10 s between placement and storage
    assert s["total_s"] == 90.0
    assert step_end(op, "slinky-crs") == ts("2026-12-22T10:00:40Z")
    assert create_operation([{"type": "UPDATE", "created_at": "2026-12-22T11:00:00Z"}, op]) is op


def test_quantities():
    assert mem_mib("2Gi") == 2048
    assert mem_mib("1048576Ki") == 1024
    assert round(mem_mib("1G"), 1) == 953.7
    assert cpu_cores("250m") == 0.25
    assert restart_delta({"a": 1}, {"a": 3, "b": 0, "c": 2}) == {"a": 2, "c": 2}


def test_sizing_limits_by_memory_and_nodes():
    fp = cluster_footprint([{"namespace": "slurm-x", "pod": "p", "cpu": 0.1, "mem_mib": 2000},
                            {"namespace": "kube-system", "pod": "q", "cpu": 0.1, "mem_mib": 500}], {"slurm-x"})
    assert fp["mem_mib"] == 2000
    # 64 GiB VM, 20 GiB used, 20% headroom: (65536*0.8 - 20480)/2000 = 15 more, +1 for the calibration cluster
    lim = max_clusters(65536, 20480, 2000, 0.2, free_nodes=39)
    assert lim["by_memory"] == 16 and lim["limit"] == 16
    assert max_clusters(65536, 20480, 2000, 0.2, free_nodes=5)["limit"] == 6
    with pytest.raises(ValueError):
        max_clusters(65536, 0, 0, 0.2, 10)


def test_names_and_cleanup_filter():
    p = run_prefix("s1b", "12221530")
    assert p == "rs-s1b-12221530"
    sp = step_prefix(p, 3, 2)
    assert sp == "rs-s1b-12221530-3r2"
    assert len(sp + "-001") <= 40
    assert belongs_to(sp + "-001", p) and belongs_to(sp + "-001", sp)
    assert not belongs_to("rs-s1b-122215301-1r1-001", p)  # another run's tag that shares the prefix text
    assert not belongs_to("prod-cluster", "rs")


def test_parse_k6_lines():
    kind, data = parse_line('TIMELINE {"name": "rs-a-1r1-001", "phases": []}\n')
    assert kind == "TIMELINE" and data["name"] == "rs-a-1r1-001"
    kind, data = parse_line('time="x" level=info msg="MILESTONE {\\"name\\":\\"n\\",\\"milestone\\":\\"RUNNING\\"}" source=console')
    assert kind == "MILESTONE" and data["milestone"] == "RUNNING"
    assert parse_line("running (1m0s), 1/1 VUs")[0] == ""


def test_dotenv_inline_comments_and_quotes(tmp_path):
    f = tmp_path / ".env"
    f.write_text('A=1   # comment\nB="x # not a comment"\n# skipped\nC=\n')
    assert load_dotenv(f) == {"A": "1", "B": "x # not a comment", "C": ""}


def test_shipped_scenarios_load():
    for path in (ROOT / "scenarios").glob("*.yaml"):
        sc = load_scenario(path)
        assert sc.thresholds, path
    assert load_scenario(ROOT / "scenarios" / "s1-burst.yaml").short == "s1b"


def _tl(name, step, repeat, running_s, status=201, state="RUNNING"):
    t0 = 1_766_400_000_000
    return {"name": name, "step": step, "repeat": repeat, "requested_at": t0, "accepted_at": t0 + 300,
            "http_status": status, "running_at": (t0 + running_s * 1000) if running_s else None,
            "final_state": state, "phases": [{"phase": "create", "start": t0, "end": t0 + (running_s or 1) * 1000, "ok": True}]}


def test_summary_thresholds_and_knee():
    sc = Scenario(name="s1-burst", profile="burst", steps=[1, 5], repeats=1,
                  thresholds={"create_success_rate_min": 0.99, "unexpected_errors_max": 0,
                              "time_to_running_p95_vs_baseline_max": 2.0, "knee_factor": 2.0, "leftovers_max": 0})
    tls = [_tl("a-001", "1", 1, 60)] + [_tl(f"b-00{i}", "2", 1, 60 + i * 30) for i in range(5)]
    meta = [{"step": "1", "load": "1", "wall_clock_s": 70}, {"step": "2", "load": "5", "wall_clock_s": 200}]
    s = build("r", sc, tls, {}, meta, {"leftovers": {"instances": [], "dedicated_nodes": []}}, baseline_p95=60)
    assert s["steps"][1]["instances"] == 5 and s["steps"][1]["success_rate"] == 1.0
    assert s["knee"]["step"] == "2"                       # p95 ~174 s > 2 x 60 s
    by = {c["name"]: c for c in s["thresholds"]}
    assert by["create_success_rate"]["pass"] and not by["time_to_running_p95_vs_baseline_s"]["pass"]
    assert s["passed"] is False


def test_unexpected_errors_and_refusals():
    assert unexpected_error(500) and unexpected_error(409) and not unexpected_error(412) and not unexpected_error(None)
    steps = [{"step": "1", "load": 1, "success_rate": 0.5, "time_to_running_s": {"p95": 10}}]
    assert "success" in find_knee(steps, None, 2.0, 0.99)["reason"]


def test_compare_flags_regressions():
    a = {"steps": [{"step": "1", "time_to_running_s": {"p95": 100}}]}
    b = {"steps": [{"step": "1", "time_to_running_s": {"p95": 125}}]}
    rows = compare(a, b, 0.10)
    assert rows[0]["regression"] and rows[0]["change"] == 0.25


# --- S2 / S3 --------------------------------------------------------------------------------------

def _change(action, s, ok=True, busy=False, status=200, op_id="", **kw):
    return dict(action=action, s=s, ok=ok, busy=busy, http_status=status, op_id=op_id, op_type="UPDATE" if op_id else "NONE", **kw)


def test_day2_section_counts_busy_apart_from_failures_and_flags_half_changed():
    from report.summary import day2_section
    rows = [
        {"name": "a", "step": "day2", "repeat": 1, "final_state": "RUNNING", "expected_nodes": 2, "final_nodes": 2,
         "other_ops": [{"id": "o1", "queue_wait_s": 4.0, "total_s": 30.0}],
         "changes": [_change("scale_up", 30, op_id="o1"), _change("stop", 9, ok=False, busy=True, status=409)],
         "concurrency": {"requests": 10, "accepted": 1, "busy": 9, "other": []}},
        {"name": "b", "step": "day2", "repeat": 1, "final_state": "NODE_MISMATCH", "expected_nodes": 2, "final_nodes": 3,
         "changes": [_change("users_add", 3), _change("scale_down", 5, ok=False, status=502)]},
        {"name": "a", "step": "setup", "repeat": 1, "final_state": "RUNNING"},     # setup rows are not churn
    ]
    d = day2_section(rows)
    assert d["clusters"] == 2 and d["changes"] == 4 and d["changes_ok"] == 2
    assert d["busy_refusals"] == 1 and d["unexpected_errors"] == 1
    assert d["actions"]["stop"]["busy_refused"] == 1 and d["actions"]["stop"]["failed"] == 0
    assert d["op_queue_wait_s"]["p50"] == 4.0
    assert d["half_changed"] == [{"instance": "b", "expected": 2, "actual": 3}]
    assert d["concurrent_scale"]["accepted"] == 1


def test_day2_thresholds_and_no_create_step_does_not_count_as_zero_success():
    sc = Scenario(name="s3", profile="day2", thresholds={"create_success_rate_min": 1.0, "change_success_rate_min": 0.5,
                                                          "concurrent_scale_exactly_one": True, "half_changed_max": 0})
    setup = {"name": "c1", "step": "setup", "repeat": 1, "requested_at": 0, "accepted_at": 1000, "running_at": 60000,
             "http_status": 201, "final_state": "RUNNING", "phases": []}
    churn = {"name": "c1", "step": "day2", "repeat": 1, "requested_at": 0, "final_state": "RUNNING", "phases": [],
             "changes": [_change("scale_up", 20)], "expected_nodes": 2, "final_nodes": 2,
             "concurrency": {"requests": 10, "accepted": 2, "busy": 8, "other": []}}
    s = build("r", sc, [setup, churn], {}, [{"step": "setup", "load": "1 clusters"}, {"step": "day2", "load": "1 clusters"}], {}, None)
    checks = {c["name"]: c for c in s["thresholds"]}
    assert checks["create_success_rate"]["pass"]                 # the churn step creates nothing: not 0%
    assert checks["change_success_rate"]["pass"]
    assert not checks["concurrent_scale_exactly_one"]["pass"]   # two accepted = the per-cluster lock failed
    assert checks["half_changed"]["pass"]
    assert not s["passed"]


def test_large_section_per_size_and_scaleup_steps():
    sc = Scenario(name="s2", profile="large", thresholds={"time_to_running_max_s": 100, "scale_step_max_s": 50})
    tls = [
        {"name": "x1", "step": "1", "repeat": 1, "requested_at": 0, "accepted_at": 1000, "running_at": 40000,
         "http_status": 201, "final_state": "RUNNING", "phases": []},
        {"name": "x8", "step": "2", "repeat": 1, "requested_at": 0, "accepted_at": 1000, "running_at": 120000,
         "http_status": 201, "final_state": "RUNNING", "phases": []},
        {"name": "xs", "step": "3", "repeat": 1, "requested_at": 0, "accepted_at": 1000, "running_at": 30000,
         "http_status": 201, "final_state": "RUNNING", "phases": [],
         "changes": [_change("scale_8_to_16", 40, op_id="u1", from_nodes=8, to_nodes=16),
                     _change("scale_16_to_24", 60, ok=False, op_id="u2", from_nodes=16, to_nodes=24)]},
    ]
    ops = {"xs": [{"id": "c", "type": "CREATE", "created_at": 0, "steps": []},
                  {"id": "u1", "type": "UPDATE", "created_at": "2026-12-28T10:00:00Z", "ended_at": "2026-12-28T10:00:38Z", "steps": []}]}
    meta = [{"step": "1", "load": "1 nodes"}, {"step": "2", "load": "8 nodes"}, {"step": "3", "load": "scale 8->24 by 8"}]
    s = build("r", sc, tls, ops, meta, {}, None)
    lg = s["large"]
    assert [x["nodes"] for x in lg["sizes"]] == [1, 8]           # the scale-up step is not a size
    assert lg["sizes"][1]["share_of_op_limit"] == round(120 / 1800, 3)
    assert [(x["from"], x["to"], x["ok"]) for x in lg["scaleups"]] == [(8, 16, True), (16, 24, False)]
    assert lg["scaleups"][0]["op_total_s"] == 38.0
    checks = {c["name"]: c for c in s["thresholds"]}
    assert not checks["time_to_running_max_s (every size)"]["pass"]   # 120 s > 100 s
    assert not checks["scale_step_max_s"]["pass"]                     # one step failed


def test_day2_cluster_count_fits_scaling_headroom():
    from orchestrator.runner import Run
    r = Run.__new__(Run)
    r.sc = Scenario(name="s3", profile="day2", node_count=2, clusters="fit", clusters_max=25)
    assert r.day2_clusters(40) == 13          # 3 nodes each while scaling
    assert r.day2_clusters(100) == 25         # capped
    r.sc.clusters = 5
    assert r.day2_clusters(2) == 5            # an explicit count is used as given


def test_new_scenario_files_load():
    for f in ("s2-large.yaml", "s3-day2.yaml", "s4-fleet.yaml", "s6-users.yaml"):
        sc = load_scenario(ROOT / "scenarios" / f)
        assert sc.profile in ("large", "day2", "fleet", "users")


# --- S4 -----------------------------------------------------------------------------------------------

def test_apiserver_counters_parse_and_watcher_period():
    from collectors.watcher import parse_metrics, rates, watcher_period
    text = "\n".join([
        '# TYPE apiserver_request_total counter',
        'apiserver_request_total{code="200",component="apiserver",dry_run="",group="slinky.slurm.net",resource="nodesets",scope="namespace",subresource="",verb="LIST",version="v1beta1"} 120',
        'apiserver_request_total{code="200",group="slinky.slurm.net",resource="loginsets",subresource="",verb="LIST",version="v1beta1"} 120',
        'apiserver_request_total{code="200",group="slinky.slurm.net",resource="nodesets",subresource="",verb="WATCH",version="v1beta1"} 7',
        'apiserver_request_total{code="101",group="",resource="pods",subresource="exec",verb="CONNECT",version="v1"} 240',
        'apiserver_request_total{code="200",group="",resource="pods",subresource="",verb="LIST",version="v1"} 130',
        'apiserver_request_duration_seconds_bucket{le="1"} 99',
    ])
    m = parse_metrics(text)
    assert m["nodeset_lists"] == 120 and m["slinky_lists"] == 240 and m["execs"] == 240 and m["pod_lists"] == 130
    a = dict(m, t=0.0)
    b = {k: v * 2 for k, v in m.items()}
    b["t"] = 300.0                      # 120 more nodeset LISTs in 300 s = 0.4/s
    r = rates(a, b)
    assert r["nodeset_lists_per_s"] == 0.4
    w = watcher_period(12, r)          # 12 clusters observed 0.4 times a second -> each every 30 s
    assert w["from_nodeset_lists_s"] == 30.0 and w["from_execs_s"] == 30.0
    b["execs"] = 0                      # counter reset (API server restarted): no rate rather than a negative one
    assert rates(a, b)["execs_per_s"] is None


def test_watcher_debug_lines_json_and_logfmt():
    from collectors.watcher import parse_cycles
    text = ('{"level":"debug","msg":"slurm watcher: cycle complete","rows":41,"observed":40,"duration_ms":18234}\n'
            'level=debug msg="slurm watcher: cycle complete" rows=12 observed=12 duration_ms=950\n'
            'level=info msg="something else" duration_ms=5\n')
    assert parse_cycles(text) == [{"duration_ms": 18234, "observed": 40, "rows": 41},
                                  {"duration_ms": 950, "observed": 12, "rows": 12}]


def test_fleet_thresholds_flag_slow_watcher_and_untaken_freeze():
    from report.summary import evaluate
    lvl = lambda n, period, p95: {"level": n, "running": n, "watcher": {"from_nodeset_lists_s": period},  # noqa: E731
                                  "list_s": {"p95": p95}, "not_running": {}}
    summary = {"steps": [], "instances": [], "profile": "fleet",
               "fleet": {"levels": [lvl(10, 30.1, 0.4), lvl(40, 52.0, 1.1)],
                         "freeze": {"frozen": False, "freeze": {"method": "signal in container"}}}}
    th = {"watcher_period_max_s": 36, "list_p95_max_s": 2, "freeze_detected_max_s": 180}
    checks = {c["name"]: c for c in evaluate(summary, th, None)}
    assert not checks["watcher_period_s (every level)"]["pass"] and checks["watcher_period_s (every level)"]["actual"] == 52.0
    assert checks["list_p95_s (every level)"]["pass"]
    assert not checks["freeze_detected_s"]["pass"] and checks["freeze_detected_s"]["actual"] == "freeze did not take"


# --- S6 -----------------------------------------------------------------------------------------------

SDIAG = """*******************************************************
sdiag output at Tue Dec 29 10:00:00 2026 (1798000000)
Server thread count:  7
Agent queue size:     0
DBD Agent queue size: 2

Remote Procedure Call statistics by message type
	REQUEST_PARTITION_INFO                  ( 2009) count:120    ave_time:310    total_time:37200
	REQUEST_JOB_INFO                        ( 2003) count:4310   ave_time:1520   total_time:6551200
	REQUEST_NODE_INFO                       ( 2007) count:900    ave_time:800    total_time:720000

Remote Procedure Call statistics by user
	root            (       0) count:5000   ave_time:1200   total_time:6000000
"""


def test_sdiag_parse_and_rpc_delta():
    from collectors.slurmside import parse_sdiag, rpc_delta
    a = parse_sdiag(SDIAG)
    assert a["server_threads"] == 7 and a["agent_queue"] == 0 and a["dbd_agent_queue"] == 2
    assert a["rpcs"]["REQUEST_JOB_INFO"] == {"count": 4310, "ave_us": 1520}
    assert "root" not in a["rpcs"]
    b = parse_sdiag(SDIAG.replace("count:4310   ave_time:1520", "count:9310   ave_time:2400"))
    assert rpc_delta(a, b) == [{"rpc": "REQUEST_JOB_INFO", "calls": 5000, "ave_ms_after": 2.4}]


def test_sessions_with_a_fake_ssh(monkeypatch):
    """Real subprocesses, real remote loop (run locally): timings come back, a session that dies is 'dropped'."""
    from collectors.sessions import run_sessions
    monkeypatch.setenv("SSH_BIN", str(ROOT / "tests" / "fakebin" / "ssh"))
    res = run_sessions("127.0.0.1:2222", ["alice", "bob", "dropme"], "/nonexistent", n=3, duration_s=3,
                       squeue_every_s=1, sacct_every_s=2, open_per_s=20, log=lambda *_: None)
    assert res["connected"] == 3 and res["completed"] == 2 and res["dropped"] == 1
    assert res["squeue_calls"] >= 4 and res["sacct_calls"] >= 2 and res["squeue_errors"] == 0
    assert 10 <= res["squeue_ms"]["p50"] < 1000


def test_users_thresholds_name_each_part():
    from report.summary import evaluate
    part = lambda name, acc, synced_after: {"part": name, "clusters": 1, "orgs": ["default"], "users": 500,  # noqa: E731
                                            "accepted": acc, "synced": acc, "call_ms": {"p95": 900},
                                            "all_synced_after_s": synced_after}
    summary = {"steps": [], "instances": [], "profile": "users",
               "users": {"parts": [part("A", 500, 300.0), part("B", 480, None)],
                         "sessions": [{"level": 50, "sessions": 50, "connected": 50, "dropped": 0, "squeue_ms": {"p95": 400},
                                       "sacct_ms": {"p95": 900}}]}}
    th = {"user_accept_rate_min": 0.99, "identity_sync_max_s": 600, "sessions_dropped_max": 0, "squeue_p95_max_ms": 2000}
    checks = {c["name"]: c for c in evaluate(summary, th, None)}
    assert checks["user_accept_rate (A: 1 cluster(s), 1 org(s))"]["pass"]
    assert not checks["user_accept_rate (B: 1 cluster(s), 1 org(s))"]["pass"]
    assert not checks["all_users_synced_s (B: 1 cluster(s), 1 org(s))"]["pass"]
    assert checks["sessions_dropped"]["pass"] and checks["squeue_p95_ms (every level)"]["pass"]


def test_apply_body_keeps_the_current_spec_and_adds_users():
    """A declarative apply replaces the whole spec: keep what the cluster has, add the new users once."""
    from orchestrator.api import SlurmAPI
    from orchestrator.config import Env
    api = SlurmAPI(Env({"CONSOLE_URL": "http://x", "API_KEY": "k", "PROJECT": "p", "SKU": "sku1", "NODE_CLASS": "A100"}))
    api.get = lambda name: {"spec": {"slurmprofile_name": "sku1", "node_groups": [{"name": "gpu", "node_class": "A100", "node_count": 4}],
                                     "users": [{"username": "scaleuser", "ssh_public_keys": ["k1"]}], "partitions": ["gpu"]}}
    b = api.apply_body("c1", [{"username": "scaleuser", "ssh_public_keys": ["k2"]}, {"username": "u1", "ssh_public_keys": ["k2"]}],
                       node_group="gpu", node_count=4, base_user="scaleuser", base_key="k1")
    assert b["metadata"] == {"name": "c1", "project": "p"} and b["spec"]["partitions"] == ["gpu"]
    assert [u["username"] for u in b["spec"]["users"]] == ["scaleuser", "u1"]          # existing user kept as it was
    assert b["spec"]["users"][0]["ssh_public_keys"] == ["k1"]
    api.get = lambda name: {}                                                         # no spec in the GET: what the suite created
    b = api.apply_body("c1", [{"username": "u1", "ssh_public_keys": ["k"]}], "gpu", 4, "scaleuser", "k")
    assert b["spec"]["node_groups"] == [{"name": "gpu", "node_class": "A100", "node_count": 4}]
    assert [u["username"] for u in b["spec"]["users"]] == ["scaleuser", "u1"]
