"""End-to-end against the mock API: orchestrator + k6 + summary + report, no testbed needed.
Skipped when k6 is not installed."""
import json
import shutil

import pytest

from orchestrator.config import Env, Scenario
from orchestrator.runner import Run

from .mock_api import State, serve

pytestmark = pytest.mark.skipif(shutil.which("k6") is None, reason="k6 not installed")


_STATE: dict = {}


@pytest.fixture
def env():
    st = State(nodes=10, ready_polls=2)
    _STATE["state"] = st
    srv = serve(st)
    yield Env({"CONSOLE_URL": f"http://127.0.0.1:{srv.server_port}", "API_KEY": "test-key", "PROJECT": "p",
               "SKU": "scale-h100", "NODE_CLASS": "h100", "NODE_GROUP": "gpu"})
    srv.shutdown()


def _scenario(**kw):
    base = dict(poll_s=1, max_wait_s=60, settle_s=0, delete_timeout_s=30, free_nodes_timeout_s=10,
                thresholds={"create_success_rate_min": 1.0, "unexpected_errors_max": 0, "leftovers_max": 0})
    base.update(kw)
    return Scenario(raw=dict(kw), **base)


def test_burst_end_to_end(env, tmp_path, monkeypatch):
    run = Run(env, _scenario(name="t-burst", profile="burst", steps=[1, 3, 20], repeats=1))
    code = run.execute()
    s = json.loads((run.out / "summary.json").read_text())
    assert code == 0, s["thresholds"]
    done = [st for st in s["steps"] if not st.get("skipped")]
    assert [st["instances"] for st in done] == [1, 3]
    assert s["steps"][-1]["skipped"]                      # 20 > 10 nodes: skipped, never pushed into 412s
    assert all(st["running"] == st["instances"] for st in done)
    assert done[1]["step_durations_s"]["slinky-crs"]["n"] == 3
    assert (run.out / "report.html").read_text().startswith("<!doctype html>")
    assert s["leftovers"]["instances"] == []
    shutil.rmtree(run.out)


def test_lifecycle_end_to_end(env):
    run = Run(env, _scenario(name="t-life", profile="lifecycle", scale_to=2, repeats=2))
    code = run.execute()
    s = json.loads((run.out / "summary.json").read_text())
    assert code == 0, s["thresholds"]
    assert set(s["phases_all"]) == {"create", "scale", "stop", "start", "delete"}
    assert all(r["final_state"] == "DELETED" for r in s["instances"])
    assert s["instances"][0].get("create_op", {}).get("type") == "CREATE"   # read before delete
    shutil.rmtree(run.out)


def test_ramp_end_to_end(env):
    run = Run(env, _scenario(name="t-ramp", profile="ramp", count=3, intervals_s=[2, 1], repeats=1))
    assert run.execute() == 0
    s = json.loads((run.out / "summary.json").read_text())
    assert [st["instances"] for st in s["steps"]] == [3, 3]
    shutil.rmtree(run.out)


def test_large_end_to_end(env):
    """S2: one cluster per size (smallest first, 'max' = all free nodes), then a scale-up chain to the top."""
    run = Run(env, _scenario(name="t-large", profile="large", sizes=[1, 4, "max"], scale_from=2, scale_step=3,
                             scale_to_max="max", repeats=1,
                             thresholds={"create_success_rate_min": 1.0, "time_to_running_max_s": 600,
                                         "scale_step_max_s": 600, "leftovers_max": 0}))
    code = run.execute()
    s = json.loads((run.out / "summary.json").read_text())
    assert code == 0, s["thresholds"]
    assert [x["nodes"] for x in s["large"]["sizes"]] == [1, 4, 10]
    assert all(x["running"] == 1 for x in s["large"]["sizes"])
    assert [(x["from"], x["to"]) for x in s["large"]["scaleups"]] == [(2, 5), (5, 8), (8, 10)]
    assert all(x["ok"] and x["op_total_s"] is not None for x in s["large"]["scaleups"])
    assert "Scale-up steps" in (run.out / "report.html").read_text()
    shutil.rmtree(run.out)


def test_day2_end_to_end(env):
    """S3: setup creates the clusters, churn runs every change kind, then the 5-at-once scale accepts exactly one."""
    run = Run(env, _scenario(name="t-day2", profile="day2", node_count=1, clusters="fit", clusters_max=3,
                             create_interval_s=1, duration_s=14, change_interval_s=2, users_per_cluster=2,
                             image_clusters=1, drain_clusters=1, concurrent_scale=5, user_sync_wait_s=10,
                             op_appear_s=3, repeats=1,
                             thresholds={"create_success_rate_min": 1.0, "change_success_rate_min": 1.0,
                                         "busy_refusals_max": 0, "change_unexpected_errors_max": 0,
                                         "concurrent_scale_exactly_one": True, "half_changed_max": 0,
                                         "leftovers_max": 0}))
    code = run.execute()
    s = json.loads((run.out / "summary.json").read_text())
    assert code == 0, s["thresholds"]
    d = s["day2"]
    assert d["clusters"] == 3
    kinds = set(d["actions"])
    assert {"scale_up", "scale_down", "stop", "start", "users_add", "update_image", "drain_during_scale"} <= kinds, kinds
    assert d["concurrent_scale"]["accepted"] == 1 and d["concurrent_scale"]["busy"] == 4
    assert d["drains"] and d["drains"][0]["drain_status"] == 200
    assert d["op_queue_wait_s"]["n"] > 0
    setup = [st for st in s["steps"] if st["step"] == "setup"][0]
    assert setup["running"] == 3
    assert "Day-2 changes" in (run.out / "report.html").read_text()
    shutil.rmtree(run.out)


def test_fleet_end_to_end(env):
    """S4: grow in batches to each level, hold with list calls, read the watcher period from the host's API-server
    counters, then freeze one controller at the top level and see it flagged and recovered."""
    from .fake_host import FakeHost
    from .mock_api import State
    run = Run(env, _scenario(name="t-fleet", profile="fleet", levels=[2, "max"], batch_size=3, create_interval_s=0.2,
                             hold_s=4, list_interval_s=1, freeze_s=3, freeze_poll_s=1, recovery_timeout_s=10,
                             thresholds={"create_success_rate_min": 1.0, "watcher_period_max_s": 36, "list_p95_max_s": 5,
                                         "not_running_during_hold_max": 0, "freeze_detected_max_s": 30,
                                         "freeze_recovery_max_s": 30, "leftovers_max": 0}))
    srv_state = _STATE["state"]
    run.host = FakeHost(srv_state, period_s=30)
    code = run.execute()
    s = json.loads((run.out / "summary.json").read_text())
    assert code == 0, s["thresholds"]
    lv = s["fleet"]["levels"]
    assert [x["level"] for x in lv] == [2, 10]
    assert [x["running"] for x in lv] == [2, 10]
    assert 25 <= lv[1]["watcher"]["from_nodeset_lists_s"] <= 35, lv[1]["watcher"]
    fz = s["fleet"]["freeze"]
    assert fz["frozen"] and fz["detected_after_s"] is not None and fz["recovered_after_s"] is not None
    assert [st["load"] for st in s["steps"]] == ["2 clusters", "10 clusters"]
    assert "Fleet size and watcher" in (run.out / "report.html").read_text()
    shutil.rmtree(run.out)


def test_users_end_to_end(env, monkeypatch):
    """S6: users to one cluster, then spread over 2 clusters; then SSH sessions (fake ssh) on the first cluster."""
    from pathlib import Path
    monkeypatch.setenv("SSH_BIN", str(Path(__file__).parent / "fakebin" / "ssh"))
    env.values.update({"SSH_PRIVATE_KEY_PATH": "/nonexistent"})
    run = Run(env, _scenario(name="t-users", profile="users", node_count=2, users_total=12, user_rate=12, sync_poll_s=1,
                             sync_timeout_s=30, spread_clusters=2, sessions=[2, 4], session_s=3, squeue_every_s=1,
                             sacct_every_s=2, session_open_per_s=20,
                             thresholds={"create_success_rate_min": 1.0, "user_accept_rate_min": 1.0, "identity_sync_max_s": 60,
                                         "session_connect_rate_min": 1.0, "sessions_dropped_max": 0,
                                         "squeue_p95_max_ms": 2000, "leftovers_max": 0}))
    code = run.execute()
    s = json.loads((run.out / "summary.json").read_text())
    assert code == 0, s["thresholds"]
    a, b = s["users"]["parts"]
    assert (a["mode"], a["clusters"], a["calls"], a["accepted"], a["synced"]) == ("bulk", 1, 1, 12, 12)
    assert (b["clusters"], b["calls"], b["accepted"], b["synced"]) == (2, 2, 12, 12)
    # One apply per cluster: all 12 users at once on part A's cluster, 6 + 6 on part B's.
    assert [x["users"] for x in _STATE["state"].applies] == [12, 6, 6]
    assert a["apply_calls"][0]["op_type"] == "UPDATE" and a["apply_calls"][0]["op_total_s"] is not None
    assert a["time_to_synced_s"]["n"] == 12 and a["all_synced_after_s"] is not None
    assert [x["level"] for x in s["users"]["sessions"]] == [2, 4]
    assert all(x["completed"] == x["level"] for x in s["users"]["sessions"])
    report = (run.out / "report.html").read_text()
    assert "SSH sessions (S6)" in report and "Bulk user applies" in report
    shutil.rmtree(run.out)


def test_users_per_user_mode(env):
    """S6 with user_mode: per_user still makes one call per user."""
    run = Run(env, _scenario(name="t-usr1", profile="users", node_count=2, users_total=6, user_mode="per_user", user_rate=6,
                             sync_poll_s=1, sync_timeout_s=30,
                             thresholds={"user_accept_rate_min": 1.0, "identity_sync_max_s": 60, "leftovers_max": 0}))
    code = run.execute()
    s = json.loads((run.out / "summary.json").read_text())
    assert code == 0, s["thresholds"]
    a = s["users"]["parts"][0]
    assert (a["mode"], a["calls"], a["synced"]) == ("per_user", 6, 6)
    assert _STATE["state"].applies == []
    shutil.rmtree(run.out)
