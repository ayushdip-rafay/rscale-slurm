"""End-to-end against the mock API: orchestrator + k6 + summary + report, no testbed needed.
Skipped when k6 is not installed."""
import json
import shutil

import pytest

from orchestrator.config import Env, Scenario
from orchestrator.runner import Run

from .mock_api import State, serve

pytestmark = pytest.mark.skipif(shutil.which("k6") is None, reason="k6 not installed")


@pytest.fixture
def env():
    srv = serve(State(nodes=10, ready_polls=2))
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
