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
