"""Compare two runs' summary.json: flags p95 values that moved more than a tolerance."""
from __future__ import annotations

import json
from pathlib import Path

METRICS = ("time_to_running_s", "time_to_scheduled_s", "create_latency_ms", "queue_wait_s")


def load(path: Path) -> dict:
    path = Path(path)
    return json.loads((path / "summary.json" if path.is_dir() else path).read_text())


def compare(a: dict, b: dict, tolerance: float = 0.10) -> list[dict]:
    """Rows for every (step, metric) present in both runs. regression = b's p95 worse than a's by > tolerance."""
    rows = []
    steps_a = {s["step"]: s for s in a.get("steps", [])}
    for sb in b.get("steps", []):
        sa = steps_a.get(sb["step"])
        if not sa:
            continue
        for m in METRICS:
            va, vb = sa.get(m, {}).get("p95"), sb.get(m, {}).get("p95")
            if va is None or vb is None or va == 0:
                continue
            change = (vb - va) / va
            rows.append({"step": sb["step"], "metric": m, "a_p95": va, "b_p95": vb,
                         "change": round(change, 4), "regression": change > tolerance})
    return rows


def print_table(rows: list[dict]) -> int:
    print(f"{'step':>6}  {'metric':<22} {'A p95':>10} {'B p95':>10} {'change':>8}")
    for r in rows:
        flag = "  <-- regression" if r["regression"] else ""
        print(f"{r['step']:>6}  {r['metric']:<22} {r['a_p95']:>10.1f} {r['b_p95']:>10.1f} {r['change']:>+8.1%}{flag}")
    return sum(r["regression"] for r in rows)
