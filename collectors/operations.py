"""Step timings from the platform's operation records.

An operation record looks like (snake_case or camelCase, both accepted):
  {id, type, state, created_at, ended_at, steps: [{name, state, attempts, started_at, ended_at}]}
"""
from __future__ import annotations

from datetime import datetime
from typing import Any


def ts(value: Any) -> float | None:
    """RFC 3339 / ISO 8601 string -> epoch seconds (None when absent or unparsable)."""
    if not value:
        return None
    if isinstance(value, (int, float)):
        return float(value) / (1000.0 if value > 1e12 else 1.0)
    text = str(value).replace("Z", "+00:00")
    # Python < 3.11 can't parse more than 6 fractional digits.
    if "." in text:
        head, _, rest = text.partition(".")
        i = 0
        while i < len(rest) and rest[i].isdigit():
            i += 1
        frac, tz = rest[:i], rest[i:]
        text = f"{head}.{frac[:6]}{tz}"
    try:
        return datetime.fromisoformat(text).timestamp()
    except ValueError:
        return None


def _f(d: dict, snake: str) -> Any:
    camel = snake.split("_")[0] + "".join(p.title() for p in snake.split("_")[1:])
    return d.get(snake, d.get(camel))


def summarize_operation(op: dict) -> dict:
    """Durations of one operation: total, queue wait (created -> first step started), each step, gaps between steps."""
    created = ts(_f(op, "created_at"))
    ended = ts(_f(op, "ended_at"))
    steps = []
    first_start = None
    prev_end = None
    gaps = 0.0
    for st in op.get("steps") or []:
        s, e = ts(_f(st, "started_at")), ts(_f(st, "ended_at"))
        if s is not None and first_start is None:
            first_start = s
        if s is not None and prev_end is not None and s > prev_end:
            gaps += s - prev_end
        if e is not None:
            prev_end = e
        steps.append({
            "name": st.get("name"),
            "state": st.get("state"),
            "attempts": st.get("attempts"),
            "duration_s": (e - s) if (s is not None and e is not None) else None,
        })
    return {
        "id": op.get("id"),
        "type": str(op.get("type") or "").upper(),
        "state": str(op.get("state") or "").upper(),
        "total_s": (ended - created) if (created is not None and ended is not None) else None,
        "queue_wait_s": (first_start - created) if (created is not None and first_start is not None) else None,
        "gaps_between_steps_s": round(gaps, 3),
        "steps": steps,
        "error": op.get("error"),
    }


def step_end(op: dict, step_name: str) -> float | None:
    for st in op.get("steps") or []:
        if st.get("name") == step_name:
            return ts(_f(st, "ended_at"))
    return None


def create_operation(ops: list[dict]) -> dict | None:
    """The cluster's CREATE operation (oldest one of that type)."""
    creates = [o for o in ops if str(o.get("type") or "").upper() == "CREATE"]
    if not creates:
        return None
    return min(creates, key=lambda o: ts(_f(o, "created_at")) or 0)


def collect(api, names: list[str], limit: int = 50) -> dict[str, list[dict]]:
    """Raw operations per instance (newest first, as the API lists them)."""
    return {n: api.operations(n, limit=limit) for n in names}
