"""Small, dependency-free statistics."""
from __future__ import annotations

from typing import Iterable


def percentile(values: list[float], p: float) -> float | None:
    """Linear interpolation between closest ranks (same as numpy's default)."""
    if not values:
        return None
    xs = sorted(values)
    if len(xs) == 1:
        return xs[0]
    k = (len(xs) - 1) * p / 100.0
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def describe(values: Iterable[float | None]) -> dict:
    xs = [float(v) for v in values if v is not None]
    if not xs:
        return {"n": 0}
    r = lambda v: round(v, 3)  # noqa: E731
    return {"n": len(xs), "min": r(min(xs)), "avg": r(sum(xs) / len(xs)), "p50": r(percentile(xs, 50)),
            "p90": r(percentile(xs, 90)), "p95": r(percentile(xs, 95)), "p99": r(percentile(xs, 99)), "max": r(max(xs))}
