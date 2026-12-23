"""Run ids and instance names. Every instance a run creates starts with its run prefix, so cleanup
can only ever touch this run's (or, with --all-runs, this suite's) instances."""
from __future__ import annotations

import re
from datetime import datetime, timezone

SUITE_PREFIX = "rs-"
MAX_NAME = 40
_SAFE = re.compile(r"[^a-z0-9-]")


def run_id(scenario: str, now: datetime | None = None) -> str:
    now = now or datetime.now(timezone.utc)
    return f"{now:%Y-%m-%dT%H-%MZ}-{scenario}"


def run_tag(now: datetime | None = None) -> str:
    now = now or datetime.now(timezone.utc)
    return f"{now:%m%d%H%M}"


def run_prefix(short: str, tag: str) -> str:
    """rs-<scenario short>-<tag>, e.g. rs-s1b-12221530."""
    return _SAFE.sub("", f"{SUITE_PREFIX}{short.lower()}-{tag}")


def step_prefix(prefix: str, step_index: int, repeat: int) -> str:
    """Prefix for one step and repeat, e.g. rs-s1b-12221530-3r2. k6 appends -NNN."""
    name = f"{prefix}-{step_index}r{repeat}"
    if len(name) + 4 > MAX_NAME:
        raise ValueError(f"instance names would exceed {MAX_NAME} characters: {name}-NNN")
    return name


def belongs_to(name: str, prefix: str) -> bool:
    return name == prefix or name.startswith(prefix + "-")
