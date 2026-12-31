"""Scenario YAML + environment (.env) loading and validation."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parent.parent

REQUIRED_ENV = ["CONSOLE_URL", "API_KEY", "PROJECT", "SKU", "NODE_CLASS"]
PROFILES = {"lifecycle", "burst", "ramp", "large", "day2", "fleet", "users"}


def load_dotenv(path: Path) -> dict[str, str]:
    """Minimal KEY=VALUE parser (comments and blank lines ignored, optional quotes stripped)."""
    out: dict[str, str] = {}
    if not path.exists():
        return out
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        elif " #" in value:  # inline comment on an unquoted value
            value = value.split(" #", 1)[0].rstrip()
        out[key.strip()] = value
    return out


@dataclass
class Env:
    values: dict[str, str]

    def __getitem__(self, key: str) -> str:
        return self.values[key]

    def get(self, key: str, default: str = "") -> str:
        return self.values.get(key, default) or default

    @property
    def ssh_public_key(self) -> str:
        path = self.get("SSH_PUBLIC_KEY_PATH")
        if path and Path(path).expanduser().exists():
            return Path(path).expanduser().read_text().strip()
        return self.get("SSH_PUBLIC_KEY")


def load_env(dotenv: Path | None = None, environ: dict[str, str] | None = None) -> Env:
    values = load_dotenv(dotenv or ROOT / ".env")
    values.update({k: v for k, v in (environ if environ is not None else os.environ).items() if v})
    missing = [k for k in REQUIRED_ENV if not values.get(k)]
    if missing:
        raise SystemExit(f"missing settings (put them in .env): {', '.join(missing)}")
    return Env(values)


@dataclass
class Scenario:
    name: str
    profile: str
    workload: str = "slurm"
    node_count: int = 1
    repeats: int = 1
    steps: list[Any] = field(default_factory=list)       # burst: instances per step ("sizing" = calibrated limit)
    intervals_s: list[float] = field(default_factory=list)  # ramp: seconds between creates, one step per value
    count: Any = None                                   # ramp: instances per step
    scale_to: int = 0                                   # lifecycle
    hold_s: int = 0                                     # lifecycle: pause after RUNNING (calibration window)
    calibrate: bool = False
    settle_s: int = 60
    poll_s: int = 5
    max_wait_s: int = 1800
    delete_timeout_s: int = 1800
    free_nodes_timeout_s: int = 900
    memory_headroom: float = 0.2
    sizing_file: str = ""
    # large (S2): part A creates one cluster per size; part B scales one cluster from scale_from by scale_step to scale_to_max.
    sizes: list[Any] = field(default_factory=list)        # node counts; "max" = every free node at the start
    scale_from: int = 0                                   # 0 = no part B
    scale_step: int = 8
    scale_to_max: Any = "max"
    # day2 (S3): `clusters` of node_count nodes created at one every create_interval_s, then churned.
    clusters: Any = "fit"                                 # "fit" = as many as fit at node_count + 1 nodes, capped by clusters_max
    clusters_max: int = 25
    create_interval_s: float = 5
    duration_s: int = 1800
    change_interval_s: int = 60
    users_per_cluster: int = 4
    image_clusters: int = 0
    image: str = ""
    drain_clusters: int = 0
    concurrent_scale: int = 10
    user_sync_wait_s: int = 240
    op_appear_s: int = 30
    # fleet (S4): grow to each level `batch_size` clusters at a time (one every create_interval_s), hold `hold_s`
    # listing every list_interval_s, measure the watcher; at the top level, freeze one controller for freeze_s.
    levels: list[Any] = field(default_factory=list)       # cluster counts; "max" = every free node / node_count
    batch_size: int = 10
    list_interval_s: int = 60
    freeze_s: int = 0                                     # 0 = no frozen-controller check
    freeze_poll_s: int = 5
    recovery_timeout_s: int = 600
    watcher_interval_s: int = 30                          # the api-server's watcher_interval_ms, for the report
    # users (S6): users_total users at user_rate calls/s to one cluster; then spread over spread_clusters clusters in
    # the organizations in `orgs`; then SSH sessions at each count in `sessions` on the first cluster.
    users_total: int = 100
    user_mode: str = "bulk"                               # bulk: one apply call per cluster with every user; per_user: one call each
    user_rate: float = 5                                  # per_user only: calls per second
    sync_timeout_s: int = 900
    sync_poll_s: int = 5
    spread_clusters: int = 0                              # 0 = skip the spread part
    orgs: list[Any] = field(default_factory=list)         # [{api_key_env, project, sku?}]; empty = all in the default org
    sessions: list[int] = field(default_factory=list)     # concurrent SSH sessions per level; empty = skip
    session_s: int = 900
    squeue_every_s: int = 5
    sacct_every_s: int = 30
    session_open_per_s: float = 5
    sample_interval_s: int = 30
    baseline: str = ""
    thresholds: dict[str, Any] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def short(self) -> str:
        """Short tag used in instance names (s0-baseline -> s0b)."""
        parts = self.name.replace("_", "-").split("-")
        return (parts[0] + "".join(p[0] for p in parts[1:] if p))[:5]


def load_scenario(path: Path) -> Scenario:
    data = yaml.safe_load(Path(path).read_text()) or {}
    if data.get("profile") not in PROFILES:
        raise SystemExit(f"{path}: profile must be one of {sorted(PROFILES)}")
    known = set(Scenario.__dataclass_fields__) - {"raw"}
    unknown = set(data) - known
    if unknown:
        raise SystemExit(f"{path}: unknown keys {sorted(unknown)}")
    sc = Scenario(**{k: v for k, v in data.items() if k in known}, raw=data)
    if sc.profile == "burst" and not sc.steps:
        raise SystemExit(f"{path}: burst needs steps")
    if sc.profile == "ramp" and (not sc.intervals_s or sc.count is None):
        raise SystemExit(f"{path}: ramp needs intervals_s and count")
    if sc.profile == "large" and not sc.sizes and not sc.scale_from:
        raise SystemExit(f"{path}: large needs sizes and/or scale_from")
    if sc.profile == "users" and sc.users_total < 1:
        raise SystemExit(f"{path}: users needs users_total >= 1")
    if sc.user_mode not in ("bulk", "per_user"):
        raise SystemExit(f"{path}: user_mode must be bulk or per_user")
    for o in sc.orgs:
        if not isinstance(o, dict) or not o.get("api_key_env") or not o.get("project"):
            raise SystemExit(f"{path}: each orgs entry needs api_key_env and project")
    if sc.profile == "fleet" and not sc.levels:
        raise SystemExit(f"{path}: fleet needs levels")
    if sc.profile == "day2" and sc.node_count < 1:
        raise SystemExit(f"{path}: day2 needs node_count >= 1")
    return sc
