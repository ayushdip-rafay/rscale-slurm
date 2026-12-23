"""Scenario YAML + environment (.env) loading and validation."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parent.parent

REQUIRED_ENV = ["CONSOLE_URL", "API_KEY", "PROJECT", "SKU", "NODE_CLASS"]
PROFILES = {"lifecycle", "burst", "ramp"}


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
    return sc
