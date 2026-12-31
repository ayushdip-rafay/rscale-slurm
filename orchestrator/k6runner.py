"""Runs one k6 profile and collects its MILESTONE and TIMELINE lines."""
from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Callable

from .config import ROOT, Env, Scenario

MilestoneHook = Callable[[dict], None]


def k6_env(env: Env, sc: Scenario, run_id: str, step: str, repeat: int, extra: dict[str, str]) -> dict[str, str]:
    out = dict(os.environ)
    for key in ("CONSOLE_URL", "API_KEY", "API_KEY_HEADER", "PROJECT", "SKU", "NODE_CLASS", "NODE_GROUP", "SLURM_USER"):
        if env.get(key):
            out[key] = env.get(key)
    out.update({
        "SSH_PUBLIC_KEY": env.ssh_public_key,
        "WORKLOAD_TYPE": sc.workload,
        "RUN_ID": run_id,
        "SCENARIO": sc.name,
        "STEP": str(step),
        "REPEAT": str(repeat),
        "NODE_COUNT": str(sc.node_count),
        "POLL_S": str(sc.poll_s),
        "MAX_WAIT_S": str(sc.max_wait_s),
    })
    out["K6_NO_USAGE_REPORT"] = "true"
    if env.get("TLS_VERIFY", "true").lower() == "false":
        out["K6_INSECURE_SKIP_TLS_VERIFY"] = "true"
    out.update({k: str(v) for k, v in extra.items()})
    return out


def run_profile(profile: str, envvars: dict[str, str], out_dir: Path, label: str,
                on_milestone: MilestoneHook | None = None, records: list | None = None) -> tuple[list[dict], int]:
    """Runs k6/profiles/<profile>.js. Returns (timelines, exit code). Raw output goes to out_dir/k6/.
    RECORD lines (one per call, e.g. S6's user calls) are appended to `records` when given."""
    k6_dir = out_dir / "k6"
    k6_dir.mkdir(parents=True, exist_ok=True)
    script = ROOT / "k6" / "profiles" / f"{profile}.js"
    # --log-format raw prints console.log messages as-is, so TIMELINE/MILESTONE lines are plain JSON.
    cmd = ["k6", "run", "--quiet", "--log-format", "raw", "--summary-export", str(k6_dir / f"{label}.summary.json"), str(script)]
    timelines: list[dict] = []
    with open(k6_dir / f"{label}.log", "w") as log, \
            subprocess.Popen(cmd, env=envvars, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1) as p:
        for line in p.stdout:  # type: ignore[union-attr]
            log.write(line)
            kind, payload = parse_line(line)
            if kind == "TIMELINE":
                timelines.append(payload)
            elif kind == "RECORD":
                if records is not None:
                    records.append(payload)
            elif kind == "MILESTONE":
                print(f"  {payload.get('name')}: {payload.get('milestone')}", flush=True)
                if on_milestone:
                    # A hook is best-effort (calibration, reading operations): its failure is logged,
                    # never allowed to stop reading k6's output or abort the run.
                    try:
                        on_milestone(payload)
                    except Exception as e:  # noqa: BLE001
                        msg = f"  hook for {payload.get('milestone')} failed: {type(e).__name__}: {str(e)[:200]}"
                        print(msg, flush=True)
                        log.write(msg + "\n")
        code = p.wait()
    return timelines, code


def parse_line(line: str) -> tuple[str, dict]:
    """k6 prints console.log as `INFO[...] TIMELINE {...}  source=console`; find the tag and its JSON."""
    for tag in ("TIMELINE", "MILESTONE", "RECORD"):
        i = line.find(tag + " {")
        if i < 0:
            continue
        start = i + len(tag) + 1
        end = line.rfind("}")
        if end < start:
            return "", {}
        text = line[start:end + 1]
        try:
            return tag, json.loads(text)
        except json.JSONDecodeError:
            # k6 escapes quotes inside msg="..." when it logs in logfmt
            try:
                return tag, json.loads(text.replace('\\"', '"'))
            except json.JSONDecodeError:
                return "", {}
    return "", {}
