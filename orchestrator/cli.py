"""Entry points: run, dry-run, cleanup, compare."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from . import cleanup
from .api import SlurmAPI, cluster_name
from .config import Scenario, load_env, load_scenario
from .naming import SUITE_PREFIX


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="run.sh", description="Slurm scale tests")
    sub = p.add_subparsers(dest="cmd", required=True)

    r = sub.add_parser("run", help="run a scenario file")
    r.add_argument("scenario", type=Path)
    r.add_argument("--keep", action="store_true", help="leave instances up (no cleanup) for debugging")
    r.add_argument("--limit", type=int, help="use this instance limit instead of S0's sizing.json")

    d = sub.add_parser("dry-run", help="create and delete one 1-node cluster; checks settings end to end")
    d.add_argument("--keep", action="store_true")

    c = sub.add_parser("cleanup", help="delete instances left by runs")
    g = c.add_mutually_exclusive_group(required=True)
    g.add_argument("--prefix", help="instance name prefix printed at the start of a run (e.g. rs-s1b-12221530)")
    g.add_argument("--all-runs", action="store_true", help=f"every instance named {SUITE_PREFIX}*")

    cmp = sub.add_parser("compare", help="compare two result folders")
    cmp.add_argument("a", type=Path)
    cmp.add_argument("b", type=Path)
    cmp.add_argument("--tolerance", type=float, default=0.10)

    args = p.parse_args(argv)

    if args.cmd == "compare":
        from report.compare import compare, load, print_table
        regressions = print_table(compare(load(args.a), load(args.b), args.tolerance))
        return 1 if regressions else 0

    env = load_env()
    if args.cmd == "cleanup":
        api = SlurmAPI(env)
        prefix = args.prefix or SUITE_PREFIX.rstrip("-")
        names = [n for n in (cluster_name(c) for c in api.list_clusters()) if n.startswith(prefix)]
        print(f"deleting {len(names)} instances: {', '.join(names[:10])}{'...' if len(names) > 10 else ''}")
        res = cleanup.delete_all(api, prefix if args.prefix else "rs", 1800) if names else {}
        print(res)
        return 0 if not res or not res.get("still_present") else 1

    from .runner import Run
    if args.cmd == "dry-run":
        sc = Scenario(name="dry-run", profile="burst", steps=[1], repeats=1, settle_s=0,
                      thresholds={"create_success_rate_min": 1.0, "unexpected_errors_max": 0, "leftovers_max": 0},
                      raw={"name": "dry-run", "profile": "burst", "steps": [1]})
        return Run(env, sc, keep=args.keep).execute()

    sc = load_scenario(args.scenario)
    return Run(env, sc, keep=args.keep, limit_override=args.limit).execute()


if __name__ == "__main__":
    sys.exit(main())
