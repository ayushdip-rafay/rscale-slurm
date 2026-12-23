#!/usr/bin/env bash
# Usage:
#   ./run.sh dry-run                          create + delete one 1-node cluster
#   ./run.sh run scenarios/s0-baseline.yaml   run a scenario
#   ./run.sh cleanup --all-runs               delete every rs-* cluster
#   ./run.sh compare results/<a> results/<b>  compare two runs
set -euo pipefail
cd "$(dirname "$0")"
command -v k6 >/dev/null || { echo "k6 not found: https://grafana.com/docs/k6/latest/set-up/install-k6/" >&2; exit 2; }
command -v kubectl >/dev/null || echo "warning: kubectl not found; host checks and calibration are skipped" >&2
PY=${PYTHON:-python3}
[ -d .venv ] && PY=.venv/bin/python
exec "$PY" -m orchestrator "$@"
