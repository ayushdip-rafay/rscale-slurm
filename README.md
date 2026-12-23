# rscale-slurm

Scale tests for Managed Slurm on PodAAS: **S0 baseline** and **S1 concurrent creates** (burst and ramp).
k6 drives the console's public API, a small Python orchestrator handles preflight, calibration, cleanup and
reports. The layout follows the *PodAAS scale test framework* doc, so DevPod, Notebook and Inference adapters
can be added later without touching the shared code.

## Prerequisites (once)

- **Host:** a kind (or k3d) cluster on an OCI VM, imported into Rafay (e.g. `scale-test-1`). See the runbook
  *Slurm scale testbed on kind (OCI VM)*.
- **Project:** a project used only for scale runs (e.g. `slurm-scale`).
- **SKU:** a published Slurm SKU on that host:
  - Node type: the fake GPU type.
  - Interconnect: None.
  - Storage: Home `slurm-home`, Accounting `standard`.
  - Allowed node counts include 1 and 2.
  - Shared with the project.
- **API key:** an API key for the test user (My Tools → Manage Keys).
- **SSH key:** an SSH key pair for the Slurm user every test cluster gets. Only the public key is used.
- **Tools on the machine running the tests:** `k6`, `python3` (3.10+), and `kubectl` with a kubeconfig for the
  host. Run from a machine other than the kind VM, so the load generator doesn't share the host's CPU and memory.

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env    # fill in CONSOLE_URL, API_KEY, PROJECT, SKU, NODE_CLASS, KUBECONFIG_HOST, ...
```

Never commit `.env` or put passwords in it: use the API key.

## Running

```bash
./run.sh dry-run                            # create + delete one 1-node cluster: checks every setting
./run.sh run scenarios/s0-baseline.yaml     # S0: 3 lifecycles; repeat 1 calibrates -> results/<run>/sizing.json
./run.sh run scenarios/s1-burst.yaml        # S1 burst: 1, 5, 10, <sizing limit> at once, 3 repeats each
./run.sh run scenarios/s1-ramp.yaml         # S1 ramp: <sizing limit> creates at 1/5s, 1/2s, 1/1s
./run.sh compare results/<a> results/<b>    # p95 changes > 10% flagged
./run.sh cleanup --all-runs                 # delete every rs-* cluster (after a crash)
```

- **Run order:** run S0 before S1. S1 reads the newest `results/*s0*/sizing.json` for its limit, and S0's
  warm p95 is S1's baseline. Pass `--limit N` to override the limit.
- **Exit code:** 0 when every threshold passes, 1 otherwise.
- **Keeping clusters:** `--keep` leaves clusters up for debugging.

## What a run produces

`results/<run_id>/`:

| File | Contents |
| --- | --- |
| `env.json` | Controller, SKU, host versions and images, node count, VM shape, scenario |
| `timelines.jsonl` | One line per cluster: milestones (requested, accepted, running), lifecycle phases, final state, errors |
| `operations/<name>.json` | The platform's operation records (per-step start and end times) |
| `k6/` | k6 logs and summary exports per step |
| `sizing.json` | S0 only: one cluster's pod footprint and how many fit on the VM with 20% memory headroom |
| `summary.json` | Per-step stats (p50/p95/p99), create-step breakdown, queue wait, knee, thresholds, leftovers |
| `report.html` | The same, readable; attach it to the Confluence results page |

## How it works

1. **Preflight:** the API key works, the SKU and node type are in the catalog with free nodes, host nodes are
   Ready with no pressure, and no `rs-*` clusters remain from earlier runs.
2. **Load:** each step runs one k6 profile (`k6/profiles/`). Every k6 iteration is one cluster: create, poll
   every 5 s until RUNNING, FAILED or `max_wait_s`, then print a `TIMELINE` line.
3. **Calibration (S0):** on S0's first repeat, k6 pauses after RUNNING. The orchestrator measures the new
   cluster's pods (`kubectl top`) and the VM's memory, then writes `sizing.json`.
4. **Collection:** step timings come from each cluster's operations, read after the load (and before delete in
   S0), so the polling doesn't add to the measured window.
5. **Cleanup:**
   - Between steps, every cluster of the step is deleted, then the run waits until the catalog shows the nodes
     free again and the host has settled.
   - At the end, a final sweep deletes anything with the run's prefix.
   - Steps that don't fit the free nodes are skipped, never pushed into 412s.
6. **Summary and report:**
   - **Thresholds:** they come from the scenario file. `instances_completed` is always checked, so a failed
     scale, stop or start fails S0.
   - **Knee:** the first step where success drops or p95 exceeds `knee_factor` × the S0 baseline.

Cluster names are `rs-<scenario>-<MMDDhhmm>-<step>r<repeat>-NNN`, under the 40-character limit. Cleanup only
ever deletes names with the run's prefix.

## Layout

```text
k6/lib/            http client, polling, timelines, shared steps (type-agnostic)
k6/adapters/       slurm.js (+ index.js registry: add devpod.js etc. here)
k6/profiles/       lifecycle.js (S0), burst.js, ramp.js
orchestrator/      cli, config, preflight, env capture, k6 runner, cleanup, run loop
collectors/        operations (step timings), host (kubectl), sizing, controller (Prometheus, optional)
report/            stats, summary.json, report.html, compare
scenarios/         s0-baseline.yaml, s1-burst.yaml, s1-ramp.yaml
tests/             unit tests + end-to-end runs against an in-memory mock of the API (tests/mock_api.py)
```

## Tests

```bash
.venv/bin/python -m pytest -q          # unit tests; end-to-end mock runs too when k6 is installed (~1 min)
```

The mock implements the routes the suite uses. Add a mock route with every new adapter call, so the whole
pipeline stays testable without a testbed.

## API used

These are the console's public routes, the same ones the frontend (`source/src/actions/Slurm.js`) and rauto
(`slurm_cluster_keywords.py`) use. All are under
`/apis/podaas.envmgmt.io/v1/projects/{project}/slurmclusters`:

| Call | Route |
| --- | --- |
| Create | `POST ?fail-on-exists=true` |
| Status | `GET /{name}`: `status.workload_status`, `status.status_detail` |
| Operations | `GET /{name}/operations` |
| Scale | `POST /{name}/nodesets/{group}` |
| Stop / start | `POST /{name}/stop`, `/{name}/start` |
| Delete | `DELETE /{name}?retain_home=false` |
| Catalog and free nodes | `GET /-/profiles` |

Auth is the API key in `X-API-KEY`; change the header with `API_KEY_HEADER` if needed.

## Known gaps

- **Controller metrics:** control-plane CPU and memory need `PROM_URL`/`PROM_TOKEN` for the controller's
  Prometheus. Without them, the report leaves that table out.
- **No READY check yet:** S0 doesn't SSH to the login node and run `srun hostname`.
- **Calibration accuracy:** the footprint depends on metrics-server. If `kubectl top` is unavailable on the
  host, calibration is skipped and S1 needs `--limit N`.
