# rscale-slurm

Scale tests for Managed Slurm on PodAAS: **S0 baseline**, **S1 concurrent creates** (burst and ramp),
**S2 large cluster**, **S3 day-2 under load**, **S4 fleet size and watcher** and **S6 users and sessions**.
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
./run.sh run scenarios/s2-large.yaml        # S2: one cluster at 1, 4, 8, 16, 32, max nodes; then scale 8 -> max by 8
./run.sh run scenarios/s3-day2.yaml         # S3: 13 clusters x 2 nodes churned for 30 min (fit for 40 nodes)
./run.sh run scenarios/s4-fleet.yaml        # S4: hold 10, 25, 40 clusters 15 min each; watcher period; frozen controller
./run.sh run scenarios/s6-users.yaml        # S6: 100 users in one apply call; then 50/100/200 SSH sessions
./run.sh compare results/<a> results/<b>    # p95 changes > 10% flagged
./run.sh cleanup --all-runs                 # delete every rs-* cluster (after a crash)
```

- **Run order:** run S0 before S1. S1 reads the newest `results/*s0*/sizing.json` for its limit, and S0's
  warm p95 is S1's baseline. Pass `--limit N` to override the limit.
- **Exit code:** 0 when every threshold passes, 1 otherwise.
- **Keeping clusters:** `--keep` leaves clusters up for debugging.

## S2 and S3

**S2 large cluster** (`profile: large`) answers how time to RUNNING grows with node count, and where the platform's
30-minute operation limit bites.
- **Part A:** one cluster at each size in `sizes`, smallest first. Each is deleted, and its nodes freed, before the
  next. `max` means every free node of the SKU's node class at the start.
- **Part B:** one cluster created at `scale_from` nodes, then scaled up by `scale_step` until `scale_to_max`. Each
  scale is sent only after the previous one reached RUNNING or failed; the chain stops at the first failure.
- **Report:** per size, time to RUNNING, the slow create steps (placement, storage, slinky-crs, await-ready) and the
  slowest run as a share of the 30-min limit; per scale step, its time and the UPDATE operation's own total and queue
  wait.
- **Testbed limit:** the plan's 64 nodes needs 64 free nodes on one host. On a 40-node host, `max` stops at 40.

**S3 day-2 under load** (`profile: day2`) answers how long day-2 changes take, and whether they stay correct, while
many clusters are busy.
- **Setup:** `clusters` clusters of `node_count` nodes, created one every `create_interval_s`. `fit` takes as many
  as the free nodes allow at `node_count + 1` each (13 at 2 nodes on 40 free nodes), capped by `clusters_max`.
- **Churn:** for `duration_s`, each cluster gets one change every `change_interval_s`, spread evenly across clusters:
  scale +1, scale back, stop then start, users (add `users_per_cluster`, next time remove them). The first
  `image_clusters` do an image update instead of their first stop/start; the next `drain_clusters` drain a node
  while their first scale +1 runs, then resume it.
- **One change at a time:** afterwards, `concurrent_scale` identical scale requests hit one cluster at the same
  moment. Exactly one must be accepted and the rest refused as busy.
- **Final check:** every cluster is RUNNING, and its node list matches the size it should have (`half_changed`).
- **Timing:** each change is timed from the request until the operation it opened finished and the cluster is back in
  its state. A change that opens no operation (user edits; an image update to the image it already runs) is timed to
  when the call returned; user edits include the wait until the user list shows them.
- **Image update:** off by default (`image_clusters: 0`). It needs a second image option on the SKU: set
  `image: <option>` and `image_clusters: 5`.
- **Calls used:** `POST …/nodesets/{group}`, `/stop`, `/start`, `/users/{name}` (POST and DELETE), `/update-image`,
  `/nodes/{node}/drain` and `/resume`, and `GET …/users`, `…/nodes`, `…/operations`.

## S4

**S4 fleet size and watcher** (`profile: fleet`) answers how the api-server's health watcher copes as the number of
running clusters grows. The watcher has no metric, so S4 measures it from the outside.
- **Grow:** clusters of `node_count` nodes are added `batch_size` at a time, one every `create_interval_s`, until
  each level in `levels` is running. They are kept between levels. `max` = every free node ÷ `node_count` (40 here).
- **Hold:** at each level, `hold_s` with only a list call every `list_interval_s`. It records list latency and any
  cluster that is not RUNNING.
- **Watcher period:** every pass makes the same Kubernetes calls per running cluster: a LIST of each Slinky CR, a
  pod LIST and two execs into slurmctld. S4 reads the host API server's request counters (`kubectl get --raw
  /metrics`) at the start and end of the hold, so `clusters ÷ nodeset LISTs per second` = seconds between two
  observations of the same cluster. It equals the 30 s interval while a pass fits; above that, passes run back to
  back and the period is the pass time. The exec count gives a second estimate that should agree.
- **Frozen controller:** at the top level, one cluster's slurmctld gets SIGSTOP for `freeze_s`. The run records
  whether and when that cluster stops showing RUNNING, the watcher period for everyone while it is frozen, and how
  long the cluster takes to be RUNNING again after SIGCONT. The freeze is verified with `scontrol ping`.
  - It signals slurmctld from inside its container. If slurmctld is that container's PID 1, the kernel ignores the
    signal; the report then says *the freeze did not take*. Set `FREEZE_CMD` / `THAW_CMD` in `.env` to freeze it
    another way, for example from the VM: `ssh … docker exec {node} pkill -STOP -x slurmctld`.
  - Per the code, a frozen slurmctld costs the watcher one 20 s exec timeout per pass (squeue is skipped once
    scontrol fails), not 40 s.
- **Needs** `KUBECONFIG_HOST`. Optional: `KUBECONFIG_CONTROLLER` reads the watcher's own `cycle complete` log
  lines, which exist only at debug log level.
- **Go benchmark (250, 500, 1,000 clusters):** `go/watcher_scale_test.go` runs inside podaas-api-server's own test
  harness, so copy it to `podaas-api-server/internal/slurm/` and run
  `WATCHER_SCALE=1 go test ./internal/slurm/ -run TestWatcherScale -v -timeout 60m`. Set `WATCHER_SCALE_EXEC_MS` to
  the exec latency you see on the testbed. It prints the worst pass per size and whether it fits in 30 s.

## S6

**S6 users and sessions** (`profile: users`) answers how fast many users reach the login nodes when added at once,
and how the login node and slurmctld hold up with many people logged in.
- **Users, in one call:** one cluster of `node_count` nodes gets `users_total` (100) users in a single declarative
  apply: `POST …/slurmclusters` without `fail-on-exists`, which the server runs as UpdateSlurmCluster. Apply replaces
  the whole spec, so the body is the cluster's current spec (from its GET) with the new users added; anything left
  out would be removed. The apply opens one UPDATE operation; the run follows it to the end (total, queue wait, its
  steps), then polls the user list until every user shows `synced` (the login nodes have it) and times that per user.
  `user_mode: per_user` makes one `POST …/users/{name}` call per user at `user_rate`/s instead.
- **Concurrent sessions:** on that cluster, `sessions` concurrent SSH sessions per level (50, 100, 200), logged in as
  those users round-robin, opened `session_open_per_s` at a time. Each runs `squeue` every `squeue_every_s` and
  `sacct` every `sacct_every_s` for `session_s`; the loop times each command on the login node. A session that logs in
  but doesn't last the level is *dropped*: one process over the login pod's memory limit ends every session
  (RC-55913). With `KUBECONFIG_HOST`, the run also samples the cluster's pods (`kubectl top`), counts their restarts,
  and reads slurmctld's `sdiag` (threads, agent queues, RPC calls by type) before and after each level.
- **Spread (optional):** `spread_clusters` > 0 repeats the users over that many clusters, one apply per cluster,
  round-robin over the default organization and each `orgs` entry (an API key per organization in `.env`).
- **SSH reachability:** k6 can't do SSH, so sessions are real `ssh` processes from this machine. On a kind/k3d host
  the login node's node port is usually reachable only from the VM: set `SSH_JUMP` (and `SSH_JUMP_KEY`) to the VM,
  or `SSH_ENDPOINT` to an address you forwarded. 200 sessions through one jump host also go through that host's
  sshd: raise its `MaxStartups` if connects fail there.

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
