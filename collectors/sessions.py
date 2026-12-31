"""S6 SSH sessions: N people logged in to the login node at once, each running squeue and sacct in a loop.

Each session is one `ssh` process (no extra Python packages; k6 can't do SSH). The loop runs on the login node
and times its own commands, so the numbers are what a user sees there, not network round trips. Lines it prints:
  READY                 logged in
  SQ <ms> <exit code>   one squeue
  SA <ms> <exit code>   one sacct
  DONE                  the loop finished (the session lasted the whole level)
A session that printed READY but never DONE was dropped: the login node's sshd, the pod or its memory limit
(RC-55913: one process over the limit ends every session) cut it off.
"""
from __future__ import annotations

import os
import shlex
import subprocess
import threading
import time
from typing import Any

from report.stats import describe

REMOTE = r"""echo READY
end=$(( $(date +%s) + {duration} )); n=0
while [ "$(date +%s)" -lt "$end" ]; do
  s=$(date +%s%N); squeue >/dev/null 2>&1; rc=$?; e=$(date +%s%N); echo "SQ $(( (e - s) / 1000000 )) $rc"
  if [ $(( n % {every} )) -eq 0 ]; then
    s=$(date +%s%N); sacct -X -n -S now-1hours >/dev/null 2>&1; rc=$?; e=$(date +%s%N); echo "SA $(( (e - s) / 1000000 )) $rc"
  fi
  n=$(( n + 1 )); sleep {interval}
done
echo DONE
"""


def ssh_command(endpoint: str, user: str, key: str, script: str, jump: str = "", jump_key: str = "") -> list[str]:
    host, _, port = endpoint.rpartition(":") if ":" in endpoint else (endpoint, "", "22")
    cmd = [os.environ.get("SSH_BIN", "ssh"), "-T", "-i", os.path.expanduser(key), "-p", port or "22",
           "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
           "-o", "LogLevel=ERROR", "-o", "ConnectTimeout=30", "-o", "ServerAliveInterval=15"]
    if jump and jump_key:
        cmd += ["-o", f"ProxyCommand=ssh -i {shlex.quote(os.path.expanduser(jump_key))} -o StrictHostKeyChecking=no "
                      f"-o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -W %h:%p {jump}"]
    elif jump:
        cmd += ["-J", jump]
    return cmd + [f"{user}@{host}", script]


class Session:
    def __init__(self, idx: int, user: str):
        self.idx, self.user = idx, user
        self.started = time.time()
        self.ready_at: float | None = None
        self.done = False
        self.squeue: list[tuple[int, int]] = []
        self.sacct: list[tuple[int, int]] = []
        self.stderr = ""
        self.exit: int | None = None

    def read(self, proc: subprocess.Popen) -> None:
        for line in proc.stdout:  # type: ignore[union-attr]
            parts = line.split()
            if not parts:
                continue
            if parts[0] == "READY" and self.ready_at is None:
                self.ready_at = time.time()
            elif parts[0] in ("SQ", "SA") and len(parts) == 3:
                try:
                    (self.squeue if parts[0] == "SQ" else self.sacct).append((int(parts[1]), int(parts[2])))
                except ValueError:
                    pass
            elif parts[0] == "DONE":
                self.done = True
        self.exit = proc.wait()
        self.stderr = (proc.stderr.read() if proc.stderr else "")[-300:]  # type: ignore[union-attr]


def run_sessions(endpoint: str, users: list[str], key: str, n: int, duration_s: int, squeue_every_s: int = 5,
                 sacct_every_s: int = 30, open_per_s: float = 5.0, jump: str = "", jump_key: str = "",
                 log=print) -> dict[str, Any]:
    """Opens n sessions (open_per_s at a time, so sshd's MaxStartups is not the thing measured), lets them run
    duration_s, and summarizes what they saw."""
    script = REMOTE.format(duration=int(duration_s), every=max(1, round(sacct_every_s / squeue_every_s)),
                           interval=squeue_every_s)
    sessions, threads, procs = [], [], []
    t0 = time.time()
    for i in range(n):
        s = Session(i, users[i % len(users)])
        p = subprocess.Popen(ssh_command(endpoint, s.user, key, script, jump, jump_key), stdin=subprocess.DEVNULL,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)
        th = threading.Thread(target=s.read, args=(p,), daemon=True)
        th.start()
        sessions.append(s)
        threads.append(th)
        procs.append(p)
        time.sleep(1.0 / open_per_s)
    log(f"  {n} sessions opened in {time.time() - t0:.0f}s; running {duration_s}s")
    deadline = t0 + n / open_per_s + duration_s + 120
    for th in threads:
        th.join(max(0.0, deadline - time.time()))
    for p in procs:
        if p.poll() is None:
            p.kill()
    return summarize(sessions, n)


def summarize(sessions: list[Session], n: int) -> dict[str, Any]:
    connected = [s for s in sessions if s.ready_at is not None]
    sq = [ms for s in sessions for ms, rc in s.squeue]
    sa = [ms for s in sessions for ms, rc in s.sacct]
    return {
        "sessions": n,
        "connected": len(connected),
        "completed": sum(1 for s in sessions if s.done),
        "dropped": sum(1 for s in connected if not s.done),
        "connect_failed": n - len(connected),
        "connect_s": describe(s.ready_at - s.started for s in connected),
        "squeue_ms": describe(sq),
        "sacct_ms": describe(sa),
        "squeue_calls": len(sq),
        "sacct_calls": len(sa),
        "squeue_errors": sum(1 for s in sessions for _, rc in s.squeue if rc != 0),
        "sacct_errors": sum(1 for s in sessions for _, rc in s.sacct if rc != 0),
        "errors_sample": sorted({s.stderr.strip()[:200] for s in sessions if s.stderr.strip()})[:5],
    }
