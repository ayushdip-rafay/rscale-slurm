"""Deletes a run's instances and checks the host is clean afterwards."""
from __future__ import annotations

import time

from collectors.host import Host

from .api import SlurmAPI, cluster_name
from .naming import belongs_to


def instances_of(api: SlurmAPI, prefix: str) -> list[str]:
    return sorted(n for n in (cluster_name(c) for c in api.list_clusters()) if belongs_to(n, prefix))


def delete_all(api: SlurmAPI, prefix: str, timeout_s: int) -> dict:
    """Deletes every instance whose name starts with prefix. Returns {deleted, refused, still_present, seconds}."""
    t0 = time.time()
    names = instances_of(api, prefix)
    refused = {}
    for n in names:
        code = api.delete(n)
        if code >= 300 and code != 404:
            refused[n] = code
    still = api.wait_gone([n for n in names if n not in refused], timeout_s) if names else []
    return {"deleted": len(names) - len(refused), "refused": refused, "still_present": still,
            "seconds": round(time.time() - t0, 1)}


def wait_free_nodes(api: SlurmAPI, want: int, timeout_s: int, poll_s: int = 15) -> int | None:
    """Waits until the catalog shows at least `want` free nodes; returns the last count seen."""
    deadline = time.time() + timeout_s
    free = api.free_nodes()
    while free is not None and free < want and time.time() < deadline:
        time.sleep(poll_s)
        free = api.free_nodes()
    return free


def leftovers(api: SlurmAPI, host: Host | None, prefix: str) -> dict:
    """What a finished run must not leave behind."""
    out = {"instances": instances_of(api, prefix)}
    if host is not None:
        out["dedicated_nodes"] = host.dedicated_nodes()
    return out
