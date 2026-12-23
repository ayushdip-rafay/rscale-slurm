"""Python client for the calls the orchestrator makes outside k6: preflight, operations, cleanup."""
from __future__ import annotations

import time
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .config import Env

# The console's ingress drops idle keep-alive connections, so a call after a quiet spell can hit
# "connection reset by peer". GET and DELETE are idempotent: retry them on connection errors and 502/503/504.
RETRY = Retry(total=4, connect=4, read=4, status=4, backoff_factor=1.0,
              status_forcelist=(502, 503, 504), allowed_methods=frozenset({"GET", "DELETE"}),
              raise_on_status=False)


class SlurmAPI:
    def __init__(self, env: Env, session: requests.Session | None = None):
        self.base = env["CONSOLE_URL"].rstrip("/")
        self.project = env["PROJECT"]
        self.sku = env["SKU"]
        self.node_class = env["NODE_CLASS"]
        self.s = session or requests.Session()
        adapter = HTTPAdapter(max_retries=RETRY)
        self.s.mount("https://", adapter)
        self.s.mount("http://", adapter)
        self.s.headers.update({env.get("API_KEY_HEADER", "X-API-KEY"): env["API_KEY"],
                               "Accept": "application/json", "Content-Type": "application/json"})
        self.verify = env.get("TLS_VERIFY", "true").lower() != "false"

    @property
    def clusters(self) -> str:
        return f"{self.base}/apis/podaas.envmgmt.io/v1/projects/{self.project}/slurmclusters"

    def _get(self, url: str, **kw) -> requests.Response:
        return self.s.get(url, timeout=60, verify=self.verify, **kw)

    # --- reads -------------------------------------------------------------------------------
    def check_auth(self) -> None:
        r = self._get(f"{self.clusters}?limit=1")
        if r.status_code in (401, 403):
            raise SystemExit(f"API key rejected ({r.status_code}); check API_KEY and API_KEY_HEADER")
        r.raise_for_status()

    def catalog(self) -> list[dict[str, Any]]:
        r = self._get(f"{self.clusters}/-/profiles")
        r.raise_for_status()
        body = r.json()
        return body.get("items") or body.get("profiles") or []

    def free_nodes(self) -> int | None:
        """Free nodes of NODE_CLASS on the SKU's catalog card (None when the card is not found)."""
        for item in self.catalog():
            names = {item.get("name"), (item.get("metadata") or {}).get("name"),
                     item.get("slurmprofile_name"), item.get("display_name")}
            if self.sku not in names:
                continue
            for nc in item.get("node_classes") or []:
                if self.node_class in (nc.get("name"), nc.get("gpu_model")):
                    return int(nc.get("available_nodes") or 0)
        return None

    def list_clusters(self) -> list[dict[str, Any]]:
        out, offset = [], 0
        while True:
            r = self._get(f"{self.clusters}?limit=50&offset={offset}")
            r.raise_for_status()
            page = r.json()
            batch = page.get("items") or []
            out.extend(batch)
            offset += len(batch)
            total = int((page.get("metadata") or {}).get("count") or 0)
            if not batch or offset >= total:
                return out

    def get(self, name: str) -> dict[str, Any] | None:
        r = self._get(f"{self.clusters}/{name}")
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()

    def operations(self, name: str, limit: int = 50) -> list[dict[str, Any]]:
        r = self._get(f"{self.clusters}/{name}/operations?limit={limit}")
        if r.status_code == 404:
            return []
        r.raise_for_status()
        return r.json().get("items") or []

    # --- writes ------------------------------------------------------------------------------
    def delete(self, name: str) -> int:
        r = self.s.delete(f"{self.clusters}/{name}?retain_home=false", timeout=60, verify=self.verify)
        return r.status_code

    def wait_gone(self, names: list[str], timeout_s: int, poll_s: int = 10) -> list[str]:
        """Returns the names still present after timeout_s."""
        pending = set(names)
        deadline = time.time() + timeout_s
        while pending and time.time() < deadline:
            pending = {n for n in pending if self.get(n) is not None}
            if pending:
                time.sleep(poll_s)
        return sorted(pending)


def cluster_name(item: dict[str, Any]) -> str:
    return (item.get("metadata") or {}).get("name") or item.get("name") or ""
