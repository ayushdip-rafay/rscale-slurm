"""A tiny in-memory stand-in for the console's Slurm API, for offline end-to-end checks of the suite.
Clusters go PROVISIONING -> RUNNING after `ready_polls` GETs; operations carry step timestamps.
Like the real service, a ticketed change on a cluster with an operation in flight is refused busy (409);
user changes and node drain/resume are synchronous."""
from __future__ import annotations

import json
import re
import threading
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE = re.compile(r"^/apis/podaas\.envmgmt\.io/v1/projects/(?P<project>[^/]+)/slurmclusters(?P<rest>/[^?]*)?(\?.*)?$")
STEPS = ["preflight", "placement", "storage", "slinky-crs", "identity-render", "ssh-endpoint", "await-ready"]


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


class State:
    def __init__(self, nodes: int = 40, ready_polls: int = 2, api_key: str = "test-key", sync_polls: int = 1):
        self.nodes, self.ready_polls, self.api_key, self.sync_polls = nodes, ready_polls, api_key, sync_polls
        self.clusters: dict[str, dict] = {}
        self.applies: list[dict] = []        # declarative applies on existing clusters (S6 bulk users)
        self.lock = threading.Lock()

    def free(self) -> int:
        return self.nodes - sum(c["nodes"] for c in self.clusters.values() if c["status"] != "STOPPED")

    def op(self, c: dict, kind: str) -> None:
        now = datetime.now(timezone.utc)
        steps = [{"name": s, "state": "DONE", "attempts": 1, "started_at": iso(now + timedelta(seconds=i + 1)),
                  "ended_at": iso(now + timedelta(seconds=i + 2))} for i, s in enumerate(STEPS if kind == "CREATE" else ["apply"])]
        c["ops"].insert(0, {"id": str(uuid.uuid4()), "type": kind, "state": "IN_PROGRESS", "created_at": iso(now),
                            "ended_at": None, "steps": steps, "polls": 0})


def make_handler(state: State):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):  # quiet
            pass

        def send(self, code: int, body=None):
            data = json.dumps(body).encode() if body is not None else b""
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def route(self, method: str):
            if self.headers.get("X-API-KEY") != state.api_key:
                return self.send(401, {"message": "bad key"})
            m = BASE.match(self.path)
            if not m:
                return self.send(404, {"message": "no route"})
            rest = (m.group("rest") or "").strip("/")
            parts = rest.split("/") if rest else []
            n = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(n) or b"null") if n else None
            with state.lock:
                if not parts and method == "GET":
                    items = [{"metadata": {"name": k}, "status": {"workload_status": c["status"]}} for k, c in state.clusters.items()]
                    return self.send(200, {"items": items, "metadata": {"count": len(items)}})
                if not parts and method == "POST":
                    name = body["metadata"]["name"]
                    want = sum(g["node_count"] for g in body["spec"]["node_groups"])
                    if name in state.clusters and "fail-on-exists=true" not in self.path:
                        # Declarative apply on an existing cluster: one UPDATE operation for the whole diff.
                        c = state.clusters[name]
                        if c["ops"] and c["ops"][0]["state"] == "IN_PROGRESS":
                            return self.send(409, {"message": "an operation is already in progress on this cluster"})
                        users = {u["username"] for u in body["spec"].get("users") or []}
                        state.applies.append({"name": name, "users": len(users)})
                        c["users"], c["nodes"], c["spec"], c["polls"] = users, want, body["spec"], 0
                        state.op(c, "UPDATE")
                        return self.send(200, {"metadata": {"name": name}})
                    if name in state.clusters:
                        return self.send(409, {"message": "exists"})
                    if want > state.free():
                        return self.send(412, {"message": "INSUFFICIENT_NODES"})
                    c = {"status": "PROVISIONING", "nodes": want, "polls": 0, "ops": [], "users": {u["username"] for u in body["spec"].get("users") or []}, "drained": set(), "user_reads": {},
                         "spec": body["spec"]}
                    state.op(c, "CREATE")
                    state.clusters[name] = c
                    return self.send(201, {"metadata": {"name": name}})
                if parts == ["-", "profiles"]:
                    return self.send(200, {"items": [{"metadata": {"name": "scale-h100"},
                                                      "node_classes": [{"name": "h100", "gpu_model": "NVIDIA-H100", "available_nodes": state.free()}]}]})
                name = parts[0]
                c = state.clusters.get(name)
                if c is None:
                    return self.send(404, {"message": "not found"})
                if method == "GET" and (len(parts) == 1 or parts[1] == "operations"):
                    # The operation advances with time (here: with reads of the cluster or its operations).
                    c["polls"] += 1
                    op = c["ops"][0]
                    if op["state"] == "IN_PROGRESS" and c["polls"] >= state.ready_polls:
                        op["state"], op["ended_at"] = "SUCCEEDED", iso(datetime.now(timezone.utc))
                        c["status"] = {"STOP": "STOPPED"}.get(op["type"], "RUNNING")
                if len(parts) == 1 and method == "GET":
                    return self.send(200, {"metadata": {"name": name}, "spec": c["spec"],
                                           "status": {"workload_status": c["status"], "status_detail": ""}})
                if len(parts) == 1 and method == "DELETE":
                    del state.clusters[name]
                    return self.send(200, {})
                if parts[1] == "operations":
                    return self.send(200, {"items": [{k: v for k, v in o.items() if k != "polls"} for o in c["ops"]]})
                busy = c["ops"] and c["ops"][0]["state"] == "IN_PROGRESS"
                if method == "POST" and parts[1] in ("nodesets", "stop", "start", "update-image") and busy:
                    return self.send(409, {"message": "an operation is already in progress on this cluster"})
                if parts[1] == "nodesets" and method == "POST":
                    c["nodes"], c["polls"] = body["node_count"], 0
                    state.op(c, "UPDATE")
                    return self.send(200, {})
                if parts[1] in ("stop", "start") and method == "POST":
                    c["polls"] = 0
                    c["status"] = "STOPPING" if parts[1] == "stop" else "PROVISIONING"
                    state.op(c, parts[1].upper())
                    return self.send(200, {})
                if parts[1] == "update-image" and method == "POST":
                    c["polls"] = 0
                    state.op(c, "UPDATE_IMAGE")
                    return self.send(200, {})
                if parts[1] == "access-info" and method == "GET":
                    return self.send(200, {"access_info": {"ssh_endpoint": "127.0.0.1:2222", "ssh_host_key": "ssh-ed25519 X"}})
                if parts[1] == "users":
                    if method == "GET":
                        # A user shows synced once the cluster has been read sync_polls times since it was added.
                        items = []
                        for u in sorted(c["users"]):
                            c["user_reads"][u] = c["user_reads"].get(u, 0) + 1
                            items.append({"username": u, "synced": c["user_reads"][u] > state.sync_polls})
                        return self.send(200, {"items": items})
                    if method == "POST":
                        c["users"].add(parts[2])
                        return self.send(200, {})
                    if method == "DELETE":
                        c["users"].discard(parts[2])
                        return self.send(200, {})
                if parts[1] == "nodes":
                    if method == "GET":
                        return self.send(200, {"items": [{"node_name": f"{name}-n{i}", "node_group": "gpu",
                                                          "state": "drain" if f"{name}-n{i}" in c["drained"] else "idle"}
                                                         for i in range(c["nodes"])]})
                    if method == "POST" and len(parts) == 4 and parts[3] in ("drain", "resume"):
                        (c["drained"].add if parts[3] == "drain" else c["drained"].discard)(parts[2])
                        return self.send(200, {})
            return self.send(404, {"message": "no route"})

        def do_GET(self):
            self.route("GET")

        def do_POST(self):
            self.route("POST")

        def do_DELETE(self):
            self.route("DELETE")

    return H


def serve(state: State, port: int = 0) -> ThreadingHTTPServer:
    srv = ThreadingHTTPServer(("127.0.0.1", port), make_handler(state))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv
