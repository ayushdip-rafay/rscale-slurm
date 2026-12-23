"""The run must survive transient network errors and failing milestone hooks."""
import io

from orchestrator import k6runner
from orchestrator.api import SlurmAPI
from orchestrator.config import Env


def _env():
    return Env({"CONSOLE_URL": "https://console.example", "API_KEY": "k", "PROJECT": "p", "SKU": "s", "NODE_CLASS": "c"})


def test_gets_and_deletes_are_retried_on_connection_errors():
    api = SlurmAPI(_env())
    retry = api.s.get_adapter("https://console.example").max_retries
    assert retry.total >= 3 and retry.read >= 3
    assert {"GET", "DELETE"} <= set(retry.allowed_methods)
    assert "POST" not in retry.allowed_methods       # creates are never replayed


class _FakeProc:
    def __init__(self, lines):
        self.stdout = io.StringIO("".join(lines))

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def wait(self):
        return 0


def test_failing_hook_does_not_abort_the_run(tmp_path, monkeypatch):
    lines = ['MILESTONE {"name": "n1", "milestone": "RUNNING"}\n',
             'TIMELINE {"name": "n1", "phases": []}\n']
    monkeypatch.setattr(k6runner.subprocess, "Popen", lambda *a, **k: _FakeProc(lines))

    def boom(_):
        raise ConnectionResetError(54, "Connection reset by peer")

    tls, code = k6runner.run_profile("burst", {}, tmp_path, "t", boom)
    assert code == 0 and [t["name"] for t in tls] == ["n1"]   # TIMELINE after the failed hook still read
    assert "hook for RUNNING failed" in (tmp_path / "k6" / "t.log").read_text()
