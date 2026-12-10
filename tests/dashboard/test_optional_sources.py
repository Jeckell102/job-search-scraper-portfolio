"""Disposable fixtures for independently admitted optional observations."""
from datetime import datetime, timezone
import json
import sqlite3
import subprocess

import pytest

from monitoring_dashboard import optional_sources as sources


NOW = datetime(2026, 12, 2, 12, tzinfo=timezone.utc)


def wrapper_db(path, tasks, receipts=()):
    with sqlite3.connect(path) as db:
        db.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE tasks(id TEXT PRIMARY KEY, state TEXT NOT NULL);
            CREATE TABLE inference_receipts(
                request_id TEXT PRIMARY KEY, task TEXT NOT NULL,
                status TEXT NOT NULL, data TEXT NOT NULL
            );
        """)
        db.executemany(
            "INSERT INTO tasks VALUES (?, ?)",
            [(str(i), json.dumps(task)) for i, task in enumerate(tasks)],
        )
        db.executemany(
            "INSERT INTO inference_receipts VALUES (?, ?, ?, ?)",
            [(str(i), "private-task", receipt, "private inference payload")
             for i, receipt in enumerate(receipts)],
        )
    db.close()
    return path


def test_retained_task_counts_and_receipts(tmp_path):
    path = wrapper_db(tmp_path / "tasks.sqlite3", [
        {"status": "RUNNING", "phase": "implement", "reason": "private reason"},
        {"status": "QUEUED"},
        {"status": "PAUSED_BUDGET"},
        {"status": "PAUSED_TEST_FAILURE"},
        {"status": "PAUSED_BLOCKED"},
        {"status": "LIVE_VALIDATED"},
        {"status": "AWAITING_LIVE_VALIDATION"},
        {"status": "REVIEW_COMPLETE_LIVE_NOT_VALIDATED"},
    ], ["COMPLETED", "DISPATCHING", "UNCERTAIN", "FAILED", "CANCELLED", "RESPONSE_DROPPED", "OWNER_ABANDONED_UNKNOWN"])
    before = path.read_bytes()
    source = sources.collect_wrapper(path, NOW)
    assert source["status"] == "ok"
    assert source["interval_seconds"] == 60
    assert source["sampled_at"] == "2026-12-02T12:00:00Z"
    assert source["data"] == {
        "created": 8,
        "task_status": "RUNNING", "phase": "implement", "queued": 1,
        "live_validated": 1, "proven_good": 1, "proven_bad": None, "blocked": 1,
        "paused": 3, "paused_blocked": 1,
        "paused_test_failure": 1, "awaiting_validation": 1,
        "review_complete": 1, "failed_validations": None,
        "inference_completed": 1, "inference_dispatching": 1,
        "inference_uncertain": 1, "inference_abandoned_unknown": 1,
    }
    assert names_absent(source, "private-task", "private reason", "private inference payload")
    assert path.read_bytes() == before
    from monitoring_dashboard.render import _wrapper
    html = _wrapper(source["data"])
    assert '<dt>Proven bad</dt><dd class="missing">Unavailable</dd>' in html
    assert "Proven bad is unavailable" in html


def names_absent(source, *private_values):
    return all(value not in json.dumps(source) for value in private_values)


def test_no_current_task_from_paused_or_conflicting_active(tmp_path):
    db = wrapper_db(tmp_path / "tasks.sqlite3", [
        {"status": "RUNNING", "phase": "baseline"},
        {"status": "PAUSING", "phase": "inspect"},
    ])
    assert sources.collect_wrapper(db, NOW)["data"]["task_status"] is None
    with sqlite3.connect(db) as writer:
        writer.execute("UPDATE tasks SET state=?", (json.dumps({"status": "PAUSED"}),))
    data = sources.collect_wrapper(db, NOW)["data"]
    assert data["task_status"] is None and data["phase"] is None
    assert data["paused"] == 2


@pytest.mark.parametrize("tasks", [
    [{"status": "unknown private"}],
    [{"status": None}],
    [{"status": ["RUNNING"]}],
    [{"status": "QUEUED"}] * (sources.MAX_ROWS + 1),
])
def test_unknown_status_or_cap_never_yields_partial_counts(tmp_path, tasks):
    path = wrapper_db(tmp_path / "tasks.sqlite3", tasks)
    result = sources.collect_wrapper(path, NOW)
    assert result["status"] == "error" and result["data"] == {}


def test_missing_corrupt_or_malformed_database(tmp_path):
    absent = tmp_path / "absent.sqlite3"
    assert sources.collect_wrapper(absent, NOW)["status"] == "error"
    assert not absent.exists()
    path = wrapper_db(tmp_path / "tasks.sqlite3", [{"status": "QUEUED"}])
    with sqlite3.connect(path) as db:
        db.execute("UPDATE tasks SET state='not-json'")
    assert sources.collect_wrapper(path, NOW)["status"] == "error"
    bad = tmp_path / "bad.sqlite3"
    bad.write_bytes(b"not a database")
    assert sources.collect_wrapper(bad, NOW)["status"] == "error"


def test_invalid_or_excess_receipts_do_not_remove_valid_task_counts(tmp_path):
    path = wrapper_db(tmp_path / "tasks.sqlite3", [{"status": "QUEUED"}], ["invalid receipt"])
    source = sources.collect_wrapper(path, NOW)
    assert source["status"] == "ok" and source["data"]["queued"] == 1
    assert source["data"]["inference_completed"] is None
    with sqlite3.connect(path) as db:
        db.execute("DELETE FROM inference_receipts")
        db.executemany(
            "INSERT INTO inference_receipts VALUES (?, 'private', 'COMPLETED', '')",
            [(str(i),) for i in range(sources.MAX_ROWS + 1)],
        )
    source = sources.collect_wrapper(path, NOW)
    assert source["status"] == "ok" and source["data"]["queued"] == 1
    assert source["data"]["inference_completed"] is None


def test_experience_count_only_and_cap(tmp_path):
    path = tmp_path / "learning.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE cases(id TEXT PRIMARY KEY, metadata TEXT)")
        db.executemany("INSERT INTO cases VALUES (?, 'private metadata')", [("a",), ("b",)])
    result = sources.collect_experience(path, NOW)
    assert result["data"] == {"experience_cases": 2}
    assert names_absent(result, "private metadata")
    with sqlite3.connect(path) as db:
        db.executemany("INSERT INTO cases VALUES (?, '')", [
            (str(i),) for i in range(sources.MAX_ROWS)
        ])
    assert sources.collect_experience(path, NOW)["status"] == "error"


def test_fixed_unit_observation(monkeypatch):
    calls = []
    def run(command, **kwargs):
        calls.append((command, kwargs))
        return subprocess.CompletedProcess(command, 0, stdout=(
            b"Id=wrapper-development-host.service\nLoadState=loaded\nActiveState=active\n\n"
            b"Id=wrapper-development-tunnel.service\nLoadState=loaded\nActiveState=inactive\n\n"
            b"Id=jetson-ollama-tunnel.service\nLoadState=not-found\nActiveState=inactive\n\n"
            b"Id=another.service\nLoadState=loaded\nActiveState=active\n"
        ), stderr=b"private stderr")
    monkeypatch.setattr(sources.subprocess, "run", run)
    result = sources.collect_wrapper_services(NOW)
    assert result["status"] == "ok"
    assert result["data"] == {"service_status": "active", "tunnel_status": "inactive"}
    assert names_absent(result, "private stderr", "another.service")
    assert len(calls) == 1
    command, kwargs = calls[0]
    assert command == [
        "/usr/bin/systemctl", "--user", "show", "--no-pager",
        "--property=Id", "--property=LoadState", "--property=ActiveState",
        "--", "wrapper-development-host.service", "wrapper-development-tunnel.service",
        "jetson-ollama-tunnel.service",
    ]
    assert kwargs["timeout"] <= 1 and "shell" not in kwargs
    assert not set(kwargs["env"]) - {"LANG", "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"}


def test_unit_timeout_is_error_not_inactive(monkeypatch):
    def timeout(*args, **kwargs):
        raise subprocess.TimeoutExpired(args[0], 1)
    monkeypatch.setattr(sources.subprocess, "run", timeout)
    source = sources.collect_wrapper_services(NOW)
    assert source["status"] == "error" and source["data"] == {}


class FakeResponse:
    def __init__(self, status, payload):
        self.status = status
        self.payload = payload

    def read(self, limit):
        assert limit <= sources.MAX_RESPONSE_BYTES + 1
        return self.payload[:limit]


def mock_ollama(monkeypatch, status, payload):
    calls = []
    class Connection:
        def __init__(self, host, port, timeout):
            calls.append(("connect", host, port, timeout))
        def request(self, method, path, **kwargs):
            calls.append(("request", method, path))
        def getresponse(self):
            return FakeResponse(status, payload)
        def close(self):
            calls.append(("close",))
    monkeypatch.setattr(sources.http.client, "HTTPConnection", Connection)
    return calls


def test_fixed_ollama_get_only_no_model_payload(monkeypatch):
    calls = mock_ollama(monkeypatch, 200, b'{"models":[{"name":"private model"}]}')
    assert sources.collect_health(NOW)["status"] == "unavailable"
    assert calls == []
    result = sources.collect_health(NOW, probe_ollama=True)
    assert result["data"] == {
        "jetson_status": "reachable", "ollama_status": "reachable", "loaded_models": 1
    }
    assert calls == [
        ("connect", "127.0.0.1", 11435, sources.OLLAMA_TIMEOUT_SECONDS),
        ("request", "GET", "/api/ps"), ("close",),
    ]
    assert names_absent(result, "private model")


@pytest.mark.parametrize(("status", "payload"), [
    (302, b""),
    (500, b"private error"),
    (200, b"{" + b" " * sources.MAX_RESPONSE_BYTES),
    (200, b'{"models":"private model"}'),
    (200, b'{"models":["private model"]}'),
    (200, b'{"models":[{}]}'),
    (200, b'invalid json'),
])
def test_probe_failures_do_not_infer_outage(monkeypatch, status, payload):
    calls = mock_ollama(monkeypatch, status, payload)
    result = sources.collect_health(NOW, probe_ollama=True)
    assert result["status"] == "error" and result["data"] == {}
    assert len(calls) == 3 and calls[-1] == ("close",)


def test_empty_residency_is_zero_not_unknown(monkeypatch):
    mock_ollama(monkeypatch, 200, b'{"models":[]}')
    assert sources.collect_health(NOW, probe_ollama=True)["data"]["loaded_models"] == 0
