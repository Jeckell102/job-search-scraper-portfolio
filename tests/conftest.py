"""Portfolio regressions are isolated: no external socket connections."""
import os
import socket
import pytest

# Fixture-only ID used by authorization guard regressions.
os.environ["JOB_SEARCH_PROTECTED_BACKUP_ID"] = "portfolio-protected-fixture"


@pytest.fixture(autouse=True)
def no_real_network(monkeypatch, tmp_path):
    def blocked(*args, **kwargs):
        raise AssertionError("External network is disabled for portfolio regression tests")
    monkeypatch.setattr(socket.socket, "connect", blocked)
    monkeypatch.setattr(socket.socket, "connect_ex", blocked)
    monkeypatch.setattr(socket, "create_connection", blocked)
    from job_search_helper.engine import Engine
    original_init = Engine.__init__
    def isolated_init(self, *args, **kwargs):
        if len(args) < 7:
            kwargs.setdefault("error_log_path", tmp_path / "scraper-errors.jsonl")
        original_init(self, *args, **kwargs)
    monkeypatch.setattr(Engine, "__init__", isolated_init)
