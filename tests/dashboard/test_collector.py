"""Tests for independent cadence, failure cache and one-shot publication."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
import json
import time

from monitoring_dashboard import collector

NOW = datetime(2026, 12, 2, 12, tzinfo=timezone.utc)


def test_snapshot_independent_cadence_and_failure():
    snap = collector.Snapshot(None, NOW)
    assert snap.due("companies")
    good = {"sampled_at": NOW.isoformat(), "interval_seconds": 300,
            "status": "ok", "data": {"monitored_count": 120}}
    snap.record("companies", good)
    assert not snap.due("companies")
    next_tick = collector.Snapshot(snap.raw(), NOW + timedelta(seconds=60))
    assert not next_tick.due("companies")
    assert next_tick.due("job_volume")
    later = collector.Snapshot(snap.raw(), NOW + timedelta(seconds=300))
    assert later.due("companies")
    later.record("companies", None)
    view = collector.normalize(later.raw(), later.now)
    assert view["sources"]["companies"]["status"] == "stale"
    assert view["sources"]["companies"]["sampled_at"] == "2026-12-02T12:00:00Z"
    assert view["sources"]["companies"]["data"]["monitored_count"] == 120
    assert not later.due("companies")


def test_future_cache_does_not_suppress_recollection():
    snap = collector.Snapshot(None, NOW)
    snap.record("companies", {"sampled_at": NOW.isoformat(), "interval_seconds": 300,
                              "status": "ok", "data": {"monitored_count": 120}})
    reset = collector.Snapshot(snap.raw(), NOW - timedelta(minutes=1))
    assert reset.due("companies")
    assert not reset.sources


def test_cycle_summary_is_due_every_minute():
    snap = collector.Snapshot(None, NOW)
    snap.record("cycles", {"sampled_at": NOW.isoformat(), "interval_seconds": 60,
                            "status": "ok", "data": {
                                "cycle_id": "CYC-SYNTHETIC01", "cycle_status": "In Progress",
                                "scope": 1, "complete": 0, "partial": 0,
                                "exceptions": 0, "remaining": 1,
                                "last_checkpoint_at": NOW.isoformat(),
                            }})
    assert snap.due("cycles") is False
    next_tick = collector.Snapshot(snap.raw(), NOW + timedelta(minutes=1))
    assert next_tick.due("cycles") is True


def test_deadline_owned_child():
    started = time.monotonic()
    assert collector.bounded(time.sleep, (5,), timeout=0.05) is None
    assert time.monotonic() - started < 1


def test_one_shot_cache_and_html(tmp_path, monkeypatch):
    from monitoring_dashboard import scraper_sources, optional_sources

    (tmp_path / "export").mkdir()
    args = SimpleNamespace(state_dir=tmp_path, jobs_db=tmp_path / "missing.sqlite3",
                           performance=tmp_path / "performance.json", errors=None,
                           wrapper_db=None, library_db=None, wrapper_services=False,
                           probe_ollama=False)
    calls = []

    def fake_summaries(path, now):
        calls.append("core")
        return {"companies": {"status": "ok", "sampled_at": now.isoformat(),
                              "interval_seconds": 300, "data": {"monitored_count": 120}}}

    def fake_volume(path, now):
        calls.append("volume")
        return {"status": "ok", "sampled_at": now.isoformat(), "interval_seconds": 60,
                "data": {"locally_processed_jobs": 123, "report_at": NOW.isoformat()}}

    monkeypatch.setattr(scraper_sources, "collect_summaries", fake_summaries)
    monkeypatch.setattr(scraper_sources, "collect_job_volume", fake_volume)
    monkeypatch.setattr(collector, "bounded", lambda function, args, kwargs, timeout:
                        function(*args, **(kwargs or {})))
    collector.collect(args, now=NOW)
    assert calls == ["core", "volume"]
    assert not args.jobs_db.exists()
    html = (tmp_path / "export" / "index.html").read_text()
    assert "Read-only operational observations" in html
    assert "Synthetic fixture preview" not in html
    collector.collect(args, now=NOW + timedelta(minutes=1))
    assert calls == ["core", "volume", "volume"]
    cached = json.loads((tmp_path / "cache.json").read_text())
    assert cached["sources"]["companies"]["sampled_at"] == "2026-12-02T12:00:00Z"


def test_unsupported_cache_cannot_suppress_core_attempt():
    stamp = NOW.isoformat()
    snap = collector.Snapshot({"version": True, "sources": {}, "attempts": {"companies": stamp}}, NOW)
    assert snap.due("companies")
    malformed = collector.Snapshot({"version": 1, "sources": {"companies": {"status": "ok"}},
                                    "attempts": {"companies": stamp}}, NOW)
    assert malformed.due("companies")
