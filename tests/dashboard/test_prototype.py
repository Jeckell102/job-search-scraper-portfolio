"""Synthetic-only acceptance tests for the static dashboard prototype."""

from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
import json
from pathlib import Path
import subprocess
import sys

import pytest

from monitoring_dashboard.contract import normalize
from monitoring_dashboard.render import render
from monitoring_dashboard import __main__ as generator


ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
NOW_ISO = NOW.isoformat()


def source(data, *, sampled_at=NOW_ISO, interval=300, status="ok"):
    return {
        "data": data,
        "sampled_at": sampled_at,
        "interval_seconds": interval,
        "status": status,
    }


@pytest.fixture
def sample():
    return {
        "version": 1,
        "sources": {
            "companies": source({"monitored_count": 120, "last_successful_scan": NOW_ISO}),
            "cycles": source({
                "cycle_id": "CYC-FIXTURE",
                "cycle_status": "Complete with exceptions",
                "scope": 120,
                "complete": 96,
                "partial": 18,
                "exceptions": 6,
                "remaining": 0,
                "last_checkpoint_at": NOW_ISO,
                "completed_at": NOW_ISO,
            }, interval=60),
        },
    }


def test_core_counts_and_optional_availability(sample):
    view = normalize(sample, NOW)
    assert view["version"] == 1
    assert view["sources"]["companies"]["status"] == "fresh"
    assert view["sources"]["companies"]["data"]["monitored_count"] == 120
    cycle = view["sources"]["cycles"]
    assert cycle["status"] == "fresh"
    assert tuple(cycle["data"][key] for key in ("scope", "complete", "partial", "exceptions", "remaining")) == (120, 96, 18, 6, 0)
    for name in ("wrapper", "health", "activity"):
        assert view["sources"][name]["status"] == "unavailable"
    assert cycle["data"].get("exact_active_workers") is None
    assert cycle["data"].get("exact_waiting_queue") is None
    assert cycle["data"].get("scraper_status") is None


def test_wrapper_and_health_follow_latest_cycle(sample):
    html = render(normalize(sample, NOW))
    assert html.index('data-source="cycles"') < html.index('data-source="wrapper"')
    assert html.index('data-source="wrapper"') < html.index('data-source="health"')


def test_timestamps_show_local_value_without_repeated_utc_text(sample):
    html = render(normalize(sample, NOW))
    assert 'data-local data-local-only' in html
    assert " + ' local (' + time.dateTime + ' UTC)'" not in html
    assert 'Last successful observation:' in html


def test_latest_cycle_includes_last_five_run_stats(sample):
    sample["sources"]["cycles"]["data"]["recent_runs"] = [{
        "cycle_id": "CYC-RUN1", "started_at": NOW_ISO, "completed_at": NOW_ISO,
        "cycle_status": "Complete with exceptions", "scope": 120,
        "complete": 101, "partial": 14, "exceptions": 5, "remaining": 0,
    }]
    html = render(normalize(sample, NOW))
    assert "Last 5 runs" in html
    assert "Duration" in html
    assert "CYC-RUN1" in html
    assert "Complete" in html


def test_in_progress_cycle_shows_start_and_live_duration():
    cycle = {
        "cycle_id": "CYC-RUNNING", "scraper_status": "running",
        "cycle_status": "In Progress",
        "started_at": "2026-12-02T10:30:00Z",
        "scope": 1, "complete": 0, "partial": 0, "exceptions": 0, "remaining": 1,
        "last_checkpoint_at": NOW_ISO,
        "completed_at": None,
    }
    view = normalize({"version": 1, "sources": {"cycles": source(cycle, interval=60)}}, NOW)
    html = render(view)
    assert "Run started" in html
    assert "2026-12-02T10:30:00Z" in html
    assert 'data-run-started-at="2026-12-02T10:30:00Z"' in html
    assert "Running for" in html
    for activity, label in (("paused", "Paused at last observation"), (None, "Unfinished · activity unverified")):
        cycle["scraper_status"] = activity
        html = render(normalize({"version": 1, "sources": {"cycles": source(cycle, interval=60)}}, NOW))
        assert f"<strong>{label}</strong>" in html
        assert "Running for" not in html


@pytest.mark.parametrize("raw", [None, {}, [], {"version": 2, "sources": {}}])
def test_missing_and_unsupported_contract(raw):
    view = normalize(raw, NOW)
    assert all(src["status"] == "unavailable" for src in view["sources"].values())


@pytest.mark.parametrize("stamp", ["unparseable", "2026-12-02T12:00:01Z", "2026-12-02T12:00:00", None])
def test_invalid_source_sample_is_unavailable(sample, stamp):
    sample["sources"]["cycles"]["sampled_at"] = stamp
    cycle = normalize(sample, NOW)["sources"]["cycles"]
    assert cycle["status"] == "unavailable"
    assert cycle["data"].get("complete") is None


@pytest.mark.parametrize("bad", [-1, True, "96", 96.5])
def test_bad_numeric_count_cannot_claim_fresh_parity(sample, bad):
    sample["sources"]["cycles"]["data"]["complete"] = bad
    cycle = normalize(sample, NOW)["sources"]["cycles"]
    assert cycle["status"] == "unavailable" or cycle["data"].get("complete") is None


def test_stale_and_failed_last_good_retain_original_sample(sample):
    first = normalize(sample, NOW)["sources"]["cycles"]
    late = normalize(sample, NOW + timedelta(seconds=601))["sources"]["cycles"]
    assert late["status"] == "stale"
    assert late["sampled_at"] == first["sampled_at"]
    assert late["data"]["complete"] == 96
    sample["sources"]["cycles"]["status"] = "error"
    error = normalize(sample, NOW)["sources"]["cycles"]
    assert error["status"] == "stale"
    assert error["sampled_at"] == first["sampled_at"]
    assert error["data"]["complete"] == 96
    sample["sources"]["cycles"]["data"] = {}
    assert normalize(sample, NOW)["sources"]["cycles"]["status"] == "unavailable"


def test_unknown_fields_and_untrusted_free_text_are_not_exported(sample):
    marker = "private-record-marker-unique"
    payload = "<img src=https://example.invalid/ onerror=alert(1)>"
    sample["account_token"] = marker
    sample["sources"]["cycles"]["data"]["private_message"] = marker
    sample["sources"]["cycles"]["data"]["cycle_id"] = payload
    sample["sources"]["activity"] = source({
        "coverage": "incomplete",
        "events": [{"at": NOW_ISO, "type": "scrape_error", "message": marker}],
    })
    view = normalize(sample, NOW)
    page = render(view)
    assert marker not in json.dumps(view)
    assert marker not in page
    assert payload not in page
    assert "example.invalid" not in page


@pytest.mark.parametrize("change", [
    {"scope": 802},
    {"cycle_status": "Complete"},
    {"completed_at": None},
    {"remaining": 1, "complete": 428},
    {"last_checkpoint_at": "2026-12-02T12:01:00Z"},
])
def test_inconsistent_cycle_summary_is_unavailable(sample, change):
    sample["sources"]["cycles"]["data"].update(change)
    assert normalize(sample, NOW)["sources"]["cycles"]["status"] == "unavailable"


def test_activity_does_not_fill_missing_hours_with_zero(sample):
    sample["sources"]["activity"] = source({
        "coverage": "complete",
        "history": [{
            "hour": "2026-12-02T11:00:00Z",
            "complete": 15,
            "partial": 1,
            "exceptions": 2,
            "cycles": 1,
        }],
    })
    activity = normalize(sample, NOW)["sources"]["activity"]
    assert activity["status"] == "fresh"
    assert activity["data"]["coverage"] == "incomplete"
    assert len(activity["data"]["history"]) == 1


def test_activity_rejects_stale_window_bucket(sample):
    sample["sources"]["activity"] = source({
        "history": [{
            "hour": "2026-11-30T12:00:00Z",
            "complete": 1,
            "partial": 0,
            "exceptions": 0,
            "cycles": 1,
        }],
    })
    activity = normalize(sample, NOW)["sources"]["activity"]
    assert activity["status"] == "unavailable" or not activity["data"]["history"]


def test_observed_scraper_status_is_separate_from_cycle_state(sample):
    sample["sources"]["cycles"]["data"]["scraper_status"] = "running"
    cycle = normalize(sample, NOW)["sources"]["cycles"]
    assert cycle["data"]["scraper_status"] == "running"
    assert cycle["data"]["cycle_status"] == "Complete with exceptions"
    sample["sources"]["cycles"]["data"]["scraper_status"] = "private state string"
    assert normalize(sample, NOW)["sources"]["cycles"]["status"] == "unavailable"



@pytest.mark.parametrize("change", [
    {"hour": "2026-12-02T11:30:00Z"},
    {"cycles": 0},
])
def test_activity_rejects_invalid_hour_or_empty_cohort_with_outcomes(sample, change):
    record = {
        "hour": "2026-12-02T11:00:00Z",
        "complete": 1,
        "partial": 0,
        "exceptions": 0,
        "cycles": 1,
    }
    record.update(change)
    sample["sources"]["activity"] = source({"history": [record]})
    assert normalize(sample, NOW)["sources"]["activity"]["status"] == "unavailable"



def test_activity_rejects_duplicate_cohorts(sample):
    record = {
        "hour": "2026-12-02T11:00:00Z",
        "complete": 1,
        "partial": 0,
        "exceptions": 0,
        "cycles": 1,
    }
    sample["sources"]["activity"] = source({"history": [record, record]})
    assert normalize(sample, NOW)["sources"]["activity"]["status"] == "unavailable"


class PageParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.sources = set()
        self.external = []
        self.form = False

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if "data-source" in attrs:
            self.sources.add(attrs["data-source"])
        for name in ("src", "href", "action"):
            url = attrs.get(name)
            if url and not url.startswith("#"):
                self.external.append(url)
        if tag == "form":
            self.form = True


def test_static_html_contains_required_panels_and_no_external_assets(sample):
    page = render(normalize(sample, NOW))
    parser = PageParser()
    parser.feed(page)
    assert parser.sources == {"companies", "cycles", "activity", "wrapper", "health", "job_volume", "pending_dates"}
    assert parser.external == []
    assert not parser.form
    assert "96" in page and "18" in page and "6" in page
    assert "partial group" in page.lower()
    assert "blocked / other exceptions" in page.lower()
    assert "unavailable" in page.lower()
    assert len(page.encode("utf-8")) <= generator.MAX_BYTES


def run_cli(path, output):
    return subprocess.run(
        [sys.executable, "-m", "monitoring_dashboard", "--fixture", str(path), "--output", str(output), "--now", NOW_ISO],
        cwd=ROOT,
        timeout=10,
        capture_output=True,
        text=True,
    )


def test_cli_nominal_missing_corrupt_and_oversized_input(sample, tmp_path):
    path = tmp_path / "test.json"
    output = tmp_path / "dashboard.html"
    path.write_text(json.dumps(sample))
    result = run_cli(path, output)
    assert result.returncode == 0, result.stderr
    assert "CYC-FIXTURE" in output.read_text()
    path.unlink()
    for payload in (None, b"{", b"x" * (generator.MAX_BYTES + 1)):
        if payload is not None:
            path.write_bytes(payload)
        result = run_cli(path, output)
        assert result.returncode == 0, result.stderr
        assert "CYC-FIXTURE" not in output.read_text()
        assert "unavailable" in output.read_text().lower()


def test_atomic_publish_keeps_previous_page_and_cleans_temp(tmp_path, monkeypatch):
    output = tmp_path / "dashboard.html"
    old = "<html>previous page</html>"
    generator.publish(output, old)

    def fail_replace(source_path, destination):
        assert Path(source_path).parent == destination.parent
        assert output.read_text() == old
        raise OSError("synthetic interruption before replacement")

    monkeypatch.setattr(generator.os, "replace", fail_replace)
    with pytest.raises(OSError):
        generator.publish(output, "<html>new page</html>")
    assert output.read_text() == old
    assert sorted(tmp_path.iterdir()) == [output]


def test_atomic_publish_enforces_encoded_output_cap(tmp_path):
    output = tmp_path / "dashboard.html"
    generator.publish(output, "previous")
    with pytest.raises(ValueError):
        generator.publish(output, "é" * generator.MAX_BYTES)
    assert output.read_text() == "previous"
    assert sorted(tmp_path.iterdir()) == [output]


def test_generator_has_no_producer_reads_or_side_effects(sample, tmp_path):
    input_path = tmp_path / "snapshot.json"
    output = tmp_path / "out.html"
    input_path.write_text(json.dumps(sample))
    # Install an audit hook before loading the module. A producer data or
    # network/control operation becomes a test failure rather than a real action.
    code = """
import os, runpy, sys
from pathlib import Path
root = Path.cwd()
denied_prefixes = (root / '.state', root / 'dev', root / 'src' / 'job_search_helper', Path.home() / 'AI', Path.home() / '.ssh')
def guard(event, args):
    if event in {'sqlite3.connect', 'socket.connect', 'socket.bind', 'subprocess.Popen', 'os.system', 'fcntl.flock'}:
        raise AssertionError('unexpected source access: ' + event)
    if event == 'open' and args and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).absolute()
        if any(path == p or p in path.parents for p in denied_prefixes):
            raise AssertionError('unexpected source file: ' + str(path))
sys.addaudithook(guard)
sys.argv = ['monitoring_dashboard', *sys.argv[1:]]
runpy.run_module('monitoring_dashboard', run_name='__main__')
"""
    result = subprocess.run(
        [sys.executable, "-c", code, "--fixture", str(input_path), "--output", str(output), "--now", NOW_ISO],
        cwd=ROOT,
        timeout=10,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert output.is_file()


def test_browser_static_reload_and_freshness(sample, tmp_path):
    playwright = pytest.importorskip("playwright.sync_api")
    output = tmp_path / "dashboard.html"
    generator.publish(output, render(normalize(sample, NOW)))
    with playwright.sync_playwright() as pw:
        if not Path(pw.chromium.executable_path).is_file():
            pytest.skip("Install Playwright Chromium to run browser layout regression")
        browser = pw.chromium.launch(headless=True)
        try:
            page = browser.new_page(viewport={"width": 360, "height": 760})
            page.clock.install(time=NOW)
            requests = []
            errors = []
            page.on("request", lambda request: requests.append(request.url))
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.goto(output.as_uri())
            assert page.locator("[data-source=cycles] .freshness").is_visible()
            assert "stale" not in page.locator("[data-source=cycles] .freshness").inner_text().lower()
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            page.clock.set_system_time(NOW + timedelta(seconds=601))
            page.clock.run_for(1000)
            assert "stale" in page.locator("[data-source=cycles] .freshness").inner_text().lower()
            page.clock.set_system_time(NOW - timedelta(seconds=60))
            page.clock.run_for(1000)
            assert "unavailable" in page.locator("[data-source=cycles] .freshness").inner_text().lower()
            page.clock.set_system_time(NOW)
            with page.expect_navigation(timeout=5000):
                page.clock.fast_forward(60_000)
            assert page.url == output.as_uri()
            assert "fresh" in page.locator("[data-source=cycles] .freshness").inner_text().lower()
            for _ in range(20):
                page.reload()
            assert all(url == output.as_uri() for url in requests)
            assert not errors
            page.set_viewport_size({"width": 1280, "height": 800})
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        finally:
            browser.close()

def test_job_volume_is_independent_historical_report(sample):
    sample["sources"]["job_volume"] = source(
        {"locally_processed_jobs": 2400, "report_at": NOW_ISO}, interval=60
    )
    view = normalize(sample, NOW)
    assert view["sources"]["job_volume"]["data"]["locally_processed_jobs"] == 2400
    assert "Jobs processed locally (last run)" in render(view)
    del sample["sources"]["job_volume"]
    assert normalize(sample, NOW)["sources"]["job_volume"]["status"] == "unavailable"


def test_pending_log_distinguishes_date_counts_from_scans(sample):
    sample["sources"]["pending_dates"] = source(
        {"dates": [{"date":"2026-12-02","pending":15}], "rows_observed":2000,
         "coverage":"bounded_tail"}, interval=900
    )
    sample["sources"]["activity"] = source({
        "recent_scans":[{"cycle_id":"CYC-ONE","cycle_status":"Complete",
                        "started_at":NOW_ISO,"completed_at":NOW_ISO},
                       {"cycle_id":"CYC-TWO","cycle_status":"Complete",
                        "started_at":NOW_ISO,"completed_at":NOW_ISO}],
    })
    view=normalize(sample,NOW)
    html=render(view)
    assert "≥ 15 pending" in html
    assert ">2026-12-02</strong>" in html
    assert "2026-12-02 UTC" not in html
    assert "CYC-ONE" in html and "CYC-TWO" in html
    assert "per-scan pending count unavailable" in html
    assert "Multiple scans on one date share these totals" in html


def test_exact_and_unsettled_scan_arrival_counts_render(sample):
    sample["sources"]["activity"] = source({
        "recent_scans":[{"cycle_id":"CYC-EXACT","cycle_status":"Complete",
                          "started_at":NOW_ISO,"completed_at":NOW_ISO,"pending_confirmed":42,
                          "pending_unsettled":0,"pending_coverage":"exact"},
                         {"cycle_id":"CYC-UNCERTAIN","cycle_status":"Complete",
                          "started_at":NOW_ISO,"completed_at":NOW_ISO,"pending_confirmed":13,
                          "pending_unsettled":2,"pending_coverage":"lower_bound"}]})
    html = render(normalize(sample, NOW))
    assert "42 newly published Pending jobs" in html
    assert "≥ 13 confirmed Pending arrivals" in html
    assert "2 unsettled; exact total unavailable" in html
