"""Phase 2 tests on disposable SQLite and status-file fixtures only."""

from datetime import datetime, timedelta, timezone
import json
import os
import sqlite3

import pytest

from monitoring_dashboard import scraper_sources as sources
from monitoring_dashboard.contract import normalize


NOW = datetime(2026, 12, 2, 18, tzinfo=timezone.utc)
START = "2026-12-02T16:00:00Z"
CHECKPOINT = "2026-12-02T17:00:00Z"


def make_database(path, *, index=True):
    primary = ", PRIMARY KEY(tab,row_id)" if index else ""
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE records(tab TEXT NOT NULL,row_id INTEGER NOT NULL,"
            "data TEXT NOT NULL,policies TEXT NOT NULL DEFAULT '{}'" + primary + ")"
        )
    return path


def put_rows(path, tab, rows):
    with sqlite3.connect(path) as connection:
        connection.executemany(
            "INSERT INTO records(tab,row_id,data) VALUES (?,?,?)",
            [(tab, row_id, json.dumps(data)) for row_id, data in enumerate(rows, 1)],
        )


def cycle(identity="CYC-SYNTHETIC01", **overrides):
    return {
        "Cycle ID": identity,
        "Cycle Status": "Complete with exceptions",
        "Started At": START,
        "Completed At": CHECKPOINT,
        "Last Checkpoint At": CHECKPOINT,
        "Companies in Scope": 120,
        "Companies Complete": 96,
        "Companies Partial": "18",
        "Companies Blocked": 6,
        "Companies Remaining": 0,
        "Notes": "PRIVATE_SCOPE_DETAIL",
        **overrides,
    }


def seeded_database(path):
    make_database(path)
    put_rows(path, "Companies", [
        {"Company Status": "Active", "Last Successful Scan": "2026-12-02T16:00:00Z",
         "Company ID": f"COMP-{i}", "Sensitive Text": "PRIVATE_COMPANY_DETAIL"}
        for i in range(120)
    ] + [{"Company Status": " Paused ", "Last Successful Scan": "2026-12-02T17:30:00Z"}])
    put_rows(path, "Scan Cycles", [cycle()])
    return path


def test_core_parity_job_payload_not_exported(tmp_path):
    path = seeded_database(tmp_path / "jobs.sqlite3")
    # The unrelated Jobs tab is never queried/parsing it would fail.
    with sqlite3.connect(path) as connection:
        connection.execute("INSERT INTO records(tab,row_id,data) VALUES ('Job History',1,'not json')")
    raw = sources.collect_summaries(path, NOW)
    view = normalize({"version": 1, "sources": raw}, NOW)
    c = view["sources"]["companies"]
    assert c["status"] == "fresh"
    assert c["data"] == {"monitored_count": 120, "last_successful_scan": "2026-12-02T16:00:00Z"}
    cycle_data = view["sources"]["cycles"]["data"]
    assert view["sources"]["cycles"]["interval_seconds"] == 60
    assert [cycle_data[key] for key in ("scope", "complete", "partial", "exceptions", "remaining")] == [120, 96, 18, 6, 0]
    assert cycle_data["active_cycles"] is cycle_data["scraper_status"] is None
    activity = view["sources"]["activity"]["data"]
    assert activity["coverage"] == "incomplete"
    assert activity["history"] == [{"hour": "2026-12-02T17:00:00Z",
                                    "complete": 96, "partial": 18, "exceptions": 6, "cycles": 1}]
    assert "PRIVATE_" not in json.dumps(raw)


def test_ro_query_plan_and_write_rejection(tmp_path):
    path = seeded_database(tmp_path / "jobs.sqlite3")
    with sqlite3.connect(path) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
    with sources._summary_connection(path) as (connection, deadline):
        assert connection.execute("PRAGMA query_only").fetchone() == (1,)
        assert connection.execute("PRAGMA busy_timeout").fetchone() == (100,)
        for tab, fields in (("Companies", sources.COMPANY_FIELDS), ("Scan Cycles", sources.CYCLE_FIELDS)):
            rows = list(sources._projection(connection, deadline, tab, fields))
            assert rows
        with pytest.raises(sqlite3.OperationalError):
            connection.execute("DELETE FROM records")
    assert sources.collect_summaries(path, NOW)["companies"]["data"]["monitored_count"] == 120


def test_missing_source_stays_missing(tmp_path):
    path = tmp_path / "missing.sqlite3"
    raw = sources.collect_summaries(path, NOW)
    assert all(source["status"] == "unavailable" for source in raw.values())
    assert not path.exists()


def test_unindexed_schema_refused(tmp_path):
    path = make_database(tmp_path / "jobs.sqlite3", index=False)
    put_rows(path, "Companies", [{"Company Status": "Active"}])
    put_rows(path, "Scan Cycles", [cycle()])
    assert all(source["status"] == "unavailable" for source in sources.collect_summaries(path, NOW).values())


def test_empty_or_malformed_schema_unavailable(tmp_path):
    path = make_database(tmp_path / "empty.sqlite3")
    assert all(source["status"] == "unavailable" for source in sources.collect_summaries(path, NOW).values())
    path = tmp_path / "foreign.sqlite3"
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE another_table(value)")
    assert all(source["status"] == "unavailable" for source in sources.collect_summaries(path, NOW).values())


def test_company_budget_refuses_partial_total(tmp_path):
    path = make_database(tmp_path / "large.sqlite3")
    put_rows(path, "Companies", [{"Company Status": "Active"}] * 2001)
    put_rows(path, "Scan Cycles", [cycle()])
    result = sources.collect_summaries(path, NOW)
    assert result["companies"]["status"] == "unavailable"
    assert result["cycles"]["status"] == "ok"


def test_cycle_budget_refuses_latest_and_history(tmp_path):
    path = make_database(tmp_path / "large.sqlite3")
    put_rows(path, "Companies", [{"Company Status": "Active"}])
    put_rows(path, "Scan Cycles", [cycle(f"CYC-{i}") for i in range(2001)])
    result = sources.collect_summaries(path, NOW)
    assert result["companies"]["status"] == "ok"
    assert result["cycles"]["status"] == result["activity"]["status"] == "unavailable"


def test_company_status_and_incomplete_date(tmp_path):
    path = make_database(tmp_path / "companies.sqlite3")
    put_rows(path, "Companies", [
        {}, {"Company Status": "  "}, {"Company Status": "active"},
        {"Company Status": "Pause"}, {"Company Status": "REMOVE"},
        {"Company Status": "Active", "Last Successful Scan": "bad-date"},
        {"Company Status": "Active", "Last Successful Scan": CHECKPOINT},
    ])
    result = sources.collect_summaries(path, NOW)
    assert result["companies"]["data"] == {"monitored_count": 5, "last_successful_scan": None}


def test_latest_cycle_uses_checkpoint_and_reopened_excluded(tmp_path):
    path = make_database(tmp_path / "cycles.sqlite3")
    put_rows(path, "Scan Cycles", [
        cycle("CYC-REOPENED", **{"Cycle Status": "In Progress", "Completed At": "",
              "Companies Complete": 67, "Companies Remaining": 29,
              "Last Checkpoint At": "2026-12-02T17:59:00Z"}),
        cycle("CYC-FINISHED"),
        cycle("CYC-CLEAN", **{"Cycle Status": "Complete", "Companies Complete": 120,
              "Companies Partial": 0, "Companies Blocked": 0,
              "Completed At": "2026-12-02T16:30:00Z",
              "Last Checkpoint At": "2026-12-02T16:30:00Z"}),
    ])
    result = sources.collect_summaries(path, NOW)
    assert result["cycles"]["data"]["cycle_id"] == "CYC-REOPENED"
    assert result["cycles"]["data"]["completed_at"] is None
    assert result["cycles"]["data"]["last_clean_cycle_at"] == "2026-12-02T16:30:00Z"
    assert sum(row["cycles"] for row in result["activity"]["data"]["history"]) == 2


@pytest.mark.parametrize("changes", [
    {"Cycle ID": "raw-sensitive-text"},
    {"Cycle Status": "unknown"},
    {"Companies Complete": True},
    {"Companies Complete": -1},
    {"Companies Complete": 430},
    {"Completed At": ""},
    {"Completed At": "2026-12-03T17:00:00Z"},
    {"Completed At": "2026-12-02T17:01:00Z"},
    {"Last Checkpoint At": "2026-12-02T15:59:00Z"},
    {"Cycle Status": "Complete"},  # grouped exceptions contradict clean
])
def test_malformed_cycle_cannot_prove_latest_or_history(tmp_path, changes):
    path = make_database(tmp_path / "cycles.sqlite3")
    put_rows(path, "Companies", [{"Company Status": "Active"}])
    put_rows(path, "Scan Cycles", [cycle(**changes)])
    result = sources.collect_summaries(path, NOW)
    assert result["companies"]["status"] == "ok"
    assert result["cycles"]["status"] == result["activity"]["status"] == "unavailable"


@pytest.mark.parametrize("identity", ["CYC-SYNTHETIC01", "CYC-TIE"])
def test_duplicate_or_latest_tie_refused(tmp_path, identity):
    path = make_database(tmp_path / "cycles.sqlite3")
    put_rows(path, "Scan Cycles", [cycle(), cycle(identity)])
    result = sources.collect_summaries(path, NOW)
    assert result["cycles"]["status"] == result["activity"]["status"] == "unavailable"


def test_out_of_window_cycle_history_never_fills_missing_hours(tmp_path):
    path = make_database(tmp_path / "history.sqlite3")
    put_rows(path, "Scan Cycles", [
        cycle("CYC-OLDER", **{
            "Started At": "2026-12-01T17:00:00Z",
            "Last Checkpoint At": "2026-12-01T18:00:00Z",
            "Completed At": "2026-12-01T18:00:00Z",
        }),
        cycle(),
    ])
    data = sources.collect_summaries(path, NOW)["activity"]["data"]
    assert data["coverage"] == "incomplete"
    assert [row["hour"] for row in data["history"]] == ["2026-12-02T17:00:00Z"]


def test_oversized_projection_refused(tmp_path):
    path = make_database(tmp_path / "oversize.sqlite3")
    put_rows(path, "Companies", [{"Company Status": "a" * 129}])
    put_rows(path, "Scan Cycles", [cycle()])
    assert sources.collect_summaries(path, NOW)["companies"]["status"] == "unavailable"


def test_job_volume_report_time_and_redaction(tmp_path):
    path = tmp_path / "performance.json"
    path.write_text(json.dumps({"locally_processed_jobs": 47053, "raw": "SECRET_TEXT"}))
    report_at = NOW - timedelta(hours=1)
    os.utime(path, (report_at.timestamp(), report_at.timestamp()))
    source = sources.collect_job_volume(path, NOW)
    assert source["sampled_at"] == "2026-12-02T18:00:00Z"
    assert source["interval_seconds"] == 60
    assert source["data"] == {"locally_processed_jobs": 47053, "report_at": "2026-12-02T17:00:00Z"}
    assert "SECRET" not in json.dumps(source)


@pytest.mark.parametrize("payload", [
    "{", "[]", "{}", '{"locally_processed_jobs":true}',
    '{"locally_processed_jobs":-1}', '{"locally_processed_jobs":1.5}',
    "x" * (sources.BYTE_LIMIT + 1),
])
def test_invalid_report_unavailable(tmp_path, payload):
    path = tmp_path / "report.json"
    path.write_text(payload)
    os.utime(path, (NOW.timestamp(), NOW.timestamp()))
    assert sources.collect_job_volume(path, NOW)["status"] == "unavailable"


def test_future_report_unavailable(tmp_path):
    path = tmp_path / "report.json"
    path.write_text('{"locally_processed_jobs":100}')
    future = NOW.timestamp() + 1
    os.utime(path, (future, future))
    assert sources.collect_job_volume(path, NOW)["status"] == "unavailable"


def test_bounded_error_tail_redacts_identifiers_messages_and_torn_lines(tmp_path):
    path = tmp_path / "errors.jsonl"
    event = json.dumps({"at": CHECKPOINT, "error_type": "SomeError", "error": "SECRET_TEXT",
                        "company_id": "PRIVATE-ID", "cycle_id": "PRIVATE-CYCLE"}).encode()
    with path.open("wb") as stream:
        stream.write(b"x" * (sources.BYTE_LIMIT + 100) + b"\n")
        stream.write((event + b"\n") * 35)
        stream.write(b'{"at":"torn record')
    events = sources.collect_events(path, NOW)
    assert events == [{"at": CHECKPOINT, "type": "scrape_error"}] * 30


def test_missing_invalid_and_explicit_empty_error_log(tmp_path):
    path = tmp_path / "errors.jsonl"
    with pytest.raises(OSError):
        sources.collect_events(path, NOW)
    path.write_text("invalid\n")
    with pytest.raises(ValueError):
        sources.collect_events(path, NOW)
    path.write_text("")
    assert sources.collect_events(path, NOW) == []


def test_symlink_and_nonregular_inputs_refused(tmp_path):
    report = tmp_path / "report.json"
    report.write_text('{"locally_processed_jobs":100}')
    alias = tmp_path / "alias.json"
    alias.symlink_to(report)
    assert sources.collect_job_volume(alias, NOW)["status"] == "unavailable"
    with pytest.raises(OSError):
        sources.collect_events(alias, NOW)


def test_boolean_count_not_an_integer_even_if_scope_matches(tmp_path):
    path = make_database(tmp_path / "cycles.sqlite3")
    put_rows(path, "Scan Cycles", [cycle(**{
        "Cycle Status": "Complete",
        "Companies in Scope": 1,
        "Companies Complete": True,
        "Companies Partial": 0,
        "Companies Blocked": 0,
    })])
    assert sources.collect_summaries(path, NOW)["cycles"]["status"] == "unavailable"


def test_nonobject_record_and_structured_status_refused(tmp_path):
    path = make_database(tmp_path / "companies.sqlite3")
    put_rows(path, "Companies", [[1, 2, 3]])
    assert sources.collect_summaries(path, NOW)["companies"]["status"] == "unavailable"
    with sqlite3.connect(path) as connection:
        connection.execute("DELETE FROM records")
    put_rows(path, "Companies", [{"Company Status": {"private": "value"}}])
    assert sources.collect_summaries(path, NOW)["companies"]["status"] == "unavailable"


def test_pending_dates_uses_baseline_and_excludes_rejected(tmp_path):
    from monitoring_dashboard.scraper_sources import collect_pending_dates
    from datetime import datetime, timezone
    import sqlite3, json
    path = tmp_path / "jobs.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE records(tab TEXT,row_id INTEGER,data TEXT,PRIMARY KEY(tab,row_id))")
        db.execute("CREATE TABLE baseline(tab TEXT,row_id INTEGER,data TEXT,PRIMARY KEY(tab,row_id))")
        def row(day, status):
            return json.dumps({"First Seen": day, "Added to Opportunities?": status,
                               "Job Title": "private placeholder"})
        db.executemany("INSERT INTO baseline VALUES('Job History',?,?)", [
            (1, row("2026-12-01", "Pending")),
            (2, row("2026-12-02", "Pending")),
            (3, row("2026-12-02", "No")),
            (4, row("2026-12-02", "Yes")),
            (5, row("2026-12-02", "Manual Review")),
            (6, row("2026-12-02", " pending ")),
        ])
        # Locally committed but not in the spreadsheet baseline.
        db.execute("INSERT INTO records VALUES('Job History',7,?)", (row("2026-12-02", "Pending"),))
    result = collect_pending_dates(path, datetime(2026,12,2,12,tzinfo=timezone.utc))
    assert result["status"] == "ok"
    assert result["data"] == {"rows_observed": 6, "coverage": "complete",
                              "dates": [{"date": "2026-12-02", "pending": 2},
                                        {"date": "2026-12-01", "pending": 1}]}
    assert "private placeholder" not in repr(result)


def test_pending_dates_cap_is_lower_bound(tmp_path):
    from monitoring_dashboard.scraper_sources import collect_pending_dates
    from datetime import datetime, timezone
    import sqlite3, json
    path = tmp_path / "jobs.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE records(tab TEXT,row_id INTEGER,data TEXT,PRIMARY KEY(tab,row_id))")
        db.execute("CREATE TABLE baseline(tab TEXT,row_id INTEGER,data TEXT,PRIMARY KEY(tab,row_id))")
        row = json.dumps({"First Seen":"2026-12-02", "Added to Opportunities?":"Pending"})
        db.executemany("INSERT INTO baseline VALUES('Job History',?,?)", [(i,row) for i in range(1,2002)])
    result = collect_pending_dates(path, datetime(2026,12,2,12,tzinfo=timezone.utc))
    assert result["data"]["coverage"] == "bounded_tail"
    assert result["data"]["dates"] == [{"date": "2026-12-02", "pending": 2000}]


def test_scan_receipt_enrichment_exact_lower_bound_and_historical(tmp_path):
    from monitoring_dashboard.scraper_sources import _pending_scan_counts
    import sqlite3
    db = sqlite3.connect(tmp_path / "receipt.db")
    try:
        db.execute("CREATE TABLE pending_scan_coverage(cycle_id TEXT PRIMARY KEY,started_at TEXT,coverage_complete INTEGER,sealed_at TEXT)")
        db.execute("CREATE TABLE pending_scan_receipts(cycle_id TEXT,job_key TEXT,state TEXT,PRIMARY KEY(cycle_id,job_key))")
        start, end = "2026-12-02T10:00:00Z", "2026-12-02T11:00:00Z"
        scans = [{"cycle_id":key,"started_at":start,"completed_at":end} for key in ("CYC-A","CYC-B","CYC-C","CYC-D")]
        db.executemany("INSERT INTO pending_scan_coverage VALUES(?,?,?,?)", [
            ("CYC-A",start,1,end),("CYC-B",start,1,end),("CYC-D",start,1,None)
        ])
        db.executemany("INSERT INTO pending_scan_receipts VALUES(?,?,?)", [
            ("CYC-A","a","confirmed"),("CYC-A","b","excluded"),
            ("CYC-B","c","confirmed"),("CYC-B","d","unsettled")
        ])
        _pending_scan_counts(db,{"recent_scans": scans})
        assert scans[0]["pending_confirmed"] == 1 and scans[0]["pending_coverage"] == "exact"
        assert scans[1]["pending_confirmed"] == 1 and scans[1]["pending_unsettled"] == 1
        assert scans[1]["pending_coverage"] == "lower_bound"
        assert "pending_confirmed" not in scans[2]
        assert scans[3]["pending_coverage"] == "lower_bound"  # no seal => not exact zero
    finally:
        db.close()
