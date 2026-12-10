"""Fixed, bounded read-only scraper observations for the static dashboard.

Only local summary fields leave the SQLite query. These observations establish
neither process ownership nor remote publication, and old terminal summaries
cannot establish complete historical coverage.
"""
from collections import defaultdict
from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time

from .contract import CYCLE_STATES

ROW_LIMIT = 2000
BYTE_LIMIT = 64 * 1024
SQLITE_LENGTH_LIMIT = 256 * 1024
SUMMARY_SECONDS = 300
CYCLE_SECONDS = 60
FILE_SECONDS = 60
BUSY_MS = 100
READ_SECONDS = 2
COMPANY_FIELDS = ("Company Status", "Last Successful Scan")
CYCLE_FIELDS = (
    "Cycle ID", "Cycle Status", "Started At", "Completed At",
    "Last Checkpoint At", "Companies in Scope", "Companies Complete",
    "Companies Partial", "Companies Blocked", "Companies Remaining",
)
_TERMINAL = {"Complete", "Complete with exceptions"}
_COUNT_FIELDS = ("scope", "complete", "partial", "exceptions", "remaining")
_EXCLUDED = {"pause", "paused", "remove"}


def _now(value):
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("An aware observation clock is required")
    return value.astimezone(timezone.utc)


def _stamp(value):
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _timestamp(value, now):
    if not isinstance(value, str) or len(value) > 40 or "T" not in value:
        raise ValueError("Invalid timestamp")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset().total_seconds() != 0 or parsed > now:
        raise ValueError("Invalid UTC observation timestamp")
    return parsed.astimezone(timezone.utc)


def _optional_time(value, now):
    return None if value is None or value == "" else _timestamp(value, now)


def _count(value):
    # Persisted worksheet summaries can contain either integers or digit strings.
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,10}", value):
        value = int(value)
    if type(value) is not int or not 0 <= value <= 1_000_000_000:
        raise ValueError("Invalid count")
    return value


def _observation(data, now, interval):
    return {"status": "ok", "sampled_at": _stamp(now),
            "interval_seconds": interval, "data": data}


def _unavailable(interval):
    return {"status": "unavailable", "sampled_at": None,
            "interval_seconds": interval, "data": {}}


@contextmanager
def _summary_connection(path):
    """Close each bounded read connection immediately; never create or migrate."""
    path = Path(path).absolute()
    if not stat.S_ISREG(path.stat(follow_symlinks=False).st_mode):
        raise OSError("Summary input is not a regular file")
    deadline = time.monotonic() + READ_SECONDS
    connection = sqlite3.connect(
        path.as_uri() + "?mode=ro", uri=True, isolation_level=None,
        timeout=BUSY_MS / 1000,
    )
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("PRAGMA trusted_schema=OFF")
        if not hasattr(connection, "setlimit"):
            raise ValueError("SQLite binding lacks the required length guard")
        connection.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, SQLITE_LENGTH_LIMIT)
        connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
        if connection.execute(
            "SELECT type FROM sqlite_schema WHERE name='records'"
        ).fetchone() != ("table",):
            raise ValueError("Summary records table absent")
        yield connection, deadline
    finally:
        connection.close()


def _projection(connection, deadline, tab, fields):
    # Fields and tab names come only from the fixed call sites below.
    # SQLite converts JSON booleans to integers and nested structures to text;
    # preserve a distinguishable invalid type instead of accepting those values.
    scalar = (
        "CASE json_type(data, ?) WHEN 'true' THEN X'00' "
        "WHEN 'false' THEN X'00' WHEN 'array' THEN X'00' "
        "WHEN 'object' THEN X'00' ELSE json_extract(data, ?) END"
    )
    expressions = ", ".join(scalar for _ in fields)
    query = (
        "SELECT CASE WHEN json_type(data)='object' THEN row_id END, "
        f"{expressions} FROM records WHERE tab=? LIMIT ?"
    )
    values = tuple(f'$."{field}"' for field in fields for _ in range(2)) + (tab, ROW_LIMIT + 1)
    plan = connection.execute("EXPLAIN QUERY PLAN " + query, values).fetchall()
    if (
        len(plan) != 1
        or not plan[0][3].startswith("SEARCH records USING ")
        or "INDEX" not in plan[0][3]
        or "(tab=?)" not in plan[0][3]
    ):
        raise ValueError("No bounded tab index")
    seen = set()
    with_cursor = connection.execute(query, values)
    try:
        for row_id, *row in with_cursor:
            if time.monotonic() >= deadline:
                raise TimeoutError("Summary deadline")
            if len(seen) >= ROW_LIMIT:
                raise ValueError("Summary row budget reached")
            if type(row_id) is not int or row_id <= 0 or row_id in seen:
                raise ValueError("Invalid summary row identity")
            seen.add(row_id)
            # Malformed/oversized projected values fail before aggregation.
            if any(isinstance(value, str) and len(value) > 128 for value in row):
                raise ValueError("Oversized projected summary field")
            yield row
        if not seen:
            raise ValueError("No summary rows")
    finally:
        with_cursor.close()


def _companies(rows, now):
    count = 0
    latest = None
    timestamp_incomplete = False
    for status, success in rows:
        # Engine.start_cycle excludes these statuses; blank/missing status is
        # eligible and blank company identity may be newly added intake.
        if status is not None and not isinstance(status, str):
            raise ValueError("Invalid company status")
        if (status or "").strip().casefold() in _EXCLUDED:
            continue
        count += 1
        try:
            stamp = _optional_time(success, now)
        except ValueError:
            timestamp_incomplete = True
            continue
        if stamp is not None and (latest is None or stamp > latest):
            latest = stamp
    return {
        "monitored_count": count,
        "last_successful_scan": None if timestamp_incomplete or latest is None else _stamp(latest),
    }


def _cycles(rows, now):
    cycles = {}
    latest_clean = None
    for identity, status, started, completed, checkpoint, *counts in rows:
        if (
            not isinstance(identity, str)
            or not re.fullmatch(r"CYC-[A-Za-z0-9]{1,32}", identity)
            or identity in cycles
        ):
            raise ValueError("Invalid or duplicate cycle identity")
        if not isinstance(status, str) or status not in CYCLE_STATES:
            raise ValueError("Invalid cycle status")
        start = _timestamp(started, now)
        checkpoint = _timestamp(checkpoint, now)
        completion = _optional_time(completed, now)
        if checkpoint < start or (completion is not None and not start <= completion <= checkpoint):
            raise ValueError("Invalid cycle timestamp ordering")
        parsed = dict(zip(_COUNT_FIELDS, map(_count, counts)))
        if parsed["scope"] != sum(parsed[key] for key in _COUNT_FIELDS[1:]):
            raise ValueError("Invalid grouped outcome sum")
        if status in _TERMINAL and (completion is None or parsed["remaining"]):
            raise ValueError("Incomplete terminal summary")
        if status == "Complete" and (parsed["partial"] or parsed["exceptions"]):
            raise ValueError("Invalid clean cycle")
        if status not in _TERMINAL and completion is not None:
            # A reopened cycle must have an empty completion in the local mirror.
            # A retained old completion cannot count toward a terminal cohort.
            completion = None
        cycles[identity] = (checkpoint, {
            "cycle_id": identity, "cycle_status": status,
            "started_at": _stamp(start),
            **parsed, "last_checkpoint_at": _stamp(checkpoint),
            "completed_at": _stamp(completion) if completion is not None else None,
        })
        if status == "Complete" and (latest_clean is None or completion > latest_clean):
            latest_clean = completion

    # A latest observation is ordered by checkpoint timestamp, not row_id.
    # Tied checkpoints on different identities cannot prove a unique latest cycle.
    latest_checkpoint, latest = max(cycles.values(), key=lambda item: item[0])
    if sum(checkpoint == latest_checkpoint for checkpoint, _ in cycles.values()) != 1:
        raise ValueError("Ambiguous latest cycle")
    latest = {
        **latest, "last_clean_cycle_at": _stamp(latest_clean) if latest_clean is not None else None,
        "scraper_status": None, "active_cycles": None,
    }
    latest_runs = sorted(
        (cycle for _, cycle in cycles.values() if cycle["cycle_status"] in _TERMINAL),
        key=lambda cycle: (cycle["completed_at"], cycle["cycle_id"]), reverse=True
    )[:5]
    latest["recent_runs"] = [{key: cycle[key] for key in (
        "cycle_id", "started_at", "completed_at", "cycle_status", "scope",
        "complete", "partial", "exceptions", "remaining")}
        for cycle in latest_runs]

    # Observed cohorts only. Retention, retries, retirement/supersession, and
    # missing hours do not establish a complete per-attempt activity window.
    buckets = defaultdict(lambda: {"complete": 0, "partial": 0, "exceptions": 0, "cycles": 0})
    current_hour = now.replace(minute=0, second=0, microsecond=0)
    first_hour = current_hour - timedelta(hours=23)
    for _, cycle in cycles.values():
        if cycle["cycle_status"] not in _TERMINAL:
            continue
        completed = _timestamp(cycle["completed_at"], now)
        hour = completed.replace(minute=0, second=0, microsecond=0)
        if hour < first_hour:
            continue
        bucket = buckets[hour]
        for key in ("complete", "partial", "exceptions"):
            bucket[key] = _count(bucket[key] + cycle[key])
        bucket["cycles"] += 1
    history = [{"hour": _stamp(hour), **buckets[hour]} for hour in sorted(buckets)]
    recent = sorted(
        (cycle for _, cycle in cycles.values() if cycle["cycle_status"] in _TERMINAL),
        key=lambda cycle: (cycle["completed_at"], cycle["cycle_id"]), reverse=True
    )[:6]
    scans = [{key: cycle[key] for key in ("cycle_id", "started_at", "completed_at", "cycle_status")}
             for cycle in recent]
    return latest, {"history": history, "coverage": "incomplete", "events": [], "recent_scans": scans}


PENDING_RECEIPT_LIMIT = 5000


def _pending_scan_counts(connection, activity):
    """Enrich only the six already-selected cycles from the tiny receipt index.

    Historical cycles have no coverage record. Unsealed or unsettled coverage
    yields a confirmed lower bound rather than an exact zero.
    """
    names = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_schema WHERE type='table' "
        "AND name IN ('pending_scan_coverage','pending_scan_receipts')")}
    if names != {"pending_scan_coverage", "pending_scan_receipts"}:
        return
    for scan in activity.get("recent_scans", []):
        try:
            coverage = connection.execute(
                "SELECT started_at,coverage_complete,sealed_at FROM pending_scan_coverage "
                "WHERE cycle_id=?", (scan["cycle_id"],)).fetchone()
            if not coverage:
                continue
            started, complete, sealed = coverage
            if _utc_equivalent(started, scan["started_at"]) is False:
                continue
            sql = ("SELECT state, count(*) FROM (SELECT state FROM pending_scan_receipts "
                   "WHERE cycle_id=? LIMIT ?) GROUP BY state")
            params = (scan["cycle_id"], PENDING_RECEIPT_LIMIT + 1)
            plan = connection.execute("EXPLAIN QUERY PLAN " + sql, params).fetchall()
            if not any("SEARCH pending_scan_receipts USING " in row[3]
                       and "(cycle_id=?)" in row[3] for row in plan):
                continue
            rows = connection.execute(sql, params).fetchall()
            counts = dict(rows)
            if set(counts) - {"confirmed", "excluded", "unsettled"}:
                continue
            total = sum(counts.values())
            if total > PENDING_RECEIPT_LIMIT:
                continue
            confirmed = counts.get("confirmed", 0)
            unsettled = counts.get("unsettled", 0)
            exact = complete == 1 and _utc_equivalent(sealed, scan["completed_at"]) and unsettled == 0
            scan.update(pending_confirmed=confirmed, pending_unsettled=unsettled,
                        pending_coverage="exact" if exact else "lower_bound")
        except (sqlite3.Error, ValueError, TypeError, OverflowError):
            # A measurement source is optional; it cannot suppress cycle summaries.
            continue


def _utc_equivalent(a, b):
    try:
        first = datetime.fromisoformat(a.replace("Z", "+00:00"))
        second = datetime.fromisoformat(b.replace("Z", "+00:00"))
        return first.utcoffset() is not None and second.utcoffset() is not None and first == second
    except (AttributeError, ValueError, TypeError):
        return False


def collect_summaries(db_path, now):
    """Return raw normalization envelopes; independent errors remain unavailable.

    The caller owns the source cadence, stale cache and external hard
    process deadline for blocking OS I/O. No raw data or error text is returned.
    """
    now = _now(now)
    result = {name: _unavailable(SUMMARY_SECONDS) for name in ("companies", "activity")}
    result["cycles"] = _unavailable(CYCLE_SECONDS)
    try:
        with _summary_connection(db_path) as (connection, deadline):
            try:
                with closing(_projection(connection, deadline, "Companies", COMPANY_FIELDS)) as rows:
                    result["companies"] = _observation(_companies(rows, now), now, SUMMARY_SECONDS)
            except (sqlite3.Error, ValueError, OverflowError, OSError):
                pass
            try:
                with closing(_projection(connection, deadline, "Scan Cycles", CYCLE_FIELDS)) as rows:
                    cycle, activity = _cycles(rows, now)
                result["cycles"] = _observation(cycle, now, CYCLE_SECONDS)
                try:
                    _pending_scan_counts(connection, activity)
                except (sqlite3.Error, ValueError, TypeError):
                    pass
                result["activity"] = _observation(activity, now, SUMMARY_SECONDS)
            except (sqlite3.Error, ValueError, OverflowError, OSError):
                pass
    except (sqlite3.Error, ValueError, OverflowError, OSError):
        pass
    return result


@contextmanager
def _regular_file(path):
    fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NONBLOCK | os.O_NOFOLLOW)
    try:
        with os.fdopen(fd, "rb") as stream:
            fd = None
            initial = os.fstat(stream.fileno())
            if not stat.S_ISREG(initial.st_mode):
                raise OSError("Input is not a regular file")
            yield stream, initial
    finally:
        if fd is not None:
            os.close(fd)


def collect_job_volume(report_path, now):
    """Read just the saved processed-entries counter and file mtime."""
    now = _now(now)
    try:
        with _regular_file(report_path) as (stream, initial):
            if initial.st_size > BYTE_LIMIT:
                raise ValueError("Run report exceeds input budget")
            raw = stream.read(BYTE_LIMIT + 1)
            final = os.fstat(stream.fileno())
            if (initial.st_size, initial.st_mtime_ns, initial.st_ctime_ns) != (
                final.st_size, final.st_mtime_ns, final.st_ctime_ns
            ) or len(raw) != initial.st_size:
                raise ValueError("Run report changed during read")
            report = json.loads(raw)
            if not isinstance(report, dict):
                raise ValueError("Invalid run report")
            jobs = _count(report["locally_processed_jobs"])
            report_at = datetime.fromtimestamp(initial.st_mtime, timezone.utc)
            if report_at > now:
                raise ValueError("Report mtime is in the future")
            return _observation(
                {"locally_processed_jobs": jobs, "report_at": _stamp(report_at)},
                now, FILE_SECONDS,
            )
    except (OSError, ValueError, KeyError, OverflowError, RecursionError):
        return _unavailable(FILE_SECONDS)


def collect_events(log_path, now):
    """Return up to 30 typed recent error events from at most 64 KiB.

    Missing or unusable inputs raise a fixed-domain exception for the caller's
    unavailable/backoff handling. A partial first/last record is never parsed.
    No company, exception text, URLs, context, or identifiers leave this reader.
    """
    now = _now(now)
    with _regular_file(log_path) as (stream, initial):
        offset = max(0, initial.st_size - BYTE_LIMIT)
        stream.seek(offset)
        payload = stream.read(initial.st_size - offset)
        if len(payload) != initial.st_size - offset:
            raise OSError("Log changed during read")
    if not payload:
        return []
    if offset:
        # As a strict bounded tail, discard the first potentially partial record.
        payload = payload.partition(b"\n")[2]
    lines = payload.split(b"\n")[:-1]  # Exclude a possible torn final record.
    events = []
    for line in reversed(lines):
        if len(events) >= 30:
            break
        if not line:
            continue
        try:
            entry = json.loads(line)
            if not isinstance(entry, dict) or not isinstance(entry.get("error_type"), str):
                continue
            stamp = _timestamp(entry.get("at"), now)
        except (ValueError, UnicodeError, TypeError, RecursionError):
            continue
        events.append({"at": _stamp(stamp), "type": "scrape_error"})
    if not events:
        raise ValueError("No usable complete log records")
    events.sort(key=lambda event: event["at"], reverse=True)
    return events


PENDING_SECONDS = 900


def collect_pending_dates(db_path, now):
    """Count literal Pending rows in the last 2,000 confirmed mirror row IDs.

    First Seen is a calendar date in Job History, not a scan identity. It has
    no time-of-day component, so the dashboard preserves the source date
    rather than shifting it across timezone boundaries.
    A cap hit is an explicitly incomplete observation. Do not scan all history.
    """
    now = _now(now)
    try:
        with _summary_connection(db_path) as (connection, deadline):
            if connection.execute(
                "SELECT type FROM sqlite_schema WHERE name='baseline'"
            ).fetchone() != ("table",):
                raise ValueError("No published baseline")
            sql = (
                "SELECT row_id, json_extract(data, ?), json_extract(data, ?) "
                "FROM baseline WHERE tab=? ORDER BY row_id DESC LIMIT ?"
            )
            params = ('$."First Seen"', '$."Added to Opportunities?"', "Job History", ROW_LIMIT + 1)
            plan = connection.execute("EXPLAIN QUERY PLAN " + sql, params).fetchall()
            if (len(plan) != 1 or not plan[0][3].startswith("SEARCH baseline USING ")
                    or "INDEX" not in plan[0][3] or "(tab=?)" not in plan[0][3]):
                raise ValueError("Missing bounded baseline index")
            counts = {}
            seen = set()
            complete = True
            with closing(connection.execute(sql, params)) as rows:
                for row_id, first_seen, status in rows:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("Pending observation deadline")
                    if len(seen) == ROW_LIMIT:
                        complete = False
                        break
                    if type(row_id) is not int or row_id <= 0 or row_id in seen:
                        raise ValueError("Invalid row identity")
                    seen.add(row_id)
                    if not isinstance(status, str) or status.strip().casefold() != "pending":
                        continue
                    if not isinstance(first_seen, str) or len(first_seen) != 10:
                        complete = False
                        continue
                    try:
                        day = date.fromisoformat(first_seen)
                    except ValueError:
                        complete = False
                        continue
                    if day.isoformat() != first_seen or day > now.date():
                        complete = False
                        continue
                    counts[first_seen] = counts.get(first_seen, 0) + 1
            if not seen:
                return _unavailable(PENDING_SECONDS)
            dates = [{"date": day, "pending": counts[day]} for day in sorted(counts, reverse=True)[:6]]
            return _observation({"dates": dates, "rows_observed": len(seen),
                                 "coverage": "complete" if complete else "bounded_tail"},
                                now, PENDING_SECONDS)
    except (OSError, sqlite3.Error, ValueError, OverflowError, TypeError):
        return _unavailable(PENDING_SECONDS)
