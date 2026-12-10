"""Pure normalization of bounded, synthetic aggregate observations.

No source discovery, producer imports or I/O occurs in this module.
The fixture generator supplies only allowlisted aggregate observations.
"""
from datetime import date, datetime, timedelta, timezone
import json
import math
import re

VERSION = 1
SOURCE_DEFAULTS = {
    "companies": ("Companies", 300),
    "cycles": ("Scan cycles", 60),
    "activity": ("Recent activity", 300),
    "wrapper": ("Wrapper agent", 60),
    "repair_queue": ("Collector ordinary repair requests", 60),
    "health": ("System health", 60),
    "job_volume": ("Last saved scraper performance report", 60),
    "pending_dates": ("Last observed spreadsheet baseline · Job History", 900),
    "events": ("Bounded scraper error log tail", 60),
    "wrapper_services": ("Observed wrapper units", 60),
    "experience": ("Retained experience library", 300),
}
CYCLE_STATES = {
    "In Progress", "Complete", "Complete with exceptions", "Awaiting Review",
    "Paused", "Interrupted", "Failed", "Queued", "Retired", "Superseded",
}
UNIT_STATES = {"active", "inactive", "failed", "activating", "deactivating", "unknown",
               "reachable", "unreachable", "running", "idle", "available", "unavailable"}
TASK_STATES = {
    "RUNNING", "PAUSING", "QUEUED", "PAUSED", "PAUSED_BLOCKED",
    "PAUSED_TEST_FAILURE", "AWAITING_LIVE_VALIDATION",
    "REVIEW_COMPLETE_LIVE_NOT_VALIDATED", "LIVE_VALIDATED",
    "FAILED", "COMPLETE", "UNKNOWN", "IDLE",
}
PARTIAL_HOLDS = {
    "missing_source": "Missing saved employer source",
    "missing_checkpoint": "Missing saved scan evidence",
    "access": "Public access restricted",
    "transport": "Connection or service failure",
    "source_changed": "Employer or source changed",
    "manual_hold": "Manual review required",
    "claimed": "Work already claimed",
    "unavailable": "Current employer record unavailable",
    "unconfirmed_request": "Prior request could not be verified",
    "later_cycle": "A later scan needs checking",
}
PARTIAL_QUESTIONS = {
    "inspect_details": "Why did job detail collection stop?",
    "inspect_listing": "Where did listing discovery stop?",
    "inspect_coverage": "Which part of the inventory is missing?",
}
PARTIAL_REQUEST_REASONS = {
    "existing_request": "Previously recorded request",
    "verified_defect": "Verified defect",
}
_PARTIAL_REASONS = PARTIAL_HOLDS.keys() | PARTIAL_QUESTIONS.keys() | PARTIAL_REQUEST_REASONS.keys()
PARTIAL_SCAN_BYTES = 32 * 1024


def checked_partial_scans(scans, counts):
    """Return every distinct employer/scan or mark the detail unavailable."""
    if not isinstance(scans, dict) or len(scans) > 64:
        return None
    reason_totals = {}
    total = 0
    for cycle, groups in scans.items():
        if (not isinstance(cycle, str) or not re.fullmatch(r"CYC-[0-9A-F]{12}", cycle)
                or not isinstance(groups, dict) or not groups or groups.keys() - _PARTIAL_REASONS):
            return None
        seen = set()
        for code, companies in groups.items():
            if not isinstance(companies, list) or not 0 < len(companies) <= 2000:
                return None
            for company in companies:
                if (not isinstance(company, str) or not re.fullmatch(r"COMP-[0-9]{4,12}", company)
                        or company in seen):
                    return None
                seen.add(company)
            reason_totals[code] = reason_totals.get(code, 0) + len(companies)
        total += len(seen)
        if total > 8000:
            return None
    for codes, minima in ((PARTIAL_HOLDS, counts["reasons"]), (PARTIAL_QUESTIONS, counts["questions"])):
        for code in codes:
            listed, cases = reason_totals.get(code, 0), minima.get(code, 0)
            if listed < cases or bool(listed) != bool(cases):
                return None
    requests = sum(reason_totals.get(code, 0) for code in PARTIAL_REQUEST_REASONS)
    if (requests < counts["request_cases"] or bool(requests) != bool(counts["request_cases"])
            or total != counts["occurrences"]
            or len(json.dumps(scans, separators=(",", ":"))) > PARTIAL_SCAN_BYTES):
        return None
    return scans
PHASES = {"engineering", "validation", "qualification", "review", "idle",
          "offline", "live", "unknown", "baseline", "inspect", "implement", "verify"}
EVENT_TYPES = {"cycle_completed", "cycle_started", "scrape_error", "partial_scan",
               "source_unavailable", "publication_pending", "validation_completed"}


def _utc(value):
    if not isinstance(value, str) or len(value) > 40 or "T" not in value:
        raise ValueError("Expected ISO UTC timestamp")
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.tzinfo is None or stamp.utcoffset().total_seconds() != 0:
        raise ValueError("Timestamp must identify UTC")
    return stamp.astimezone(timezone.utc)


def _iso(stamp):
    return stamp.isoformat().replace("+00:00", "Z")


def _time(value, latest):
    stamp = _utc(value)
    if stamp > latest:
        raise ValueError("Timestamp is newer than source observation")
    return _iso(stamp)


def _integer(value):
    if type(value) is not int or not 0 <= value <= 1_000_000_000:
        raise ValueError("Expected bounded count")
    return value


def _number(value, minimum, maximum):
    if type(value) not in (int, float) or not minimum <= value <= maximum:
        raise ValueError("Expected bounded metric")
    if not math.isfinite(value):
        raise ValueError("Expected finite metric")
    return value


def _enum(value, choices):
    if not isinstance(value, str) or value not in choices:
        raise ValueError("Unknown enum")
    return value


def _cycle_id(value):
    if not isinstance(value, str) or re.fullmatch(r"CYC-[A-Za-z0-9]{1,32}", value) is None:
        raise ValueError("Unknown cycle identity")
    return value


def _optional(data, key, validate):
    value = data.get(key)
    return None if value is None else validate(value)


def _companies(data, sampled):
    return {
        "monitored_count": _integer(data["monitored_count"]),
        "last_successful_scan": _optional(data, "last_successful_scan", lambda v: _time(v, sampled)),
    }


def _cycles(data, sampled):
    result = {"cycle_id": _cycle_id(data["cycle_id"]),
              "cycle_status": _enum(data["cycle_status"], CYCLE_STATES)}
    for key in ("scope", "complete", "partial", "exceptions", "remaining"):
        result[key] = _integer(data[key])
    if sum(result[key] for key in ("complete", "partial", "exceptions", "remaining")) != result["scope"]:
        raise ValueError("Cycle outcomes disagree with scope")
    result["started_at"] = _optional(data, "started_at", lambda v: _time(v, sampled))
    result["last_checkpoint_at"] = _time(data["last_checkpoint_at"], sampled)
    if result["started_at"] is not None and _utc(result["started_at"]) > _utc(result["last_checkpoint_at"]):
        raise ValueError("Start newer than checkpoint")
    for key in ("completed_at", "last_clean_cycle_at"):
        result[key] = _optional(data, key, lambda v: _time(v, sampled))
    if result["completed_at"] is not None and _utc(result["completed_at"]) > _utc(result["last_checkpoint_at"]):
        raise ValueError("Completion newer than checkpoint")
    if result["cycle_status"] in ("Complete", "Complete with exceptions"):
        if result["remaining"] or result["completed_at"] is None:
            raise ValueError("Conflicting terminal state")
    if result["cycle_status"] == "Complete" and (result["exceptions"] or result["partial"]):
        raise ValueError("Conflicting clean completion")
    result["scraper_status"] = _optional(
        data, "scraper_status",
        lambda value: _enum(value, {"running", "idle", "paused", "degraded", "unknown"}),
    )
    for key in ("active_cycles", "exact_active_workers", "exact_waiting_queue"):
        result[key] = _optional(data, key, _integer)
    runs = data.get("recent_runs", [])
    if not isinstance(runs, list) or len(runs) > 5:
        raise ValueError("Too many recent cycle runs")
    canonical_runs = []
    identities = set()
    for run in runs:
        if not isinstance(run, dict):
            raise ValueError("Invalid recent cycle run")
        identity = _cycle_id(run["cycle_id"])
        started = _time(run["started_at"], sampled)
        completed = _time(run["completed_at"], sampled)
        if identity in identities or _utc(started) > _utc(completed):
            raise ValueError("Invalid recent cycle run identity or time")
        identities.add(identity)
        counts = {key: _integer(run[key]) for key in (
            "scope", "complete", "partial", "exceptions", "remaining")}
        if sum(counts[key] for key in ("complete", "partial", "exceptions", "remaining")) != counts["scope"]:
            raise ValueError("Recent cycle run outcomes disagree with scope")
        canonical_runs.append({"cycle_id": identity, "started_at": started,
                               "completed_at": completed,
                               "cycle_status": _enum(run["cycle_status"],
                                                      {"Complete", "Complete with exceptions"}),
                               **counts})
    canonical_runs.sort(key=lambda item: (_utc(item["completed_at"]), item["cycle_id"]), reverse=True)
    result["recent_runs"] = canonical_runs
    return result


def _activity(data, sampled):
    history = data.get("history", [])
    events = data.get("events", [])
    if not isinstance(history, list) or len(history) > 24:
        raise ValueError("Too many history buckets")
    if not isinstance(events, list) or len(events) > 30:
        raise ValueError("Too many events")
    canonical_history = []
    seen = set()
    current_hour = sampled.replace(minute=0, second=0, microsecond=0)
    first_hour = current_hour - timedelta(hours=23)
    for item in history:
        if not isinstance(item, dict):
            raise ValueError("Invalid history bucket")
        hour = _time(item["hour"], sampled)
        stamp = _utc(hour)
        if stamp.minute or stamp.second or stamp.microsecond or hour in seen:
            raise ValueError("Expected unique UTC hourly bucket")
        if stamp < first_hour:
            raise ValueError("Bucket outside the observed 24-hour window")
        seen.add(hour)
        counts = {key: _integer(item[key]) for key in ("complete", "partial", "exceptions", "cycles")}
        if counts["cycles"] == 0 and any(counts[key] for key in ("complete", "partial", "exceptions")):
            raise ValueError("Outcome count without a completed cycle")
        canonical_history.append({"hour": hour, **counts})
    coverage = _enum(data.get("coverage", "incomplete"), {"complete", "incomplete"})
    # Complete coverage is only meaningful with 24 explicit consecutive UTC buckets.
    # A missing bucket is never filled with a synthetic observed zero.
    canonical_history.sort(key=lambda item: item["hour"])
    if coverage == "complete":
        stamps = [_utc(item["hour"]) for item in canonical_history]
        if (len(stamps) != 24 or stamps[-1] != current_hour
                or any((b - a).total_seconds() != 3600 for a, b in zip(stamps, stamps[1:]))):
            coverage = "incomplete"
    canonical_events = []
    for item in events:
        if not isinstance(item, dict):
            raise ValueError("Invalid event")
        canonical_events.append({"at": _time(item["at"], sampled),
                                 "type": _enum(item["type"], EVENT_TYPES)})
    canonical_events.sort(key=lambda item: item["at"], reverse=True)
    scans = data.get("recent_scans", [])
    if not isinstance(scans, list) or len(scans) > 6:
        raise ValueError("Too many recent scans")
    canonical_scans = []
    identities = set()
    for scan in scans:
        if not isinstance(scan, dict):
            raise ValueError("Invalid scan")
        identity = _cycle_id(scan["cycle_id"])
        started = _time(scan["started_at"], sampled)
        completed = _time(scan["completed_at"], sampled)
        if identity in identities or _utc(started) > _utc(completed):
            raise ValueError("Invalid cycle identity or time")
        identities.add(identity)
        entry = {"cycle_id": identity, "started_at": started, "completed_at": completed,
                 "cycle_status": _enum(scan["cycle_status"], {"Complete", "Complete with exceptions"})}
        if scan.get("pending_coverage") in {"exact", "lower_bound"}:
            confirmed = _integer(scan["pending_confirmed"])
            unsettled = _integer(scan["pending_unsettled"])
            if confirmed + unsettled > 5000 or (scan["pending_coverage"] == "exact" and unsettled):
                raise ValueError("Contradictory Pending receipt counts")
            entry.update(pending_confirmed=confirmed, pending_unsettled=unsettled,
                         pending_coverage=scan["pending_coverage"])
        canonical_scans.append(entry)
    canonical_scans.sort(key=lambda item: (item["completed_at"], item["cycle_id"]), reverse=True)
    return {"history": canonical_history, "coverage": coverage, "events": canonical_events,
            "recent_scans": canonical_scans}


def _wrapper(data, _sampled):
    result = {
        key: _optional(data, key, lambda v: _enum(v, UNIT_STATES))
        for key in ("service_status", "tunnel_status")
    }
    result["task_status"] = _optional(data, "task_status", lambda v: _enum(v, TASK_STATES))
    result["phase"] = _optional(data, "phase", lambda v: _enum(v, PHASES))
    for key in ("created", "queued", "live_validated", "proven_good", "proven_bad", "blocked",
                "paused", "awaiting_validation",
                "failed_validations", "experience_cases", "inference_completed", "review_complete",
                "paused_blocked", "paused_test_failure", "inference_dispatching", "inference_uncertain", "inference_abandoned_unknown"):
        result[key] = _optional(data, key, _integer)
    if all(value is None for value in result.values()):
        raise ValueError("No measured wrapper values")
    return result


def _repair_queue(data, _sampled):
    keys = ("total", "waiting", "selected", "blocked", "other_holds",
            "awaiting_validation", "validated")
    result = {key: _integer(data[key]) for key in keys}
    if result["total"] != sum(result[key] for key in keys[1:]):
        raise ValueError("Inconsistent repair request counts")
    for key in ("task_queued", "task_active", "task_blocked", "task_other_holds",
                "task_awaiting_validation"):
        result[key] = _integer(data[key])
    if data.get("validation_dispositions") is not None:
        dispositions = data["validation_dispositions"]
        keys = {"eligible", "historical_special_cycle", "superseded", "operator_stopped", "other_hold"}
        if not isinstance(dispositions, dict) or set(dispositions) != keys:
            raise ValueError("Unknown validation disposition")
        result["validation_dispositions"] = {key: _integer(dispositions[key]) for key in keys}
        if sum(result["validation_dispositions"].values()) != result["task_awaiting_validation"]:
            raise ValueError("Inconsistent validation disposition counts")
    if data.get("partials") is not None:
        result["partials"] = _partial_cases(data["partials"])
    elif data.get("partial_preview") is not None:
        result["partial_preview"] = _partial_cases(data["partial_preview"])
    return result


def _partial_cases(data):
    keys = ("cases", "occurrences", "with_evidence", "request_cases",
            "investigations", "holds", "requests", "current_requests", "shared_requests")
    result = {key: _integer(data[key]) for key in keys}
    for key, total, labels in (("reasons", "holds", PARTIAL_HOLDS),
                               ("questions", "investigations", PARTIAL_QUESTIONS)):
        counts = data[key]
        if not isinstance(counts, dict) or not counts.keys() <= labels.keys():
            raise ValueError("Unknown partial intake label")
        result[key] = {code: _integer(number) for code, number in counts.items()}
        if sum(result[key].values()) != result[total]:
            raise ValueError("Inconsistent partial intake classifications")
    if (result["cases"] != sum(result[k] for k in ("request_cases", "investigations", "holds"))
            or result["shared_requests"] > result["requests"]
            or result["current_requests"] > min(result["request_cases"], result["requests"])
            or result["requests"] > result["cases"]
            or result["with_evidence"] > result["occurrences"]):
        raise ValueError("Inconsistent partial intake totals")
    result["scans"] = checked_partial_scans(data.get("scans"), result)
    return result


def _health(data, _sampled):
    result = {
        key: _optional(data, key, lambda v: _enum(v, UNIT_STATES))
        for key in ("mulelab_status", "jetson_status", "ollama_status")
    }
    for key in ("loaded_models", "inference_activity"):
        result[key] = _optional(data, key, _integer)
    for key in ("gpu_percent", "memory_percent", "storage_percent"):
        result[key] = _optional(data, key, lambda v: _number(v, 0, 100))
    result["temperature_c"] = _optional(data, "temperature_c", lambda v: _number(v, -50, 150))
    if all(value is None for value in result.values()):
        raise ValueError("No measured health values")
    return result


def _events(data, sampled):
    return {"events": _activity({"events": data["events"]}, sampled)["events"]}


def _wrapper_services(data, _sampled):
    result = {key: _optional(data, key, lambda v: _enum(v, UNIT_STATES))
              for key in ("service_status", "tunnel_status", "ollama_tunnel_status")}
    if all(value is None for value in result.values()):
        raise ValueError("No observed services")
    return result


def _experience(data, _sampled):
    return {"experience_cases": _integer(data["experience_cases"])}


def _pending_dates(data, sampled):
    rows = _integer(data["rows_observed"])
    if not 0 < rows <= 2000:
        raise ValueError("Invalid pending row budget")
    dates = data["dates"]
    if not isinstance(dates, list) or len(dates) > 6:
        raise ValueError("Too many pending dates")
    result = []
    seen = set()
    for item in dates:
        day = item["date"]
        if not isinstance(day, str) or len(day) != 10 or date.fromisoformat(day).isoformat() != day:
            raise ValueError("Invalid first seen date")
        if date.fromisoformat(day) > sampled.date() or day in seen:
            raise ValueError("Duplicate or future first seen date")
        seen.add(day)
        result.append({"date": day, "pending": _integer(item["pending"])})
    if sum(item["pending"] for item in result) > rows:
        raise ValueError("Pending counts exceed sample")
    return {"rows_observed": rows, "coverage": _enum(data["coverage"], {"complete", "bounded_tail"}),
            "dates": sorted(result, key=lambda item: item["date"], reverse=True)}


def _job_volume(data, sampled):
    return {
        "locally_processed_jobs": _integer(data["locally_processed_jobs"]),
        "report_at": _time(data["report_at"], sampled),
    }


_VALIDATORS = {
    "job_volume": _job_volume,
    "pending_dates": _pending_dates,
    "events": _events, "wrapper_services": _wrapper_services, "experience": _experience,
    "companies": _companies, "cycles": _cycles, "activity": _activity,
    "wrapper": _wrapper, "repair_queue": _repair_queue, "health": _health,
}


def _normalized_source(key, source, now):
    label, interval = SOURCE_DEFAULTS[key]
    result = {"label": label, "status": "unavailable", "sampled_at": None,
              "interval_seconds": interval, "data": {}}
    try:
        if not isinstance(source, dict):
            return result
        raw_status = source.get("status")
        if raw_status not in ("ok", "error"):
            return result
        if type(source.get("interval_seconds")) is not int or source["interval_seconds"] != interval:
            return result
        sampled = _utc(source.get("sampled_at"))
        if sampled > now:
            return result
        data = source.get("data")
        if not isinstance(data, dict):
            return result
        clean = _VALIDATORS[key](data, sampled)
        status = "stale" if raw_status == "error" or (now - sampled).total_seconds() > 2 * interval else "fresh"
        result.update(status=status, sampled_at=_iso(sampled), data=clean)
    except (ValueError, TypeError, KeyError, OverflowError, AttributeError):
        # Never include invalid input or arbitrary exception text in the view.
        pass
    return result


def normalize(raw, now=None):
    """Return a deterministic, allowlisted dashboard view for a fixture snapshot.

    Error observations may provide the last successful data *and its original*
    sampled_at. They are always marked stale. Missing, invalid, future or
    unsupported observations are unavailable. Cached data is never re-dated.
    """
    if now is None:
        now = datetime.now(timezone.utc)
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be a timezone-aware datetime")
    now = now.astimezone(timezone.utc)
    sources = {}
    if isinstance(raw, dict) and type(raw.get("version")) is int and raw["version"] == VERSION:
        if isinstance(raw.get("sources"), dict):
            sources = raw["sources"]
    return {"version": VERSION, "generated_at": _iso(now),
            "sources": {key: _normalized_source(key, sources.get(key), now)
                        for key in SOURCE_DEFAULTS}}
