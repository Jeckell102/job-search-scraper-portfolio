"""Individually admitted, observation-only wrapper and infrastructure sources.

Paths are supplied by the dashboard collector. These helpers never initialize a
producer database, start services, contact a model inference endpoint, or return
raw private strings. The caller provides a hard per-source process deadline.
"""

from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
import http.client
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time


MAX_ROWS = 2000
MAX_SQL_VALUE_BYTES = 2 * 1024 * 1024
# The wrapper task store is actively written during ordinary operation. Give
# its read-only snapshot the same two-second bounded source budget used by the
# dashboard collector so short writer-lock intervals do not create a stale
# card, while the outer collector still owns the hard deadline.
SQL_TIMEOUT_SECONDS = 2.0
MAX_RESPONSE_BYTES = 64 * 1024
OLLAMA_TIMEOUT_SECONDS = 0.6
SYSTEMD_TIMEOUT_SECONDS = 1.0

PAUSED_STATES = frozenset({
    "PAUSED", "PAUSED_AUTHORIZATION", "PAUSED_BLOCKED", "PAUSED_BUDGET",
    "PAUSED_ERROR", "PAUSED_FILES_CHANGED", "PAUSED_NO_PROGRESS",
    "PAUSED_RECONCILIATION", "PAUSED_RECOVERY", "PAUSED_TEST_FAILURE",
    "PAUSED_USAGE_ERROR",
})
TASK_STATES = PAUSED_STATES | {
    "RUNNING", "PAUSING", "QUEUED", "LIVE_VALIDATED",
    "AWAITING_LIVE_VALIDATION", "REVIEW_COMPLETE_LIVE_NOT_VALIDATED",
}
ACTIVE_PHASES = frozenset({"baseline", "inspect", "implement", "verify"})
RECEIPT_STATES = frozenset({
    "DISPATCHING", "UNCERTAIN", "COMPLETED", "FAILED", "CANCELLED", "RESPONSE_DROPPED", "OWNER_ABANDONED_UNKNOWN",
})
UNIT_FIELDS = {
    "wrapper-development-host.service": "service_status",
    "wrapper-development-tunnel.service": "tunnel_status",
    "jetson-ollama-tunnel.service": "ollama_tunnel_status",
}
UNIT_STATES = frozenset({"active", "inactive", "failed", "activating", "deactivating"})


def _source(now: datetime, interval: int, data: dict | None = None, *, disabled=False):
    if not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError("Observation time must be timezone-aware")
    if data is None:
        return {
            "sampled_at": None,
            "interval_seconds": interval,
            "status": "unavailable" if disabled else "error",
            "data": {},
        }
    return {
        "sampled_at": now.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "interval_seconds": interval,
        "status": "ok",
        "data": data,
    }


@contextmanager
def _reader(path: Path, *, immutable=False):
    """Open an existing database with a short lock wait and VM deadline.

    The outer collector has an independent hard deadline for OS I/O and
    SQLite work within a single VM instruction.
    """
    query = "?mode=ro&immutable=1" if immutable else "?mode=ro"
    uri = Path(path).resolve(strict=True).as_uri() + query
    deadline = time.monotonic() + SQL_TIMEOUT_SECONDS
    db = sqlite3.connect(uri, uri=True, timeout=0.25, isolation_level=None)
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, MAX_SQL_VALUE_BYTES)
        db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 200)
        yield db
    finally:
        db.close()


def _table(db, name):
    if db.execute("SELECT type FROM sqlite_schema WHERE name=?", (name,)).fetchone() != ("table",):
        raise ValueError("Expected source table")


def _project(db, sql, allowed_states, *, with_phase=False):
    counts = Counter()
    active = []
    for index, row in enumerate(db.execute(sql, (MAX_ROWS + 1,))):
        status = row[0]
        if index >= MAX_ROWS or not isinstance(status, str) or status not in allowed_states:
            raise ValueError("Unsupported state or row budget exceeded")
        counts[status] += 1
        if with_phase and status in ("RUNNING", "PAUSING"):
            phase = row[1]
            active.append((status, phase if isinstance(phase, str) and phase in ACTIVE_PHASES else None))
    return counts, active


def collect_wrapper(db_path: Path, now: datetime):
    """Read retained task counts and optional inference receipt counts.

    A single retained RUNNING/PAUSING row can identify a retained task state,
    never an active operating-system worker. Offline review completion and
    paused test failure are separate from independent live validation.
    """
    try:
        checkpointed = not any(Path(str(db_path) + suffix).exists()
                               for suffix in ("-wal", "-shm"))
        with _reader(db_path, immutable=checkpointed) as db:
            db.execute("BEGIN")
            _table(db, "tasks")
            tasks, active = _project(
                db,
                """SELECT json_extract(state,'$.status'),
                          CASE WHEN json_extract(state,'$.status') IN ('RUNNING','PAUSING')
                               THEN json_extract(state,'$.phase') END
                   FROM tasks LIMIT ?""",
                TASK_STATES,
                with_phase=True,
            )
            data = {
                "created": sum(tasks.values()),
                "task_status": active[0][0] if len(active) == 1 else None,
                "phase": active[0][1] if len(active) == 1 else None,
                "queued": tasks["QUEUED"],
                "live_validated": tasks["LIVE_VALIDATED"],
                "proven_good": tasks["LIVE_VALIDATED"],
                "paused": sum(tasks[state] for state in PAUSED_STATES),
                "paused_blocked": tasks["PAUSED_BLOCKED"],
                "paused_test_failure": tasks["PAUSED_TEST_FAILURE"],
                "awaiting_validation": tasks["AWAITING_LIVE_VALIDATION"],
                "proven_bad": None,
                "blocked": tasks["PAUSED_BLOCKED"],
                "review_complete": tasks["REVIEW_COMPLETE_LIVE_NOT_VALIDATED"],
                "failed_validations": None,
                "inference_completed": None,
                "inference_dispatching": None,
                "inference_uncertain": None,
                "inference_abandoned_unknown": None,
            }
            # Receipt coverage is optional. An absent table, unfamiliar state,
            # timeout, or cap hit does not turn valid task counts into zero.
            try:
                _table(db, "inference_receipts")
                receipts, _ = _project(
                    db, "SELECT status FROM inference_receipts LIMIT ?", RECEIPT_STATES
                )
            except (sqlite3.Error, ValueError):
                pass
            else:
                data.update(
                    inference_completed=receipts["COMPLETED"],
                    inference_dispatching=receipts["DISPATCHING"],
                    inference_uncertain=receipts["UNCERTAIN"],
                    inference_abandoned_unknown=receipts["OWNER_ABANDONED_UNKNOWN"],
                )
    except (OSError, sqlite3.Error, ValueError):
        return _source(now, 60)
    return _source(now, 60, data)


def collect_experience(library_path: Path, now: datetime):
    """Count retained case rows without reading metadata or evidence content."""
    try:
        with _reader(library_path) as db:
            _table(db, "cases")
            count = db.execute(
                "SELECT count(*) FROM (SELECT id FROM cases LIMIT ?)", (MAX_ROWS + 1,)
            ).fetchone()[0]
        if count > MAX_ROWS:
            raise ValueError("Experience row budget exceeded")
    except (OSError, sqlite3.Error, ValueError):
        return _source(now, 300)
    return _source(now, 300, {"experience_cases": count})


def _unit_states(output: str):
    # Only the requested unit names, load state and known ActiveState values
    # leave the subprocess boundary. Unknown or missing units are left null.
    result = {}
    seen = set()
    for block in output.strip().split("\n\n"):
        fields = dict(line.split("=", 1) for line in block.splitlines() if "=" in line)
        unit = fields.get("Id")
        if unit not in UNIT_FIELDS:
            continue
        if unit in seen:
            raise ValueError("Duplicate unit observation")
        seen.add(unit)
        state = fields.get("ActiveState")
        if fields.get("LoadState") == "loaded" and state in UNIT_STATES:
            result[UNIT_FIELDS[unit]] = state
    return result


def collect_wrapper_services(now: datetime):
    """Read fixed user unit states without activation or a producer CLI."""
    runtime_dir = f"/run/user/{os.getuid()}"
    command = [
        "/usr/bin/systemctl", "--user", "show", "--no-pager",
        "--property=Id", "--property=LoadState", "--property=ActiveState",
        "--", *UNIT_FIELDS,
    ]
    # Use the local user manager; no inherited network/proxy or credential
    # settings are required to observe known unit properties.
    environment = {
        "LANG": "C",
        "XDG_RUNTIME_DIR": runtime_dir,
        "DBUS_SESSION_BUS_ADDRESS": f"unix:path={runtime_dir}/bus",
    }
    try:
        result = subprocess.run(
            command,
            env=environment,
            timeout=SYSTEMD_TIMEOUT_SECONDS,
            capture_output=True,
            check=False,
        )
        if result.returncode != 0 or len(result.stdout) > MAX_RESPONSE_BYTES:
            return _source(now, 60)
        states = _unit_states(result.stdout.decode("utf-8"))
    except (OSError, subprocess.SubprocessError, UnicodeError, ValueError):
        return _source(now, 60)
    return _source(now, 60, states or None)


def collect_health(now: datetime, *, probe_ollama: bool = False):
    """Observe only the existing local Ollama model-residency endpoint.

    Successful metadata response establishes the tunnel route and endpoint
    reachability at observation time. Any failure leaves the cause unknown.
    Model residency counts do not measure active inference. No remote hardware
    readings, credentials, custom URL, redirects or other methods are used.
    """
    if not probe_ollama:
        return _source(now, 60, disabled=True)
    connection = None
    try:
        connection = http.client.HTTPConnection(
            "127.0.0.1", 11435, timeout=OLLAMA_TIMEOUT_SECONDS
        )
        connection.request("GET", "/api/ps", headers={"Accept": "application/json"})
        response = connection.getresponse()
        if response.status != 200:
            return _source(now, 60)
        payload = response.read(MAX_RESPONSE_BYTES + 1)
        if len(payload) > MAX_RESPONSE_BYTES:
            return _source(now, 60)
        models = json.loads(payload)["models"]
        if not isinstance(models, list) or len(models) > MAX_ROWS or not all(
            isinstance(model, dict)
            and isinstance(model.get("name"), str)
            and 0 < len(model["name"]) <= 1024
            for model in models
        ):
            return _source(now, 60)
    except (OSError, http.client.HTTPException, ValueError, TypeError, KeyError, RecursionError):
        return _source(now, 60)
    finally:
        if connection is not None:
            connection.close()
    return _source(now, 60, {
        "jetson_status": "reachable",
        "ollama_status": "reachable",
        "loaded_models": len(models),
    })
