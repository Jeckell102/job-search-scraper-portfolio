"""Scheduled intake of saved partials under a distinct owner approval."""

from hashlib import sha256
from pathlib import Path
import os
import re
from time import monotonic

from .company_repair_checkpoint import SCHEMA as CHECKPOINT_SCHEMA
from .company_repair_ordinary_observer import (
    MAX_CYCLES, SPECIAL, TERMINAL, Hold, _cursor, _private_file, _private_lock,
    _put, digest, need, pin, private_root, runtime_ok, stamp, strict_json,
)
from .company_repair_parallel import (
    SavedPartialReader, _run_saved_partial_pass_locked, ordinary_saved_partial_cycle,
)
from .retained_cycle_retirement_control import assert_cycle_not_retired
from .scan_request import superseded_cycle_ids


APPROVAL_SCHEMA = "company-repair-saved-partial-observer-v2"
CURSOR_STATE = "SAVED_PARTIAL_SCHEDULE"
ACTIVE = {"In Progress", "Awaiting Review"}
_CYCLE = re.compile(r"CYC-[0-9A-F]{12}")
_MAX_HEADER_BYTES = 4096
_SQL_DEADLINE_SECONDS = 2


def read_saved_partial_approval(path, expected_sha256, *, project, root):
    raw = _private_file(Path(path), max_bytes=4096)
    need(pin(expected_sha256) and sha256(raw).hexdigest() == expected_sha256,
         "SAVED_PARTIAL_APPROVAL_PIN_CHANGED")
    approval = strict_json(raw)
    need(
        set(approval) == {"schema", "approval_ref", "checkpoint_schema", "project", "private_root",
                          "starts_at_or_after", "diagnostics_enabled", "diagnostic_limit"}
        and approval["schema"] == APPROVAL_SCHEMA
        and approval["checkpoint_schema"] == CHECKPOINT_SCHEMA
        and approval["project"] == str(project) and approval["private_root"] == str(root)
        and isinstance(approval["approval_ref"], str)
        and 0 < len(approval["approval_ref"].strip()) <= 256
        and type(approval["diagnostics_enabled"]) is bool
        and type(approval["diagnostic_limit"]) is int
        and 1 <= approval["diagnostic_limit"] <= 5,
        "INVALID_SAVED_PARTIAL_APPROVAL",
    )
    stamp(approval["starts_at_or_after"])
    return approval


def read_preimport_runtime(project):
    from release_admission_bootstrap import REPAIR_OBSERVER_PROJECT_ENV, REPAIR_OBSERVER_RUNTIME_ENV

    raw = os.environ.get(REPAIR_OBSERVER_RUNTIME_ENV, "")
    need(bool(raw) and os.environ.get(REPAIR_OBSERVER_PROJECT_ENV) == str(project),
         "SAVED_PARTIAL_PREIMPORT_ADMISSION_REQUIRED")
    runtime = strict_json(raw)
    need(runtime_ok(runtime), "SAVED_PARTIAL_PREIMPORT_ADMISSION_REQUIRED")
    return runtime


class ScheduledSavedPartialReader(SavedPartialReader):
    """Bounded native headers for selection, with exact reads on use."""

    def schedule_headers(self):
        fields = ("started_at", "status", "start_request_id")
        members = ", ".join(f"'{key}', json_extract(data,'$.{key}')" for key in fields)
        scope = (
            "'all',json(CASE json_type(data,'$.all') WHEN 'true' THEN 'true' ELSE 'false' END),"
            "'supersedes',json(CASE coalesce(json_type(data,'$.supersedes'),'null') "
            "WHEN 'array' THEN json_extract(data,'$.supersedes') WHEN 'null' THEN 'null' ELSE 'false' END)"
        )
        special = " OR ".join(
            f"coalesce(json_type(data,'$.{key}'),'null') != 'null'" for key in SPECIAL
        )
        query = (
            f"WITH headers AS (SELECT id,json_object('id',id,{members},{scope},'special',{special}) AS header "
            "FROM cycles LIMIT ?) SELECT id,CASE WHEN length(header)<=? THEN header END FROM headers"
        )
        with self.readers() as (_, state):
            deadline = monotonic() + _SQL_DEADLINE_SECONDS
            state.connection.set_progress_handler(lambda: int(monotonic() >= deadline), 500)
            rows = state.connection.execute(query, (MAX_CYCLES + 1, _MAX_HEADER_BYTES)).fetchall()
        need(len(rows) <= MAX_CYCLES, "SAVED_PARTIAL_REGISTRY_BOUND")
        need(all(raw is not None and _CYCLE.fullmatch(cycle_id) for cycle_id, raw in rows),
             "SAVED_PARTIAL_HEADER_INVALID")
        return [strict_json(raw) for _, raw in rows]

    @staticmethod
    def _assert_current_scope(state, cycle_id):
        assert_cycle_not_retired(state, cycle_id)
        deadline = monotonic() + _SQL_DEADLINE_SECONDS
        state.connection.set_progress_handler(lambda: int(monotonic() >= deadline), 500)
        superseded = state.connection.execute(
            "SELECT 1 FROM cycles WHERE rowid > (SELECT rowid FROM cycles WHERE id=?) "
            "AND EXISTS (SELECT 1 FROM json_each(data,'$.supersedes') WHERE value=?) LIMIT 1",
            (cycle_id, cycle_id),
        ).fetchone()
        need(superseded is None, "SAVED_PARTIAL_CYCLE_SUPERSEDED")

    def cycle(self, cycle_id):
        with self.readers() as (_, state):
            self._assert_current_scope(state, cycle_id)
        return super().cycle(cycle_id)

    def repair_controls(self, observation, origin_runtime):
        with self.readers() as (_, state):
            self._assert_current_scope(state, observation.cycle_id)
        return super().repair_controls(observation, origin_runtime)


def _candidates(headers, cutoff):
    superseded = superseded_cycle_ids(headers)
    eligible = [
        (stamp(row["started_at"]), row["id"], row["started_at"], row["status"])
        for row in headers
        if not row.get("special") and ordinary_saved_partial_cycle(row)
        and row["id"] not in superseded and row.get("status") in ACTIVE | TERMINAL
        and stamp(row["started_at"]) >= cutoff
    ]
    eligible.sort()
    active = next((row for row in reversed(eligible) if row[3] in ACTIVE), None)
    remaining = [row for row in eligible if row != active]
    return active, remaining


def _read_schedule(db, key, approval_pin):
    row = db.execute(
        "SELECT state,receipt_json,receipt_sha256 FROM observations WHERE cycle_id=?", (key,)
    ).fetchone()
    if row is None:
        return None, False
    value = strict_json(row[1])
    need(
        row[0] == CURSOR_STATE and row[2] == digest(value)
        and set(value) == {"approval_sha256", "last_visited", "favor_catchup"}
        and value["approval_sha256"] == approval_pin and type(value["favor_catchup"]) is bool,
        "SAVED_PARTIAL_SCHEDULE_CURSOR_INVALID",
    )
    last = value["last_visited"]
    need(isinstance(last, list) and len(last) == 2 and isinstance(last[1], str)
         and bool(_CYCLE.fullmatch(last[1])), "SAVED_PARTIAL_SCHEDULE_CURSOR_INVALID")
    return (stamp(last[0]), last[1]), value["favor_catchup"]


def _visit(reader, root, candidate, runtime, limit):
    try:
        result = _run_saved_partial_pass_locked(
            reader, root, candidate[1], diagnostics_enabled=limit > 0,
            diagnostic_limit=max(1, limit), expected_runtime=runtime,
        )
    except (Hold, ValueError) as exc:
        if isinstance(exc, Hold) and str(exc) == "INSTALLED_RUNTIME_CHANGED":
            raise
        return {"cycle_id": candidate[1], "state": "HOLD_SAVED_PARTIAL_CANDIDATE",
                "reason": str(exc) if isinstance(exc, Hold) else type(exc).__name__}
    diagnostics = result.get("diagnostics", {})
    used = diagnostics.get("selected", 0)
    need(type(used) is int and 0 <= used <= limit, "SAVED_PARTIAL_DIAGNOSTIC_BUDGET_INVALID")
    return {"cycle_id": candidate[1], "state": result["state"], "intake": result["intake"],
            "diagnostic_selected": used, "diagnostic_dispositions": diagnostics.get("dispositions", {})}


def tick_saved_partials(root, approval, approval_pin, reader, *, admitted_runtime):
    """Visit current work first and rotate a bounded catch-up pass each tick."""
    need(runtime_ok(admitted_runtime), "SAVED_PARTIAL_PREIMPORT_ADMISSION_REQUIRED")
    root = private_root(root)
    key = "saved-partial-schedule:" + approval_pin
    with _private_lock(root), _cursor(root) as db:
        need(reader.runtime() == admitted_runtime, "INSTALLED_RUNTIME_CHANGED")
        active, remaining = _candidates(reader.schedule_headers(), stamp(approval["starts_at_or_after"]))
        last, favor_catchup = _read_schedule(db, key, approval_pin)
        catchup = next((row for row in remaining if last is None or row[:2] > last), None)
        if catchup is None and remaining:
            catchup = remaining[0]
        budget = approval["diagnostic_limit"] if approval["diagnostics_enabled"] else 0
        visits = []
        if active is not None:
            reserve = int(catchup is not None and (budget > 1 or (budget == 1 and favor_catchup)))
            current = _visit(reader, root, active, admitted_runtime, budget - reserve)
            visits.append(current)
            budget -= current.get("diagnostic_selected", 0)
        if catchup is not None:
            visits.append(_visit(reader, root, catchup, admitted_runtime, budget))
            # This is a visit cursor, so exceptions and unfinished diagnostics
            # remain available on the next sweep. The case ledger owns claims.
            _put(db, key, CURSOR_STATE, {
                "approval_sha256": approval_pin, "last_visited": [catchup[2], catchup[1]],
                "favor_catchup": not favor_catchup,
            }, new=last is None)
    return {"state": "SAVED_PARTIAL_TICK" if visits else "NO_SAVED_PARTIAL_CANDIDATES",
            "visits": visits}
