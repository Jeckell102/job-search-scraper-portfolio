"""Private, receipt-driven company repair rollout coordinator.

This ledger observes, never installs releases, starts scans, writes production
jobs, publishes Sheets, or calls models.  Its claim is coordinator ownership
only, not scraper admission.  Native operators own all side effects.
"""
from __future__ import annotations

from contextlib import contextmanager, closing
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3

from . import integration_release as native
from .company_events import canonical_company_fact, source_revision
from .core import canonicalize_url, excluded_title, plain_text
from .company_repair_checkpoint import (
    FIELD as CHECKPOINT_FIELD, project_checkpoint, project_zero_proof, project_publication_evidence,
)
from .company_repair_qualification import (QualificationScope, QualificationResult,
                                            source_qualification_receipt_matches, detail_digest)
from .exact_cycle_receipt import derive_receipt
from .publication_receipts import (
    LOCAL_COMMITTED, LOCAL_OUTBOX, SYNC_PENDING, SYNC_CONFIRMED, receipt as native_receipt,
)

SCHEMA = "company-repair-rollout-v1"
_TERMINAL = {"SUPERSEDED", "ROLLED_BACK", "REGRESSED", "REQUALIFICATION_REQUIRED", "CANARY_FAILED"}
_SPECIAL = ("company_event", "operator_request", "repair_retry", "temporary_retry",
            "recovery_pause", "retained_work_exception", "selected_retry_reservation_sha256")


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _text(value, label, limit=2048):
    _require(isinstance(value, str) and 0 < len(value.strip()) <= limit
             and value == value.strip(), f"Missing or malformed {label}")
    return value


def _sha(value):
    _require(isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value), "Expected SHA-256")
    return value


def _time(value):
    _text(value, "timestamp", 64)
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    _require(stamp.tzinfo is not None, "Timestamp must include timezone")
    return stamp


def _now():
    return datetime.now(timezone.utc).isoformat()


def candidate_digest(manifest):
    """Bind changed files and the exact before/after source/config/dependencies.

    Exclude the validation receipt to avoid a circular proof dependency.
    """
    manifest = native.canonical_manifest(manifest)
    return native.digest({key: manifest[key] for key in (
        "files", "before_source_manifest_sha256", "source_manifest_sha256",
        "before_config_sha256", "config_sha256", "dependency_manifest_sha256")})


@dataclass(frozen=True)
class RolloutBinding:
    case_id: str
    failed_cycle_id: str
    failed_request_id: str
    company_id: str
    company_name: str
    configured_ats: str
    configured_source: str
    employer_scope: str
    source_revision: str
    candidate_sha256: str
    publication_requested: bool = False

    def __post_init__(self):
        for name in ("case_id", "failed_cycle_id", "failed_request_id", "company_id",
                     "company_name", "configured_source", "employer_scope"):
            _text(getattr(self, name), name)
        _require(isinstance(self.configured_ats, str), "Invalid configured ATS")
        _sha(self.candidate_sha256)
        _sha(self.source_revision)
        _require(type(self.publication_requested) is bool, "Invalid publication request")
        _require(source_revision(self.original_company()) == self.source_revision,
                 "Original configured input does not match source revision")

    def original_company(self):
        return {"Company ID": self.company_id, "Company": self.company_name,
                "Company Status": "Active", "Official Careers URL": self.configured_source,
                "ATS / Source": self.configured_ats}

    @property
    def rollout_id(self):
        return "ROLL-" + hashlib.sha256(_json(asdict(self)).encode()).hexdigest()[:32]


def _returned_scope(ats, url, employer_scope):
    """Match M3 exact returned provider + scope URL, including tenant/partition.

    URL canonicalization removes only known tracking parameters. Paths and
    semantic query values must survive, so provider-wide equivalence cannot
    substitute another board or subsidiary partition.
    """
    if not isinstance(ats, str) or not ats.strip() or not isinstance(url, str) or not url.strip():
        return None
    try:
        canonical_url = canonicalize_url(url)
    except (ValueError, TypeError):
        return None
    return {"ats": ats, "canonical_url": canonical_url, "employer_scope": employer_scope}


def _qualification_projection(binding, scope, result, *, runtime_release=None):
    """Project the independently produced M3 source qualification, not a flag."""
    _require(source_qualification_receipt_matches(scope, result)
             and isinstance(scope, QualificationScope) and isinstance(result, QualificationResult)
             and scope.case_id == binding.case_id and scope.company_id == binding.company_id
             and scope.company_name == binding.company_name and scope.ats_source == binding.configured_ats
             and scope.configured_url == binding.configured_source
             and scope.source_revision == binding.source_revision
             and scope.employer_scope == binding.employer_scope
             and scope.candidate_sha256 == binding.candidate_sha256
             and (runtime_release is None or scope.runtime_release == runtime_release),
             "Independent qualification not bound to this source/candidate")
    _sha(result.qualified_receipt_sha256)
    _sha(result.expectation_sha256)
    _require(len(result.observation_sha256s) == 2, "Independent reread proof missing")
    for digest in result.observation_sha256s:
        _sha(digest)
    returned = _returned_scope(scope.returned_ats, scope.returned_source_url, scope.employer_scope)
    _require(returned is not None, "Independently qualified returned scope missing")
    return {"case_id": binding.case_id, "company_id": binding.company_id,
            "source_revision": binding.source_revision, "candidate_sha256": binding.candidate_sha256,
            "configured_source": binding.configured_source, "employer_scope": binding.employer_scope,
            "returned_ats": scope.returned_ats, "returned_source_url": scope.returned_source_url,
            "returned_scope": returned, "result": "PASS", "evidence_sha256": result.qualified_receipt_sha256,
            "scope_sha256": result.scope_sha256, "runtime_release": scope.runtime_release,
            "evidence_authority_sha256": result.evidence_authority_sha256}


def _binding_state(binding, read_current_company, *, observational=False):
    row = read_current_company(binding.company_id)
    required = {"Company ID", "Company", "Company Status", "ATS / Source", "Official Careers URL",
                "Claimed By", "Claim Token", "Scan State", "Automatic Retry?"}
    if not isinstance(row, dict) or not required <= row.keys() or any(
            not isinstance(row[key], str) for key in required):
        return "HELD_CURRENT_CONTROL"
    if (row.get("Company ID") != binding.company_id or row.get("Company") != binding.company_name
            or row.get("Official Careers URL") != binding.configured_source
            or row.get("ATS / Source", "") != binding.configured_ats
            or source_revision(row) != binding.source_revision):
        return "SUPERSEDED"
    if str(row.get("Company Status", "")).strip().casefold() != "active":
        return "HELD_CURRENT_CONTROL"
    if (row.get("Claimed By") or row.get("Claim Token")
            or row["Scan State"].strip().casefold() == "blocked / manual review"):
        # Read-only historical outcome observation is allowed under a current
        # control hold, but dispatch and change transitions remain fenced.
        return "OBSERVABLE_CONTROL_HOLD" if observational else "HELD_CURRENT_CONTROL"
    return "CURRENT"


def _native_manifest(binding, manifest):
    manifest = native.canonical_manifest(manifest)
    _require(manifest["company_id"] == binding.company_id
             and manifest["failed_request_id"] == binding.failed_request_id
             and manifest["source_revision"] == binding.source_revision
             and candidate_digest(manifest) == binding.candidate_sha256,
             "Native release differs from the qualified case/file set")
    return manifest


def _release_evidence(binding, manifest, state_directory, record_root, project_root, dependency_digest):
    """Read native activation journal and receipt; remeasure installed bytes.

    Caller must supply the actual admitted root and authoritative dependency
    measurement.  No activation function is invoked by this reader.
    """
    manifest = _native_manifest(binding, manifest)
    record = Path(record_root) / manifest["release_id"]
    release = native.release_binding(manifest)
    journal = native.assert_active_release_binding(state_directory, release)
    _require(journal.get("record") == str(record.resolve())
             and journal.get("manifest_sha256") == native.digest(manifest),
             "Native journal does not bind this release record")
    _require(native._read_json(record / "manifest.json") == manifest,
             "Native durable manifest differs")
    receipt = native._completed_receipt(record / "receipt.json", journal, manifest, require_digest=True)
    _require(native.source_tree_digest(project_root) == release["source_manifest_sha256"]
             and native.config_tree_digest(project_root) == release["config_sha256"]
             and dependency_digest() == release["dependency_manifest_sha256"],
             "Installed runtime differs from verified release")
    native._verify_installed(Path(project_root), manifest, use_after=True)
    _require(native.assert_active_release_binding(state_directory, release) == journal,
             "Native journal changed during observation")
    return {"release": release, "manifest_sha256": native.digest(manifest),
            "receipt_sha256": native.digest(receipt), "activated_at": receipt["activated_at"],
            "validation_receipt_sha256": manifest["validation_receipt_sha256"]}


def _rollback_evidence(binding, manifest, state_directory, record_root, project_root, dependency_digest):
    manifest = _native_manifest(binding, manifest)
    journal = native.assert_release_settled(state_directory)
    record = Path(record_root) / manifest["release_id"]
    expected = {"state": "ROLLED_BACK", "release_id": manifest["release_id"],
                "manifest_sha256": native.digest(manifest)}
    _require(journal is not None and all(journal.get(k) == v for k, v in expected.items())
             and journal.get("record") == str(record.resolve())
             and native._read_json(record / "manifest.json") == manifest
             and native._read_json(record / "rollback.json") == expected,
             "Native rollback evidence absent or inconsistent")
    native._verify_installed(Path(project_root), manifest, use_after=False)
    _require(native.source_tree_digest(project_root) == manifest["before_source_manifest_sha256"]
             and native.config_tree_digest(project_root) == manifest["before_config_sha256"]
             and dependency_digest() == manifest["dependency_manifest_sha256"]
             and native.assert_release_settled(state_directory) == journal,
             "Rollback runtime/journal is not verified")
    return expected


def _runtime_matches(cycle, release):
    return cycle.get("runtime_binding") == {
        "state": "COMPLETE", **{k: v for k, v in release.items() if k != "schema"}}


def _normal_cycle(cycle, binding, activated_at):
    if (cycle.get("id") == binding.failed_cycle_id
            or cycle.get("start_request_id") == binding.failed_request_id
            or any(cycle.get(key) is not None for key in _SPECIAL)
            or cycle.get("supersedes") or cycle.get("all") is not True
            or binding.company_id not in cycle.get("companies", {})):
        return False
    request = cycle.get("start_request_id") or ""
    if (not request.startswith("start-") or
            request.startswith(("company-retry:", "temporary-retry:", "company-event:", "operator-company:",
                                "ordinary-scoped:"))):
        return False
    return _time(cycle.get("started_at")) > _time(activated_at)


def _scoped_followup_cycles(cycles, binding, canary, close_time):
    _require(all(isinstance(c, dict) for c in cycles), "Malformed durable cycle history")
    ids = [c.get("id") for c in cycles]
    _require(all(isinstance(i, str) and i for i in ids) and len(ids) == len(set(ids)),
             "Ambiguous durable cycle history")
    candidates = []
    for cycle in cycles:
        request = cycle.get("start_request_id")
        if (not isinstance(request, str)
                or re.fullmatch(r"ordinary-scoped:[a-zA-Z0-9][a-zA-Z0-9._-]{0,80}", request) is None
                or cycle.get("all") is not False
                or set(cycle.get("companies", {})) != {binding.company_id}
                or cycle.get("supersedes")
                or any(cycle.get(key) is not None for key in _SPECIAL)
                or cycle["id"] in {binding.failed_cycle_id, canary["cycle_id"]}
                or request in {binding.failed_request_id, canary["request_id"]}):
            continue
        if _time(cycle["started_at"]) > close_time:
            candidates.append(cycle)
    requests = [c["start_request_id"] for c in candidates]
    _require(len(requests) == len(set(requests))
             and all(sum(c.get("start_request_id") == request for c in cycles) == 1
                     for request in requests), "Ambiguous scoped request history")
    candidates.sort(key=lambda c: (_time(c["started_at"]), c["id"]))
    _require(len({_time(c["started_at"]) for c in candidates}) == len(candidates),
             "Ambiguous first scoped followup")
    return candidates


def _cycle_evidence(cycle, binding, release, qualified):
    item = cycle["companies"][binding.company_id]
    stage, status = item.get("stage"), item.get("inventory_status")
    if stage == "paused":
        return "REQUALIFICATION_REQUIRED", None
    if stage not in {"complete", "partial", "failed", "blocked", "unsupported"}:
        return "ORDINARY_PENDING", None
    if (not _runtime_matches(cycle, release)
            or item.get("outcome_source_revision") != binding.source_revision
            or item.get("outcome_source_fact") != canonical_company_fact(binding.original_company())
            or item.get("company") != binding.company_name):
        return "REQUALIFICATION_REQUIRED", None
    # Check native completion, not merely a cycle terminal label, a count or a
    # previously successful installed probe. Missing original-input proof holds.
    if item.get("requested_url") not in {None, binding.configured_source}:
        return "REQUALIFICATION_REQUIRED", None
    projected, positive_count = project_checkpoint(cycle, binding.company_id, item)
    zero_proof = project_zero_proof(cycle, binding.company_id, item)
    publication_plan = project_publication_evidence(cycle, binding.company_id, item)
    expected_returned_scope = qualified.get("returned_scope")
    if (expected_returned_scope is None or expected_returned_scope.get("employer_scope") != binding.employer_scope
            or expected_returned_scope != _returned_scope(qualified.get("returned_ats"),
                 qualified.get("returned_source_url"), binding.employer_scope)):
        return "REQUALIFICATION_REQUIRED", None
    observed_returned_scope = _returned_scope(item.get("ats"), item.get("source_url"), binding.employer_scope)
    # Negative attempts can lack a returned inventory/source. They remain
    # incomplete observations. A complete inventory needs exact qualified scope;
    # an explicitly different provider/partition is a requalification hold.
    scope_changed = ((stage == "complete" or observed_returned_scope is not None)
                     and observed_returned_scope != expected_returned_scope)
    if stage == "complete":
        # A saved status alone is not proof of a durable local inventory. The
        # native collection projection was sealed before raw-inbox acknowledgement.
        if (item.get("requested_url") != binding.configured_source
                or item.get("durable_inventory") is not True or item.get("locally_processed") is not True
                or not item.get("fetched_at") or _time(item["fetched_at"]) < _time(cycle["started_at"])
                or projected is None or positive_count is None):
            return "REQUALIFICATION_REQUIRED", None
        if ("jobs" in item and (not isinstance(item["jobs"], list) or len(item["jobs"]) != positive_count)):
            return "REQUALIFICATION_REQUIRED", None
    complete = (stage == "complete" and status in {"complete", "zero"}
                and not scope_changed and item.get("outcome_failure") is None
                and not item.get("browser_pending_urls") and item.get("browser_discovery_incomplete") is False
                and ((status == "complete" and positive_count > 0)
                     or (positive_count == 0 and zero_proof is not None)))
    outcome = "REQUALIFICATION_REQUIRED" if scope_changed else ("ORDINARY_COMPLETE" if complete else "REGRESSED")
    return outcome, {
        "cycle_id": cycle["id"], "request_id": cycle.get("start_request_id") or cycle["id"],
        "source_revision": binding.source_revision, "started_at": cycle["started_at"],
        "runtime_sha256": native.digest(cycle["runtime_binding"]), "stage": stage,
        "inventory_status": status, "result": "complete" if complete else "incomplete",
        "expected_returned_scope": expected_returned_scope,
        "observed_returned_scope": observed_returned_scope,
        "returned_scope_changed": scope_changed,
        "publication_successor": item.get("publication_successor"),
        "positive_count": positive_count, "verified_zero_code": zero_proof,
        "publication_plan": publication_plan, "collection_proof_sha256": (
            item[CHECKPOINT_FIELD]["sha256"] if projected is not None else None),
        "company_checkpoint_sha256": native.digest({key: item.get(key) for key in (
            "company", "outcome_source_revision", "outcome_source_fact", "requested_url", "fetched_at",
            "stage", "inventory_status", "ats", "source_url", "outcome_failure",
            "browser_pending_urls", "browser_discovery_incomplete", "durable_inventory",
            "locally_processed", CHECKPOINT_FIELD)}),
    }


class RolloutLedger:
    """Dedicated owner-bound private case ledger; never a production DB."""

    def __init__(self, path):
        self.path = Path(path)
        # A caller must designate this purpose-specific state file explicitly.
        # Never initialize an existing non-rollout database.
        if not self.path.exists():
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(fd)
        _require(not self.path.is_symlink() and self.path.is_file()
                 and self.path.stat().st_mode & 0o077 == 0,
                 "Rollout ledger must be a private regular file")
        with self._db() as db:
            tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            _require(not tables or tables == {"rollout_cases", "rollout_events"},
                     "Refusing to initialize non-rollout database")
            db.execute("""CREATE TABLE IF NOT EXISTS rollout_cases (
                rollout_id TEXT PRIMARY KEY, binding TEXT NOT NULL, owner TEXT NOT NULL,
                token TEXT NOT NULL, state TEXT NOT NULL, schema TEXT NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS rollout_events (
                rollout_id TEXT NOT NULL, event_key TEXT NOT NULL, payload TEXT NOT NULL,
                PRIMARY KEY(rollout_id,event_key))""")

    @contextmanager
    def _db(self):
        with closing(sqlite3.connect(self.path, timeout=5)) as db:
            with db:
                db.execute("BEGIN IMMEDIATE")
                yield db

    def claim_new(self, binding, owner, *, read_current_company, writer_busy, enabled=False, resume_token=None):
        """Dispatch default-off; existing owners reconcile even while disabled."""
        _require(isinstance(binding, RolloutBinding), "Invalid rollout binding")
        _text(owner, "owner", 256)
        _require(type(enabled) is bool, "Invalid dispatch switch")
        with self._db() as db:
            row = db.execute("SELECT owner,token,state FROM rollout_cases WHERE rollout_id=?",
                             (binding.rollout_id,)).fetchone()
            if row:
                return {"state": "ALREADY_CLAIMED", "rollout_id": binding.rollout_id,
                        "token": row[1] if row[0] == owner and isinstance(resume_token, str)
                        and secrets.compare_digest(row[1], resume_token) else None}
            if not enabled:
                return {"state": "DISABLED", "rollout_id": binding.rollout_id}
            current = _binding_state(binding, read_current_company)
            if current != "CURRENT":
                return {"state": current, "rollout_id": binding.rollout_id}
            if writer_busy() is not False:
                return {"state": "WAITING_SAFE_WRITER", "rollout_id": binding.rollout_id}
            # At most one active candidate for each case and company/revision.
            for raw, state in db.execute("SELECT binding,state FROM rollout_cases"):
                other = RolloutBinding(**json.loads(raw))
                if ((other.case_id == binding.case_id or other.company_id == binding.company_id)
                        and state not in _TERMINAL):
                    return {"state": "WAITING_EXISTING_CASE", "rollout_id": binding.rollout_id}
            current = _binding_state(binding, read_current_company)
            if current != "CURRENT":
                return {"state": current, "rollout_id": binding.rollout_id}
            token = secrets.token_hex(32)
            db.execute("INSERT INTO rollout_cases VALUES (?,?,?,?,?,?)",
                       (binding.rollout_id, _json(asdict(binding)), owner, token, "CLAIMED", SCHEMA))
            return {"state": "CLAIMED", "rollout_id": binding.rollout_id, "token": token}

    def _read(self, db, rollout_id):
        row = db.execute("SELECT binding,owner,token,state,schema FROM rollout_cases WHERE rollout_id=?",
                         (rollout_id,)).fetchone()
        _require(row and row[4] == SCHEMA, "Unknown rollout case or schema")
        binding = RolloutBinding(**json.loads(row[0]))
        _require(binding.rollout_id == rollout_id, "Corrupt rollout identity")
        events = {key: json.loads(value) for key, value in db.execute(
            "SELECT event_key,payload FROM rollout_events WHERE rollout_id=?", (rollout_id,))}
        return binding, row[1], row[2], row[3], events

    def read(self, rollout_id):
        with self._db() as db:
            binding, owner, _, state, events = self._read(db, rollout_id)
            return {"binding": asdict(binding), "owner": owner, "state": state, "events": events}

    @staticmethod
    def _event(db, rid, key, payload):
        value = _json(payload)
        row = db.execute("SELECT payload FROM rollout_events WHERE rollout_id=? AND event_key=?",
                         (rid, key)).fetchone()
        if row:
            _require(row[0] == value, "Conflicting immutable rollout receipt")
        else:
            db.execute("INSERT INTO rollout_events VALUES (?,?,?)", (rid, key, value))

    @staticmethod
    def _status(db, rid, state):
        db.execute("UPDATE rollout_cases SET state=? WHERE rollout_id=?", (state, rid))
        return state

    @contextmanager
    def _owned(self, rid, owner, token):
        with self._db() as db:
            binding, current_owner, current_token, state, events = self._read(db, rid)
            _require(current_owner == owner and secrets.compare_digest(current_token, token),
                     "Rollout claim owner/token changed")
            yield db, binding, state, events

    def _current(self, db, rid, binding, read_current_company, *, observational=False):
        current = _binding_state(binding, read_current_company, observational=observational)
        if current == "SUPERSEDED":
            self._event(db, rid, "superseded", {"source_revision": binding.source_revision})
            self._status(db, rid, current)
        elif current in {"HELD_CURRENT_CONTROL", "OBSERVABLE_CONTROL_HOLD"}:
            # Preserve prior phase and receipts; do not turn a missing,
            # ambiguous or manually held Company into a new dispatch.
            self._event(db, rid, "control_hold", {"source_revision": binding.source_revision})
        return "CURRENT" if current == "OBSERVABLE_CONTROL_HOLD" else current

    def record_qualification(self, rid, owner, token, *, read_current_company, manifest,
                             read_independent_qualification):
        """Independent scoped QA reader, not a caller's arbitrary success flag.

        Its receipt must bind this exact candidate, original source, company
        and case; its evidence fingerprint is retained.  Native release
        validates its own installed test receipt separately.
        """
        with self._owned(rid, owner, token) as (db, binding, state, events):
            if state in _TERMINAL:
                return state
            current = self._current(db, rid, binding, read_current_company)
            if current != "CURRENT":
                return current
            manifest = _native_manifest(binding, manifest)
            scope, result = read_independent_qualification(binding)
            proof = _qualification_projection(binding, scope, result)
            current = self._current(db, rid, binding, read_current_company)
            if current != "CURRENT":
                return current
            self._event(db, rid, "qualification", {**proof, "manifest_sha256": native.digest(manifest)})
            return self._status(db, rid, "SOURCE_QUALIFIED") if state == "CLAIMED" else state

    def record_release(self, rid, owner, token, *, read_current_company, manifest,
                       state_directory, record_root, project_root, dependency_digest):
        with self._owned(rid, owner, token) as (db, binding, state, events):
            if state in _TERMINAL:
                return state
            current = self._current(db, rid, binding, read_current_company)
            if current != "CURRENT":
                return current
            _require("qualification" in events, "Independent source qualification missing")
            evidence = _release_evidence(binding, manifest, state_directory, record_root, project_root,
                                         dependency_digest)
            _require(evidence["manifest_sha256"] == events["qualification"]["manifest_sha256"],
                     "Admitted manifest is not the independently qualified manifest")
            current = self._current(db, rid, binding, read_current_company)
            if current != "CURRENT":
                return current
            self._event(db, rid, "release", evidence)
            return self._status(db, rid, "RELEASE_ADMITTED") if state == "SOURCE_QUALIFIED" else state

    def record_installed_check(self, rid, owner, token, *, read_current_company, manifest,
                               state_directory, record_root, project_root, dependency_digest,
                               read_installed_qualification):
        """Separate read-only, original-input normal-dispatch qualification."""
        with self._owned(rid, owner, token) as (db, binding, state, events):
            if state in _TERMINAL:
                return state
            current = self._current(db, rid, binding, read_current_company)
            if current != "CURRENT":
                return current
            _require("release" in events, "Native release evidence missing")
            args = (binding, manifest, state_directory, record_root, project_root, dependency_digest)
            _require(_release_evidence(*args) == events["release"], "Installed release changed")
            scope, result, checked_at = read_installed_qualification(binding, events["release"]["release"])
            proof = _qualification_projection(binding, scope, result,
                                               runtime_release=events["release"]["release"]["release_id"])
            _require(proof["returned_scope"] == events["qualification"].get("returned_scope"),
                     "Installed returned provider/board differs from qualified scope")
            _require(_time(checked_at) >= _time(events["release"]["activated_at"]),
                     "Installed qualification predates admission")
            _require(_release_evidence(*args) == events["release"], "Installed release changed during probe")
            current = self._current(db, rid, binding, read_current_company)
            if current != "CURRENT":
                return current
            self._event(db, rid, "installed", {**proof, "runtime_binding": events["release"]["release"],
                                               "checked_at": checked_at})
            return self._status(db, rid, "INSTALLED_READONLY_PASS") if state == "RELEASE_ADMITTED" else state

    def observe_ordinary(self, rid, owner, token, *, read_current_company, read_cycles):
        """Observe the first eligible saved ordinary company result, then later regressions.

        read_cycles is the authoritative durable State.cycles reader, not a
        selected success or an in-memory worker snapshot. No scans are started.
        """
        with self._owned(rid, owner, token) as (db, binding, state, events):
            if state in _TERMINAL:
                return state
            current = self._current(db, rid, binding, read_current_company, observational=True)
            if current != "CURRENT":
                return current
            _require("installed" in events, "Separate installed normal-dispatch proof missing")
            release = events["release"]["release"]
            cycles = [c for c in read_cycles() if _normal_cycle(c, binding, events["release"]["activated_at"])]
            ids = [c["id"] for c in cycles]
            _require(len(ids) == len(set(ids)), "Ambiguous durable cycle history")
            cycles.sort(key=lambda c: (_time(c["started_at"]), c["id"]))
            if len(cycles) > 1:
                _require(_time(cycles[0]["started_at"]) < _time(cycles[1]["started_at"]),
                         "Ambiguous first ordinary cycle")
            if not cycles:
                return state
            first = events.get("first_ordinary")
            if first:
                _require(cycles[0]["id"] == first["cycle_id"], "First ordinary cycle history changed")
                outcome, proof = _cycle_evidence(cycles[0], binding, release, events["installed"])
                if outcome != "ORDINARY_COMPLETE" or proof != first:
                    self._event(db, rid, "ordinary_checkpoint_changed", {"cycle_id": first["cycle_id"]})
                    return self._status(db, rid, "REQUALIFICATION_REQUIRED")
            else:
                outcome, proof = _cycle_evidence(cycles[0], binding, release, events["installed"])
                current = self._current(db, rid, binding, read_current_company, observational=True)
                if current != "CURRENT":
                    return current
                if outcome == "ORDINARY_PENDING":
                    return self._status(db, rid, outcome)
                if proof is not None:
                    self._event(db, rid, "first_ordinary", proof)
                if outcome != "ORDINARY_COMPLETE":
                    return self._status(db, rid, outcome)
                self._status(db, rid, outcome)
            for cycle in cycles[1:]:
                outcome, proof = _cycle_evidence(cycle, binding, release, events["installed"])
                if outcome == "ORDINARY_PENDING":
                    break
                current = self._current(db, rid, binding, read_current_company, observational=True)
                if current != "CURRENT":
                    return current
                if proof is not None:
                    self._event(db, rid, "ordinary:" + cycle["id"], proof)
                if outcome != "ORDINARY_COMPLETE":
                    return self._status(db, rid, outcome)
            return "ORDINARY_COMPLETE"

    def observe_canary(self, rid, owner, token, *, read_current_company, cycle_id,
                       request_id, read_cycle):
        """Observe the exact targeted native company scan without starting it.

        This result is never counted as the next natural ordinary scan. A
        caller must have independently obtained native authorization and
        writer admission before the actual ordinary-scoped request.
        """
        with self._owned(rid, owner, token) as (db, binding, state, events):
            if state in _TERMINAL:
                return state
            current = self._current(db, rid, binding, read_current_company, observational=True)
            if current != "CURRENT":
                return current
            _require("installed" in events, "Separate installed normal-dispatch proof missing")
            _require(isinstance(request_id, str) and
                     re.fullmatch(r"ordinary-scoped:[a-zA-Z0-9][a-zA-Z0-9._-]{0,80}", request_id),
                     "Canary requires exact scoped ordinary request ID")
            cycle = read_cycle(cycle_id)
            _require(isinstance(cycle, dict) and cycle.get("id") == cycle_id
                     and cycle.get("start_request_id") == request_id
                     and cycle.get("all") is False and set(cycle.get("companies", {})) == {binding.company_id}
                     and not cycle.get("supersedes") and not any(cycle.get(k) is not None for k in _SPECIAL)
                     and _time(cycle["started_at"]) > _time(events["release"]["activated_at"])
                     and (not events.get("first_ordinary") or
                          _time(cycle["started_at"]) < _time(events["first_ordinary"]["started_at"])),
                     "Canary native admission scope/lineage differs")
            outcome, proof = _cycle_evidence(cycle, binding, events["release"]["release"], events["installed"])
            current = self._current(db, rid, binding, read_current_company, observational=True)
            if current != "CURRENT":
                return current
            if outcome == "ORDINARY_PENDING":
                return "CANARY_PENDING"
            if proof is not None:
                self._event(db, rid, "canary", proof)
            if outcome == "ORDINARY_COMPLETE":
                if state == "INSTALLED_READONLY_PASS":
                    self._status(db, rid, "CANARY_COMPLETE")
                return "CANARY_COMPLETE"
            return self._status(db, rid, "CANARY_FAILED" if outcome == "REGRESSED" else outcome)

    def observe_scoped_followup(self, rid, owner, token, *, read_current_company, read_cycles):
        """Observe a distinct later normal-dispatch scoped run, never natural adoption.

        The authoritative State reader returns all cycles, not a selected success.
        The prior canary and this new cycle must both have terminal checkpoints.
        The guarded ordinary-scoped publisher closes its cycle only after selected
        workbook readback. Publication evidence remains an independent ledger event.
        """
        with self._owned(rid, owner, token) as (db, binding, state, events):
            if state in _TERMINAL:
                return state
            current = self._current(db, rid, binding, read_current_company, observational=True)
            if current != "CURRENT":
                return current
            _require("installed" in events and "release" in events, "Installed proof missing")
            canary = events.get("canary")
            _require(canary and canary["result"] == "complete", "Separate completed canary missing")
            _require("canary_publication" in events, "Canary publication unconfirmed")
            cycles = list(read_cycles())
            _require(all(isinstance(c, dict) for c in cycles), "Malformed durable cycle history")
            ids = [c.get("id") for c in cycles]
            _require(all(isinstance(i, str) and i for i in ids) and len(ids) == len(set(ids)),
                     "Ambiguous durable cycle history")
            prior = [c for c in cycles if c["id"] == canary["cycle_id"]]
            _require(len(prior) == 1, "Canary cycle missing")
            prior = prior[0]
            _require(sum(c.get("start_request_id") == canary["request_id"] for c in cycles) == 1
                     and prior.get("all") is False
                     and set(prior.get("companies", {})) == {binding.company_id}
                     and not prior.get("supersedes")
                     and not any(prior.get(key) is not None for key in _SPECIAL),
                     "Canary scope or request history changed")
            release = events["release"]["release"]
            outcome, checked = _cycle_evidence(prior, binding, release, events["installed"])
            _require(outcome == "ORDINARY_COMPLETE" and checked == canary
                     and prior.get("status") == "Complete", "Canary terminal checkpoint changed")
            close_time = _time(prior.get("completed_at"))
            _require(close_time >= _time(canary["started_at"]), "Canary closeout predates start")
            # A scoped selected archive marks the State successor only after
            # verified workbook publication. Do not infer closure from a
            # local-only commit or a late unrelated receipt.
            _require(canary.get("publication_successor") is not None
                     and events["canary_publication"]["cycle_id"] == canary["cycle_id"],
                     "Canary has no verified scoped publication closeout")
            witness = {"cycle_id": canary["cycle_id"], "request_id": canary["request_id"],
                       "completed_at": prior["completed_at"],
                       "terminal_sha256": native.digest(prior)}
            self._event(db, rid, "scoped_canary_closeout", witness)
            candidates = _scoped_followup_cycles(cycles, binding, canary, close_time)
            first = events.get("scoped_followup")
            if not candidates:
                _require(first is None, "First scoped followup history changed")
                return "SCOPED_FOLLOWUP_AWAITING"
            cycle = candidates[0]
            _require(first is None or first["cycle_id"] == cycle["id"],
                     "First scoped followup history changed")
            outcome, checked = _cycle_evidence(cycle, binding, release, events["installed"])
            if outcome == "ORDINARY_PENDING" or cycle.get("status") not in {"Complete", "Complete with exceptions"}:
                _require(first is None, "Recorded scoped followup lost terminal checkpoint")
                return "SCOPED_FOLLOWUP_PENDING"
            completed_at = _time(cycle.get("completed_at"))
            _require(completed_at >= _time(cycle["started_at"]), "Scoped followup closeout predates start")
            if outcome == "ORDINARY_COMPLETE":
                _require(cycle.get("status") == "Complete", "Scoped complete result lacks terminal completion")
                _require(checked.get("publication_successor") is not None,
                         "Scoped followup has no verified publication closeout")
            if checked is not None:
                checked = {**checked, "completed_at": cycle["completed_at"],
                           "terminal_sha256": native.digest(cycle)}
                self._event(db, rid, "scoped_followup", checked)
            current = self._current(db, rid, binding, read_current_company, observational=True)
            if current != "CURRENT":
                return current
            if outcome != "ORDINARY_COMPLETE":
                return self._status(db, rid, outcome)
            return ("SCOPED_FOLLOWUP_PUBLICATION_PENDING"
                    if "scoped_followup_publication" not in events
                    else "SCOPED_FOLLOWUP_COMPLETE")

    def observe_publication(self, rid, owner, token, *, read_current_company, connection, receipt_binding,
                            scope="ordinary", read_cycles=None):
        """Read native exact receipt; its plan release_id is not runtime release_id.

        Direct source-revision receipts bind request/company/revision; legacy
        frozen-inventory provenance requires the actual native plan, its native
        sealed compact receipt projection, or verified publication archive.
        If none survives, do not credit confirmation.
        Native connection must be supplied read-only by the caller. Use scope
        "canary" only for a separately observed ordinary-scoped native result.
        """
        _require(scope in {"ordinary", "canary", "scoped_followup"}, "Unsupported publication scope")
        with self._owned(rid, owner, token) as (db, binding, state, events):
            if state in {"SUPERSEDED", "ROLLED_BACK", "REQUALIFICATION_REQUIRED"}:
                return state
            current = self._current(db, rid, binding, read_current_company, observational=True)
            if current != "CURRENT":
                return current
            first = events.get({"ordinary": "first_ordinary", "canary": "canary",
                                "scoped_followup": "scoped_followup"}[scope])
            _require(first and first["result"] == "complete", "Selected complete scope evidence missing")
            if scope == "scoped_followup":
                _require(callable(read_cycles), "Scoped publication requires authoritative cycle history")
                cycles = list(read_cycles())
                for evidence in (first, events.get("scoped_canary_closeout")):
                    _require(evidence is not None, "Scoped closeout witness missing")
                    matches = [c for c in cycles if c.get("id") == evidence["cycle_id"]]
                    _require(len(matches) == 1 and native.digest(matches[0]) == evidence["terminal_sha256"]
                             and sum(c.get("start_request_id") == evidence["request_id"]
                                     for c in cycles) == 1,
                             "Scoped terminal history changed before publication")
                canary = events.get("canary")
                close_time = _time(events["scoped_canary_closeout"]["completed_at"])
                eligible = _scoped_followup_cycles(cycles, binding, canary, close_time)
                _require(eligible and eligible[0]["id"] == first["cycle_id"],
                         "First scoped followup history changed before publication")
            revision = receipt_binding.get("source_revision")
            _require(receipt_binding.get("request_id") == first["request_id"]
                     and receipt_binding.get("company_id") == binding.company_id,
                     "Native publication binding disagrees with ordinary outcome")
            receipt = native_receipt(connection, receipt_binding)
            _require(receipt and receipt["binding"] == receipt_binding and receipt["records"]
                     and _time(receipt["created_at"]) >= _time(first["started_at"]),
                     "Native publication receipt missing or mismatched")
            compact = first.get("publication_plan")
            if compact is not None:
                expected_fields = {"receipt_id", "binding_sha256", "records_sha256",
                                   "inventory_sha256", "plan_sha256"}
                _require(type(compact) is dict and set(compact) == expected_fields,
                         "Native sealed publication projection has malformed fields")
                for value in compact.values():
                    _sha(value)
                _require(compact["receipt_id"] == receipt["receipt_id"]
                         and compact["binding_sha256"] == native.digest(receipt_binding)
                         and compact["records_sha256"] == native.digest(receipt["records"])
                         and ((revision == binding.source_revision and receipt_binding.get("source_revision_origin")
                               in {"cycle", "request", "company", "inventory"})
                              or (revision == "frozen-inventory:" + compact["inventory_sha256"]
                                  and receipt_binding.get("source_revision_origin") == "frozen_inventory")),
                         "Native publication receipt differs from sealed compact plan proof")
            status = receipt["state"]
            _require(status in {LOCAL_COMMITTED, LOCAL_OUTBOX, SYNC_PENDING, SYNC_CONFIRMED},
                     "Invalid native publication state")
            tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            archive = None
            if "ordinary_partial_publications" in tables:
                archive = connection.execute("""SELECT successor,evidence,inventory,plan,state,observed
                    FROM ordinary_partial_publications WHERE cycle=? AND company=?""",
                    (first["cycle_id"], binding.company_id)).fetchone()
            archived_confirmation = None
            followup_details = None
            if scope == "scoped_followup":
                _require(archive is not None, "Scoped followup requires exact retained inventory archive")
            if archive:
                _require(scope in {"canary", "scoped_followup"},
                         "Scoped publication archive cannot confirm natural ordinary adoption")
                successor, facts, inventory, plan, archive_state, observed = archive
                facts, inventory, plan = json.loads(facts), json.loads(inventory), json.loads(plan)
                _require(successor == native.digest(facts) and facts["request_id"] == first["request_id"]
                         and facts["request"]["company_id"] == binding.company_id
                         and facts["request"]["source_revision"] == binding.source_revision
                         and facts["request"]["inventory_status"] == "complete"
                         and facts["proof"]["receipt_id"] == receipt["receipt_id"]
                         and facts["proof"]["inventory_sha256"] == native.digest(inventory)
                         and facts["proof"]["plan_sha256"] == native.digest(plan)
                         and facts["proof"]["local_cursor"] == len(plan["operations"])
                         and inventory.get("requested_url") == binding.configured_source
                         and plan.get("final", {}).get("outcome_source_revision") == binding.source_revision,
                         "Native ordinary archive proof differs")
                details = derive_receipt({"id": first["cycle_id"], "start_request_id": first["request_id"],
                                          "started_at": first["started_at"],
                                          "companies": {binding.company_id: {}}},
                                         binding.company_id, inventory, plan, first["started_at"])
                _require(revision == "frozen-inventory:" + native.digest(inventory)
                         and receipt_binding == {**details["binding"], "source_revision_origin": "frozen_inventory"}
                         and receipt["records"] == details["records"]
                         and receipt["schedule"] == details["schedule"],
                         "Native archive does not prove original receipt/plan")
                if scope == "scoped_followup":
                    _require(archive_state == "VERIFIED"
                             and inventory.get("inventory_status") == "complete"
                             and _returned_scope(inventory.get("ats"), inventory.get("source_url"),
                                                 binding.employer_scope) == first["expected_returned_scope"]
                             and inventory.get("browser_pending_urls") == []
                             and inventory.get("browser_discovery_incomplete") is False,
                             "Scoped followup archive lacks complete original inventory")
                    jobs = inventory.get("jobs")
                    _require(type(jobs) is list and len(jobs) == first["positive_count"],
                             "Scoped followup archived identity count differs")
                    identities, urls, entries = set(), set(), []
                    for row in jobs:
                        _require(type(row) is dict and row.get("company_id") == binding.company_id
                                 and row.get("company") == binding.company_name
                                 and row.get("ats") == first["expected_returned_scope"]["ats"]
                                 and row.get("is_listed") is True,
                                 "Scoped followup archived row scope differs")
                        ident = _text(row.get("posting_id"), "posting ID")
                        url = _text(row.get("url"), "posting URL")
                        url = canonicalize_url(url)
                        _require(isinstance(url, str) and url.startswith(("https://", "http://"))
                                 and ident not in identities and url not in urls,
                                 "Scoped followup duplicate or invalid posting identity")
                        title = _text(row.get("title"), "posting title")
                        description = row.get("description")
                        _require((isinstance(description, str) and bool(plain_text(description)))
                                 or excluded_title(title),
                                 "Scoped followup archived detail missing")
                        identities.add(ident)
                        urls.add(url)
                        entries.append((ident, url, plain_text(title),
                                        detail_digest(description) if isinstance(description, str) else None))
                    _require(bool(entries) or first["verified_zero_code"] is not None,
                             "Scoped followup zero lacks provider proof")
                    followup_details = native.digest(sorted(entries))
                if archive_state == "VERIFIED":
                    _require(observed == native.digest(facts["records"])
                             and first.get("publication_successor") == successor,
                             "Native workbook archive was not readback-confirmed/closed")
                    archived_confirmation = successor
            elif compact is not None:
                # The native writer sealed the fully applied cursor and exact
                # receipt before inbox acknowledgement. No legacy raw payload
                # reconstruction or second write is necessary.
                pass
            elif revision != binding.source_revision:
                _require({"inventories", "sync_plans"} <= tables,
                         "Legacy publication binding lacks native frozen proof")
                inventory = connection.execute("SELECT payload,blocked FROM inventories WHERE cycle=? AND company=?",
                             (first["cycle_id"], binding.company_id)).fetchone()
                frozen = connection.execute("SELECT payload,cursor FROM sync_plans WHERE cycle=? AND company=?",
                             (first["cycle_id"], binding.company_id)).fetchone()
                _require(inventory and not inventory[1] and frozen,
                         "Legacy publication binding lacks native frozen proof")
                inventory, plan = json.loads(inventory[0]), json.loads(frozen[0])
                _require(inventory.get("requested_url") == binding.configured_source
                         and revision == "frozen-inventory:" + native.digest(inventory)
                         and receipt_binding.get("source_revision_origin") == "frozen_inventory"
                         and plan["final"].get("outcome_source_revision") == binding.source_revision
                         and frozen[1] == len(plan["operations"]),
                         "Legacy native frozen source or local delivery cursor differs")
                details = derive_receipt({"id": first["cycle_id"], "start_request_id": first["request_id"],
                                          "started_at": first["started_at"],
                                          "companies": {binding.company_id: {}}},
                                         binding.company_id, inventory, plan, first["started_at"])
                _require(receipt_binding == {**details["binding"], "source_revision_origin": "frozen_inventory"}
                         and receipt["records"] == details["records"]
                         and receipt["schedule"] == details["schedule"],
                         "Legacy native publication receipt differs from the plan")
            else:
                _require(receipt_binding.get("source_revision_origin") in {"cycle", "request", "company", "inventory"},
                         "Native direct publication receipt lacks source provenance")
                rows = connection.execute("""SELECT receipt_id FROM publication_receipts
                    WHERE json_extract(binding,'$.request_id')=? AND json_extract(binding,'$.company_id')=?
                    LIMIT 2""", (first["request_id"], binding.company_id)).fetchall()
                _require(rows == [(receipt["receipt_id"],)],
                         "Native ordinary publication receipt is ambiguous")
            # LOCAL_COMMITTED alone records a plan, not its fully applied
            # cursor. The selected ordinary final checkpoint and native receipt
            # establish local finish; only SYNC_CONFIRMED or VERIFIED archive
            # with exact readback fingerprint can establish publication.
            _require(status != LOCAL_COMMITTED, "Native publication has not yet finished local delivery")
            proof = {"receipt_id": receipt["receipt_id"], "binding_sha256": native.digest(receipt_binding),
                     "records_sha256": native.digest(receipt["records"]), "cycle_id": first["cycle_id"]}
            if compact is not None:
                proof.update(plan_sha256=compact["plan_sha256"],
                             inventory_sha256=compact["inventory_sha256"])
            current = self._current(db, rid, binding, read_current_company, observational=True)
            if current != "CURRENT":
                return current
            prefix = "" if scope == "ordinary" else scope + "_"
            if scope == "scoped_followup":
                proof["posting_detail_set_sha256"] = followup_details
                prior_receipt = events.get("canary_publication", {}).get("receipt_id")
                _require(receipt["receipt_id"] != prior_receipt, "Canary receipt cannot confirm scoped followup")
            self._event(db, rid, prefix + "local_commit", proof)
            if status == SYNC_CONFIRMED or archived_confirmation is not None:
                acknowledgement = receipt["acknowledgement_id"] if status == SYNC_CONFIRMED else archived_confirmation
                _text(acknowledgement, "workbook acknowledgement")
                self._event(db, rid, prefix + "publication", {**proof,
                            "acknowledgement_sha256": native.digest(acknowledgement)})
                return "WORKBOOK_CONFIRMED"
            return "LOCAL_COMMITTED_PUBLICATION_PENDING"

    def record_rollback(self, rid, owner, token, *, manifest, state_directory, record_root,
                        project_root, dependency_digest):
        """Record historical native rollback even if the case source moved."""
        with self._owned(rid, owner, token) as (db, binding, state, events):
            proof = _rollback_evidence(binding, manifest, state_directory, record_root, project_root,
                                       dependency_digest)
            self._event(db, rid, "rollback", proof)
            return self._status(db, rid, "ROLLED_BACK")

    def metrics_evidence(self, rid):
        data = self.read(rid)
        events, binding = data["events"], data["binding"]
        first = events.get("first_ordinary")
        return {"case_id": binding["case_id"], "source_revision": binding["source_revision"],
                "candidate_sha256": binding["candidate_sha256"], "state": data["state"],
                "installed": "installed" in events, "first_ordinary": first,
                "next_ordinary": first["result"] if first else "awaiting",
                "later_regression": any(k.startswith("ordinary:") and v["result"] == "incomplete"
                                        for k, v in events.items()),
                "local_commit": events.get("local_commit"),
                "publication_receipt": events.get("publication"),
                "canary": events.get("canary"), "canary_local_commit": events.get("canary_local_commit"),
                "canary_publication_receipt": events.get("canary_publication"),
                "canary_publication": "confirmed" if "canary_publication" in events else (
                    "pending" if binding["publication_requested"] and "canary" in events else "not_requested"),
                "publication": "confirmed" if "publication" in events else (
                    "pending" if binding["publication_requested"] else "not_requested"),
                "scoped_followup": events.get("scoped_followup"),
                "scoped_followup_publication_receipt": events.get("scoped_followup_publication"),
                "scoped_followup_complete": bool(events.get("scoped_followup", {}).get("result") == "complete"
                    and "scoped_followup_publication" in events
                    and data["state"] not in _TERMINAL),
                "rollback": events.get("rollback"),
                "control_hold_observed": "control_hold" in events}
