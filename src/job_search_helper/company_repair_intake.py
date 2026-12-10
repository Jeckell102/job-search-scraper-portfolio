"""Offline, versioned diagnostic intake for incomplete ordinary company scans.

This module neither schedules repairs nor authorizes any network, runtime,
inventory, publication or wrapper activity. The caller supplies a frozen
ordinary observation and a separately obtained current source revision. The
ledger is a private, standalone SQLite database, not an application database.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
from urllib.parse import urlsplit
from uuid import uuid4

from .ats import _OUTCOME_FAILURE_CODES, validate_outcome_failure
from .company_events import canonical_company_fact, source_revision

SCHEMA_VERSION = 2
LEDGER_SCHEMA_VERSION = 3
_APPLICATION_ID = 0x43525052  # CRPR
_SHA = re.compile(r"[a-f0-9]{64}")
_COMPANY = re.compile(r"COMP-[0-9]{4,}")
_CYCLE = re.compile(r"CYC-[0-9A-F]{12}")
_RELEASE = re.compile(r"(?:REL-[a-f0-9]{24}|unreleased:[a-f0-9]{64}|rolled-back:[a-f0-9]{64})")
_INVENTORY = frozenset({"complete", "partial", "blocked", "failed", "unsupported", "unavailable"})
_STAGES = _INVENTORY | {"inventory", "collection", "publication"}
_CLAIMABLE = frozenset({"investigate_route", "investigate_adapter", "investigate_coverage"})


def _digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                             ensure_ascii=False).encode()).hexdigest()


def _matches(pat, value):
    return isinstance(value, str) and pat.fullmatch(value) is not None


def _text(value, limit):
    return (isinstance(value, str) and bool(value.strip()) and len(value) <= limit
            and all(ch.isprintable() for ch in value))


def _source(value):
    if not _text(value, 2048):
        return False
    try:
        url = urlsplit(value)
        return (url.scheme in {"http", "https"} and bool(url.hostname)
                and url.username is None and url.password is None)
    except ValueError:
        return False


def _stamp(value):
    if not _text(value, 64):
        raise ValueError("Missing observation timestamp.")
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            raise ValueError
        return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds")
    except (TypeError, ValueError, OverflowError):
        raise ValueError("Invalid observation timestamp.") from None


@dataclass(frozen=True)
class RepairObservation:
    cycle_id: str
    company_id: str
    source_revision: str
    configured_source: str
    employer_scope: str
    runtime_release: str
    collection_stage: str
    inventory_status: str
    fetched_at: str
    failure_category: str | None = None
    evidence_code: str | None = None
    evidence_refs: tuple[str, ...] = ()
    manual_hold: bool = False
    publication_pending: bool | None = None
    retry_eligible: bool = False
    coverage_incomplete: bool = False
    resolved_source: str | None = None
    positive_count: int | None = None
    verified_zero: str | None = None
    timestamp_basis: str = "fetched_at"
    runtime_manifest_sha256: str | None = None
    company_name: str | None = None
    schema_version: int = SCHEMA_VERSION

    def __post_init__(self):
        if (type(self.schema_version) is not int or self.schema_version != SCHEMA_VERSION
                or not _matches(_CYCLE, self.cycle_id) or not _matches(_COMPANY, self.company_id)
                or not _matches(_SHA, self.source_revision) or not _source(self.configured_source)
                or not _text(self.employer_scope, 512) or not _matches(_RELEASE, self.runtime_release)
                or self.collection_stage not in _STAGES or self.inventory_status not in _INVENTORY
                or (self.resolved_source is not None and not _source(self.resolved_source))
                or self.timestamp_basis not in {"fetched_at", "cycle_completed_at"}
                or (self.runtime_manifest_sha256 is not None and not _matches(_SHA, self.runtime_manifest_sha256))
                or (self.positive_count is not None and (type(self.positive_count) is not int
                                                         or self.positive_count < 0))):
            raise ValueError("Invalid frozen observation identity.")
        if self.company_name is None:
            object.__setattr__(self, "company_name", self.employer_scope)
        if not _text(self.company_name, 512):
            raise ValueError("Missing exact employer name.")
        if (any(type(flag) is not bool for flag in (self.manual_hold, self.retry_eligible, self.coverage_incomplete))
                or self.publication_pending is not None and type(self.publication_pending) is not bool):
            raise ValueError("Observation control flags must be booleans.")
        if (self.failure_category is None) != (self.evidence_code is None):
            raise ValueError("Failure category and code must be supplied together.")
        if self.failure_category is not None and (
            not isinstance(self.failure_category, str) or not isinstance(self.evidence_code, str)
            or self.evidence_code not in _OUTCOME_FAILURE_CODES.get(self.failure_category, ())
        ):
            raise ValueError("Unrecognized typed failure.")
        if (type(self.evidence_refs) is not tuple or len(self.evidence_refs) > 32
                or not all(_text(ref, 512) for ref in self.evidence_refs)
                or len(set(self.evidence_refs)) != len(self.evidence_refs)):
            raise ValueError("Invalid bounded evidence references.")
        if self.verified_zero is not None and (self.positive_count != 0
                or self.verified_zero not in {"greenhouse_explicit_total_zero", "samtec_jobvite_explicit_zero"}
                or self.inventory_status != "complete"):
            raise ValueError("Invalid verified zero observation.")
        object.__setattr__(self, "fetched_at", _stamp(self.fetched_at))
        object.__setattr__(self, "evidence_refs", tuple(sorted(self.evidence_refs)))

    @property
    def disposition(self):
        """One conservative disposition, never a wrapper or retry command."""
        if self.manual_hold:
            return "manual_hold"
        if (self.failure_category == "access_denied" or self.inventory_status == "blocked"
                or self.collection_stage == "blocked"):
            return "access_hold"
        if self.inventory_status == "unavailable":
            return "access_hold" if self.collection_stage == "blocked" else "diagnostic_hold"
        if self.inventory_status == "complete":
            if self.coverage_incomplete or self.failure_category is not None or (not self.positive_count and self.verified_zero is None):
                return "investigate_coverage"
            # Terminal unsupported is contradictory to a complete inventory.
            # Failed/partial can represent a publication-only problem only if
            # that disposition was proved via the existing publication route.
            if self.collection_stage == "unsupported" or (
                    self.collection_stage in {"failed", "partial"} and self.publication_pending is not True):
                return "diagnostic_hold"
            return "publication_recovery" if self.publication_pending else "no_failure"
        if self.failure_category == "temporary_transport":
            return "existing_retry_policy" if self.retry_eligible else "diagnostic_hold"
        if self.failure_category == "adapter_regression":
            return "investigate_route"
        if self.failure_category in {"pagination_regression", "full_description_regression"}:
            return "investigate_adapter"
        if self.inventory_status == "unsupported":
            return "investigate_route"
        return "investigate_coverage"

    @property
    def observation_fingerprint(self):
        return _digest(asdict(self))

    @property
    def case_id(self):
        # Do not merge different dispositions or provider defects merely because
        # the employer and source match; retain recurrence across cycles.
        return "CR-" + _digest([self.company_id, self.source_revision, self.disposition,
                                self.company_name, self.failure_category, self.evidence_code])


def freeze_observation(cycle, company, item, inventory=None, *, employer_scope,
                       evidence_refs=(), manual_hold=False, publication_pending=None,
                       retry_eligible=False, positive_count=None):
    """Adapt native saved cycle/source facts without reading live state.

    The explicit publication and retry booleans must come from their existing
    authoritative routes. Raw exceptions, job descriptions and pending job URL
    lists are intentionally excluded from the ledger.
    """
    cid = company.get("Company ID")
    if not _text(company.get("Company"), 512):
        raise ValueError("Missing exact frozen employer name.")
    if cycle.get("companies", {}).get(cid) != item:
        raise ValueError("Observation does not belong to the frozen cycle item.")
    if any(cycle.get(key) is not None for key in (
            "company_event", "repair_retry", "temporary_retry", "recovery_pause",
            "retained_work_exception", "selected_retry_reservation_sha256", "operator_request")):
        raise ValueError("Special work cannot enter ordinary diagnostic intake.")
    revision = source_revision(company)
    fact = canonical_company_fact(company)
    if (item.get("outcome_source_revision") != revision
            or item.get("outcome_source_fact") != fact):
        raise ValueError("Observation source differs from the frozen company.")
    if not isinstance(inventory, dict) and inventory is not None:
        raise ValueError("Inventory must be a frozen dictionary or missing.")
    configured_url = company.get("Official Careers URL")
    if positive_count is not None and (type(positive_count) is not int or positive_count < 0):
        raise ValueError("Invalid projected positive count.")
    if inventory is not None:
        if item.get("durable_inventory") is not True:
            raise ValueError("Observation inventory is not durably recorded.")
        if inventory.get("requested_url") != configured_url:
            raise ValueError("Observation source differs from the frozen company.")
        for field in ("fetched_at", "requested_url", "source_url", "inventory_status",
                      "browser_pending_urls", "browser_discovery_incomplete"):
            if item.get(field) != inventory.get(field):
                raise ValueError("Inventory differs from the durable cycle observation.")
        if "jobs" in item and "jobs" in inventory and item["jobs"] != inventory["jobs"]:
            raise ValueError("Inventory jobs differ from the durable cycle observation.")
        for payload in (item, inventory):
            if "jobs" in payload:
                if not isinstance(payload["jobs"], list):
                    raise ValueError("Malformed inventory jobs.")
                count = len(payload["jobs"])
                if positive_count is not None and positive_count != count:
                    raise ValueError("Projected positive count differs from inventory.")
                positive_count = count
        stamp = inventory.get("fetched_at")
        stamp_basis = "fetched_at"
        status = inventory.get("inventory_status")
    else:
        # Terminal blocked/manual outcomes can have no inventory at all. An
        # absent payload is never evidence of a successful collection.
        if item.get("stage") not in {"complete", "partial", "blocked", "failed", "unsupported"}:
            raise ValueError("No terminal observation or durable inventory.")
        if positive_count is not None:
            raise ValueError("Positive count requires a durable inventory projection.")
        stamp = item.get("fetched_at") or cycle.get("completed_at")
        stamp_basis = "fetched_at" if item.get("fetched_at") else "cycle_completed_at"
        status = "unavailable"
    failure = validate_outcome_failure(item.get("outcome_failure"))
    if failure:
        proof = failure.get("evidence", {})
        if ("company_id" in proof and proof["company_id"] != cid
                or "source" in proof and proof["source"] != configured_url
                or "board" in proof and inventory is not None and proof["board"] != inventory.get("source_url")):
            raise ValueError("Typed failure evidence is not scoped to this company/source.")
    binding = cycle.get("runtime_binding") or {}
    state = binding.get("state")
    digest = binding.get("source_manifest_sha256")
    if state == "COMPLETE":
        release = binding.get("release_id")
    elif state in {"NO_RELEASE", "ROLLED_BACK"} and _matches(_SHA, digest):
        release = ("unreleased:" if state == "NO_RELEASE" else "rolled-back:") + digest
    else:
        raise ValueError("Missing or unknown runtime release binding.")
    if not _matches(_SHA, digest):
        raise ValueError("Missing runtime source fingerprint.")
    held = (manual_hold or not fact["eligible"] or bool(company.get("Claimed By"))
            or bool(company.get("Claim Token"))
            or (company.get("Scan State") == "Blocked / Manual Review"
                and str(company.get("Automatic Retry?", "")).strip().casefold() == "no"))
    if type(manual_hold) is not bool:
        raise ValueError("Manual hold must be boolean.")
    from .company_repair_checkpoint import SAVED_PARTIAL_REF, project_saved_partial, project_zero_proof
    collection_stage = item.get("stage")
    checkpoint_refs = tuple(ref for ref in evidence_refs
                            if isinstance(ref, str) and ref.startswith(SAVED_PARTIAL_REF))
    if checkpoint_refs:
        saved, saved_count, saved_ref = project_saved_partial(cycle, cid, item)
        if (saved is None or checkpoint_refs != (saved_ref,) or inventory is None
                or saved_count != positive_count or any(inventory.get(k) != v for k, v in saved.items())):
            raise ValueError("Observation does not match the saved partial checkpoint.")
        # The native inventory stage tracks publication progress. The saved
        # coverage is already partial and has the same identity after publication.
        collection_stage = "partial"
    verified_zero = project_zero_proof(cycle, cid, item) if positive_count == 0 else None
    return RepairObservation(
        cycle_id=cycle.get("id"), company_id=cid, source_revision=revision,
        configured_source=configured_url, employer_scope=employer_scope,
        runtime_release=release, collection_stage=collection_stage,
        inventory_status=status, fetched_at=stamp, timestamp_basis=stamp_basis,
        runtime_manifest_sha256=digest,
        company_name=company.get("Company"),
        failure_category=failure["category"] if failure else None,
        evidence_code=failure["evidence_code"] if failure else None,
        evidence_refs=tuple(evidence_refs), manual_hold=held,
        publication_pending=publication_pending, retry_eligible=retry_eligible,
        coverage_incomplete=(inventory is None or bool(inventory.get("browser_pending_urls")
                                                       or inventory.get("browser_discovery_incomplete"))),
        resolved_source=(inventory or {}).get("source_url") or None,
        positive_count=positive_count, verified_zero=verified_zero,
    )


@dataclass(frozen=True)
class RepairCase:
    case_id: str
    observation: RepairObservation
    disposition: str
    occurrences: int
    status: str
    attempt_count: int
    owner: str | None
    claim_token: str | None
    verification_ref: str | None = None


@dataclass(frozen=True)
class DiagnosticClaimReceipt:
    case_id: str
    company_id: str
    observation_fingerprint: str
    owner: str
    claim_token: str
    status: str
    evidence_ref: str | None


_DDL = """
CREATE TABLE repair_cases (
    case_id TEXT PRIMARY KEY, company_id TEXT NOT NULL, source_revision TEXT NOT NULL,
    fingerprint TEXT NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
    owner TEXT, claim_token TEXT, verification_ref TEXT
);
CREATE TABLE repair_occurrences (
    fingerprint TEXT PRIMARY KEY, case_id TEXT NOT NULL REFERENCES repair_cases(case_id),
    observed_at TEXT NOT NULL, observation TEXT NOT NULL
);
CREATE INDEX repair_occurrences_case ON repair_occurrences(case_id);
CREATE TABLE repair_heads (
    company_id TEXT PRIMARY KEY, source_revision TEXT NOT NULL,
    case_id TEXT REFERENCES repair_cases(case_id), observed_at TEXT NOT NULL,
    fingerprint TEXT NOT NULL
);
CREATE TABLE repair_transitions (
    sequence INTEGER PRIMARY KEY, case_id TEXT NOT NULL REFERENCES repair_cases(case_id),
    fingerprint TEXT NOT NULL, status TEXT NOT NULL, owner TEXT, claim_token TEXT,
    evidence_ref TEXT
);
CREATE TABLE repair_claim_receipts (
    case_id TEXT NOT NULL REFERENCES repair_cases(case_id), company_id TEXT NOT NULL,
    observation_fingerprint TEXT NOT NULL, owner TEXT NOT NULL, claim_token TEXT PRIMARY KEY,
    status TEXT NOT NULL, evidence_ref TEXT
);
CREATE UNIQUE INDEX repair_unsettled_company ON repair_claim_receipts(company_id)
    WHERE status='UNSETTLED';
CREATE TABLE repair_unassessed (
    fingerprint TEXT PRIMARY KEY, observed_at TEXT NOT NULL, observation TEXT NOT NULL
);
"""


class RepairLedger:
    """Standalone private ledger. No native scheduler integration or side effects.

    Ingest is deterministic and restart-safe. The latest observed disposition
    gates claims even when an older case still has unresolved work. Every claim
    and disposition transition is retained; a newer observation fences a
    previously claimed owner, not an instruction to cancel external work.
    """

    def __init__(self, path):
        self.path = Path(path)
        # Do not open an unrelated database writable, even to discover schema.
        # A nonexistent file is exclusively created with private permissions.
        try:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            if self.path.is_symlink() or not self.path.is_file():
                raise ValueError("Repair ledger must be a regular non-symlink file.")
            with self._connect(readonly=True) as db:
                self._verify_schema(db)
        else:
            os.close(fd)
            with self._connect() as db:
                db.executescript("BEGIN IMMEDIATE;\n" + _DDL
                                 + f"PRAGMA application_id={_APPLICATION_ID};\n"
                                 + f"PRAGMA user_version={LEDGER_SCHEMA_VERSION};\nCOMMIT;")

    @contextmanager
    def _connect(self, *, readonly=False):
        if readonly:
            db = sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True)
        else:
            db = sqlite3.connect(self.path.resolve().as_uri() + "?mode=rw", uri=True)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys=ON")
            yield db
        finally:
            db.close()

    @staticmethod
    def _verify_schema(db):
        if (db.execute("PRAGMA application_id").fetchone()[0] != _APPLICATION_ID
                or db.execute("PRAGMA user_version").fetchone()[0] != LEDGER_SCHEMA_VERSION):
            raise ValueError("Not a supported standalone repair ledger.")

    @contextmanager
    def _write(self):
        with self._connect() as db:
            self._verify_schema(db)
            with db:
                db.execute("BEGIN IMMEDIATE")
                yield db

    @staticmethod
    def _status(obs):
        if obs.disposition in _CLAIMABLE:
            return "OPEN"
        if obs.disposition in {"publication_recovery", "existing_retry_policy"}:
            return "ROUTED"  # routing recommendation, not delivery
        return "HELD"

    @staticmethod
    def _record_transition(db, case_id, fingerprint, status, owner=None, token=None, ref=None):
        db.execute("INSERT INTO repair_transitions(case_id,fingerprint,status,owner,claim_token,evidence_ref) "
                   "VALUES(?,?,?,?,?,?)", (case_id, fingerprint, status, owner, token, ref))

    @staticmethod
    def _case(db, case_id):
        row = db.execute(
            "SELECT c.*, o.observation, (SELECT COUNT(*) FROM repair_occurrences h "
            "WHERE h.case_id=c.case_id) AS occurrences FROM repair_cases c "
            "JOIN repair_occurrences o ON o.fingerprint=c.fingerprint WHERE c.case_id=?", (case_id,)
        ).fetchone()
        if row is None:
            return None
        fields = json.loads(row["observation"])
        fields["evidence_refs"] = tuple(fields["evidence_refs"])
        obs = RepairObservation(**fields)
        return RepairCase(case_id, obs, obs.disposition, row["occurrences"], row["status"],
                          row["attempts"], row["owner"], row["claim_token"], row["verification_ref"])

    def get(self, case_id):
        with self._connect(readonly=True) as db:
            self._verify_schema(db)
            return self._case(db, case_id)

    def open_cases(self, *, limit=10, owner=None, cycle_id=None, skip_observation_fingerprints=(),
                   eligible_company_ids=None):
        """Select bounded latest diagnostic cases, never native work."""
        if (type(limit) is not int or not 1 <= limit <= 100 or (owner is not None and not _text(owner,128))
                or (cycle_id is not None and not _matches(_CYCLE,cycle_id))):
            raise ValueError("Invalid diagnostic case limit or owner.")
        if (len(skip_observation_fingerprints)>2000 or any(not isinstance(v,str) or len(v)!=64 or any(ch not in "0123456789abcdef" for ch in v) for v in skip_observation_fingerprints)):
            raise ValueError("Invalid diagnostic observation exclusions.")
        if eligible_company_ids is not None and (
                not isinstance(eligible_company_ids, (list, tuple))
                or len(eligible_company_ids) > 2000
                or any(not _matches(_COMPANY, value) for value in eligible_company_ids)):
            raise ValueError("Invalid eligible diagnostic company IDs.")
        eligible_json = json.dumps(eligible_company_ids) if eligible_company_ids is not None else None
        with self._connect(readonly=True) as db:
            self._verify_schema(db)
            rows = db.execute(
                "SELECT c.case_id FROM repair_cases c JOIN repair_heads h ON "
                "h.case_id=c.case_id AND h.source_revision=c.source_revision AND h.fingerprint=c.fingerprint "
                "JOIN repair_occurrences o ON o.fingerprint=c.fingerprint "
                "WHERE (? IS NULL OR json_extract(o.observation,'$.cycle_id')=?) "
                "AND (? IS NULL OR c.company_id IN (SELECT value FROM json_each(?))) "
                "AND ((c.status='OPEN' AND c.fingerprint NOT IN (SELECT value FROM json_each(?)) AND NOT EXISTS (SELECT 1 FROM repair_claim_receipts r "
                "WHERE r.company_id=c.company_id AND r.status='UNSETTLED')) OR "
                "(c.status='CLAIMED' AND c.owner=? AND EXISTS (SELECT 1 FROM repair_claim_receipts r "
                "WHERE r.case_id=c.case_id AND r.claim_token=c.claim_token AND r.status='UNSETTLED' "
                "AND r.observation_fingerprint=c.fingerprint))) "
                "ORDER BY CASE WHEN c.status='CLAIMED' THEN 0 ELSE 1 END,h.observed_at,c.case_id LIMIT ?",
                (cycle_id, cycle_id, eligible_json, eligible_json,
                 json.dumps(list(skip_observation_fingerprints)), owner, limit)).fetchall()
            return tuple(self._case(db, row["case_id"]) for row in rows)

    def occurrences(self, case_id):
        """Return immutable observations, in timestamp and fingerprint order."""
        with self._connect(readonly=True) as db:
            self._verify_schema(db)
            rows = db.execute("SELECT observation FROM repair_occurrences WHERE case_id=? "
                              "ORDER BY observed_at,fingerprint", (case_id,)).fetchall()
        result = []
        for row in rows:
            fields = json.loads(row["observation"])
            fields["evidence_refs"] = tuple(fields["evidence_refs"])
            result.append(RepairObservation(**fields))
        return tuple(result)

    def ingest(self, observation, *, current_source_revision, current_company_name=None):
        if not isinstance(observation, RepairObservation):
            raise TypeError("Freeze an observation before intake.")
        obs = observation
        if current_source_revision != obs.source_revision:
            raise ValueError("Stale or missing current source revision.")
        if current_company_name is not None and current_company_name != obs.company_name:
            raise ValueError("Stale current employer name.")
        key, fingerprint, stamp = obs.case_id, obs.observation_fingerprint, obs.fetched_at
        with self._write() as db:
            if db.execute("SELECT 1 FROM repair_occurrences WHERE fingerprint=?", (fingerprint,)).fetchone():
                return self._case(db, key)
            head = db.execute("SELECT * FROM repair_heads WHERE company_id=?", (obs.company_id,)).fetchone()
            if head and head["fingerprint"] == fingerprint:
                return self._case(db, key)
            if head and head["source_revision"] == obs.source_revision:
                if stamp < head["observed_at"]:
                    # Preserve late historical failures without replacing active evidence.
                    if obs.disposition == "no_failure":
                        return None
                    if not db.execute("SELECT 1 FROM repair_cases WHERE case_id=?", (key,)).fetchone():
                        db.execute("INSERT INTO repair_cases(case_id,company_id,source_revision,fingerprint,status) "
                                   "VALUES(?,?,?,?,?)", (key, obs.company_id, obs.source_revision,
                                                         fingerprint, "SUPERSEDED"))
                        self._record_transition(db, key, fingerprint, "SUPERSEDED")
                    db.execute("INSERT INTO repair_occurrences VALUES(?,?,?,?)",
                               (fingerprint, key, stamp, json.dumps(asdict(obs), sort_keys=True)))
                    return self._case(db, key)
                if stamp == head["observed_at"]:
                    # Conflicting same-second observations are ambiguous, not a
                    # basis for approving dispatch. Fail closed until fresh proof.
                    for row in db.execute("SELECT case_id FROM repair_cases WHERE company_id=? "
                                          "AND source_revision=? AND status!='SUPERSEDED'",
                                          (obs.company_id, obs.source_revision)).fetchall():
                        db.execute("UPDATE repair_cases SET status='DIAGNOSTIC_HOLD' WHERE case_id=?",
                                   (row["case_id"],))
                        self._record_transition(db, row["case_id"], fingerprint, "DIAGNOSTIC_HOLD")
                    status = "DIAGNOSTIC_HOLD"
                else:
                    status = self._status(obs)
            else:
                status = self._status(obs)
            # A distinct newer observation may not authorize another owner
            # while prior diagnostic work is unresolved. Keep the receipt in
            # transition history and require explicit investigation.
            if db.execute("SELECT 1 FROM repair_claim_receipts WHERE company_id=? AND status='UNSETTLED'",
                          (obs.company_id,)).fetchone() and status == "OPEN":
                status = "DIAGNOSTIC_HOLD"
            # Source changes or a later disposition fence older claims. Retain
            # tokens and attempts for audit; this is not cancellation authority.
            for row in db.execute("SELECT case_id,owner,claim_token FROM repair_cases WHERE company_id=? "
                                  "AND case_id!=? AND status!='SUPERSEDED'", (obs.company_id, key)).fetchall():
                db.execute("UPDATE repair_cases SET status='SUPERSEDED' WHERE case_id=?", (row["case_id"],))
                self._record_transition(db, row["case_id"], fingerprint, "SUPERSEDED",
                                        row["owner"], row["claim_token"])
            if obs.disposition == "no_failure":
                db.execute("INSERT INTO repair_heads VALUES(?,?,?,?,?) ON CONFLICT(company_id) DO UPDATE SET "
                           "source_revision=excluded.source_revision,case_id=NULL,observed_at=excluded.observed_at,"
                           "fingerprint=excluded.fingerprint",
                           (obs.company_id, obs.source_revision, None, stamp, fingerprint))
                return None
            db.execute(
                "INSERT INTO repair_cases(case_id,company_id,source_revision,fingerprint,status) VALUES(?,?,?,?,?) "
                "ON CONFLICT(case_id) DO UPDATE SET fingerprint=excluded.fingerprint,status=excluded.status,"
                "owner=NULL,claim_token=NULL,verification_ref=NULL",
                (key, obs.company_id, obs.source_revision, fingerprint, status))
            db.execute("INSERT INTO repair_occurrences VALUES(?,?,?,?)",
                       (fingerprint, key, stamp, json.dumps(asdict(obs), sort_keys=True)))
            db.execute("INSERT INTO repair_heads VALUES(?,?,?,?,?) ON CONFLICT(company_id) DO UPDATE SET "
                       "source_revision=excluded.source_revision,case_id=excluded.case_id,"
                       "observed_at=excluded.observed_at,fingerprint=excluded.fingerprint",
                       (obs.company_id, obs.source_revision, key, stamp, fingerprint))
            self._record_transition(db, key, fingerprint, status)
            return self._case(db, key)

    def fence_unassessed_complete(self, observation, *, current_source_revision, current_company_name):
        """Fence older work when a later ordinary complete stage lacks retained proof.

        No affirmative collection/installation/publication outcome is inferred.
        This stores only a head watermark and a private observation receipt,
        never a brand-new repair case. An old unsettled claim remains unsettled
        until explicit diagnostic reconciliation.
        """
        if (not isinstance(observation, RepairObservation)
                or observation.collection_stage != "complete"
                or observation.inventory_status != "unavailable"
                or observation.positive_count is not None
                or observation.publication_pending is True):
            raise ValueError("Expected an unassessed ordinary complete observation.")
        obs = observation
        if current_source_revision != obs.source_revision or current_company_name != obs.company_name:
            raise ValueError("Stale or missing current company identity.")
        stamp, fingerprint = obs.fetched_at, obs.observation_fingerprint
        with self._write() as db:
            head = db.execute("SELECT * FROM repair_heads WHERE company_id=?", (obs.company_id,)).fetchone()
            if db.execute("SELECT 1 FROM repair_unassessed WHERE fingerprint=?", (fingerprint,)).fetchone():
                return False
            db.execute("INSERT INTO repair_unassessed VALUES(?,?,?)",
                       (fingerprint, stamp, json.dumps(asdict(obs), sort_keys=True)))
            if head and head["source_revision"] == obs.source_revision and stamp < head["observed_at"]:
                return False
            for row in db.execute("SELECT case_id,owner,claim_token,status FROM repair_cases WHERE company_id=? "
                                  "AND status!='SUPERSEDED'", (obs.company_id,)).fetchall():
                status = "HELD" if row["status"] == "HELD" else "DIAGNOSTIC_HOLD"
                db.execute("UPDATE repair_cases SET status=? WHERE case_id=?", (status, row["case_id"]))
                self._record_transition(db, row["case_id"], fingerprint, status,
                                        row["owner"], row["claim_token"])
            db.execute("INSERT INTO repair_heads VALUES(?,?,?,?,?) ON CONFLICT(company_id) DO UPDATE SET "
                       "source_revision=excluded.source_revision,case_id=NULL,observed_at=excluded.observed_at,"
                       "fingerprint=excluded.fingerprint", (obs.company_id, obs.source_revision, None, stamp, fingerprint))
            return True

    @staticmethod
    def _current(db, case_id, current_source_revision):
        row = db.execute(
            "SELECT c.* FROM repair_cases c JOIN repair_heads h ON h.case_id=c.case_id "
            "AND h.source_revision=c.source_revision AND h.fingerprint=c.fingerprint "
            "WHERE c.case_id=? AND c.source_revision=?", (case_id, current_source_revision)
        ).fetchone()
        if row is None:
            raise ValueError("Case is stale, superseded or not the latest observation.")
        return row

    @staticmethod
    def _check_controls(db, case_id, current_company_name, current_manual_hold, current_external_claim):
        case = RepairLedger._case(db, case_id)
        if (case is None or current_company_name != case.observation.company_name
                or current_manual_hold is not False or current_external_claim is not False):
            raise ValueError("Current employer identity or company controls prohibit diagnostic work.")

    def claim(self, case_id, *, owner, current_source_revision, current_company_name,
              current_manual_hold, current_external_claim, expected_observation_fingerprint=None,
              resume_existing=True):
        """Claim diagnostic work only; no native retry or wrapper assignment."""
        if not _text(owner, 128):
            raise ValueError("A bounded owner identity is required.")
        with self._write() as db:
            row = self._current(db, case_id, current_source_revision)
            if expected_observation_fingerprint is not None and row["fingerprint"] != expected_observation_fingerprint:
                raise ValueError("Diagnostic observation changed before claim.")
            self._check_controls(db, case_id, current_company_name, current_manual_hold, current_external_claim)
            if resume_existing and row["status"] == "CLAIMED" and row["owner"] == owner:
                receipt = db.execute("SELECT * FROM repair_claim_receipts WHERE claim_token=? AND status='UNSETTLED'",
                                     (row["claim_token"],)).fetchone()
                if receipt is None or receipt["observation_fingerprint"] != row["fingerprint"]:
                    raise ValueError("Current claim receipt is missing or differs.")
                return self._case(db, case_id)  # Interrupted owner recovery.
            if row["status"] != "OPEN":
                raise ValueError("Case is not eligible for a new diagnostic claim.")
            if db.execute("SELECT 1 FROM repair_claim_receipts WHERE company_id=? AND status='UNSETTLED'",
                          (row["company_id"],)).fetchone():
                raise ValueError("Prior diagnostic claim remains unsettled.")
            token = uuid4().hex
            db.execute("UPDATE repair_cases SET status='CLAIMED',owner=?,claim_token=?,attempts=attempts+1 "
                       "WHERE case_id=?", (owner, token, case_id))
            self._record_transition(db, case_id, row["fingerprint"], "CLAIMED", owner, token)
            db.execute("INSERT INTO repair_claim_receipts VALUES(?,?,?,?,?,'UNSETTLED',NULL)",
                       (case_id, row["company_id"], row["fingerprint"], owner, token))
            return self._case(db, case_id)

    def finish_claim(self, case_id, *, owner, claim_token, current_source_revision,
                     current_company_name, current_manual_hold, current_external_claim,
                     status, evidence_ref):
        """Record diagnostic outcome, never declare installed or operational success."""
        if status not in {"INVESTIGATED", "DIAGNOSTIC_HOLD"} or not _text(evidence_ref, 512):
            raise ValueError("Diagnostic outcome requires a bounded durable evidence reference.")
        with self._write() as db:
            row = self._current(db, case_id, current_source_revision)
            self._check_controls(db, case_id, current_company_name, current_manual_hold, current_external_claim)
            if row["owner"] != owner or row["claim_token"] != claim_token:
                raise ValueError("Diagnostic claim ownership changed.")
            receipt = db.execute("SELECT * FROM repair_claim_receipts WHERE claim_token=? AND case_id=?",
                                 (claim_token, case_id)).fetchone()
            if (receipt is None or receipt["owner"] != owner
                    or receipt["observation_fingerprint"] != row["fingerprint"]):
                raise ValueError("Diagnostic claim receipt differs.")
            if (row["status"] == status and row["verification_ref"] == evidence_ref
                    and receipt["status"] == "FINISHED" and receipt["evidence_ref"] == evidence_ref):
                return self._case(db, case_id)  # exact replay
            if row["status"] != "CLAIMED" or receipt["status"] != "UNSETTLED":
                raise ValueError("Diagnostic claim is no longer active.")
            db.execute("UPDATE repair_cases SET status=?,verification_ref=? WHERE case_id=?",
                       (status, evidence_ref, case_id))
            self._record_transition(db, case_id, row["fingerprint"], status, owner, claim_token, evidence_ref)
            db.execute("UPDATE repair_claim_receipts SET status='FINISHED',evidence_ref=? WHERE claim_token=?",
                       (evidence_ref, claim_token))
            return self._case(db, case_id)

    def unsettled_claims(self, company_id):
        """Recover original private diagnostic receipts independently of case heads."""
        with self._connect(readonly=True) as db:
            self._verify_schema(db)
            rows = db.execute("SELECT * FROM repair_claim_receipts WHERE company_id=? AND status='UNSETTLED'",
                              (company_id,)).fetchall()
            return tuple(DiagnosticClaimReceipt(**dict(row)) for row in rows)

    def reconcile_diagnostic_claim(self, case_id, *, owner, claim_token, evidence_ref):
        """Settle a superseded diagnostic receipt without authorizing new work.

        This can only record an explicitly evidenced local diagnostic outcome.
        It is not reconciliation of native wrapper/model requests, which need
        their separate authenticated coordinator receipts.
        """
        if not _text(evidence_ref, 512):
            raise ValueError("Independent diagnostic reconciliation evidence is required.")
        with self._write() as db:
            receipt = db.execute("SELECT * FROM repair_claim_receipts WHERE claim_token=? AND case_id=? AND owner=?",
                                 (claim_token, case_id, owner)).fetchone()
            if receipt is None:
                raise ValueError("No matching original diagnostic receipt.")
            if receipt["status"] == "RECONCILED" and receipt["evidence_ref"] == evidence_ref:
                return DiagnosticClaimReceipt(**dict(receipt))
            if receipt["status"] != "UNSETTLED":
                raise ValueError("Diagnostic receipt is already settled.")
            active = db.execute("SELECT 1 FROM repair_cases c JOIN repair_heads h ON h.case_id=c.case_id "
                                "AND h.fingerprint=c.fingerprint WHERE c.case_id=? AND c.status='CLAIMED' "
                                "AND c.claim_token=? AND c.fingerprint=?",
                                (case_id, claim_token, receipt["observation_fingerprint"])).fetchone()
            if active is not None:
                raise ValueError("Current claim must use the fenced diagnostic finish path.")
            db.execute("UPDATE repair_claim_receipts SET status='RECONCILED',evidence_ref=? WHERE claim_token=?",
                       (evidence_ref, claim_token))
            return DiagnosticClaimReceipt(case_id, receipt["company_id"], receipt["observation_fingerprint"],
                                          owner, claim_token, "RECONCILED", evidence_ref)
