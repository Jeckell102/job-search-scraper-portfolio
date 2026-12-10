"""Evidence-bound bridge to the *existing* ordinary wrapper owner.

This module is a decision/adaptor boundary, not a new scheduler or inference
client. The host is responsible for reading the sealed producer observation,
atomically checking enrollment/source ownership, and registering or reading the
existing task. Absence of a host receipt is not proof that it is safe to retry.
"""

from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
from uuid import uuid4
from typing import Mapping

from .ats import validate_outcome_failure
from .company_events import canonical_company_fact, source_revision
from .company_repair_intake import RepairObservation, freeze_observation
from .ordinary_wrapper_queue import FIELDS
from .wrapper_handoff import (_matched_observation, _ordinary_failure_request,
                              wrapper_marker, wrapper_request_facts)


SCHEMA = "company-repair-engineering-packet-v1"
# Recovery of a transport noncommit is distinct from retrying a settled
# engineering failure. Native retry policy remains authoritative; this bridge
# grants at most one retry for an *authenticated* noncommit of admission.
MAX_ADMISSION_RESERVATIONS = 2
_SHA = re.compile(r"[a-f0-9]{64}")
_SOURCE = re.compile(r"src/job_search_helper/[A-Za-z_]\w*\.py", re.ASCII)
_TEST = re.compile(r"tests/(?:[A-Za-z_]\w*/)*test_[A-Za-z_0-9]+\.py", re.ASCII)


def _digest(value):
    return sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                             separators=(",", ":")).encode("utf-8")).hexdigest()


def _sha(value):
    return isinstance(value, str) and _SHA.fullmatch(value) is not None


def _text(value, limit=256):
    return isinstance(value, str) and 0 < len(value.strip()) <= len(value) <= limit


@dataclass(frozen=True)
class RepairEngineeringEvidence:
    """Locally assembled, private references to bounded investigation evidence.

    A successful supported-route result is routed to qualification, never sent
    to the model. A supported defect can name the existing adapter; a genuine
    unsupported capability must explain which alternatives failed and why.
    Merely naming a provider is not proof of employer/partition ownership.
    """
    company_id: str
    source_revision: str
    observation_fingerprint: str
    employer_scope: str
    kind: str  # supported_route | adapter_defect | unsupported_capability
    ownership_evidence_sha256: str
    scope_evidence_sha256: str
    attempted_components: tuple[str, ...]
    failed_behavior: str
    fixture_sha256: str
    source_targets: tuple[str, ...]
    tests: tuple[str, ...]
    expected_result: str

    def complete(self):
        if not (self.kind in {"supported_route", "adapter_defect", "unsupported_capability"}
                and all(_sha(v) for v in (self.source_revision, self.observation_fingerprint,
                                           self.ownership_evidence_sha256, self.scope_evidence_sha256))
                and _text(self.employer_scope, 512)
                and isinstance(self.attempted_components, tuple)
                and 0 < len(self.attempted_components) <= 16
                and all(_text(v) for v in self.attempted_components)
                and len(set(self.attempted_components)) == len(self.attempted_components)):
            return False
        if self.kind == "supported_route":
            return True
        return (
            _sha(self.fixture_sha256)
            and _text(self.failed_behavior, 1024)
            and _text(self.expected_result, 1024)
            and isinstance(self.source_targets, tuple)
            and 0 < len(self.source_targets) <= 12
            and all(isinstance(v, str) and _SOURCE.fullmatch(v) for v in self.source_targets)
            and len(set(self.source_targets)) == len(self.source_targets)
            and isinstance(self.tests, tuple)
            and 0 < len(self.tests) <= 20
            and all(isinstance(v, str) and _TEST.fullmatch(v) for v in self.tests)
            and len(set(self.tests)) == len(self.tests)
        )


@dataclass(frozen=True)
class NativeProducerWitness:
    """Projection of the host-owned current producer stamp and diagnostic bind.

    The reader must reopen the native marker/ordinary index and match the
    frozen diagnostic observation to the same inventory/entry, not just look
    up similar category strings. This does not replace native admission.
    """
    row: Mapping
    native_observation_sha256: str
    diagnostic_observation_fingerprint: str
    state: str  # CURRENT_MARKER or CURRENT_INDEXED_INFLIGHT


def native_producer_witness(observation, cycle, company, item, inventory, *,
                            inventory_blocked, read_indexed,
                            allow_historical_cycle=False):
    """Read-only projection from the real scraper handoff contracts.

    Use a bounded consistent snapshot of the *current* local Company, cycle,
    and unblocked Inbox evidence. `read_indexed` must check
    ordinary_wrapper_queue.present on the read-only checkpoint connection.
    An existing host admission must still recheck marker/workflow ownership.
    """
    current_cycle = company.get("Active Cycle ID") == observation.cycle_id
    historical_cycle = (
        allow_historical_cycle is True and not current_cycle
        and cycle.get("status") not in {"In Progress", "Running"}
        and source_revision(company) == observation.source_revision
        and str(company.get("Company Status", "")).strip().casefold() == "active"
        and not company.get("Claimed By") and not company.get("Claim Token")
        and str(company.get("Scan State", "")).strip().casefold() != "blocked / manual review"
    )
    if (not isinstance(observation, RepairObservation) or inventory_blocked is not False
            or not (current_cycle or historical_cycle)
            or company.get("Company ID") != observation.company_id):
        return None
    try:
        fresh = freeze_observation(
            cycle, company, item, inventory, employer_scope=observation.employer_scope,
            evidence_refs=observation.evidence_refs, manual_hold=observation.manual_hold,
            publication_pending=observation.publication_pending, retry_eligible=observation.retry_eligible,
        )
        if fresh != observation or fresh.manual_hold:
            return None
        facts = _matched_observation(cycle, company, item, inventory)
        stamp = item.get("wrapper_observation_sha256")
        if not _ordinary_failure_request(facts) or not _sha(stamp):
            return None
        if (current_cycle and company.get("Next Action") == wrapper_marker(observation.cycle_id)
                and wrapper_request_facts(cycle, company) == facts):
            state = "CURRENT_MARKER"
        elif historical_cycle and wrapper_request_facts(cycle, company) == facts:
            state = "CURRENT_SOURCE_SAME_HISTORICAL_CYCLE"
        elif (cycle.get("status") == "In Progress" and item.get("stage") in {"queued", "inventory"}
              and company.get("Scan State") != "Blocked / Manual Review"
              and read_indexed(facts, stamp) is True):
            state = "CURRENT_INDEXED_INFLIGHT"
        else:
            return None
        fact = canonical_company_fact(company)
        row = {**facts, "company": company["Company"], "ats_source": fact["ats_source"],
               "official_careers_url": fact["official_careers_url"],
               "observed_failure": validate_outcome_failure(item.get("outcome_failure"))}
        return NativeProducerWitness(row, stamp, observation.observation_fingerprint, state)
    except (KeyError, TypeError, ValueError):
        return None


@dataclass(frozen=True)
class EngineeringPacket:
    cycle_id: str
    company_id: str
    source_revision: str
    observation_fingerprint: str
    runtime_release: str
    configured_source: str
    evidence: RepairEngineeringEvidence
    category: str
    evidence_code: str
    failure_fingerprint: str
    native_observation_sha256: str
    candidate_task_id: str | None = None
    candidate_version: str | None = None

    @property
    def fingerprint(self):
        data = asdict(self)
        if self.candidate_task_id is None:
            # Preserve every previously recorded generic/legacy packet hash.
            del data["candidate_task_id"]
        if self.candidate_version is None:
            del data["candidate_version"]
        return _digest({"schema": SCHEMA, **data})

    @property
    def request_identity(self):
        return {k: getattr(self, k) for k in FIELDS}

    @property
    def operation_id(self):
        lineage = [self.company_id, self.source_revision, self.failure_fingerprint]
        if self.candidate_task_id is not None:
            # Validation consumes an existing native task, not a new lineage enrollment.
            scope = {"schema": SCHEMA, "validation_candidate": self.candidate_task_id,
                     "lineage": lineage}
            if self.candidate_version is not None:
                scope["candidate_version"] = self.candidate_version
            return _digest(scope)
        return _digest({"schema": SCHEMA, "lineage": lineage})


@dataclass(frozen=True)
class HostReceipt:
    """Narrow, authenticated projection from the existing registered-task owner.

    ABSENT is an explicit authoritative result, not a missing/unavailable
    response. Other statuses name their task (except global HELD/UNCERTAIN).
    The host's native registration spans source+failure lineage, not cycles.
    """
    state: str
    request_identity: Mapping[str, str]
    task_id: str | None = None


@dataclass(frozen=True)
class AdmissionIntent:
    """Result of atomic durable *intent* reservation by the native/case owner.

    RESERVED means this call acquired the sole right to attempt admission for
    the operation; repeated reservation must return UNCERTAIN or HELD, never
    RESERVED again. The owner may only reopen after authenticated proof of
    noncommit (not a missing transport response or an absent task query).
    This is not another task registration identity.
    """
    state: str
    operation_id: str
    packet_fingerprint: str
    intent_id: str


@dataclass(frozen=True)
class AuthenticatedNoncommitWitness:
    """Exact noncommit projection from the authenticated native receipt owner.

    The witness reader, not these shape checks, performs authentication and
    proves this operation never created work and owns no unsettled inference.
    A missing task, timeout, or unrelated cancelled call isn't this proof.
    """
    operation_id: str
    packet_fingerprint: str
    intent_id: str
    receipt_sha256: str
    state: str
    native_task_absent: bool
    unresolved_inference: bool
    late_commit_fenced: bool


_INTENT_APPLICATION_ID = 0x4352494E  # CRIN
_INTENT_SCHEMA_VERSION = 1


class AdmissionIntentLedger:
    """Private durable intent journal, never a task registry or scheduler.

    One operation per native company/source/failure lineage. A reservation is
    durable before any remote call. Restart, new cycle, missing task lookup or
    transport loss cannot grant another reservation. Only the authenticated
    host's exact noncommit receipt may reopen that specific intent. An old
    noncommit proof cannot reopen a later reservation.
    """
    def __init__(self, path):
        self.path = Path(path)
        try:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            if self.path.is_symlink() or not self.path.is_file():
                raise ValueError("Intent journal must be a regular non-symlink file.")
            with self._connect(readonly=True):
                pass
        else:
            os.close(fd)
            with closing(sqlite3.connect(self.path)) as db, db:
                db.executescript("""
                    BEGIN IMMEDIATE;
                    CREATE TABLE intents (
                        operation_id TEXT PRIMARY KEY,
                        packet_fingerprint TEXT NOT NULL,
                        intent_id TEXT NOT NULL UNIQUE,
                        state TEXT NOT NULL,
                        task_id TEXT
                    );
                    CREATE TABLE intent_history (
                        sequence INTEGER PRIMARY KEY,
                        operation_id TEXT NOT NULL,
                        packet_fingerprint TEXT NOT NULL,
                        intent_id TEXT NOT NULL,
                        state TEXT NOT NULL,
                        receipt_sha256 TEXT UNIQUE
                    );
                    PRAGMA application_id=1129466190;
                    PRAGMA user_version=1;
                    COMMIT;
                """)
            # verify initialization before returning
            with self._connect(readonly=True):
                pass

    @contextmanager
    def _connect(self, *, readonly=False):
        if self.path.is_symlink() or not self.path.is_file():
            raise ValueError("Intent journal must be a regular non-symlink file.")
        db = sqlite3.connect(self.path.resolve().as_uri() + ("?mode=ro" if readonly else "?mode=rw"),
                             uri=True, timeout=5)
        try:
            db.row_factory = sqlite3.Row
            if (db.execute("PRAGMA application_id").fetchone()[0] != _INTENT_APPLICATION_ID
                    or db.execute("PRAGMA user_version").fetchone()[0] != _INTENT_SCHEMA_VERSION):
                raise ValueError("Not a supported private engineering intent journal.")
            yield db
        finally:
            db.close()

    @contextmanager
    def _write(self):
        with self._connect() as db, db:
            db.execute("BEGIN IMMEDIATE")
            yield db

    @staticmethod
    def _get(db, operation_id):
        return db.execute("SELECT * FROM intents WHERE operation_id=?", (operation_id,)).fetchone()

    @staticmethod
    def _history(db, row, state, receipt_sha256=None):
        db.execute("INSERT INTO intent_history(operation_id,packet_fingerprint,intent_id,state,receipt_sha256) "
                   "VALUES (?,?,?,?,?)", (row["operation_id"], row["packet_fingerprint"], row["intent_id"],
                                         state, receipt_sha256))

    @staticmethod
    def _intent(row, state=None):
        return AdmissionIntent(state or row["state"], row["operation_id"], row["packet_fingerprint"], row["intent_id"])

    def current(self, operation_id):
        with self._connect(readonly=True) as db:
            row = self._get(db, operation_id)
            return self._intent(row) if row is not None else None

    def reserve(self, packet):
        if not isinstance(packet, EngineeringPacket):
            raise TypeError("An exact packet is required for intent reservation.")
        with self._write() as db:
            row = self._get(db, packet.operation_id)
            if row is not None and row["state"] != "NONCOMMIT_CONFIRMED":
                return self._intent(row, "REGISTERED" if row["state"] == "REGISTERED" else "UNCERTAIN")
            attempts = db.execute(
                "SELECT COUNT(*) FROM intent_history WHERE operation_id=? AND state='RESERVED'",
                (packet.operation_id,)).fetchone()[0]
            if attempts >= MAX_ADMISSION_RESERVATIONS:
                return self._intent(row, "HELD")
            intent_id = uuid4().hex
            db.execute("INSERT INTO intents(operation_id,packet_fingerprint,intent_id,state) VALUES(?,?,?,'RESERVED') "
                       "ON CONFLICT(operation_id) DO UPDATE SET packet_fingerprint=excluded.packet_fingerprint,"
                       "intent_id=excluded.intent_id,state='RESERVED',task_id=NULL",
                       (packet.operation_id, packet.fingerprint, intent_id))
            row = self._get(db, packet.operation_id)
            self._history(db, row, "RESERVED")
            return self._intent(row)

    def record_registered(self, packet, intent, receipt):
        """Seal the observed existing native task; does not create/edit a task."""
        if (not isinstance(intent, AdmissionIntent) or intent.operation_id != packet.operation_id
                or intent.packet_fingerprint != packet.fingerprint
                or _receipt_decision(receipt, packet).state != "EXISTING_HOST_TASK"):
            raise ValueError("Registration lacks an exact native owner receipt.")
        with self._write() as db:
            row = self._get(db, packet.operation_id)
            if (row is None or row["packet_fingerprint"] != packet.fingerprint
                    or row["intent_id"] != intent.intent_id):
                raise ValueError("Registration refers to a stale intent.")
            if row["state"] == "REGISTERED" and row["task_id"] == receipt.task_id:
                return self._intent(row)
            if row["state"] != "RESERVED":
                raise ValueError("Registration intent was already settled differently.")
            db.execute("UPDATE intents SET state='REGISTERED',task_id=? WHERE operation_id=?",
                       (receipt.task_id, packet.operation_id))
            self._history(db, row, "REGISTERED")
            return self._intent(row, "REGISTERED")

    def reopen_registered(self, packet, intent):
        """Open one bounded retry after an authenticated infrastructure hold."""
        if (not isinstance(intent, AdmissionIntent)
                or intent.state != "REGISTERED"
                or intent.operation_id != packet.operation_id
                or intent.packet_fingerprint != packet.fingerprint):
            return None
        with self._write() as db:
            row = self._get(db, packet.operation_id)
            if (row is None or row["state"] != "REGISTERED"
                    or row["intent_id"] != intent.intent_id
                    or row["packet_fingerprint"] != packet.fingerprint):
                return None
            retries = db.execute(
                "SELECT COUNT(*) FROM intent_history WHERE operation_id=? AND state='RETRY_RESERVED'",
                (packet.operation_id,)).fetchone()[0]
            if retries >= 1:
                return None
            retry_id = uuid4().hex
            db.execute("UPDATE intents SET packet_fingerprint=?,intent_id=?,state='RESERVED',task_id=NULL "
                       "WHERE operation_id=?", (packet.fingerprint, retry_id, packet.operation_id))
            row = self._get(db, packet.operation_id)
            self._history(db, row, "RETRY_RESERVED")
            return self._intent(row, "RESERVED")

    def reconcile_noncommit(self, packet, read_authenticated_witness):
        """Bind exact prior intent to native authenticated noncommit evidence.

        Callers MUST perform the authenticated owner query, not a local cache
        or a model's assertion, in read_authenticated_witness. A late proof for
        a previous reservation or another packet never settles this one.
        """
        pending = self.current(packet.operation_id)
        if pending is None or pending.state != "RESERVED" or pending.packet_fingerprint != packet.fingerprint:
            return False
        try:
            proof = read_authenticated_witness(pending)
        except Exception:
            return False
        if (not isinstance(proof, AuthenticatedNoncommitWitness)
                or proof.state != "NOT_COMMITTED"
                or proof.operation_id != pending.operation_id
                or proof.packet_fingerprint != pending.packet_fingerprint
                or proof.intent_id != pending.intent_id
                or proof.native_task_absent is not True
                or proof.unresolved_inference is not False
                or proof.late_commit_fenced is not True
                or not _sha(proof.receipt_sha256)):
            return False
        with self._write() as db:
            row = self._get(db, pending.operation_id)
            if row is None or self._intent(row) != pending:
                return False
            if db.execute("SELECT 1 FROM intent_history WHERE receipt_sha256=?",
                          (proof.receipt_sha256,)).fetchone():
                return False
            self._history(db, row, "NONCOMMIT_CONFIRMED", proof.receipt_sha256)
            db.execute("UPDATE intents SET state='NONCOMMIT_CONFIRMED' WHERE operation_id=?",
                       (pending.operation_id,))
            return True


@dataclass(frozen=True)
class EscalationDecision:
    state: str
    packet: EngineeringPacket | None = None
    task_id: str | None = None


_HELD_DISPOSITIONS = {
    "manual_hold", "access_hold", "access_denied", "publication_only",
    "publication_recovery", "sync_recovery", "retry", "temporary_retry",
    "retry_eligible", "retry_hold", "complete", "ignore", "no_failure",
    "diagnostic_hold", "existing_retry_policy",
}


def _matches_receipt(receipt, packet):
    if not isinstance(receipt, HostReceipt):
        return False
    if not isinstance(receipt.request_identity, Mapping):
        return False
    identity = dict(receipt.request_identity)
    if packet.candidate_task_id is not None:
        if identity != packet.request_identity or receipt.state == "ABSENT":
            return False
        if receipt.state not in {"HELD", "UNCERTAIN", "DISPATCHING"}:
            return receipt.task_id == packet.candidate_task_id
        if receipt.task_id not in {None, packet.candidate_task_id}:
            return False
    return (_ordinary_failure_request(identity)
            and all(identity[k] == packet.request_identity[k] for k in FIELDS if k != "cycle_id")
            and (receipt.state != "ABSENT" or identity == packet.request_identity))


def _receipt_decision(receipt, packet):
    if not _matches_receipt(receipt, packet):
        return EscalationDecision("HOST_RECEIPT_UNVERIFIED", packet)
    if receipt.state in {"DISPATCHING", "UNCERTAIN"}:
        return EscalationDecision("RECONCILE_ORIGINAL_RECEIPT", packet, receipt.task_id)
    if receipt.state == "HELD":
        return EscalationDecision("HOST_HELD", packet)
    if receipt.state == "CANDIDATE_READY" and receipt.task_id is not None:
        # The exact offline candidate already owns a native row, but it has
        # not yet been admitted to the live-validation lane. The selected
        # owner must re-read and atomically pause/reuse that row; this is not
        # generic absence or a pickup fallback.
        return EscalationDecision("READY_FOR_HOST", packet)
    if receipt.state == "ABSENT" and receipt.task_id is None:
        return EscalationDecision("READY_FOR_HOST", packet)
    if (receipt.state in {"REGISTERED", "RUNNING", "SETTLED"}
            and isinstance(receipt.task_id, str)
            and re.fullmatch(r"WRAP-[a-f0-9]{10}", receipt.task_id)):
        return EscalationDecision("EXISTING_HOST_TASK", packet, receipt.task_id)
    return EscalationDecision("HOST_RECEIPT_UNVERIFIED", packet)


def _current_company_matches(current, observation):
    # Canonical source revision does not include Company name or claim/manual
    # controls. Recompute it from the unique full current local Company and
    # require every non-revision authority field separately.
    if not isinstance(current, Mapping):
        return False
    return (
        current.get("Company ID") == observation.company_id
        and current.get("Company") == observation.company_name
        and current.get("Official Careers URL") == observation.configured_source
        and str(current.get("Company Status", "")).strip().casefold() == "active"
        and not current.get("Claimed By") and not current.get("Claim Token")
        and str(current.get("Scan State", "")).strip().casefold() != "blocked / manual review"
        and source_revision(current) == observation.source_revision
    )


def plan_escalation(observation, evidence, *, read_current_company,
                    read_typed_producer, read_host_receipt, candidate_task_id=None, candidate_version=None):
    """Plan using read-only callbacks to the current source and native owner.

    No callback is invoked for holds, retries or publication-only cases.
    The Company reader must return one exact current full local Company row
    (None if missing/ambiguous); canonical revision alone is not sufficient
    for rename, manual hold or claim controls.
    The typed producer reader must reopen the exact existing indexed/marked
    request via the host's current native observation reader (not manufacture
    a wrapper request from a diagnostic case). It returns NativeProducerWitness
    or None. An unsupported capability without a matching typed row stays held.
    """
    if not isinstance(observation, RepairObservation):
        raise TypeError("Freeze the diagnostic observation before escalation.")
    if candidate_task_id is not None and not (isinstance(candidate_task_id, str)
                                                and re.fullmatch(r"WRAP-[a-f0-9]{10}", candidate_task_id)):
        raise ValueError("Invalid selected validation task identity.")
    if candidate_version is not None and (candidate_task_id is None or not _sha(candidate_version)):
        raise ValueError("Invalid selected validation candidate version.")
    disposition = observation.disposition
    if (observation.manual_hold or observation.publication_pending or observation.retry_eligible
            or observation.failure_category in {"access_denied", "temporary_transport"}
            or disposition in _HELD_DISPOSITIONS
            or observation.inventory_status not in {"partial", "unsupported", "failed"}):
        return EscalationDecision("NOT_ENGINEERING_ELIGIBLE")
    if not isinstance(evidence, RepairEngineeringEvidence) or not evidence.complete():
        return EscalationDecision("INVESTIGATION_EVIDENCE_MISSING")
    if any(getattr(evidence, k) != getattr(observation, k) for k in (
            "company_id", "source_revision", "observation_fingerprint", "employer_scope")):
        return EscalationDecision("EVIDENCE_SCOPE_CHANGED")
    try:
        current = read_current_company(observation.company_id)
        if not _current_company_matches(current, observation):
            return EscalationDecision("SOURCE_SUPERSEDED_OR_UNAVAILABLE")
    except Exception:  # authority unavailable is never permission to proceed
        return EscalationDecision("SOURCE_SUPERSEDED_OR_UNAVAILABLE")
    if evidence.kind == "supported_route":
        return EscalationDecision("COLLECTOR_ROUTE_QUALIFICATION")

    try:
        witness = read_typed_producer(observation)
    except Exception:
        return EscalationDecision("TYPED_PRODUCER_UNAVAILABLE")
    if witness is None:
        return EscalationDecision("UNSUPPORTED_AWAITING_TYPED_ENROLLMENT" if
                                  evidence.kind == "unsupported_capability" else "TYPED_PRODUCER_MISSING")
    if (not isinstance(witness, NativeProducerWitness)
            or witness.state not in {"CURRENT_MARKER", "CURRENT_INDEXED_INFLIGHT",
                                     "CURRENT_SOURCE_SAME_HISTORICAL_CYCLE"}
            or not _sha(witness.native_observation_sha256)
            or witness.diagnostic_observation_fingerprint != observation.observation_fingerprint):
        return EscalationDecision("TYPED_PRODUCER_MISMATCH")
    row = witness.row
    if not isinstance(row, Mapping) or not all(k in row for k in FIELDS):
        return EscalationDecision("TYPED_PRODUCER_MISMATCH")
    request = {k: row[k] for k in FIELDS}
    observed = validate_outcome_failure(row.get("observed_failure"))
    if (not _ordinary_failure_request(request) or observed is None
            or row.get("company") != observation.company_name
            or row.get("official_careers_url") != canonical_company_fact(current)["official_careers_url"]
            or row.get("ats_source") != canonical_company_fact(current)["ats_source"]
            or any(request[k] != getattr(observation, k) for k in (
                "company_id", "cycle_id", "source_revision"))
            or request["category"] != observation.failure_category
            or request["evidence_code"] != observation.evidence_code
            or any(observed[k] != request[k] for k in ("category", "evidence_code"))):
        return EscalationDecision("TYPED_PRODUCER_MISMATCH")
    packet = EngineeringPacket(
        observation.cycle_id, observation.company_id, observation.source_revision,
        observation.observation_fingerprint, observation.runtime_release,
        observation.configured_source, evidence, request["category"],
        request["evidence_code"], request["failure_fingerprint"], witness.native_observation_sha256, candidate_task_id, candidate_version,
    )
    try:
        return _receipt_decision(read_host_receipt(packet.request_identity), packet)
    except Exception:
        return EscalationDecision("HOST_RECEIPT_UNVERIFIED", packet)


def dispatch_escalation(observation, evidence, *, read_current_company,
                        read_typed_producer, read_host_receipt, reserve_existing, admit_existing,
                        enabled=False, settle_existing=None, retry_registered=None, candidate_task_id=None, candidate_version=None):
    """Default-off bridge to native host admission (never calls inference).

    The injected adapter is the native guarded registration/receipt owner. It
    must atomically recheck the original producer and revision, existing task
    registry, owner controls, and unresolved inference before admitting; it
    must persist its own receipt. It may not be an arbitrary task creator.
    This function never authorizes a production wrapper release. Staged
    wrapper M5 selection and M6 approval/admission are independent; an offline
    accepted candidate is not deployment or learning-promotion proof.
    This helper cannot confer enrollment rights or turn an uncertain result
    into permission for another call. Repeated requests read the same lineage.
    """
    if enabled is not True:
        return EscalationDecision("DISPATCH_DISABLED")
    decision = plan_escalation(observation, evidence,
                               read_current_company=read_current_company,
                               read_typed_producer=read_typed_producer,
                               read_host_receipt=read_host_receipt, candidate_task_id=candidate_task_id,
                               candidate_version=candidate_version)
    if decision.state != "READY_FOR_HOST":
        return decision
    packet = decision.packet
    try:
        intent = reserve_existing(packet)
    except Exception:
        return EscalationDecision("ADMISSION_INTENT_UNVERIFIED", packet)
    if (not isinstance(intent, AdmissionIntent)
            or intent.operation_id != packet.operation_id
            or not isinstance(intent.intent_id, str)
            or not re.fullmatch(r"[a-f0-9]{32}", intent.intent_id)):
        return EscalationDecision("ADMISSION_INTENT_UNVERIFIED", packet)
    if intent.state == "UNCERTAIN":
        return EscalationDecision("RECONCILE_ORIGINAL_RECEIPT", packet)
    if intent.state == "HELD":
        return EscalationDecision("HOST_HELD", packet)
    if intent.state == "REGISTERED":
        if not callable(retry_registered):
            return EscalationDecision("HOST_HELD", packet)
        try:
            intent = retry_registered(packet, intent)
        except Exception:
            return EscalationDecision("HOST_HELD", packet)
        if (not isinstance(intent, AdmissionIntent)
                or intent.operation_id != packet.operation_id
                or intent.packet_fingerprint != packet.fingerprint):
            return EscalationDecision("HOST_HELD", packet)
        if intent.state == "REUSE_REGISTERED":
            existing = _receipt_decision(read_host_receipt(packet.request_identity), packet)
            if existing.state == "EXISTING_HOST_TASK":
                return EscalationDecision("HOST_TASK_CONFIRMED", packet, existing.task_id)
            return EscalationDecision("HOST_HELD", packet)
        if intent.state != "RESERVED":
            return EscalationDecision("HOST_HELD", packet)
    if intent.state != "RESERVED" or intent.packet_fingerprint != packet.fingerprint:
        return EscalationDecision("ADMISSION_INTENT_UNVERIFIED", packet)
    # The reservation itself may wait for a writer. Re-read exact full
    # Company, native stamp and task ownership before invoking native
    # admission; native owner still must perform the same checks atomically.
    fresh = plan_escalation(observation, evidence,
                            read_current_company=read_current_company,
                            read_typed_producer=read_typed_producer,
                            read_host_receipt=read_host_receipt, candidate_task_id=candidate_task_id,
                               candidate_version=candidate_version)
    if fresh.state != "READY_FOR_HOST":
        return fresh
    if fresh.packet.fingerprint != packet.fingerprint:
        return EscalationDecision("TYPED_PRODUCER_MISMATCH")
    try:
        result = admit_existing(packet, intent)
    except Exception:
        # Native owner must reconcile any possibly committed assignment.
        return EscalationDecision("RECONCILE_ORIGINAL_RECEIPT", packet)
    try:
        outcome = _receipt_decision(result, packet)
    except Exception:
        return EscalationDecision("RECONCILE_ORIGINAL_RECEIPT", packet)
    if outcome.state == "EXISTING_HOST_TASK":
        if settle_existing is not None:
            try:
                settled = settle_existing(packet, intent, result)
                if (not isinstance(settled, AdmissionIntent) or settled.state != "REGISTERED"
                        or settled.operation_id != intent.operation_id
                        or settled.packet_fingerprint != intent.packet_fingerprint
                        or settled.intent_id != intent.intent_id):
                    return EscalationDecision("RECONCILE_ORIGINAL_RECEIPT", packet, outcome.task_id)
            except Exception:
                return EscalationDecision("RECONCILE_ORIGINAL_RECEIPT", packet, outcome.task_id)
        return EscalationDecision("HOST_TASK_CONFIRMED", packet, outcome.task_id)
    if outcome.state in {"HOST_HELD", "RECONCILE_ORIGINAL_RECEIPT"}:
        return outcome
    # ABSENT/malformed responses after admission are uncertain, not retryable.
    return EscalationDecision("RECONCILE_ORIGINAL_RECEIPT", packet)


@dataclass(frozen=True)
class LearningRecord:
    packet_fingerprint: str
    candidate_sha256: str
    outcome: str
    decisive_test_sha256: str
    release_receipt_sha256: str | None = None
    reusable: bool = False


@dataclass(frozen=True)
class QualificationWitness:
    packet_fingerprint: str
    candidate_sha256: str
    decisive_test_sha256: str
    independent_result: str
    release_receipt_sha256: str | None = None
    installed_readback: str | None = None
    installed_release_id: str | None = None
    current_release_id: str | None = None
    current_source_revision: str | None = None
    release_state: str | None = None
    release_approval_state: str | None = None
    release_authorization_sha256: str | None = None


def capture_learning(packet, candidate_sha256, outcome, decisive_test_sha256, *,
                     read_qualification_witness):
    """Retain failures for diagnosis; only host-qualified exact installed proof
    can be reusable. Callback reads existing independent evidence, not claims
    supplied by a candidate/model. The record does not write the library.
    """
    if not (isinstance(packet, EngineeringPacket) and _sha(candidate_sha256)
            and _sha(decisive_test_sha256)
            and outcome in {"FAILED", "UNRESOLVED", "OFFLINE_PASS", "QUALIFIED"}):
        raise ValueError("Learning needs an exact engineering packet and test evidence.")
    if outcome != "QUALIFIED":
        return LearningRecord(packet.fingerprint, candidate_sha256, outcome, decisive_test_sha256)
    try:
        witness = read_qualification_witness(packet, candidate_sha256)
    except Exception:
        witness = None
    if (not isinstance(witness, QualificationWitness)
            or witness.packet_fingerprint != packet.fingerprint
            or witness.candidate_sha256 != candidate_sha256
            or witness.decisive_test_sha256 != decisive_test_sha256
            or witness.independent_result != "PASS"
            or witness.installed_readback != "PASS"
            or not isinstance(witness.installed_release_id, str)
            or not re.fullmatch(r"REL-[a-f0-9]{24}", witness.installed_release_id)
            or witness.current_release_id != witness.installed_release_id
            or witness.release_state != "COMPLETE"
            # An independently accepted *offline* staged wrapper candidate
            # is not a production release. The current cross-employer M5/M6
            # project may continue research while its deployment remains held.
            or witness.release_approval_state != "AUTHORIZED"
            or not _sha(witness.release_authorization_sha256)
            or witness.current_source_revision != packet.source_revision
            or not _sha(witness.release_receipt_sha256)):
        return LearningRecord(packet.fingerprint, candidate_sha256, "UNCONFIRMED_QUALIFICATION",
                              decisive_test_sha256)
    return LearningRecord(packet.fingerprint, candidate_sha256, outcome, decisive_test_sha256,
                          witness.release_receipt_sha256, True)
