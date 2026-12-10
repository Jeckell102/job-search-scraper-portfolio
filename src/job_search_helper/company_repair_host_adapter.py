"""Staged, default-off bridge to the native ordinary engineering host.

The serving host is not modified by this module. Existing native pickup has
read_engineering_requests(), integration(), _registration(), create_or_read()
and catch_up(), but lacks an evidence-packet-bound, atomic selected *paused*
enrollment endpoint and authenticated operation-level noncommit/late-commit
fence. A raw catch_up() is NOT that endpoint: it selects via its cursor,
creates a draft, rechecks the reader and invokes pilot-start (may start model
work). It also does not consume this packet/fixture/intent. This adapter
therefore holds on the existing host after read-only projection. The explicit
selected-owner capability below is a prospective staged interface, exercised
only with fixture owners. No release or inference API is exposed.
"""
from dataclasses import dataclass
from hashlib import sha256
import re
import sqlite3
import os
from typing import Callable, Mapping

from .company_repair_escalation import (
    AdmissionIntent, AuthenticatedNoncommitWitness, EngineeringPacket, HostReceipt,
    RepairEngineeringEvidence, native_producer_witness, plan_escalation,
)
from .company_repair_intake import RepairObservation
from .ordinary_wrapper_attempts import _lineage, attempt_key
from .ordinary_wrapper_queue import FIELDS
from .wrapper_handoff import _ordinary_failure_request

SELECTED_OWNER_CONTRACT = "company-repair-selected-paused-v1"
RELEASE_STATE = "STAGED_WRAPPER_M6_NOT_AUTHORIZED"
MAX_EVIDENCE_BYTES = 4 * 1024 * 1024


@dataclass(frozen=True)
class NativeSnapshot:
    """Already-open, consistent local readback; never fetch by packet URL."""
    cycle: dict
    company: dict
    item: dict
    inventory: dict
    inventory_blocked: bool
    read_indexed: Callable


@dataclass(frozen=True)
class NativeControls:
    """Observed native owner controls from an authoritative consistent reader."""
    pickup_enabled: bool
    stopped: bool
    queue_enabled: bool
    campaign_enabled: bool
    autopilot_enabled: bool
    pilot_active: bool
    other_work_active: bool
    unresolved_inference: bool

    @property
    def idle_for_new_engineering(self):
        return self.pickup_enabled is True and all(v is False for v in (
            self.stopped, self.queue_enabled, self.campaign_enabled, self.autopilot_enabled,
            self.pilot_active, self.other_work_active, self.unresolved_inference,
        ))


def _request(row):
    if not isinstance(row, Mapping) or any(key not in row for key in FIELDS):
        return None
    request = {k: row[k] for k in FIELDS}
    return request if _ordinary_failure_request(request) else None


def _verified_native_lineage(db, request):
    """Check every native key for this exact lineage before registry policy.

    Legacy pickup's INNER JOIN can hide dangling primary/successor entries;
    _lineage itself stops at the first missing sequential attempt. Enumerate
    the actual lineage keys, then let the existing native _lineage validate
    joined task identity and predecessors. Disagreeing key sets detect holes,
    malformed attempt names, orphan successors and hidden later attempts.
    This is read-only integrity checking, not a second identity decision.
    """
    primary = attempt_key(request, 1)
    digest = primary.rsplit(":", 1)[1]
    keys = {row[0] for row in db.execute(
        "SELECT key FROM settings WHERE key=? OR key GLOB ? LIMIT 129",
        (primary, "ordinary_wrapper_request:*:" + digest))}
    if len(keys) > 128:
        raise ValueError("Native registry lineage exceeds bounded readback.")
    lineage, next_key = _lineage(db, request)
    expected = {attempt_key(request, index): state for index, state in enumerate(lineage, 1)}
    if keys != set(expected) or next_key != attempt_key(request, len(lineage) + 1):
        raise ValueError("Native registry lineage is incomplete or inconsistent.")
    return expected, next_key


def native_owner_receipt(db, row, *, registration, prior_engineering_attempt, controls):
    """Project the *existing* native registry without creating another owner.

    On the actual host supply sheet_wrapper_pickup._registration and
    prior_engineering_attempt with a read-only snapshot. _registration's third
    value is a candidate predecessor: it must not be mistaken for no work.
    A missing/dangling/ambiguous registry is not ABSENT. No generic host retry
    decisions are promoted by this bridge.
    """
    request = _request(row)
    if request is None or not isinstance(controls, NativeControls):
        return None
    try:
        # Validate the entire exact native lineage before native policy.
        # Native policy remains sole authority for selecting existing owners.
        if os.environ.get('WRAPPER_WORKFLOW_REPAIR_PILOT') == 'ordinary':
            lineage, next_key = _verified_native_lineage(db, request)
        else:
            lineage, next_key = {}, None
        state, key, predecessor = registration(db, row)
        if not isinstance(key, str) or not key:
            return None
        if controls.unresolved_inference is True:
            return HostReceipt("UNCERTAIN", request)
        if state is not None:
            if (os.environ.get('WRAPPER_WORKFLOW_REPAIR_PILOT') == 'ordinary'
                    and (key not in lineage or lineage[key] != state)):
                return None
            original = _request(state.get("sheet_wrapper_request")) if isinstance(state, Mapping) else None
            task_id = state.get("id") if isinstance(state, Mapping) else None
            if (original is None or any(original[k] != request[k] for k in FIELDS if k != "cycle_id")
                    or not isinstance(task_id, str) or not re.fullmatch(r"WRAP-[a-f0-9]{10}", task_id)):
                return None
            native_status = state.get("status")
            if native_status in {"RUNNING", "PAUSING", "QUEUED"}:
                status = "RUNNING"
            elif native_status == "AWAITING_LIVE_VALIDATION":
                return HostReceipt("CANDIDATE_READY", original, task_id)
            elif native_status in {"PAUSED", "PAUSED_BLOCKED", "PAUSED_BUDGET", "PAUSED_ERROR",
                                   "PAUSED_NO_PROGRESS", "PAUSED_TEST_FAILURE", "PAUSED_FILES_CHANGED",
                                   "LIVE_VALIDATED",
                                   "REVIEW_COMPLETE_LIVE_NOT_VALIDATED"}:
                status = "REGISTERED" if native_status == "PAUSED" else "SETTLED"
            else:
                # Unknown host status cannot grant another task.
                return None
            return HostReceipt(status, original, task_id)
        if predecessor is not None or prior_engineering_attempt(db, row):
            return HostReceipt("HELD", request)
        # Even a valid native lineage must not be treated as new absence if
        # another native policy/version skipped it. Unknown proposed key is
        # also not proof of absence.
        if lineage or key != next_key:
            return None
        if not controls.idle_for_new_engineering:
            return HostReceipt("HELD", request)
        return HostReceipt("ABSENT", request)
    except (AttributeError, LookupError, TypeError, ValueError, OSError, sqlite3.Error):
        return None


def native_assignment_matches(packet, row, assignment):
    """Assert exact native integration(row) whitelist and employer binding.

    The future selected enrollment must keep this exact scope and must not
    silently widen it (legacy generic create_or_read may add a company module).
    """
    if not isinstance(packet, EngineeringPacket) or not isinstance(assignment, Mapping):
        return False
    required = {
        "company_id": packet.company_id, "company": row.get("company"),
        "configured_url": row.get("official_careers_url"), "ats": row.get("ats_source"),
        "work_order": f"ordinary-wrapper/{packet.category}/{packet.evidence_code}",
    }
    if (set(assignment) != {*required, "source_targets", "tests"}
            or _request(row) != packet.request_identity
            or any(assignment.get(k) != v for k, v in required.items())):
        return False
    for field, expected in (("source_targets", packet.evidence.source_targets), ("tests", packet.evidence.tests)):
        actual = assignment.get(field)
        if not isinstance(actual, (tuple, list)) or not all(isinstance(v, str) for v in actual):
            return False
        if len(actual) != len(set(actual)) or set(actual) != set(expected):
            return False
    return True


def evidence_files_match(packet, read_evidence):
    """Verify content-addressed private fixtures by authoritative bounded reader.

    The reader must return bytes for the exact digest, not a candidate path,
    model claim, raw URL, or an unrestricted workspace lookup.
    """
    for kind, expected in (("ownership", packet.evidence.ownership_evidence_sha256),
                           ("employer_scope", packet.evidence.scope_evidence_sha256),
                           ("failing_fixture", packet.evidence.fixture_sha256)):
        try:
            data = read_evidence(kind, expected)
        except Exception:
            return False
        if (type(data) is not bytes or not 0 < len(data) <= MAX_EVIDENCE_BYTES
                or sha256(data).hexdigest() != expected):
            return False
    return True


@dataclass(frozen=True)
class SelectedOwnerAdmissionReceipt:
    """Authenticated readback of the exact native operation tied to a PAUSED task.

    The prospective selected owner must persist this atomically with native
    registration and expose read_authenticated_admission(). A SHA/shape is
    not authentication; use only the owner-controlled reviewed endpoint.
    """
    operation_id: str
    packet_fingerprint: str
    intent_id: str
    receipt_sha256: str
    task_state: str
    host_receipt: HostReceipt


class StagedNativeHostAdapter:
    """Read current typed/native owner state, prepare exact selected offline work.

    All readers are injected to keep production connections outside the new
    module. In the absence of the selected-owner capability, it returns HELD
    without calling catch_up/create_or_read.
    """
    def __init__(self, observation, evidence, *, read_current_company,
                 read_native_snapshot, read_engineering_requests, read_owner,
                 integration, read_evidence, selected_owner=None, enabled=False,
                 allow_historical_cycle=False, candidate_task_id=None):
        if not isinstance(observation, RepairObservation) or not isinstance(evidence, RepairEngineeringEvidence):
            raise TypeError("An exact diagnostic observation and engineering evidence are required.")
        self.observation = observation
        self.evidence = evidence
        self.read_current_company = read_current_company
        self.read_native_snapshot = read_native_snapshot
        self.read_engineering_requests = read_engineering_requests
        self.read_owner = read_owner
        self.integration = integration
        self.read_evidence = read_evidence
        self.selected_owner = selected_owner
        self.enabled = enabled
        self.allow_historical_cycle = allow_historical_cycle is True
        self.candidate_task_id = candidate_task_id

    @property
    def release_state(self):
        return RELEASE_STATE

    def read_typed_producer(self, observation):
        if observation != self.observation:
            return None
        snap = self.read_native_snapshot(observation)
        if not isinstance(snap, NativeSnapshot):
            return None
        witness = native_producer_witness(
            observation, snap.cycle, snap.company, snap.item, snap.inventory,
            inventory_blocked=snap.inventory_blocked, read_indexed=snap.read_indexed,
            allow_historical_cycle=self.allow_historical_cycle,
        )
        if witness is None:
            return None
        # Existing sheet_wrapper_rows.read_engineering_requests is read-only.
        # Do not call between_scrape_repairs.engineering_requests: its legacy
        # compatibility reader may backfill/checkpoint the native index.
        request = _request(witness.row)
        rows = self.read_engineering_requests([request])
        if not isinstance(rows, (list, tuple)) or len(rows) != 1 or rows[0] != witness.row:
            return None
        return witness

    @property
    def selected_interface_available(self):
        owner = self.selected_owner
        return (owner is not None and getattr(owner, "contract", None) == SELECTED_OWNER_CONTRACT
                and getattr(owner, "offline_paused_only", None) is True
                and callable(getattr(owner, "admit_exact_paused", None))
                and callable(getattr(owner, "read_authenticated_admission", None))
                and callable(getattr(owner, "read_authenticated_noncommit", None)))

    def read_host_receipt(self, identity):
        witness = self.read_typed_producer(self.observation)
        if witness is None or _request(witness.row) != identity:
            return None
        receipt = self.read_owner(witness.row)
        if not isinstance(receipt, HostReceipt):
            return None
        if self.candidate_task_id is not None:
            if receipt.state in {"HELD", "UNCERTAIN", "DISPATCHING"}:
                return receipt
            if receipt.task_id != self.candidate_task_id or receipt.request_identity != identity:
                return HostReceipt("HELD", identity)
        # Preserve existing native receipt visibility even while off/held.
        if receipt.state != "ABSENT":
            return receipt
        if self.enabled is not True or not self.selected_interface_available:
            return HostReceipt("HELD", identity)
        # Reject a known evidence/assignment mismatch before consuming the
        # durable admission reservation. Both checks repeat immediately before
        # admission; the selected owner must check them atomically once more.
        observation = self.observation
        packet = EngineeringPacket(
            observation.cycle_id, observation.company_id, observation.source_revision,
            observation.observation_fingerprint, observation.runtime_release,
            observation.configured_source, self.evidence, identity["category"],
            identity["evidence_code"], identity["failure_fingerprint"], witness.native_observation_sha256,
        )
        if (not native_assignment_matches(packet, witness.row, self.integration(witness.row))
                or not evidence_files_match(packet, self.read_evidence)):
            return HostReceipt("HELD", identity)
        return receipt

    def _preflight(self, packet, intent):
        """Private exact re-read before calling future atomic owner endpoint."""
        if self.enabled is not True:
            return None
        if not self.selected_interface_available or not isinstance(packet, EngineeringPacket):
            return None
        if (not isinstance(intent, AdmissionIntent) or intent.state != "RESERVED"
                or intent.operation_id != packet.operation_id
                or intent.packet_fingerprint != packet.fingerprint):
            return None
        decision = plan_escalation(
            self.observation, self.evidence,
            read_current_company=self.read_current_company,
            read_typed_producer=self.read_typed_producer,
            read_host_receipt=self.read_host_receipt,
            candidate_task_id=packet.candidate_task_id,
            candidate_version=packet.candidate_version,
        )
        if decision.state != "READY_FOR_HOST" or decision.packet != packet:
            return None
        witness = self.read_typed_producer(self.observation)
        if (witness is None or witness.native_observation_sha256 != packet.native_observation_sha256
                or _request(witness.row) != packet.request_identity):
            return None
        assignment = self.integration(witness.row)
        if not native_assignment_matches(packet, witness.row, assignment) or not evidence_files_match(packet, self.read_evidence):
            return None
        return witness.row, assignment

    def admit_existing(self, packet, intent):
        """Prospective selected endpoint call. Never fall back to catch_up.

        The owner must atomically recheck row/stamp and fixture manifest under
        its own registry/control/source fence, create-or-read exactly one
        native task *paused*, and commit an operation-bound admission receipt.
        It must never start the worker. Any unknown/malformed response holds.
        """
        evidence = self._preflight(packet, intent)
        if evidence is None:
            return HostReceipt("HELD", packet.request_identity)
        row, assignment = evidence
        receipt = self.selected_owner.admit_exact_paused(
            packet=packet, intent=intent, expected_native_row=row,
            expected_assignment=assignment,
        )
        # HELD and UNCERTAIN are only hold recommendations, never proof of
        # noncommit. Local durable reservation still owns recovery.
        if isinstance(receipt, HostReceipt) and receipt.state in {"HELD", "UNCERTAIN"}:
            if receipt.request_identity == packet.request_identity:
                return receipt
            return HostReceipt("UNCERTAIN", packet.request_identity)
        if (not isinstance(receipt, SelectedOwnerAdmissionReceipt)
                or receipt.operation_id != intent.operation_id
                or receipt.packet_fingerprint != intent.packet_fingerprint
                or receipt.intent_id != intent.intent_id
                or not isinstance(receipt.receipt_sha256, str)
                or not re.fullmatch(r"[a-f0-9]{64}", receipt.receipt_sha256)
                or receipt.task_state != "PAUSED"
                or not isinstance(receipt.host_receipt, HostReceipt)
                or receipt.host_receipt.state != "REGISTERED"
                or receipt.host_receipt.request_identity != packet.request_identity):
            return HostReceipt("UNCERTAIN", packet.request_identity)
        # Neither a transport-success reply nor a locally computed digest is
        # enough: exact operation readback and native task registry must agree.
        committed = self.selected_owner.read_authenticated_admission(intent)
        if committed != receipt or self.read_owner(row) != receipt.host_receipt:
            return HostReceipt("UNCERTAIN", packet.request_identity)
        return receipt.host_receipt

    def read_authenticated_noncommit(self, intent):
        """No current native endpoint can supply this operation-level proof."""
        if not self.selected_interface_available or self.enabled is not True:
            return None
        result = self.selected_owner.read_authenticated_noncommit(intent)
        return result if isinstance(result, AuthenticatedNoncommitWitness) else None
