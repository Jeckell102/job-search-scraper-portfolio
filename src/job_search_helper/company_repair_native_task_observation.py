"""Observe or controller-admit one exact ordinary native wrapper task.

The wrapper owner supplies its already-open read-only transaction and the
scraper owner supplies the current typed observation readers. This module has
no database opener, task creator, worker, scheduler, or inference entrypoint.
"""
from dataclasses import dataclass, replace
from contextlib import nullcontext
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from .company_repair_escalation import (
    AdmissionIntent, AdmissionIntentLedger, EscalationDecision,
    dispatch_escalation, plan_escalation,
)
from .company_repair_host_adapter import (
    NativeControls, StagedNativeHostAdapter, native_owner_receipt,
    _verified_native_lineage, evidence_files_match,
)


@dataclass(frozen=True)
class NativeTaskObservation:
    decision: EscalationDecision
    native_task_sha256: str | None = None
    native_registry_sha256: str | None = None
    registered_cycle_id: str | None = None
    native_status: str | None = None


@dataclass(frozen=True)
class NativeValidationResult:
    """Result of one controller-owned, read-only wrapper validation handoff."""
    decision: EscalationDecision
    validation: object | None = None
    feedback: object | None = None


def admit_and_validate_native_task(observation, evidence, *, controller_lock,
                                   intent_ledger, adapter, validate,
                                   record_feedback=None):
    """Admit exactly one offline-ready case, then run its clean validator.

    The caller is the wrapper controller and owns ``controller_lock``.  The
    selected native owner is carried by ``adapter``; this operation never
    calls ordinary pickup/catch-up, starts a worker, publishes jobs, or turns
    an observation into permission.  ``validate`` runs only after the adapter
    has authenticated the operation-bound PAUSED task and readback.

    ``validate`` and ``record_feedback`` receive the exact packet decision so
    their receipts can remain bound to the same source, release and failure
    lineage.  A transport or validator exception is recorded as feedback and
    returned; it is not converted into a successful admission.
    """
    if not isinstance(intent_ledger, AdmissionIntentLedger):
        raise TypeError("A durable admission intent ledger is required.")
    if not callable(validate):
        raise TypeError("A clean validator is required.")
    if record_feedback is None:
        owner = getattr(adapter, 'selected_owner', None)
        record_feedback = getattr(owner, 'record_validation_feedback', None)
    if not callable(record_feedback):
        raise TypeError("A durable feedback recorder is required.")
    lock = controller_lock if controller_lock is not None else nullcontext()
    # Hold the controller lock only across selection/admission/readback. The
    # provider fetch is deliberately outside it; the operation-bound receipt
    # and native scraper lock own the slower read-only validation phase.
    with lock:
        owner = getattr(adapter, 'selected_owner', None)
        retry_registered = None
        if owner is not None and callable(getattr(owner, 'retry_registered', None)):
            retry_registered = lambda packet, intent: owner.retry_registered(
                packet, intent, intent_ledger)
        candidate_id = getattr(adapter, 'candidate_task_id', None)
        candidate_version = None
        if candidate_id is not None:
            legacy = plan_escalation(
                observation, evidence, read_current_company=adapter.read_current_company,
                read_typed_producer=adapter.read_typed_producer,
                read_host_receipt=adapter.read_host_receipt)
            if legacy.state not in {"READY_FOR_HOST", "EXISTING_HOST_TASK"}:
                return NativeValidationResult(legacy)
            current = intent_ledger.current(legacy.packet.operation_id)
            scope = owner.validation_operation_scope(legacy.packet, candidate_id, current, intent_ledger)
            if scope is None:
                return NativeValidationResult(EscalationDecision("HOST_HELD", legacy.packet))
            if scope == "legacy":
                candidate_id = None
            elif isinstance(scope, tuple) and len(scope) == 2 and scope[0] == "candidate":
                candidate_version = scope[1]
            elif scope != "candidate":
                return NativeValidationResult(EscalationDecision("HOST_HELD", legacy.packet))
            if legacy.state == "EXISTING_HOST_TASK":
                # An existing PAUSED row by itself never authorizes replay.
                packet = replace(legacy.packet, candidate_task_id=candidate_id,
                                 candidate_version=candidate_version)
                if not owner.authenticated_validation_retry(
                        packet, intent_ledger.current(packet.operation_id), legacy.task_id):
                    return NativeValidationResult(EscalationDecision("HOST_HELD", packet, legacy.task_id))
        decision = dispatch_escalation(
            observation, evidence,
            read_current_company=adapter.read_current_company,
            read_typed_producer=adapter.read_typed_producer,
            read_host_receipt=adapter.read_host_receipt,
            reserve_existing=intent_ledger.reserve,
            admit_existing=adapter.admit_existing,
            settle_existing=intent_ledger.record_registered,
            retry_registered=retry_registered,
            candidate_task_id=candidate_id,
            candidate_version=candidate_version,
            enabled=True,
        )
    if decision.state not in {"HOST_TASK_CONFIRMED", "EXISTING_HOST_TASK"}:
        return NativeValidationResult(decision)
    selected = getattr(adapter, 'candidate_task_id', None)
    if selected is not None and decision.task_id != selected:
        return NativeValidationResult(EscalationDecision("HOST_RECEIPT_UNVERIFIED", decision.packet))
    try:
        validation = validate(decision.packet, decision.task_id)
    except Exception as exc:  # feedback is durable, but failure stays visible
        validation = {"result": "FAIL", "reason": str(exc)[:500]}
    with lock:
        feedback = record_feedback(decision.packet, decision.task_id, validation)
    return NativeValidationResult(decision, validation, feedback)


def _bound_read_transaction(db, database):
    if type(db) is not sqlite3.Connection or not db.in_transaction:
        return False
    if db.execute('PRAGMA query_only').fetchone() != (1,):
        return False
    paths = db.execute('PRAGMA database_list').fetchall()
    if len(paths) != 1 or paths[0][1] != 'main':
        return False
    path = Path(paths[0][2])
    expected = Path(database)
    return (path.is_absolute() and path == expected
            and path.resolve(strict=True) == expected
            and expected.is_file() and expected.stat().st_nlink == 1)


def _controls(db, stopped, pickup, inference):
    # Existing native setting semantics; a malformed value holds observation.
    settings = dict(db.execute(
        "SELECT key,value FROM settings WHERE key IN "
        "('queue_enabled','campaign_enabled','autopilot_enabled','pilot_task')"))
    def flag(name, default):
        if name not in settings:
            return default
        value = json.loads(settings[name])
        if type(value) is not bool:
            raise ValueError('Native owner control malformed')
        return value
    campaign = flag('campaign_enabled', flag('autopilot_enabled', False))
    pilot = json.loads(settings.get('pilot_task', 'null'))
    if pilot is not None and not isinstance(pilot, str):
        raise ValueError('Native pilot control malformed')
    return NativeControls(
        pickup.enabled(db), stopped, flag('queue_enabled', True),
        campaign, flag('autopilot_enabled', campaign), pilot is not None,
        bool(db.execute("SELECT 1 FROM tasks WHERE json_extract(state,'$.status') "
                        "IN ('RUNNING','QUEUED','PAUSING') LIMIT 1").fetchone()),
        bool(inference._inference_pending(db)),
    )


def observe_native_task(observation, evidence, *, owner_db, owner_database,
                        read_owner_stopped, read_current_company,
                        read_native_snapshot, read_evidence):
    """Bind the native registry readback to an eligible exact M4 case.

The owner_database path is supplied by the actual wrapper owner (normally
    coordinator.store.path), not a packet or candidate. read_owner_stopped is
    coordinator.stop.is_set. Caller must hold a consistent native read-only
    transaction; source readers must be the authoritative current scraper
    owner. This is observation, not authentication by a self-asserted path or
    release admission. It never grants permission for another registration.
    """
    from sheet_wrapper_rows import read_engineering_requests
    import sheet_wrapper_pickup as pickup
    from coordinator_inference import InferenceStore
    import os

    def hold():
        return NativeTaskObservation(EscalationDecision('HOST_RECEIPT_UNVERIFIED'))
    try:
        if (os.environ.get(pickup.WORKFLOW_SCOPE_ENV) != pickup.ORDINARY_SCOPE
                or not _bound_read_transaction(owner_db, owner_database)):
            return hold()
        stopped = read_owner_stopped()
        if type(stopped) is not bool:
            return hold()
        controls = _controls(owner_db, stopped, pickup, InferenceStore)
        def owner(row):
            return native_owner_receipt(
                owner_db, row, registration=pickup._registration,
                prior_engineering_attempt=pickup.prior_engineering_attempt,
                controls=controls)
        bridge = StagedNativeHostAdapter(
            observation, evidence, read_current_company=read_current_company,
            read_native_snapshot=read_native_snapshot,
            read_engineering_requests=read_engineering_requests,
            read_owner=owner, integration=pickup.integration,
            read_evidence=read_evidence, enabled=False)
        def plan():
            return plan_escalation(
                observation, evidence, read_current_company=read_current_company,
                read_typed_producer=bridge.read_typed_producer,
                read_host_receipt=bridge.read_host_receipt)
        decision = plan()
        if decision.state != 'EXISTING_HOST_TASK':
            return NativeTaskObservation(decision)
        witness = bridge.read_typed_producer(observation)
        if witness is None or not evidence_files_match(decision.packet, read_evidence):
            return hold()
        # The accepted planner already validates exact source/failure/scope.
        # Verify existing native authority and task bytes again; report the
        # registered cycle separately, never assign a new lineage.
        lineage, _ = _verified_native_lineage(owner_db, decision.packet.request_identity)
        matched = [(key, state) for key, state in lineage.items()
                   if state.get('id') == decision.task_id]
        if len(matched) != 1:
            return hold()
        key, state = matched[0]
        # Native existing task may be an earlier cycle's owner. It is not
        # necessarily a candidate under today's assignment; do not promote
        # current fixtures or a settled prior task as qualification.
        raw = owner_db.execute('SELECT state FROM tasks WHERE id=?', (decision.task_id,)).fetchone()
        registry = owner_db.execute('SELECT value FROM settings WHERE key=?', (key,)).fetchone()
        if (raw is None or registry is None or json.loads(raw[0]) != state
                or json.loads(registry[0]) != decision.task_id):
            return hold()
        if plan() != decision or read_owner_stopped() != stopped:
            return hold()
        return NativeTaskObservation(
            decision, sha256(raw[0].encode()).hexdigest(),
            sha256(json.dumps([key,registry[0]],separators=(',',':')).encode()).hexdigest(),
            state['sheet_wrapper_request']['cycle_id'], state['status'])
    except (OSError, ValueError, TypeError, LookupError, sqlite3.Error):
        return hold()
