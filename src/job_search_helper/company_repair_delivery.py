"""Private same-capture handoff from trusted repair verification to the job writer."""
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path

from .company_repair_qualification import (
    current_company_matches,
    detail_digest,
    source_qualification_receipt_matches,
)
from .core import plain_text
from .private_file_custody import directory, encode
from .repository import _url
from .retained_operator_journal import provider_inventory_digest
from .retained_work_runner import _inventory_snapshot
from .scoped_provider_observation import read_observation, write_observation

SCHEMA = "verified-repair-job-delivery-v1"
MAX_BYTES = 8 * 1024 * 1024


def _digest(value):
    return sha256(encode(value)).hexdigest()


def _delivery_path(root, binding):
    path = Path(root).absolute()
    if path.resolve(strict=True) != path:
        raise ValueError("Repair delivery directory must be a private concrete directory.")
    directory(path.stat())
    return path / (_digest([binding["case_id"], binding["attempt_id"]]) + ".json")


def _read(path, binding):
    try:
        if path.lstat().st_size > MAX_BYTES:
            raise ValueError("Repair delivery artifact exceeds its size bound.")
    except FileNotFoundError:
        return None
    record = read_observation(path, binding)
    if record is None or record["state"] != "FROZEN":
        raise ValueError("Repair delivery artifact is not a verified frozen capture.")
    return record


def _binding(scope, qualification, attempt_id, workbook_id):
    if (not isinstance(attempt_id, str) or not 0 < len(attempt_id) <= 128
            or not isinstance(workbook_id, str) or not 0 < len(workbook_id) <= 128
            or not source_qualification_receipt_matches(scope, qualification)):
        raise ValueError("Repair delivery needs the exact trusted qualification and destination.")
    return {
        "schema": SCHEMA,
        "case_id": scope.case_id,
        "attempt_id": attempt_id,
        "company_id": scope.company_id,
        "source_revision": scope.source_revision,
        "candidate_sha256": scope.candidate_sha256,
        "qualification_sha256": qualification.qualified_receipt_sha256,
        "capture_sha256": qualification.evidence_authority.second_capture_receipt_sha256,
        "workbook_id": workbook_id,
    }


def freeze_verified_repair_jobs(root, scope, expected, qualification, *, attempt_id, workbook_id,
                                read_current_company, read_attested_acquisition):
    """Retain the verified acquisition without a second fetch.

    The trusted verifier supplies the second frozen acquisition as
    (capture receipt digest, captured timestamp, normalized inventory). The
    verifier resolves its original private evidence and independently verifies
    the raw capture before supplying this value. Model stdout cannot serve as
    that authority. The existing publisher will open the delivery by digest.
    """
    binding = _binding(scope, qualification, attempt_id, workbook_id)
    company = read_current_company()
    if not current_company_matches(scope, company) or expected.scope != scope:
        raise ValueError("Company source or controls changed before the repair handoff.")
    capture, captured_at, inventory = read_attested_acquisition(binding["capture_sha256"])
    if (capture != binding["capture_sha256"]
            or _digest(asdict(expected)) != qualification.expectation_sha256):
        raise ValueError("Repair delivery capture does not match its qualification.")
    payload = _inventory_snapshot(inventory, company, fetched_at=captured_at, event_scope=True)
    if (payload["status"] != "complete" or payload["ats"] != scope.returned_ats
            or _url(payload["source_url"]) != _url(scope.returned_source_url)
            or payload["browser_pending_urls"] or payload["browser_discovery_incomplete"]):
        raise ValueError("Repair delivery requires an exact completed verified acquisition.")

    positive = set(qualification.retained_positive_ids)
    proof = {row.posting_id: row for row in expected.postings if row.is_listed and row.description_sha256}
    selected = []
    for job in payload["jobs"]:
        posting_id = job.get("posting_id")
        evidence = proof.get(posting_id)
        if posting_id not in positive or evidence is None:
            continue
        if (job.get("company_id") != scope.company_id or job.get("company") != scope.company_name
                or job.get("ats") != scope.returned_ats or job.get("is_listed") is not True
                or _url(job.get("url")) != evidence.canonical_url
                or plain_text(job.get("title")) != plain_text(evidence.title)
                or not isinstance(job.get("description"), str)
                or detail_digest(job["description"]) != evidence.description_sha256):
            raise ValueError("Repair delivery posting differs from independently verified evidence.")
        selected.append(job)
    if (not selected or len(selected) != len({job["posting_id"] for job in selected})
            or {job["posting_id"] for job in selected} != positive.intersection(proof)
            or not current_company_matches(scope, read_current_company())):
        raise ValueError("Repair delivery positive postings or Company controls changed.")
    payload["jobs"] = sorted(selected, key=lambda job: job["posting_id"])

    return freeze_verified_inventory(root, binding, payload, captured_at)


def freeze_verified_inventory(root, binding, payload, captured_at):
    """Freeze full postings already attested by the trusted provider owner."""
    if (binding.get("schema") != SCHEMA or payload.get("fetched_at") != captured_at
            or payload.get("status") != "complete" or not payload.get("jobs")):
        raise ValueError("Repair delivery requires complete attested posting data.")
    path = _delivery_path(root, binding)
    record = {
        "state": "FROZEN", "binding": binding, "fetch_started_at": captured_at,
        "inventory": payload, "inventory_sha256": provider_inventory_digest(payload, event_scope=True),
    }
    if len(encode(record)) + 100 > MAX_BYTES:
        raise ValueError("Repair delivery artifact exceeds its size bound.")
    try:
        write_observation(path, record, initial=True)
    except FileExistsError:
        pass
    saved = _read(path, binding)
    if saved is None or {key: saved[key] for key in record} != record:
        raise ValueError("Repair delivery attempt already has different frozen evidence.")
    return binding, saved["sha256"]


def open_verified_repair_jobs(root, binding, artifact_sha256, *, workbook_id):
    """Open the immutable positive payload using the repair case's stored pin."""
    if binding.get("schema") != SCHEMA or binding.get("workbook_id") != workbook_id:
        raise ValueError("Repair delivery targets a different workbook or route.")
    record = _read(_delivery_path(root, binding), binding)
    if record is None or record["sha256"] != artifact_sha256:
        raise ValueError("Repair delivery artifact no longer matches its saved pin.")
    payload = record["inventory"]
    # Positive sightings can update jobs, but cannot speak for absent jobs
    # or finish a company’s scan. The receiving planner stays positive-only.
    return {**payload, "inventory_status": "partial"}


def deliver_verified_repair_jobs(root, binding, artifact_sha256, *, engine, sync, inbox,
                                 assert_writer_ownership):
    """Deliver through the existing writer's exclusive selected-work handoff.

    The serving writer must supply an assertion that pins the existing writer
    lease and excludes other producers or generic sync from the exact posting
    targets until the durable receipt settles. This function never takes over
    a scan, starts review, or obtains a second remote publishing lease.
    """
    from .company_events import source_revision
    from .exact_cycle_planner import freeze_retained_exact_plan
    from .exact_cycle_sync import (
        _bounded_exact_chunks, _company_guard, _remote_intent_id, _validate_controls,
    )
    from .exact_local_plan import commit_exact_local_plan, exact_local_plan
    from .repair_delivery_ownership import claim_repair_targets, release_repair_targets
    from .sqlite_repository import timestamp

    local, remote = sync.local, sync.remote
    if (engine.repo is not local or local.spreadsheet_id != binding.get("workbook_id")
            or remote.spreadsheet_id != local.spreadsheet_id):
        raise ValueError("Repair delivery does not own this writer destination.")
    sync._require_exact_inbox(inbox)
    company_id = binding["company_id"]
    key = "REPAIR-" + _digest([binding["case_id"], binding["attempt_id"]])
    receipt_binding = {
        "request_id": key, "company_id": company_id, "source_revision": binding["source_revision"],
        "release_id": binding["candidate_sha256"],
    }
    payload = open_verified_repair_jobs(root, binding, artifact_sha256, workbook_id=local.spreadsheet_id)

    def guard(plan=None):
        assert_writer_ownership(binding, key, payload, plan)
        rows = local.matches("Companies", {"Company ID": company_id})
        if len(rows) != 1 or source_revision(rows[0][1]) != binding["source_revision"]:
            raise ValueError("Company source changed before repair delivery.")
        current = _company_guard(local, remote, company_id, payload["requested_url"],
                                 additional_fields=("Company", "ATS / Source"))
        if plan is not None:
            _validate_controls(plan, current)
        return current

    stamp = timestamp()
    controls = guard()
    frozen = inbox.plan(key, company_id)
    saved = inbox.get(key, company_id)
    if saved is None and frozen is not None:
        raise ValueError("Repair delivery lost its frozen inventory.")
    if saved is None:
        [(_, company)] = local.matches("Companies", {"Company ID": company_id})
        planned = {**payload, "jobs": [
            job for job in payload["jobs"] if engine._history(job, company)[1] is None
        ]}
    else:
        planned, blocked = saved
        attested = {job["posting_id"]: job for job in payload["jobs"]}
        if (blocked or planned != {**payload, "jobs": planned["jobs"]}
                or any(attested.get(job["posting_id"]) != job for job in planned["jobs"])):
            raise ValueError("Repair delivery already has a different inventory.")
    if not planned["jobs"]:
        return {"state": "NO_WORKBOOK_CHANGES", "delivery_id": key}
    plan = (frozen[0] if frozen is not None else freeze_retained_exact_plan(
        engine, key, company_id, planned, controls, started_at=planned["fetched_at"], membership_only=True))
    if (plan.get("retained_membership_only") is not True
            or plan.get("inventory_payload_digest") != _digest(planned)):
        raise ValueError("Repair delivery requires its positive-only inventory plan.")
    guard(plan)
    if not plan["local_operations"]:
        return {"state": "NO_WORKBOOK_CHANGES", "delivery_id": key}
    if saved is None:
        inbox.save(key, company_id, planned)
    inbox.save_exact_plan(key, company_id, plan, timestamp=stamp)
    acknowledged = claim_repair_targets(local, key, plan, artifact_sha256)
    if acknowledged is not None:
        state = inbox.exact_remote_state(key, company_id)
        if (not state or state["state"] != "LOCAL_ACKNOWLEDGED"
                or state["acknowledgement_id"] != acknowledged):
            raise ValueError("Released repair targets have lost their exact local acknowledgement.")
        inbox.mark_exact_remote_locally_acknowledged(
            key, company_id, local=local, local_plan_digest=plan["plan_digest"],
            projection_digest=state["projection_digest"], receipt_id=state["receipt_id"],
            intent_id=state["intent_id"], acknowledgement_id=acknowledged, timestamp=stamp)
        return {"state": "WORKBOOK_CONFIRMED", "delivery_id": key, "receipt_id": state["receipt_id"],
                "acknowledgement_id": acknowledged, "job_rows_confirmed": len(plan["remote_projection"])}
    applied = commit_exact_local_plan(local, key, company_id, plan)
    plan_cursor = inbox.plan(key, company_id)[1]
    if plan_cursor != len(plan["local_operations"]):
        inbox.advance_exact_local_cursor(key, company_id, len(plan["local_operations"]), expected=plan_cursor)
    mirror = inbox.exact_local_state(key, company_id)
    if mirror["state"] == "FROZEN":
        mirror = inbox.mark_exact_local_applied(
            key, company_id, plan_digest=plan["plan_digest"], apply_id=applied["apply_id"],
            records_digest=applied["records_digest"], timestamp=stamp)
    if mirror["state"] == "LOCAL_APPLIED":
        mirror = inbox.mark_exact_local_verified(
            key, company_id, plan_digest=plan["plan_digest"], apply_id=applied["apply_id"],
            records_digest=applied["records_digest"], timestamp=stamp)
    if (mirror["state"] != "LOCAL_VERIFIED" or mirror["local_apply_id"] != applied["apply_id"]
            or mirror["local_records_digest"] != applied["records_digest"]):
        raise ValueError("Repair delivery local verification no longer matches.")

    if not plan["remote_projection"]:
        # Deterministic title screening or already-current rows may leave
        # nothing publishable. Do not create a workbook confirmation.
        return {"state": "NO_WORKBOOK_CHANGES", "delivery_id": key}

    receipt_id = inbox.ensure_receipt({
        "binding": receipt_binding, "schedule": {"boundary": "idle", "enqueued_at": payload["fetched_at"]},
        "records": plan["remote_records"], "timestamp": stamp,
    })
    state = inbox.exact_remote_state(key, company_id)
    if state is None:
        exact = sync.plan_exact_scope(exact_local_plan(local, key, company_id)["row_scope"], plan["remote_projection"])
        intent = _remote_intent_id(key, company_id, plan["plan_digest"], exact["projection_digest"])
        state = inbox.freeze_exact_remote_plan(
            key, company_id, local_plan_digest=plan["plan_digest"], projection=exact["operations"],
            projection_digest=exact["projection_digest"], receipt_id=receipt_id, intent_id=intent, timestamp=stamp)
    arguments = {
        "inbox": inbox, "cycle_id": key, "company_id": company_id, "plan_digest": plan["plan_digest"],
        "receipt_id": receipt_id, "intent_id": state["intent_id"],
    }
    exact = sync._durable_exact_plan(**arguments)
    guard(plan)
    for cursor, chunk in _bounded_exact_chunks(exact):
        if cursor >= state["remote_cursor"]:
            sync.publish_exact_scope(chunk, **arguments, remote_cursor=cursor,
                                     remote_projection_digest=state["projection_digest"],
                                     pre_commit_guard=lambda: guard(plan))
    guard(plan)
    result = sync.confirm_and_acknowledge_exact_scope(**arguments)
    guard(plan)
    acknowledged = result["acknowledgement_id"]
    inbox.mark_exact_remote_locally_acknowledged(
        key, company_id, local=local, local_plan_digest=plan["plan_digest"],
        projection_digest=state["projection_digest"], receipt_id=receipt_id,
        intent_id=state["intent_id"], acknowledgement_id=acknowledged, timestamp=stamp)
    release_repair_targets(local, key, plan, artifact_sha256, acknowledged)
    return {"state": "WORKBOOK_CONFIRMED", "delivery_id": key, "receipt_id": receipt_id,
            "acknowledgement_id": acknowledged, "job_rows_confirmed": len(plan["remote_projection"])}


def deliver_repair_at_writer_window(root, binding, artifact_sha256, *, engine, sync, inbox):
    """Claim the canonical idle scraper and Sheets writer leases for one delivery.

    The normal runtime supplies the destination and native repository. The
    exact delivery journal lives under the private repair root so ordinary
    scan inventory discovery cannot consume it.
    """
    from .cli import scraper_lock_name, storage_backend, writer_lock

    state_path = Path(engine.state.path).absolute()
    state_root = state_path.parent
    private_root = Path(root).resolve(strict=True)
    if (storage_backend() != "sqlite" or state_path.name != "state.db"
            or state_path != state_path.resolve(strict=True)
            or Path(sync.local.path) != state_root / "jobs.sqlite3"
            or not Path(inbox.path).resolve(strict=True).is_relative_to(private_root)
            or private_root == state_root):
        raise ValueError("Repair delivery requires the canonical writer and a private repair journal.")

    def owns_writer(*_args):
        if engine.repo is not sync.local or sync.local.readonly:
            raise ValueError("Repair delivery lost its writable repository.")

    with writer_lock(state_root / scraper_lock_name()), writer_lock(state_root / "writer.lock"):
        return deliver_verified_repair_jobs(
            private_root, binding, artifact_sha256, engine=engine, sync=sync, inbox=inbox,
            assert_writer_ownership=owns_writer,
        )
