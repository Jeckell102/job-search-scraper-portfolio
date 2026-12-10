"""Exact saved scoped publication after a corrective release.

This route owns no fetch implementation; the originating reservation and
cycle keep their original runtime, while the active corrective release is
independently authenticated before any remote access. An interrupted write
whose frozen inputs have changed stays held for exact reconciliation.
"""
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

from . import integration_release as release
from .company_events import source_revision
from .ordinary_scoped_reservation import (assert_no_active, read_reservation, read_boundary,
                                          _path, settle as settle_reservation)
from .scan_request import cycle_metadata, _unfinished_cycle_ids
from .ordinary_partial_publication import _frozen
from .wrapper_handoff import wrapper_marker, wrapper_request_facts


SCHEMA = "ordinary-scoped-pending-correction-v1"
RUNTIME_FIELDS = {"state", "release_id", "source_manifest_sha256",
                  "config_sha256", "dependency_manifest_sha256"}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def _raw_sha(path):
    return release.metadata(path)["sha256"]


def _record(root, runtime, journal=None):
    """Validate standard terminal integration release, not maintenance lineage."""
    require(set(runtime)==RUNTIME_FIELDS and runtime["state"]=="COMPLETE",
            "Selected runtime is not a standard complete release.")
    record = root / "integration-releases" / runtime["release_id"]
    require(record.is_dir() and record.resolve()==record and not record.is_symlink(),
            "Exact standard integration release record is missing.")
    manifest_path=record/"manifest.json"; receipt_path=record/"receipt.json"
    manifest=release.canonical_manifest(release._read_json(manifest_path))
    binding=release.release_binding(manifest)
    require({k:v for k,v in binding.items() if k!="schema"}==
            {k:v for k,v in runtime.items() if k!="state"},
            "Release record runtime differs.")
    if journal is None:
        # Historical standard record: verify receipt against its own canonical
        # manifest, then compare both raw files with the frozen owner evidence.
        receipt=release._read_json(receipt_path)
        journal={"release":binding,"receipt_sha256":release.digest(receipt)}
    else:
        require(journal.get("schema")==release.JOURNAL_SCHEMA
                and journal.get("state")=="COMPLETE"
                and journal.get("release_id")==runtime["release_id"]
                and journal.get("manifest_sha256")==release.digest(manifest)
                and journal.get("release")==binding
                and journal.get("record")==str(record),
                "Active standard release journal differs.")
    receipt=release._completed_receipt(receipt_path,journal,manifest,require_digest=True)
    return manifest, receipt, _raw_sha(manifest_path), _raw_sha(receipt_path)


def inspect_original(repo,state,inbox,root,company_id,revision,request_id,queue_sha256,
                     original_runtime, *, predecessor_journal_sha256=None):
    """Read the exact pending checkpoint; caller owns native locks for mutation.

    Before installation the actual predecessor journal is verified and pinned.
    After installation the independently verified correction receipt supplies
    that pin; the historical original manifest and receipt are re-read.
    """
    from .ordinary_pending_marker import pending_typed_zero_partial_proof, pending_complete_proof
    from .runner import active_inbox_cycles
    from .retained_work_runner import assert_normal_lifecycle_not_held
    root=Path(root).resolve()
    reservation=read_reservation(root,request_id)
    require(reservation and reservation["state"]=="RESERVED",
            "Exact pending reserved Company required.")
    binding=reservation["binding"]
    require((binding["company_id"],binding["source_revision"],binding["request_id"],
             binding["queue_sha256"],binding["runtime"])==
            (company_id,revision,request_id,queue_sha256,original_runtime),
            "Pending correction scope differs from original reservation.")
    require(assert_no_active(root,permitted_fingerprint=reservation["fingerprint"])==reservation,
            "Another scoped reservation owns the lifecycle.")
    assert_normal_lifecycle_not_held(root,root/"jobs.sqlite3",ordinary_scoped_request_id=request_id)
    cycles=[c for c in state.cycles() if c.get("start_request_id")=="ordinary-scoped:"+request_id]
    require(len(cycles)==1,"Exact saved pending cycle missing or ambiguous.")
    cycle=cycles[0]; cid=cycle["id"]
    require(cycle.get("status")=="In Progress" and not cycle.get("completed_at")
            and cycle.get("all") is False and list(cycle.get("companies",{}))==[company_id]
            and cycle.get("request_fingerprint")==reservation["fingerprint"]
            and cycle.get("runtime_binding")==original_runtime and not cycle.get("supersedes")
            and not any(cycle.get(k) is not None for k in
                ("operator_request","company_event","repair_retry","temporary_retry",
                 "recovery_pause","retained_work_exception","selected_retry_reservation_sha256")),
            "Pending scoped cycle changed.")
    item=cycle["companies"][company_id]
    complete=item.get("inventory_status")=="complete"
    require(item.get("stage")=="inventory" and item.get("inventory_status") in {"partial","complete"}
            and item.get("locally_processed") is True and item.get("durable_inventory") is True
            and item.get("outcome_source_revision")==revision
            and bool(item.get("wrapper_observation_sha256")) != complete and not item.get("publication_successor"),
            "Pending cycle has no exact scoped proof.")
    require(_unfinished_cycle_ids(SimpleNamespace(repo=repo),state)=={cid}
            and set(active_inbox_cycles(inbox,state))=={cid},
            "Unexpected effective cycle or Inbox ownership.")
    for table in ("inventories","sync_plans"):
        require(inbox.connection.execute(f"SELECT company FROM {table} WHERE cycle=?",(cid,)).fetchall()==[(company_id,)],
                "Unexpected company in selected retained Inbox.")
    rows=repo.matches("Companies",{"Company ID":company_id})
    mirrors=repo.matches("Scan Cycles",{"Cycle ID":cid})
    require(len(rows)==len(mirrors)==1,"Selected Company or cycle mirror ambiguous.")
    rid,company=rows[0]; _,mirror=mirrors[0]
    mirror_identity=cycle_metadata(mirror)
    require(rid==binding["row_id"] and source_revision(company)==revision
            and company.get("Active Cycle ID")==cid
            and (complete or company.get("Next Action")==wrapper_marker(cid))
            and mirror.get("Cycle Status")=="In Progress"
            and mirror_identity.get("request_fingerprint")==reservation["fingerprint"]
            and mirror_identity.get("runtime_binding")==original_runtime
            and mirror_identity.get("company_ids")==[company_id],
            "Exact Company or pending cycle mirror differs.")
    actual,own=read_boundary(repo,state,inbox,root,company_id,revision,request_id,queue_sha256,
                             original_runtime,own_cycle=cid)
    require(actual==binding and all(table=="dirty" for table,_,_ in own),
            "Original reservation/protected local boundary differs or uncertain delivery exists.")
    require(not _frozen(inbox.connection,cid,company_id),
            "Selected publication already started; retain exact reconciliation hold.")
    for table in ("exact_remote_plans","exact_plan_local_state","exact_sync_chunks",
                  "exact_legacy_plan_migrations","exact_selected_legacy_recoveries",
                  "exact_control_before_prefix_recoveries"):
        require(not inbox.connection.execute(f"SELECT 1 FROM {table} WHERE cycle=? AND company=?",(cid,company_id)).fetchone(),
                "Another exact publisher owns pending correction.")
    if complete:
        facts,proof=pending_complete_proof(repo,cycle,company,inbox.connection)
        require(facts.get("inventory_status")=="complete","Pending correction lacks complete proof.")
    else:
        facts,proof=pending_typed_zero_partial_proof(repo,cycle,company,inbox.connection,
            state_connection=state.connection,reservation_fingerprint=reservation["fingerprint"])
        require(facts.get("typed_scoped_zero_partial") is True,
                "Pending correction lacks specific zero partial proof.")
    journal_path=root/"integration-release-journal.json"
    if predecessor_journal_sha256 is None:
        journal=release._read_json(journal_path)
        predecessor_journal_sha256=_raw_sha(journal_path)
    else:
        journal=None
    _,_,manifest_sha,receipt_sha=_record(root,original_runtime,journal)
    reservation_path=_path(root,request_id)
    receipt_rows=inbox.connection.execute(
        "SELECT receipt_id,binding,records,schedule,state,acknowledgement_id,created_at,updated_at "
        "FROM publication_receipts WHERE receipt_id=?",(proof["receipt_id"],)).fetchall()
    require(len(receipt_rows)==1 and receipt_rows[0][4]=="SYNC_PENDING"
            and not receipt_rows[0][5],"Exact original local receipt no longer pending.")
    selected_snapshot = {}
    if complete:
        from .exact_legacy_migration import _capture_full_snapshot
        plan,_=inbox.plan(cid,company_id)
        _,snapshot_digest=_capture_full_snapshot(repo,plan["operations"])
        selected_snapshot["selected_local_snapshot_sha256"]=snapshot_digest
    return {**selected_snapshot,"schema":SCHEMA,"company_id":company_id,"source_revision":revision,
            "request_id":request_id,"queue_sha256":queue_sha256,"original_runtime":original_runtime,
            "predecessor_journal_sha256":predecessor_journal_sha256,
            "predecessor_manifest_sha256":manifest_sha,"predecessor_receipt_sha256":receipt_sha,
            "reservation_fingerprint":reservation["fingerprint"],
            "reservation_raw_sha256":_raw_sha(reservation_path),"cycle_id":cid,
            "cycle_sha256":release.digest(cycle),"mirror_sha256":release.digest(mirror),
            "company_sha256":release.digest(company),"baseline_sha256":release.digest(repo.baseline("Companies",rid)),
            "own_dirty":sorted([list(x) for x in own]),"observation":facts,"publication_proof":proof,
            "selected_local_receipt_sha256":release.digest(list(receipt_rows[0]))}


def _correction_snapshot(root,active_runtime):
    root=Path(root).resolve()
    from release_admission_bootstrap import _validate_runtime
    require(_validate_runtime(root.parent,root)==active_runtime,
            "Installed correction runtime differs.")
    journal=release._read_json(root/"integration-release-journal.json")
    manifest,receipt,_,_=_record(root,active_runtime,journal)
    snapshot=receipt["verification"].get("pending_scoped_correction")
    require(isinstance(snapshot,dict) and snapshot.get("schema")==SCHEMA,
            "No native exact pending correction receipt.")
    original=snapshot["original_runtime"]
    require(original!=active_runtime
            and manifest["failed_request_id"]=="ordinary-scoped-pending:"+snapshot["request_id"]
            and manifest["company_id"]==snapshot["company_id"]
            and manifest["source_revision"]==snapshot["source_revision"]
            and manifest["before_source_manifest_sha256"]==original["source_manifest_sha256"]
            and manifest["before_config_sha256"]==manifest["config_sha256"]==original["config_sha256"]
            and manifest["dependency_manifest_sha256"]==original["dependency_manifest_sha256"],
            "Corrective release does not preserve exact original scope and dependencies.")
    _,_,manifest_sha,receipt_sha=_record(root,original)
    require(manifest_sha==snapshot["predecessor_manifest_sha256"]
            and receipt_sha==snapshot["predecessor_receipt_sha256"],
            "Original standard release record differs.")
    return snapshot


def assert_pending_correction_release(root,snapshot,active_runtime):
    require(_correction_snapshot(root,active_runtime)==snapshot,
            "Active corrective release did not admit this exact saved publication.")


def inspect(repo,state,inbox,root,company_id,revision,request_id,queue_sha256,active_runtime):
    expected=_correction_snapshot(root,active_runtime)
    actual=inspect_original(repo,state,inbox,root,company_id,revision,request_id,queue_sha256,
                            expected["original_runtime"],
                            predecessor_journal_sha256=expected["predecessor_journal_sha256"])
    require(actual==expected,"Pending correction evidence changed; hold without refetch.")
    return {"pending_scoped":True,"snapshot":actual}


def recover(repo,state,inbox,remote,root,company_id,revision,request_id,queue_sha256,active_runtime):
    """Exact native settlement of frozen Company-only proof; never a fetch."""
    from .engine import Engine
    from .ordinary_partial_publication import settle
    from .ordinary_wrapper_scan import _current
    data=inspect(repo,state,inbox,root,company_id,revision,request_id,queue_sha256,active_runtime)
    snapshot=data["snapshot"]; original=snapshot["original_runtime"]; cid=snapshot["cycle_id"]
    reservation=read_reservation(root,request_id)
    # Engine identifies the actually installed corrective runtime; the
    # publisher's explicit exception separately revalidates the original
    # reservation lineage, and cannot start or resume a fetch.
    def no_fetch(*args,**kwargs):
        raise RuntimeError("Pending correction is publication-only; fetch prohibited.")
    local_before=_current(repo,company_id,revision)
    remote_before=_current(remote,company_id,revision)
    require(local_before["Company"]==remote_before["Company"],
            "Selected local/remote employer differs.")
    engine=Engine(repo,state,inbox=inbox,fetcher=no_fetch,runtime_binding=active_runtime)
    engine.ordinary_partial_publication=True
    engine.ordinary_complete_publication=True
    engine.ordinary_scoped_reservation_fingerprint=reservation["fingerprint"]
    complete=snapshot["observation"].get("inventory_status")=="complete"
    publication=settle(engine,remote,cid,company_id,complete=complete,
                       ordinary_scoped_fingerprint=reservation["fingerprint"],pending_correction=snapshot)
    require(publication.get("state")=="WORKBOOK_CONFIRMED","Pending selected publication is not confirmed.")
    cycle=state.cycle(cid); company=_current(repo,company_id,revision)
    facts=wrapper_request_facts(cycle,company)
    if complete:
        confirmed=_current(remote,company_id,revision)
        require(cycle["status"]=="Complete" and cycle["runtime_binding"]==original
                and cycle["companies"][company_id]["stage"]=="complete"
                and not facts and confirmed["Company"]==company["Company"]
                and confirmed.get("Next Action")==company.get("Next Action"),
                "Original complete scoped result changed.")
        result={"cycle_id":cid,"company_id":company_id,"stage":"complete",
                "state":"NO_QUALIFYING_WRAPPER_OBSERVATION"}
        settle_reservation(repo,state,inbox,root,reservation,result)
        return result
    expected={k:v for k,v in snapshot["observation"].items() if k!="typed_scoped_zero_partial"}
    require(cycle["status"]=="Complete with exceptions" and cycle["runtime_binding"]==original
            and facts==expected and company.get("Next Action")==wrapper_marker(cid),
            "Original typed terminal request proof changed.")
    confirmed=_current(remote,company_id,revision)
    require(confirmed["Company"]==company["Company"] and confirmed.get("Next Action")==wrapper_marker(cid),
            "Workbook repair marker not confirmed.")
    result={"cycle_id":cid,"company_id":company_id,"stage":"partial",
            "state":"ORDINARY_WRAPPER_MARKER_CONFIRMED","evidence_code":facts["evidence_code"]}
    settle_reservation(repo,state,inbox,root,reservation,result)
    return result
