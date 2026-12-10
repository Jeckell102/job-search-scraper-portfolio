"""Default-off, owner-only hook for later natural ordinary adoption.

No scrape, release, publication writer or native database writer. Only the
existing private RolloutLedger owner API may record a verified observation.
"""
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import stat

from . import integration_release as native
from .company_repair_rollout import (
    RolloutLedger, RolloutBinding, SCHEMA, _TERMINAL, _SPECIAL, _cycle_evidence,
    _normal_cycle, _time, _release_evidence, _runtime_matches,
)
from .company_repair_checkpoint import project_publication_evidence
from .engine import State
from .sqlite_repository import SQLiteRepository
from .publication_receipts import receipt

_TERMINAL_NATIVE = {"Complete", "Complete with exceptions"}


def _require(test, reason):
    if not test:
        raise ValueError(reason)


def _owner_record(path, rid, owner, token, state_root):
    """A read-only preflight. Never create a ledger or expose the token."""
    p = Path(path).absolute()
    _require(p.resolve() == p and p.is_file() and not p.is_relative_to(state_root),
             "PRIVATE_LEDGER_BOUNDARY")
    info = p.stat()
    _require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid==os.geteuid() and stat.S_IMODE(info.st_mode)==0o600,
             "PRIVATE_LEDGER_BOUNDARY")
    with closing(sqlite3.connect(p.as_uri()+"?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        _require({r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                 == {"rollout_cases","rollout_events"}, "PRIVATE_LEDGER_SCHEMA")
        row = db.execute("SELECT binding,state,schema FROM rollout_cases WHERE rollout_id=? AND owner=? AND token=?",
                         (rid,owner,token)).fetchone()
        _require(row is not None and row[2] == SCHEMA, "OWNER_AUTHORITY_MISSING")
        b = RolloutBinding(**json.loads(row[0]))
        _require(b.rollout_id == rid, "ROLLOUT_IDENTITY_MISMATCH")
        events = {k:json.loads(v) for k,v in db.execute(
            "SELECT event_key,payload FROM rollout_events WHERE rollout_id=?", (rid,))}
        return p,b,row[1],events


def _repair_closeout(binding, events, cycles):
    """Require the actual sealed installed repair and separate canary closeout."""
    _require({"qualification","release","installed","canary","canary_publication"} <= events.keys(),
             "REPAIR_OWNER_PROOF_MISSING")
    release = events["release"]["release"]
    for key in ("qualification","installed"):
        q=events[key]
        _require(q.get("result")=="PASS" and q.get("case_id")==binding.case_id
                 and q.get("company_id")==binding.company_id
                 and q.get("source_revision")==binding.source_revision
                 and q.get("candidate_sha256")==binding.candidate_sha256
                 and isinstance(q.get("evidence_authority_sha256"),str)
                 and len(q["evidence_authority_sha256"])==64, "REPAIR_QUALIFICATION_MISSING")
    _require(events["installed"].get("runtime_binding")==release,
             "INSTALLED_RELEASE_MISMATCH")
    canary=events["canary"]
    found=[c for c in cycles if c.get("id")==canary.get("cycle_id")]
    _require(len(found)==1, "CANARY_STATE_MISSING")
    c=found[0]
    outcome, proof=_cycle_evidence(c,binding,release,events["installed"])
    _require(outcome=="ORDINARY_COMPLETE" and proof==canary
             and sum(x.get("start_request_id")==canary["request_id"] for x in cycles)==1
             and not c.get("supersedes") and not any(c.get(k) is not None for k in _SPECIAL)
             and c.get("status")=="Complete" and c.get("all") is False
             and set(c["companies"])=={binding.company_id}
             and canary.get("publication_successor")
             and events["canary_publication"].get("cycle_id")==c["id"],
             "CANARY_CLOSEOUT_UNVERIFIED")
    close=_time(c.get("completed_at"))
    _require(close>=_time(c["started_at"]) and close>=_time(events["installed"]["checked_at"]),
             "CANARY_CLOSEOUT_TIME")
    return close


def _verify_canary_publication(inbox, binding, events):
    """Reopen the exact already-verified prior publication, not a success flag."""
    saved=events["canary_publication"]; canary=events["canary"]
    rows=inbox.execute("SELECT binding FROM publication_receipts WHERE receipt_id=?",
                       (saved["receipt_id"],)).fetchall()
    _require(len(rows)==1,"CANARY_PUBLICATION_MISSING")
    rb=json.loads(rows[0][0]); current=receipt(inbox,rb)
    _require(current is not None and rb.get("company_id")==binding.company_id
             and rb.get("request_id")==canary["request_id"]
             and native.digest(rb)==saved["binding_sha256"]
             and native.digest(current["records"])==saved["records_sha256"],
             "CANARY_PUBLICATION_BINDING_MISMATCH")
    if current["state"]=="SYNC_CONFIRMED":
        ack=current["acknowledgement_id"]
        _require(bool(ack) and native.digest(ack)==saved["acknowledgement_sha256"],
                 "CANARY_PUBLICATION_ACK_MISMATCH")
        return _time(current["updated_at"])
    rows=inbox.execute("SELECT successor,evidence,inventory,plan,state,observed FROM ordinary_partial_publications WHERE cycle=? AND company=?",
                       (canary["cycle_id"],binding.company_id)).fetchall()
    _require(len(rows)==1,"CANARY_PUBLICATION_ARCHIVE_MISSING")
    successor,facts,inventory,plan,status,observed=rows[0]
    facts=json.loads(facts);inventory=json.loads(inventory);plan=json.loads(plan)
    _require(status=="VERIFIED" and successor==canary["publication_successor"]==native.digest(facts)
             and facts["request_id"]==canary["request_id"]
             and facts["request"]["company_id"]==binding.company_id
             and facts["request"]["source_revision"]==binding.source_revision
             and facts["proof"]["receipt_id"]==saved["receipt_id"]
             and facts["proof"]["inventory_sha256"]==native.digest(inventory)
             and facts["proof"]["plan_sha256"]==native.digest(plan)
             and facts["proof"]["local_cursor"]==len(plan["operations"])
             and observed==native.digest(facts["records"])
             and native.digest(successor)==saved["acknowledgement_sha256"],
             "CANARY_PUBLICATION_ARCHIVE_MISMATCH")
    return None  # verified archive closes State after readback, no separate timestamp


def _ordered_history(binding, events, cycles, target, publication_at=None):
    """Read the complete chronology up to a verified observer tick, not a success selection."""
    ids=[c.get("id") for c in cycles]
    _require(all(isinstance(i,str) and i for i in ids) and len(ids)==len(set(ids)), "AMBIGUOUS_HISTORY")
    close=_repair_closeout(binding,events,cycles)
    if publication_at is not None:
        close=max(close,publication_at)
    activation=events["release"]["activated_at"]
    from .company_repair_ordinary_observer import natural
    candidates=[c for c in cycles if natural(c) and _normal_cycle(c,binding,activation)]
    candidates.sort(key=lambda c:(_time(c["started_at"]),c["id"]))
    _require(len({_time(c["started_at"]) for c in candidates})==len(candidates)
             and len({c["start_request_id"] for c in candidates})==len(candidates), "AMBIGUOUS_HISTORY")
    # Natural eligibility begins at independently verified repair closeout,
    # not release activation. Pre-closeout rows can never prove adoption;
    # if the old ledger already credited one, do not rewrite its history.
    candidates=[c for c in candidates if _time(c["started_at"])>close]
    first=events.get("first_ordinary")
    _require(first is None or any(c["id"]==first["cycle_id"] for c in candidates),
             "RECORDED_NATURAL_BEFORE_REPAIR_CLOSEOUT")
    matching=[c for c in candidates if c["id"]==target]
    _require(len(matching)==1,"NOT_ELIGIBLE_NATURAL_CYCLE")
    cutoff=_time(matching[0]["started_at"])
    prefix=[c for c in candidates if _time(c["started_at"])<=cutoff]
    _require(all(c.get("status") in _TERMINAL_NATIVE for c in prefix), "EARLIER_NATURAL_PENDING")
    first=events.get("first_ordinary")
    _require(first is None or first["cycle_id"]==prefix[0]["id"], "NATURAL_FIRST_HISTORY_CHANGED")
    return prefix


def observe_adoption(*, enabled=False, project_root=None, ledger_path=None, rollout_id=None,
                     owner=None, token=None, observer_root=None, enrollment_sha256=None,
                     observation_pins=None, cycle_id=None, workbook_id=None):
    """Host owner supplies independent private enrollment/receipt pins.

    A receipt pin is not evidence by itself: the observer's actual canonical
    private receipt and native terminal history are independently reopened.
    The owner must explicitly enable and authenticate this private writer.
    Missing owner, release or observer authority returns HOLD without writes.
    """
    if enabled is not True:
        return {"state":"DISABLED"}
    try:
        _require(all(isinstance(x,str) and x for x in
                     (rollout_id,owner,token,enrollment_sha256,cycle_id,workbook_id)),
                 "OWNER_AUTHORITY_MISSING")
        _require(type(observation_pins) is dict, "OBSERVER_AUTHORITY_MISSING")
        root=Path(project_root).resolve(); state_root=root/".state"
        p,b,phase,events=_owner_record(ledger_path,rollout_id,owner,token,state_root)
        if phase in _TERMINAL:
            return {"state":"HOLD","reason":"TERMINAL_REPAIR"}
        _require("release" in events,"REPAIR_OWNER_PROOF_MISSING")
        # Re-use the same authoritative native release reader as rollout.
        journal=native.assert_release_settled(state_root)
        record=Path(journal["record"]).resolve()
        _require(record.is_relative_to(state_root) and record.name==events["release"]["release"]["release_id"],
                 "NATIVE_RELEASE_RECORD_MISMATCH")
        manifest=native._read_json(record/"manifest.json")
        _require(_release_evidence(b,manifest,state_root,record.parent,root,
                                 lambda:native.dependency_manifest_digest(root))==events["release"],
                 "RELEASE_OWNER_PROOF_MISMATCH")
        # Lazy import: no fallback to caller assertions if observer is absent.
        from .company_repair_ordinary_observer import read_observation_receipt, verify_native_cycle_observation
        jobs=state_root/"jobs.sqlite3"; state_path=state_root/"state.db"; inbox_path=state_root/"inventories.sqlite3"
        _require(all(f.is_file() and f.resolve()==f for f in (jobs,state_path,inbox_path)),
                 "NATIVE_READERS_MISSING")
        with (closing(State(state_path,readonly=True)) as state,
              closing(SQLiteRepository(jobs,workbook_id,readonly=True)) as repo,
              closing(sqlite3.connect(inbox_path.as_uri()+"?mode=ro",uri=True)) as inbox):
            state.connection.execute("PRAGMA query_only=ON")
            repo.db.execute("PRAGMA query_only=ON")
            inbox.execute("PRAGMA query_only=ON")
            _require(inbox.execute("SELECT id FROM destination").fetchall()==[(workbook_id,)],
                     "WORKBOOK_IDENTITY_MISMATCH")
            cycles=state.cycles(); publication_at=_verify_canary_publication(inbox,b,events)
            prefix=_ordered_history(b,events,cycles,cycle_id,publication_at)
            observations={}
            for c in prefix:
                pin=observation_pins.get(c["id"])
                _require(isinstance(pin,str) and len(pin)==64,"EARLIER_OBSERVER_RECEIPT_MISSING")
                obs=read_observation_receipt(observer_root,c["id"],pin)
                _require(obs.get("enrollment_sha256")==enrollment_sha256
                         and obs.get("cycle_id")==c["id"]
                         and obs.get("request_id")==c["start_request_id"]
                         and obs.get("state") in {"INTAKE_COMPLETE","DIAGNOSTIC_COMPLETE","DIAGNOSTIC_HELD"}
                         and obs.get("runtime_binding")==c["runtime_binding"]
                         and _runtime_matches(c,events["release"]["release"]),
                         "OBSERVER_RECEIPT_MISMATCH")
                _require(verify_native_cycle_observation(repo,state,c["id"],obs) is True,
                         "NATIVE_OBSERVER_PROOF_MISMATCH")
                observations[c["id"]]=obs
            def current(cid):
                rows=repo.matches("Companies",{"Company ID":cid})
                return rows[0][1] if len(rows)==1 else None
            def verified_history():
                # Read the chronological prefix again, retaining pending/failure
                # ordering; never advance this tick beyond its observer receipt.
                now=state.cycles()
                checked=_ordered_history(b,events,now,cycle_id,publication_at)
                _require(checked==prefix and native.assert_release_settled(state_root)==journal,
                         "NATIVE_HISTORY_OR_RELEASE_CHANGED")
                _require(_verify_canary_publication(inbox,b,events)==publication_at,
                         "CANARY_PUBLICATION_CHANGED")
                for c in checked:
                    _require(verify_native_cycle_observation(repo,state,c["id"],observations[c["id"]]) is True,
                             "NATIVE_OBSERVER_PROOF_CHANGED")
                return checked
            verified_history()
            # Existing authenticated private owner API; no owner auto-claim.
            owner_ledger=RolloutLedger(p)
            result=owner_ledger.observe_ordinary(rollout_id,owner,token,
                read_current_company=current,read_cycles=verified_history)
            published=None
            if result=="ORDINARY_COMPLETE":
                first=prefix[0]; item=first["companies"][b.company_id]
                project=project_publication_evidence(first,b.company_id,item)
                if project:
                    rows=inbox.execute("SELECT binding FROM publication_receipts WHERE receipt_id=?",
                                       (project["receipt_id"],)).fetchall()
                    if len(rows)==1:
                        rb=json.loads(rows[0][0])
                        if receipt(inbox,rb) is not None:
                            verified_history()
                            try:
                                published=owner_ledger.observe_publication(rollout_id,owner,token,
                                    read_current_company=current,connection=inbox,receipt_binding=rb)
                            except (ValueError,TypeError,KeyError,OSError,RuntimeError,sqlite3.Error):
                                published="HOLD_PUBLICATION_PROOF"
            return {"state":result,"cycle_id":cycle_id,"publication":published}
    except (ValueError,TypeError,KeyError,OSError,RuntimeError,sqlite3.Error,ImportError,AttributeError):
        # Never leak private raw exceptions, tokens, or job records.
        return {"state":"HOLD","reason":"AUTHORITY_OR_EVIDENCE_UNAVAILABLE"}
