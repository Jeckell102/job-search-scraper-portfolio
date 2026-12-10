"""Bounded once-per-cycle Collector host diagnostic driver (staged, default-off).

The read-only native cycle reader and private case/evidence stores are separate
from the production scraper writer and wrapper scheduler. The operator may
enroll a diagnostic run only after the exact staged release and read-only
collection scope are approved. Never starts a scraper or a model.
"""
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path
import argparse
import base64
import json
import os
import re

from .company_repair_shadow import run_shadow, _read, _company_rows, _load_cycle
from .company_repair_intake import RepairLedger
from .company_repair_coordinator import DiagnosticEvidenceStore, CaptureUncertain, investigate_case
from .company_repair_routing import (FrozenPublicResponse, HostCaptureBundle, HostCaptureReceipt,
    InvestigationResult, collect_route_public_evidence, investigate_captured_route)


class CaptureVault:
    """Private immutable capture custody and single attempt per diagnostic claim."""
    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(mode=0o700, exist_ok=True)
        if self.root.is_symlink() or not self.root.is_dir() or self.root.stat().st_mode & 0o077:
            raise ValueError("Capture directory is not private")

    def _path(self, token, suffix):
        if not isinstance(token,str) or not re.fullmatch(r"[0-9a-f]{32}",token):
            raise ValueError("Invalid claim identity")
        return self.root / (token + suffix)

    @staticmethod
    def _bytes(record):
        return json.dumps(record,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()

    def _exclusive(self,path,data):
        if len(data) > 16*1024*1024:
            raise ValueError("Capture record exceeds limit")
        temp=self.root/(".tmp-"+os.urandom(16).hex())
        fd=os.open(temp,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
        try:
            with os.fdopen(fd,"wb") as f:
                f.write(data); f.flush(); os.fsync(f.fileno())
            os.link(temp,path)
            dfd=os.open(self.root,os.O_RDONLY|os.O_DIRECTORY)
            try: os.fsync(dfd)
            finally: os.close(dfd)
        finally:
            temp.unlink(missing_ok=True)

    def _load(self,path):
        if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o077 or path.stat().st_size > 16*1024*1024:
            raise ValueError("Private capture record invalid")
        return json.loads(path.read_bytes())

    def collect(self, case, source, *, collector=collect_route_public_evidence):
        identity={"case_id":case.case_id,"observation":case.observation.observation_fingerprint,
                  "source":asdict(source)}
        token=case.claim_token
        request=self._path(token,".intent.json")
        result=self._path(token,".capture.json")
        if result.exists() or result.is_symlink():
            try:
                packet=self._load(result)
                body=packet["record"]
                if packet["sha256"]!=sha256(self._bytes(body)).hexdigest() or body["identity"]!=identity:
                    raise ValueError("Stored capture provenance differs")
                captures=tuple(FrozenPublicResponse(
                    r["url"],r["status"],base64.b64decode(r["body"],validate=True),tuple(tuple(x) for x in r["headers"]))
                    for r in body["captures"])
                receipts=tuple(HostCaptureReceipt(**r) for r in body["receipts"])
                outcome=InvestigationResult(body["disposition"],body["reason"],body["pages_read"])
                bundle=HostCaptureBundle(source.source_revision,body["mode"],outcome,body["requests"],
                                         body["body_bytes"],body["elapsed_seconds"],receipts,captures)
                if body["route_hash"] is not None:
                    outcome=investigate_captured_route(source,bundle.reader())
                    if outcome.proposal is None or outcome.proposal.candidate_hash!=body["route_hash"]:
                        raise ValueError("Saved capture replay differs")
                    bundle=HostCaptureBundle(source.source_revision,body["mode"],outcome,body["requests"],
                                             body["body_bytes"],body["elapsed_seconds"],receipts,captures)
                return bundle
            except Exception as exc:
                raise CaptureUncertain("Stored capture could not be reconciled") from exc
        if request.exists() or request.is_symlink():
            # The read attempt may have completed before durable capture.
            # Never turn that ambiguity into automatic repeated public reads.
            raise CaptureUncertain("Unsettled capture intent; explicit reconciliation required")
        try:
            self._exclusive(request,self._bytes(identity))
            bundle=collector(source,current_source=source)
            if type(bundle) is not HostCaptureBundle or bundle.source_revision!=source.source_revision:
                raise ValueError("Collector returned different source")
            captures=[]
            for capture in bundle.captures:
                v=asdict(capture); v["body"]=base64.b64encode(v["body"]).decode("ascii"); captures.append(v)
            body={"identity":identity,"mode":bundle.collector_mode,"disposition":bundle.result.disposition,
                  "reason":bundle.result.reason,"pages_read":bundle.result.pages_read,
                  "route_hash":bundle.result.proposal.candidate_hash if bundle.result.proposal else None,
                  "requests":bundle.request_count,"body_bytes":bundle.body_bytes,"elapsed_seconds":bundle.elapsed_seconds,
                  "receipts":[asdict(x) for x in bundle.receipts],"captures":captures}
            self._exclusive(result,self._bytes({"record":body,"sha256":sha256(self._bytes(body)).hexdigest()}))
            return bundle
        except Exception as exc:
            # Once intent is durable, every uncertain result (transport,
            # serialization, storage) keeps the original claim unsettled.
            raise CaptureUncertain("Capture intent requires reconciliation") from exc



def _preclaim_control_fingerprint(row):
    """Hash only the current identity/control inputs, never actual claim tokens."""
    if not isinstance(row, dict):
        return sha256(b"current-company-unavailable").hexdigest()
    controls={field:str(row.get(field) or "") for field in (
        "Company ID","Company","Company Status","Official Careers URL","ATS / Source","Scan State","Automatic Retry?")}
    controls.update(external_claim=bool(row.get("Claimed By")),external_token=bool(row.get("Claim Token")))
    return sha256(json.dumps(controls,sort_keys=True,separators=(",",":")).encode()).hexdigest()


def _preclaim_open_hold(ledger,case,state,control_fingerprint):
    """Before calling a preclaim return definitive, recheck exact private OPEN ownership.

    No status mutation, no fake finished claim. A race or existing unsettled
    receipt requires reconciliation instead of creating a replayable hold.
    """
    observation=case.observation
    with ledger._write() as db:
        try:
            current=ledger._current(db,case.case_id,observation.source_revision)
        except ValueError:
            return None
        if (case.status!="OPEN" or current["status"]!="OPEN"
                or current["fingerprint"]!=observation.observation_fingerprint
                or current["attempts"]!=case.attempt_count
                or db.execute("SELECT 1 FROM repair_claim_receipts WHERE company_id=? AND status='UNSETTLED'",
                              (observation.company_id,)).fetchone()):
            return None
    return {"state":state,"case_id":case.case_id,"observation_fingerprint":observation.observation_fingerprint,
            "company_id":observation.company_id,"source_revision":observation.source_revision,
            "cycle_id":observation.cycle_id,"control_sha256":control_fingerprint,"attempt_count":case.attempt_count}


def run_diagnostics(*, ledger, owner, read_current_company, evidence_store, capture_vault,
                    cycle_id, enabled=False, limit=1, collector=collect_route_public_evidence,
                    report_preclaim=False, skip_observation_fingerprints=(), no_claim_replay=False,
                    open_only=False, eligible_company_ids=None, read_current_observation=None):
    """Select bounded diagnostic cases without invoking the wrapper or model.

    A continuous observer can select only new claims and prefilter by its
    current eligible scope. An observation-aware reader can also recheck
    the exact saved outcome along with current company controls for each
    selected case at the claim and finish boundaries.
    """
    if enabled is not True:
        return {"state":"DISPATCH_DISABLED","selected":0,"dispositions":{}}
    if type(limit) is not int or not 1<=limit<=5:
        raise ValueError("Per-run diagnostic company limit must be 1–5")
    cases=ledger.open_cases(limit=limit,owner=None if open_only else owner,cycle_id=cycle_id,
                           skip_observation_fingerprints=skip_observation_fingerprints,
                           eligible_company_ids=eligible_company_ids)
    if no_claim_replay and any(case.status=="CLAIMED" for case in cases):
        return {"state":"DIAGNOSTIC_PASS","selected":0,"dispositions":{},"preclaim_holds":[],"case_results":[],"uncertain_claim":True}
    counts={};preclaim_holds=[];case_results=[]
    for case in cases:
        observed=[]
        def read_current(company_id):
            try:
                row=(read_current_company(company_id) if read_current_observation is None
                     else read_current_observation(case.observation))
            except (ValueError,TypeError,OSError):
                if not observed: observed.append(_preclaim_control_fingerprint(None))
                raise
            if not observed: observed.append(_preclaim_control_fingerprint(row))
            return row
        outcome=investigate_case(ledger,case.case_id,owner=owner,
              read_current_company=read_current if report_preclaim or read_current_observation is not None else read_current_company,
              read_capture=lambda claim,source: capture_vault.collect(claim,source,collector=collector),
              evidence_store=evidence_store,enabled=True,
              expected_observation_fingerprint=case.observation.observation_fingerprint,
              expected_cycle_id=cycle_id,resume_existing=not open_only)
        state=outcome.state
        if report_preclaim and state in {"CURRENT_SCOPE_HELD","NOT_CLAIMABLE"}:
            hold=_preclaim_open_hold(ledger,case,state,observed[0] if observed else None)
            if hold is None:
                state="RECONCILIATION_REQUIRED"
            else:
                preclaim_holds.append(hold)
        counts[state]=counts.get(state,0)+1
        if report_preclaim:
            case_results.append({"case_id":case.case_id,"observation_fingerprint":case.observation.observation_fingerprint,
                                 "state":state,"evidence_ref":outcome.evidence_ref})
        if no_claim_replay and state=="RECONCILIATION_REQUIRED":
            break
    result={"state":"DIAGNOSTIC_PASS", "selected":sum(counts.values()),"dispositions":counts}
    if report_preclaim:
        result.update(preclaim_holds=preclaim_holds,case_results=case_results)
    return result


def main():
    p=argparse.ArgumentParser(description="Bounded separate diagnostic intake and investigation for one saved ordinary cycle.")
    p.add_argument("--cycle-id",required=True)
    p.add_argument("--state",required=True,type=Path)
    p.add_argument("--companies",required=True,type=Path)
    p.add_argument("--inventories",required=True,type=Path)
    p.add_argument("--private-root",required=True,type=Path)
    p.add_argument("--owner",default="company-repair-collector")
    p.add_argument("--limit",default=1,type=int)
    p.add_argument("--enable-diagnostic",action="store_true",
                   help="Explicitly approved bounded public-source diagnostic reads; not scraper retry or wrapper dispatch.")
    args=p.parse_args()
    root=args.private_root
    root.mkdir(mode=0o700,exist_ok=True)
    if root.is_symlink() or not root.is_dir() or root.stat().st_mode & 0o077:
        raise ValueError("Private repair root must be a private directory")
    # Observe only native cycle data, including terminal exception outcome;
    # diagnostic dispatch remains separate from native unfinished-cycle owner.
    ledger_path=root/"cases.sqlite3"
    shadow=run_shadow(cycle_id=args.cycle_id,state_path=args.state,companies_path=args.companies,
                      inventories_path=args.inventories,ledger_path=ledger_path)
    def current(cid):
        with _read(args.companies,2) as db:
            return _company_rows(db).get(cid)
    result=run_diagnostics(ledger=RepairLedger(ledger_path),owner=args.owner,
                           read_current_company=current,evidence_store=DiagnosticEvidenceStore(root/"diagnostics"),
                           capture_vault=CaptureVault(root/"captures"),cycle_id=args.cycle_id,
                           enabled=args.enable_diagnostic,limit=args.limit)
    print(json.dumps({"shadow":asdict(shadow),"diagnostic":result},sort_keys=True))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
