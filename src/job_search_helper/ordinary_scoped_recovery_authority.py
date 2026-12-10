"""Verify the exact installed native correction lineage for no-refetch recovery."""
from hashlib import sha256
from pathlib import Path
import json,re
from .integration_release import digest,metadata,JOURNAL_SCHEMA
from .ordinary_scoped_reservation import read_reservation

FIELDS=("release_id","source_manifest_sha256","config_sha256","dependency_manifest_sha256")
AUTH_SCHEMA="ordinary-scoped-recovery-source-owner-authorization-v1"
AUTH_DECISION="APPROVE_EXACT_ACTIVE_RESERVATION_SOURCE_CORRECTION_NO_REPLAY"
SNAPSHOT_SCHEMA="ordinary-scoped-recovery-source-maintenance-v1"

def _need(ok,msg):
    if not ok:raise ValueError(msg)

def _sha(value):return isinstance(value,str) and re.fullmatch(r"[a-f0-9]{64}",value) is not None

def _parse(raw):
    def pairs(items):
        result=dict(items);_need(len(result)==len(items),"Duplicate correction authority JSON field");return result
    value=json.loads(raw,object_pairs_hook=pairs);_need(isinstance(value,dict),"Invalid correction authority object");return value

def _read(path):
    path=Path(path)
    _need(path.is_absolute() and path.resolve()==path,"Nonphysical correction authority file")
    meta=metadata(path);return _parse(path.read_bytes()),meta["sha256"]

def _runtime(binding):
    _need(isinstance(binding,dict) and set(binding)=={"schema",*FIELDS}
          and binding.get("schema")=="integration-release-binding-v1","Malformed native release binding")
    return {"state":"COMPLETE",**{k:binding[k] for k in FIELDS}}

def _native_complete(root,journal):
    _need(journal.get("schema")==JOURNAL_SCHEMA and journal.get("state")=="COMPLETE"
          and journal.get("kind")=="native-source-maintenance","Expected native source maintenance completion")
    record=Path(journal["record"])
    _need(record==root/"native-runtime-releases"/journal["release_id"] and record.resolve()==record,"Native correction record location differs")
    manifest,_=_read(record/"manifest.json");receipt,_=_read(record/"receipt.json")
    mpin=digest(manifest);runtime=_runtime(journal["release"])
    _need(manifest.get("schema")=="native-source-maintenance-manifest-v1"
          and manifest.get("project")==str(root.parent) and journal.get("manifest_sha256")==mpin
          and journal.get("release_id")==runtime["release_id"]=="REL-"+mpin[:24]
          and all(manifest.get(k)==runtime[k] for k in FIELDS if k!="release_id")
          and receipt=={"schema":"native-source-maintenance-receipt-v1","state":"COMPLETE",
                       "release_id":runtime["release_id"],"manifest_sha256":mpin,"release":journal["release"]}
          and journal.get("receipt_sha256")==digest(receipt),"Native correction manifest/receipt differs")
    return record,manifest,runtime

def assert_scoped_recovery_release(root,reservation,cycle,active_runtime):
    """No fetch or write: prove the exact predecessor-preserving correction.

    Invoke from the dedicated recovery route under native exclusion before any
    remote access; caller must separately revalidate selected controls/rows.
    The witness never calls an old local-only acknowledgement a workbook ACK.
    """
    root=Path(root).resolve()
    _need(root.name==".state","Recovery authority root differs")
    from release_admission_bootstrap import _validate_runtime
    _need(_validate_runtime(root.parent,root)==active_runtime,"Installed correction runtime differs")
    journal,journal_sha=_read(root/"integration-release-journal.json")
    record,manifest,runtime=_native_complete(root,journal)
    _need(runtime==active_runtime,"Active native correction binding differs")
    evidence=manifest.get("admission_snapshot")
    _need(isinstance(evidence,dict) and set(evidence)=={"schema","owner_authorization_sha256","owner_authorization_raw","scoped_evidence"}
          and evidence["schema"]==SNAPSHOT_SCHEMA and _sha(evidence["owner_authorization_sha256"])
          and isinstance(evidence["owner_authorization_raw"],str)
          and sha256(evidence["owner_authorization_raw"].encode()).hexdigest()==evidence["owner_authorization_sha256"],
          "No exact native scoped owner correction authorization")
    auth=_parse(evidence["owner_authorization_raw"]);scope=evidence["scoped_evidence"]
    _need(set(auth)=={"schema","decision","approval_ref","adapter_sha256","source_package_sha256","predecessor_runtime","predecessor_journal_sha256","staged_source_sha256","wrapper_tree_sha256","paths_sha256","scoped_snapshot"}
          and auth["schema"]==AUTH_SCHEMA and auth["decision"]==AUTH_DECISION
          and isinstance(auth["approval_ref"],str) and bool(auth["approval_ref"].strip())
          and all(_sha(auth[k]) for k in ("adapter_sha256","source_package_sha256","predecessor_journal_sha256","staged_source_sha256","wrapper_tree_sha256","paths_sha256"))
          and auth["scoped_snapshot"]==scope and auth["staged_source_sha256"]==runtime["source_manifest_sha256"]
          and auth["paths_sha256"]==digest(manifest["files"])
          and manifest.get("wrapper_tree_sha256")=={"before":auth["wrapper_tree_sha256"],"staged":auth["wrapper_tree_sha256"]},
          "Scoped correction authorization differs from installed source")
    prior,prior_sha=_read(record/"prior-journal.json")
    _,_,prior_runtime=_native_complete(root,prior)
    _need(prior_sha==auth["predecessor_journal_sha256"]==manifest["predecessor_journal_sha256"]
          and prior_runtime==auth["predecessor_runtime"]==reservation["binding"]["runtime"]==scope["reserved_runtime"]
          and prior_runtime["release_id"]==manifest["predecessor_release_id"]
          and prior_runtime["source_manifest_sha256"]==manifest["before_source_manifest_sha256"]
          and all(prior_runtime[k]==runtime[k] for k in ("config_sha256","dependency_manifest_sha256")),
          "Correction does not preserve exact original reserved runtime")
    request=reservation["binding"]["request_id"]
    saved=read_reservation(root,request)
    p=root/"ordinary-scoped-reservations"/(request+".json")
    _need(saved==reservation and reservation["state"]=="RESERVED"
          and metadata(p)["sha256"]==scope["reservation_raw_sha256"]
          and reservation["fingerprint"]==scope["reservation_fingerprint"]
          and request==scope["reservation_request_id"]
          and cycle.get("id")==scope["selected_cycle_id"] and digest(cycle)==scope["selected_cycle_sha256"]
          and cycle.get("request_fingerprint")==reservation["fingerprint"]
          and cycle.get("runtime_binding")==prior_runtime and cycle.get("start_request_id")=="ordinary-scoped:"+request
          and scope.get("local_receipt_scope")=="LOCAL_ONLY_NOT_WORKBOOK_CONFIRMATION",
          "Original reservation/terminal cycle changed before recovery")
    return {"schema":"ordinary-scoped-recovery-release-authority-v1",
            "reservation_fingerprint":reservation["fingerprint"],
            "reservation_raw_sha256":scope["reservation_raw_sha256"],
            "original_runtime":prior_runtime,"corrective_runtime":runtime,
            "terminal_cycle_sha256":scope["selected_cycle_sha256"],
            "original_local_receipt_id":scope["selected_local_receipt_id"],
            "original_local_receipt_sha256":scope["selected_local_receipt_sha256"],
            "correction_manifest_sha256":journal["manifest_sha256"],
            "correction_journal_sha256":journal_sha,
            "owner_authorization_sha256":evidence["owner_authorization_sha256"]}
