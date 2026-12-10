"""Default-off, private, bounded fresh-natural-cycle Company Repair observer.

No scraper, model, wrapper dispatch, release, publication or native writes.
Actual owner enrollment pins one installed native runtime and a private cursor.
"""
from contextlib import contextmanager,closing
from dataclasses import asdict
from datetime import datetime,timezone
from hashlib import sha256
from pathlib import Path
import argparse,fcntl,json,os,re,sqlite3,stat

from .integration_release import digest
from .company_repair_shadow import run_shadow,_MAX_CYCLE_BYTES,_MAX_COMPANIES,_STAGES
from .company_repair_driver import run_diagnostics,CaptureVault
from .company_repair_intake import RepairLedger
from .company_repair_coordinator import DiagnosticEvidenceStore
from .company_events import source_revision
from .outcomes import validate_public_outcome_record
from .scan_request import cycle_metadata,superseded_cycle_ids

AUTH_SCHEMA="company-repair-ordinary-observer-enrollment-v1"
RECEIPT_SCHEMA="company-repair-ordinary-observation-receipt-v1"
CURSOR="ordinary-observer.sqlite3"
APP_ID=0x43524F31
MAX_CYCLES=4096
MAX_LOOK=16
TERMINAL={"Complete","Complete with exceptions"}
SPECIAL=("company_event","operator_request","repair_retry","temporary_retry","recovery_pause",
         "retained_work_exception","selected_retry_reservation_sha256")
CONTROL=("Company ID","Company","Company Status","Official Careers URL","ATS / Source","Scan State","Automatic Retry?")
RECEIPT_KEYS={"schema","cycle_id","request_id","runtime_binding","checkpoint_sha256",
              "native_outcome_set_sha256","control_snapshot_sha256","state","intake","diagnostics","enrollment_sha256"}
FINAL={"INTAKE_COMPLETE","DIAGNOSTIC_COMPLETE","DIAGNOSTIC_HELD"}
INTENT={"INTAKE_INTENT","DIAGNOSTIC_INTENT","HOLD_UNCERTAIN"}

class Hold(ValueError):
    """Sanitized explicit hold, never permission to retry a claim."""

def need(ok,reason):
    if not ok:raise Hold(reason)

def pin(value):return isinstance(value,str) and re.fullmatch(r"[a-f0-9]{64}",value) is not None

def canonical(value):return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(",",":"))

def strict_json(raw):
    def pairs(items):
        value=dict(items);need(len(value)==len(items),"DUPLICATE_JSON_KEY");return value
    value=json.loads(raw,object_pairs_hook=pairs)
    need(isinstance(value,dict),"MALFORMED_NATIVE_OBJECT")
    return value

def stamp(value):
    need(isinstance(value,str),"MISSING_NATIVE_TIMESTAMP")
    try:t=datetime.fromisoformat(value.replace("Z","+00:00"))
    except ValueError:raise Hold("MALFORMED_NATIVE_TIMESTAMP") from None
    need(t.tzinfo is not None,"NAIVE_NATIVE_TIMESTAMP")
    return t

def now():return datetime.now(timezone.utc).isoformat()

def private_root(root):
    root=Path(root)
    need(root.is_absolute() and root.resolve(strict=True)==root and root.is_dir()
         and stat.S_IMODE(root.stat().st_mode)==0o700 and root.stat().st_uid==os.getuid(),"PRIVATE_ROOT_REQUIRED")
    return root

def _private_file(path,*,max_bytes=2*1024*1024):
    need(path.is_absolute() and path.resolve(strict=True)==path,"PRIVATE_PHYSICAL_FILE_REQUIRED")
    info=path.stat()
    need(stat.S_ISREG(info.st_mode) and info.st_nlink==1 and info.st_uid==os.getuid()
         and stat.S_IMODE(info.st_mode)==0o600 and info.st_size<=max_bytes,"PRIVATE_BOUNDED_FILE_REQUIRED")
    return path.read_bytes()

def runtime_ok(value):
    return (isinstance(value,dict) and set(value)=={"state","release_id","source_manifest_sha256","config_sha256","dependency_manifest_sha256"}
            and value["state"]=="COMPLETE" and isinstance(value["release_id"],str)
            and re.fullmatch(r"REL-[a-f0-9]{24}",value["release_id"])
            and all(pin(value[k]) for k in ("source_manifest_sha256","config_sha256","dependency_manifest_sha256")))

def read_authorization(path,expected_sha256):
    raw=_private_file(Path(path))
    need(pin(expected_sha256) and sha256(raw).hexdigest()==expected_sha256,"OWNER_ENROLLMENT_PIN_CHANGED")
    a=strict_json(raw)
    need(set(a)=={"schema","runtime_binding","approval_ref","diagnostics_enabled","diagnostic_limit"}
         and a["schema"]==AUTH_SCHEMA and runtime_ok(a["runtime_binding"])
         and isinstance(a["approval_ref"],str) and 0<len(a["approval_ref"].strip())<=256
         and type(a["diagnostics_enabled"]) is bool and type(a["diagnostic_limit"]) is int
         and 1<=a["diagnostic_limit"]<=5,"INVALID_OWNER_ENROLLMENT")
    return a

def natural(cycle):
    return (isinstance(cycle,dict) and re.fullmatch(r"CYC-[0-9A-F]{12}",str(cycle.get("id","")))
            and cycle.get("all") is True and isinstance(cycle.get("start_request_id"),str)
            and cycle["start_request_id"].startswith("start-")
            and not cycle.get("supersedes") and not any(cycle.get(k) is not None for k in SPECIAL))

def _terminal(cycle):
    need(natural(cycle),"NOT_NATURAL_ORDINARY")
    members=cycle.get("companies")
    need(isinstance(members,dict) and 0<len(members)<=_MAX_COMPANIES,"NATIVE_SCOPE_BOUND")
    stages=[v.get("stage") if isinstance(v,dict) else None for v in members.values()]
    allowed=_STAGES|{"paused"}
    need(all(s in allowed for s in stages),"NOT_TERMINAL")
    complete=stages.count("complete");partial=stages.count("partial")
    blocked=sum(s in {"blocked","failed","unsupported","paused"} for s in stages)
    status="Complete with exceptions" if blocked or partial else "Complete"
    need(cycle.get("status")==status and stamp(cycle.get("completed_at"))>=stamp(cycle.get("started_at")),"NATIVE_TERMINAL_CONTRADICTION")
    return {"Cycle Status":status,"Companies in Scope":len(stages),"Companies Complete":complete,
            "Companies Partial":partial,"Companies Blocked":blocked,"Companies Remaining":0}

def _controls(row):
    return {**{k:row.get(k,"") for k in CONTROL},
            "claim_present":bool(row.get("Claimed By") or row.get("Claim Token") or row.get("Claim Expires At"))}

def _eligible(row,item,cid):
    return (row is not None and row.get("Company ID")==cid and row.get("Company")==item.get("company")
            and row.get("Official Careers URL")==item.get("requested_url")
            and str(row.get("Company Status","")).strip().casefold()=="active"
            and source_revision(row)==item.get("outcome_source_revision")
            and not _controls(row)["claim_present"]
            and not (str(row.get("Scan State","")).strip().casefold()=="blocked / manual review"
                    and str(row.get("Automatic Retry?","")).strip().casefold()=="no"))

def native_cycle_projection(repo,state,cycle_id):
    """Fresh authoritative State/Jobs terminal identity and outcome digest.

    No current control assumptions projected into the historical checkpoint.
    Outcome digest covers exact native rows including their stored JSON text.
    """
    cycle=state.cycle(cycle_id)
    need(isinstance(cycle,dict) and cycle.get("id")==cycle_id,"NATIVE_CYCLE_ID_CHANGED")
    counts=_terminal(cycle);runtime=cycle.get("runtime_binding")
    need(runtime_ok(runtime),"NATIVE_CYCLE_RUNTIME_MISSING")
    matches=repo.matches("Scan Cycles",{"Cycle ID":cycle_id})
    need(len(matches)==1,"NATIVE_CYCLE_MIRROR_AMBIGUOUS")
    _,mirror=matches[0];notes=cycle_metadata(mirror)
    need(mirror.get("Cycle ID")==cycle_id and all(mirror.get(k)==v for k,v in counts.items())
         and mirror.get("Started At")==cycle["started_at"] and mirror.get("Completed At")==cycle["completed_at"]
         and notes.get("all") is True and notes.get("company_ids")==list(cycle["companies"])
         and notes.get("runtime_binding")==runtime and notes.get("start_request_id")==cycle["start_request_id"],
         "NATIVE_CYCLE_MIRROR_CHANGED")
    request=cycle["start_request_id"]
    rows=repo.db.execute("SELECT outcome_id,request_id,company_id,source_revision,outcome,action,payload,recorded_at "
                         "FROM scrape_outcomes WHERE request_id=? ORDER BY outcome_id LIMIT ?",
                         (request,_MAX_COMPANIES+1)).fetchall()
    need(len(rows)<=_MAX_COMPANIES,"NATIVE_OUTCOME_SCOPE_BOUND")
    expected={cid for cid,item in cycle["companies"].items() if item["stage"] in _STAGES}
    found={};raw_rows=[]
    for row in rows:
        oid,rid,cid,rev,outcome,action,payload,recorded=row
        need(type(payload) is str and len(payload.encode())<=16384,"NATIVE_OUTCOME_PAYLOAD_BOUND")
        value=validate_public_outcome_record(strict_json(payload));need(value is not None,"INVALID_NATIVE_OUTCOME")
        ident=value["identity"]
        need(cid in expected and cid not in found and
             (oid,rid,cid,rev,outcome,action)==(value["outcome_id"],ident["request_id"],ident["company_id"],ident["source_revision"],value["outcome"],value["action"])
             and rid==request and ident.get("cycle_id")==cycle_id
             and not set(ident)&{"company_event_id","attempt_id","failed_request_id","release_version","release_binding_sha256","temporary_retry_outcome_id","retained_reservation_sha256"}
             and cycle["companies"][cid].get("outcome_source_revision")==rev
             and stamp(recorded)>=stamp(cycle["started_at"]),"NATIVE_OUTCOME_IDENTITY_CHANGED")
        found[cid]=value;raw_rows.append(list(row))
    need(set(found)==expected and bool(found),"NATIVE_OUTCOME_SET_INCOMPLETE")
    return cycle,{"cycle_id":cycle_id,"request_id":request,"runtime_binding":runtime,
                  "checkpoint_sha256":digest(cycle),"native_outcome_set_sha256":digest(raw_rows)},found

def verify_native_cycle_observation(repo,state,cycle_id,receipt):
    """Reusable read-only historical proof; adoption owner independently reads history."""
    _,projection,_=native_cycle_projection(repo,state,cycle_id)
    need(set(receipt)==RECEIPT_KEYS and receipt["schema"]==RECEIPT_SCHEMA and receipt["state"] in FINAL
         and all(receipt[k]==v for k,v in projection.items()),"OBSERVER_NATIVE_RECEIPT_CHANGED")
    return True

_DDL="""CREATE TABLE enrollment (id INTEGER PRIMARY KEY CHECK(id=1), approval_sha256 TEXT NOT NULL, approval_json TEXT NOT NULL, enrolled_at TEXT NOT NULL);
CREATE TABLE baseline (cycle_id TEXT PRIMARY KEY);
CREATE TABLE observations (cycle_id TEXT PRIMARY KEY, state TEXT NOT NULL, receipt_json TEXT, receipt_sha256 TEXT);
"""
def _schema(db):
    need(db.execute("PRAGMA application_id").fetchone()[0]==APP_ID and db.execute("PRAGMA user_version").fetchone()[0]==1
         and {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")} in (
             {"enrollment","baseline","observations"},
             {"enrollment","baseline","observations","continuations"},
             {"enrollment","baseline","observations","enrollment_renewals"},
             {"enrollment","baseline","observations","continuations","enrollment_renewals"}),"PRIVATE_CURSOR_SCHEMA_CHANGED")

@contextmanager
def _cursor(root,*,create=False,readonly=False):
    p=root/CURSOR
    if create:
        if not p.exists() and not p.is_symlink():
            fd=os.open(p,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600);os.close(fd)
            with closing(sqlite3.connect(p)) as init:
                init.executescript("BEGIN IMMEDIATE;"+_DDL+f"PRAGMA application_id={APP_ID};PRAGMA user_version=1;COMMIT;")
    _private_file(p,max_bytes=64*1024*1024)
    with closing(sqlite3.connect(p.as_uri()+("?mode=ro" if readonly else "?mode=rw"),uri=True)) as db:
        _schema(db)
        if readonly:db.execute("PRAGMA query_only=ON")
        yield db

@contextmanager
def _private_lock(root):
    p=root/"observer.lock"
    fd=os.open(p,os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW,0o600)
    try:
        info=os.fstat(fd);need(stat.S_ISREG(info.st_mode) and info.st_nlink==1 and info.st_uid==os.getuid()
                              and stat.S_IMODE(info.st_mode)==0o600,"PRIVATE_OWNER_LOCK_INVALID")
        try:fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:raise Hold("PRIVATE_OBSERVER_BUSY") from None
        yield
    finally:os.close(fd)

def _authorization_chain(db):
    rows=db.execute("SELECT approval_sha256,approval_json,enrolled_at FROM enrollment").fetchall()
    need(len(rows)==1,"EXACT_OWNER_ENROLLMENT_CHANGED")
    first_pin,raw,cutoff=rows[0]
    first=strict_json(raw)
    need(pin(first_pin) and set(first)=={"schema","runtime_binding","approval_ref","diagnostics_enabled","diagnostic_limit"}
         and first["schema"]==AUTH_SCHEMA and runtime_ok(first["runtime_binding"])
         and isinstance(first["approval_ref"],str) and 0<len(first["approval_ref"].strip())<=256
         and type(first["diagnostics_enabled"]) is bool and type(first["diagnostic_limit"]) is int
         and 1<=first["diagnostic_limit"]<=5,"INVALID_OWNER_ENROLLMENT")
    chain=[(first_pin,first,stamp(cutoff))]
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='enrollment_renewals'").fetchone():
        for auth_pin,raw,prior,renewed_at in db.execute(
                "SELECT approval_sha256,approval_json,previous_sha256,renewed_at FROM enrollment_renewals ORDER BY sequence"):
            a=strict_json(raw)
            prior_pin,previous,prior_time=chain[-1]
            need(pin(auth_pin) and auth_pin not in {x[0] for x in chain} and prior==prior_pin
                 and set(a)==set(first) and a["schema"]==AUTH_SCHEMA and runtime_ok(a["runtime_binding"])
                 and a["diagnostics_enabled"]==first["diagnostics_enabled"] and a["diagnostic_limit"]==first["diagnostic_limit"]
                 and a["runtime_binding"]!=previous["runtime_binding"] and stamp(renewed_at)>=prior_time,
                 "OWNER_RENEWAL_CHAIN_CHANGED")
            chain.append((auth_pin,a,stamp(renewed_at)))
    return chain


def _enrollment(db,a,auth_pin):
    latest=_authorization_chain(db)[-1]
    need(latest[0]==auth_pin and latest[1]==a,"EXACT_OWNER_ENROLLMENT_CHANGED")
    return latest[2]


def renew(root,previous,previous_pin,a,auth_pin,reader,*,enabled=False,clock=now):
    """Append authorization for the new verified runtime; retain all prior evidence."""
    if enabled is not True:return {"state":"DISABLED"}
    root=private_root(root)
    with _private_lock(root),_cursor(root) as db:
        chain=_authorization_chain(db)
        prior,current,cutoff=chain[-1]
        need(current==previous and prior==previous_pin and pin(auth_pin) and auth_pin not in {x[0] for x in chain},
             "EXACT_OWNER_ENROLLMENT_CHANGED")
        need(set(a)==set(previous) and a["schema"]==AUTH_SCHEMA and a["runtime_binding"]!=previous["runtime_binding"]
             and a["diagnostics_enabled"]==previous["diagnostics_enabled"] and a["diagnostic_limit"]==previous["diagnostic_limit"],
             "OWNER_RENEWAL_SCOPE_CHANGED")
        need(reader.runtime()==a["runtime_binding"],"INSTALLED_RUNTIME_CHANGED")
        renewed=clock();need(stamp(renewed)>=cutoff,"OWNER_RENEWAL_TIME_CHANGED")
        need(reader.runtime()==a["runtime_binding"],"INSTALLED_RUNTIME_CHANGED")
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS enrollment_renewals (sequence INTEGER PRIMARY KEY, approval_sha256 TEXT NOT NULL UNIQUE, approval_json TEXT NOT NULL, previous_sha256 TEXT NOT NULL UNIQUE, renewed_at TEXT NOT NULL)")
            db.execute("INSERT INTO enrollment_renewals(approval_sha256,approval_json,previous_sha256,renewed_at) VALUES(?,?,?,?)",(auth_pin,canonical(a),previous_pin,renewed))
        need(_authorization_chain(db)[-1][:2]==(auth_pin,a),"OWNER_RENEWAL_READBACK_FAILED")
        return {"state":"RENEWED_NO_INTAKE"}

def _receipt(db,projection,auth_pin,state,intake=None,diagnostics=None,control_sha=None):
    return {"schema":RECEIPT_SCHEMA,**projection,"control_snapshot_sha256":control_sha,
            "state":state,"intake":intake,"diagnostics":diagnostics,"enrollment_sha256":auth_pin}

def _put(db,cid,state,receipt=None,*,new=False):
    raw=canonical(receipt) if receipt is not None else None
    sha=digest(receipt) if receipt is not None else None
    with db:
        if new:db.execute("INSERT INTO observations VALUES(?,?,?,?)",(cid,state,raw,sha))
        else:
            need(db.execute("UPDATE observations SET state=?,receipt_json=?,receipt_sha256=? WHERE cycle_id=?",(state,raw,sha,cid)).rowcount==1,"PRIVATE_CURSOR_OWNERSHIP_CHANGED")
    return {"state":state,"cycle_id":cid,"receipt_sha256":sha}

def read_observation_receipt(private_root_path,cycle_id,expected_sha256):
    root=private_root(private_root_path);need(pin(expected_sha256),"EXTERNAL_OBSERVER_RECEIPT_PIN_REQUIRED")
    with _cursor(root,readonly=True) as db:
        rows=db.execute("SELECT state,receipt_json,receipt_sha256 FROM observations WHERE cycle_id=?",(cycle_id,)).fetchall()
        need(len(rows)==1 and rows[0][0] in FINAL and rows[0][2]==expected_sha256,"OBSERVATION_RECEIPT_NOT_FINAL")
        value=strict_json(rows[0][1])
        need(set(value)==RECEIPT_KEYS and value["schema"]==RECEIPT_SCHEMA and value["cycle_id"]==cycle_id
             and value["state"]==rows[0][0] and digest(value)==expected_sha256,"OBSERVATION_RECEIPT_BYTES_CHANGED")
        chain=_authorization_chain(db)
        matches=[a for auth_pin,a,_ in chain if auth_pin==value["enrollment_sha256"]]
        need(len(matches)==1 and value["runtime_binding"]==matches[0]["runtime_binding"],"OBSERVATION_ENROLLMENT_CHANGED")
        return value

def _registry(reader):
    rows=reader.registry()
    need(len(rows)<=MAX_CYCLES and len({x[0] for x in rows})==len(rows),"NATIVE_REGISTRY_BOUND")
    need(all(re.fullmatch(r"CYC-[0-9A-F]{12}",x[0]) for x in rows),"NATIVE_REGISTRY_ID_INVALID")
    return rows

def enroll(root,a,auth_pin,reader,*,enabled=False,clock=now):
    if enabled is not True:return {"state":"DISABLED"}
    root=private_root(root)
    with _private_lock(root):
        need(reader.runtime()==a["runtime_binding"],"INSTALLED_RUNTIME_CHANGED")
        rows=_registry(reader);cutoff=clock();stamp(cutoff)
        need(reader.runtime()==a["runtime_binding"],"INSTALLED_RUNTIME_CHANGED")
        existing=(root/CURSOR).exists()
        with _cursor(root,create=True) as db:
            if existing:
                _enrollment(db,a,auth_pin);return {"state":"ALREADY_ENROLLED"}
            with db:
                db.execute("INSERT INTO enrollment VALUES(1,?,?,?)",(auth_pin,canonical(a),cutoff))
                db.executemany("INSERT INTO baseline VALUES(?)",[(i,) for i,_ in rows])
        return {"state":"ENROLLED_NO_INTAKE","excluded_existing_cycles":len(rows)}

def _continuations_schema(db):
    with db:
        db.execute("CREATE TABLE IF NOT EXISTS continuations (cycle_id TEXT PRIMARY KEY, state TEXT NOT NULL, results_json TEXT NOT NULL)")


def _batch_results(result,limit):
    need(isinstance(result,dict) and result.get("state")=="DIAGNOSTIC_PASS"
         and type(result.get("selected")) is int and 0<=result["selected"]<=limit
         and isinstance(result.get("dispositions"),dict)
         and all(type(v) is int and v>=0 for v in result["dispositions"].values())
         and sum(result["dispositions"].values())==result["selected"],"DIAGNOSTIC_RESULT_UNCERTAIN")
    rows=result.get("case_results")
    need(isinstance(rows,list) and len(rows)==result["selected"]
         and all(isinstance(r,dict) and set(r)=={"case_id","observation_fingerprint","state","evidence_ref"}
                 and pin(r["observation_fingerprint"]) for r in rows)
         and len({r["observation_fingerprint"] for r in rows})==len(rows),"DIAGNOSTIC_CASE_RESULTS_UNCERTAIN")
    need(not result.get("uncertain_claim") and not result["dispositions"].get("RECONCILIATION_REQUIRED",0),"DIAGNOSTIC_CLAIM_UNCERTAIN")
    holds=result.get("preclaim_holds",[])
    need(isinstance(holds,list),"DIAGNOSTIC_PRECLAIM_UNCERTAIN")
    by_fingerprint={h.get("observation_fingerprint"):h for h in holds if isinstance(h,dict)}
    need(len(by_fingerprint)==len(holds),"DIAGNOSTIC_PRECLAIM_UNCERTAIN")
    hold_rows={r["observation_fingerprint"] for r in rows if r["state"] in {"CURRENT_SCOPE_HELD","NOT_CLAIMABLE"}}
    need(set(by_fingerprint)==hold_rows,"DIAGNOSTIC_PRECLAIM_UNCERTAIN")
    for r in rows:
        h=by_fingerprint.get(r["observation_fingerprint"])
        if h is not None:
            need(h.get("case_id")==r["case_id"] and h.get("state")==r["state"] and pin(h.get("control_sha256")),
                 "DIAGNOSTIC_PRECLAIM_UNCERTAIN")
    return [{**r,"preclaim_hold":by_fingerprint.get(r["observation_fingerprint"])} for r in rows]


def _continue_diagnostics(db,root,a,auth_pin,reader):
    if not a["diagnostics_enabled"]:return None
    rows=db.execute("SELECT o.cycle_id,o.receipt_json,o.receipt_sha256,c.state,c.results_json "
                    "FROM observations o LEFT JOIN continuations c ON c.cycle_id=o.cycle_id "
                    "WHERE o.state IN ('DIAGNOSTIC_COMPLETE','DIAGNOSTIC_HELD') AND (c.state IS NULL OR c.state='PENDING') "
                    "AND json_extract(o.receipt_json,'$.enrollment_sha256')=? ORDER BY o.rowid LIMIT ?",(auth_pin,MAX_LOOK)).fetchall()
    for cid,raw,receipt_pin,prior,progress in rows:
        receipt=strict_json(raw)
        need(digest(receipt)==receipt_pin and receipt["enrollment_sha256"]==auth_pin,"OBSERVATION_RECEIPT_BYTES_CHANGED")
        first=receipt["diagnostics"]
        def save(state,results):
            with db:
                db.execute("INSERT INTO continuations VALUES(?,?,?) ON CONFLICT(cycle_id) DO UPDATE SET state=excluded.state,results_json=excluded.results_json",
                           (cid,state,canonical({"case_results":results})))
        if first.get("state")=="NO_CURRENT_ELIGIBLE_SCOPE" or first.get("selected",0)==0:
            previous=[]
        else:
            # No inference from legacy counts or uncertain old evidence.
            try:previous=_batch_results(first,a["diagnostic_limit"])
            except Hold:
                save("HOLD_MISSING_BATCH_PROOF",[]);continue
        if prior:
            previous=strict_json(progress)["case_results"]
        skipped={r["observation_fingerprint"] for r in previous}
        need(len(skipped)==len(previous) and len(skipped)<=_MAX_COMPANIES,"CONTINUATION_PROGRESS_INVALID")
        if not prior and (first.get("selected",0)<a["diagnostic_limit"] or first.get("state")=="NO_CURRENT_ELIGIBLE_SCOPE"):
            save("DONE",previous);continue
        cycle=reader.cycle(cid)
        if not cycle or not natural(cycle) or cycle.get("runtime_binding")!=a["runtime_binding"]:
            save("DONE",previous);continue
        reader.safety()
        try:
            projection,controls=reader.projection(cid)
            need(all(receipt[k]==v for k,v in projection.items()),"CONTINUATION_NATIVE_SCOPE_CHANGED")
        except (Hold,ValueError,TypeError,KeyError,sqlite3.Error):
            save("HOLD_NATIVE_SCOPE_CHANGED",previous);continue
        need(reader.runtime()==a["runtime_binding"],"INSTALLED_RUNTIME_CHANGED")
        if not any(v.get("eligible") is True for v in controls.values()):
            save("DONE",previous);continue
        save("INTENT",previous)
        try:
            result=reader.diagnostics(cid,root,a["diagnostic_limit"],controls,a["runtime_binding"],skip=tuple(sorted(skipped)))
            batch=_batch_results(result,a["diagnostic_limit"])
            need(not skipped.intersection(r["observation_fingerprint"] for r in batch),"CONTINUATION_REPEATED_OBSERVATION")
            expected,after=reader.projection(cid)
            need(expected==projection and after==controls and reader.runtime()==a["runtime_binding"],"NATIVE_SCOPE_CHANGED_DURING_DIAGNOSTIC")
            save("PENDING" if len(batch)==a["diagnostic_limit"] else "DONE",previous+batch)
            return {"state":"DIAGNOSTIC_CONTINUATION","cycle_id":cid,"selected":len(batch),"receipt_sha256":receipt_pin}
        except Exception:
            save("HOLD_UNCERTAIN",previous)
            return {"state":"HOLD_UNCERTAIN","cycle_id":cid}
    return None


def tick(root,a,auth_pin,reader,*,enabled=False):
    if enabled is not True:return {"state":"DISABLED"}
    root=private_root(root)
    with _private_lock(root),_cursor(root) as db:
        cutoff=_enrollment(db,a,auth_pin)
        need(reader.runtime()==a["runtime_binding"],"INSTALLED_RUNTIME_CHANGED")
        _continuations_schema(db)
        uncertain=db.execute("SELECT 1 FROM observations WHERE state IN ('INTAKE_INTENT','DIAGNOSTIC_INTENT','HOLD_UNCERTAIN') LIMIT 1").fetchone()
        if uncertain or db.execute("SELECT 1 FROM continuations WHERE state IN ('INTENT','HOLD_UNCERTAIN') LIMIT 1").fetchone():return {"state":"HOLD_PRIVATE_RECONCILIATION"}
        seen={r[0] for r in db.execute("SELECT cycle_id FROM baseline UNION SELECT cycle_id FROM observations")}
        renewed=len(_authorization_chain(db))>1
        rows=[r for r in _registry(reader) if r[0] not in seen and (not renewed or stamp(r[1])>cutoff)]
        candidates=sorted(rows,key=lambda r:(stamp(r[1]),r[0]))[:MAX_LOOK]
        if candidates:reader.safety()
        for cid,started in candidates:
            cycle=reader.cycle(cid)
            need(cycle and cycle["id"]==cid and cycle.get("started_at")==started,"NATIVE_REGISTRY_CHANGED")
            if stamp(started)<=cutoff or not natural(cycle):
                _put(db,cid,"EXCLUDED_HISTORICAL_OR_SPECIAL",new=True);continue
            if cycle.get("runtime_binding")!=a["runtime_binding"]:
                return _put(db,cid,"HOLD_CYCLE_RUNTIME_MISMATCH",new=True)
            if cycle.get("status") not in TERMINAL:return {"state":"HOLD_OLDER_NATURAL_CYCLE_NOT_TERMINAL"}
            try:projection,controls=reader.projection(cid)
            except (Hold,ValueError,TypeError,KeyError,sqlite3.Error):
                partial={"cycle_id":cid,"request_id":cycle["start_request_id"],"runtime_binding":cycle["runtime_binding"],
                         "checkpoint_sha256":digest(cycle),"native_outcome_set_sha256":None}
                return _put(db,cid,"HOLD_NATIVE_TERMINAL_EVIDENCE",_receipt(db,partial,auth_pin,"HOLD_NATIVE_TERMINAL_EVIDENCE"),new=True)
            need(projection["runtime_binding"]==a["runtime_binding"] and reader.runtime()==a["runtime_binding"],"INSTALLED_RUNTIME_CHANGED")
            ctrlsha=digest(controls)
            _put(db,cid,"INTAKE_INTENT",_receipt(db,projection,auth_pin,"INTAKE_INTENT",control_sha=ctrlsha),new=True)
            intake=result=None
            try:
                intake=reader.shadow(cid,root/"cases.sqlite3")
                if not isinstance(intake,dict):intake=asdict(intake)
                expected,after=reader.projection(cid)
                need(expected==projection and after==controls and reader.runtime()==a["runtime_binding"],"NATIVE_SCOPE_CHANGED_DURING_INTAKE")
                reader.safety()
                # Missing projection evidence is a real bounded hold. Do not
                # repeatedly retry this cycle or start a capture from it.
                if intake.get("unavailable",0)>0:
                    return _put(db,cid,"HOLD_INTAKE_UNAVAILABLE",_receipt(db,projection,auth_pin,"HOLD_INTAKE_UNAVAILABLE",intake,control_sha=ctrlsha))
                if not a["diagnostics_enabled"]:
                    return _put(db,cid,"INTAKE_COMPLETE",_receipt(db,projection,auth_pin,"INTAKE_COMPLETE",intake,control_sha=ctrlsha))
                if not any(v.get("eligible") is True for v in controls.values()):
                    return _put(db,cid,"DIAGNOSTIC_HELD",_receipt(db,projection,auth_pin,"DIAGNOSTIC_HELD",intake,{"state":"NO_CURRENT_ELIGIBLE_SCOPE","selected":0},ctrlsha))
                _put(db,cid,"DIAGNOSTIC_INTENT",_receipt(db,projection,auth_pin,"DIAGNOSTIC_INTENT",intake,control_sha=ctrlsha))
                result=reader.diagnostics(cid,root,a["diagnostic_limit"],controls,a["runtime_binding"])
                need(isinstance(result,dict) and result.get("state")=="DIAGNOSTIC_PASS"
                     and type(result.get("selected")) is int and 0<=result["selected"]<=a["diagnostic_limit"]
                     and isinstance(result.get("dispositions"),dict)
                     and all(type(v) is int and v>=0 for v in result["dispositions"].values())
                     and sum(result["dispositions"].values())==result["selected"],"DIAGNOSTIC_RESULT_UNCERTAIN")
                dispositions=result["dispositions"]
                if result.get("uncertain_claim") or dispositions.get("RECONCILIATION_REQUIRED",0):
                    return _put(db,cid,"HOLD_UNCERTAIN",_receipt(db,projection,auth_pin,"HOLD_UNCERTAIN",intake,result,ctrlsha))
                held=bool(result.get("preclaim_held",0) or result.get("preclaim_holds") or dispositions.get("CURRENT_SCOPE_HELD",0) or dispositions.get("NOT_CLAIMABLE",0))
                final="DIAGNOSTIC_HELD" if held else "DIAGNOSTIC_COMPLETE"
                expected,after=reader.projection(cid)
                need(expected==projection and after==controls and reader.runtime()==a["runtime_binding"],"NATIVE_SCOPE_CHANGED_DURING_DIAGNOSTIC")
                return _put(db,cid,final,_receipt(db,projection,auth_pin,final,intake,result,ctrlsha))
            except Exception:
                # No retry on an interrupted/uncertain claim; durable intent
                # blocks the next tick until an explicit owner reconciles.
                return _put(db,cid,"HOLD_UNCERTAIN",_receipt(db,projection,auth_pin,"HOLD_UNCERTAIN",intake,result,ctrlsha))
        continuation=_continue_diagnostics(db,root,a,auth_pin,reader)
        if continuation:return continuation
        return {"state":"NO_FRESH_NATURAL_TERMINAL" if len(candidates)<MAX_LOOK else "BOUNDED_CANDIDATE_PROGRESS"}

class NativeReader:
    """Real installed-state reader; private writes only through existing intake."""
    def __init__(self,project):
        from release_admission_bootstrap import _load_environment
        from . import cli
        self.project=Path(project).resolve(strict=True);self.root=self.project/".state"
        _load_environment(self.project/".env")
        need(cli.PROJECT_ROOT.resolve()==self.project and cli.storage_backend()=="sqlite"
             and cli.state_path().resolve()==self.root/"state.db" and cli.job_database_path().resolve()==self.root/"jobs.sqlite3","NATIVE_STORAGE_PATH_CHANGED")
        self.destination=os.environ.get("SPREADSHEET_ID","").strip()
        need(re.fullmatch(r"[A-Za-z0-9_-]+",self.destination),"NATIVE_DESTINATION_MISSING")

    def runtime(self):
        from release_admission_bootstrap import _validate_runtime
        return _validate_runtime(self.project,self.root)
    @contextmanager
    def readers(self):
        from .engine import State
        from .sqlite_repository import SQLiteRepository
        with closing(State(self.root/"state.db",readonly=True)) as state,closing(SQLiteRepository(self.root/"jobs.sqlite3",self.destination,readonly=True)) as repo:yield repo,state
    def registry(self):
        with self.readers() as (_,state):
            return state.connection.execute("SELECT id,json_extract(data,'$.started_at') FROM cycles LIMIT ?",(MAX_CYCLES+1,)).fetchall()
    def cycle(self,cid):
        with self.readers() as (_,state):
            raw=state.connection.execute("SELECT CASE WHEN length(data)<=? THEN data END FROM cycles WHERE id=?",(_MAX_CYCLE_BYTES,cid)).fetchall()
            need(len(raw)==1 and raw[0][0] is not None,"NATIVE_CYCLE_BOUND")
            return strict_json(raw[0][0])
    def safety(self):
        # Observe existing native lock ownership without acquiring or unlinking
        # native locks. Read-only observer cannot grant execution ownership.
        locknames=("scraper.lock","writer.lock","review-writeback.lock","retained-publication.lock","scrape-first-pass/controller.lock")
        identities=set()
        for name in locknames:
            p=self.root/name
            if p.exists() or p.is_symlink():
                need(p.resolve()==p,"NATIVE_OWNER_LOCK_PATH_CHANGED")
                info=p.stat();identities.add((os.major(info.st_dev),os.minor(info.st_dev),info.st_ino))
        for line in Path("/proc/locks").read_text().splitlines():
            for field in line.split():
                try:a,b,c=field.split(":");key=(int(a,16),int(b,16),int(c))
                except ValueError:continue
                need(key not in identities,"NATIVE_OWNER_BUSY")
        latest=self.root/"scrape-first-pass/latest.json"
        if latest.exists():
            need(latest.resolve()==latest,"NATIVE_WORKFLOW_POINTER_CHANGED")
            pointer=strict_json(latest.read_bytes());workflow=Path(pointer["workflow"])
            need(workflow.is_absolute() and workflow.resolve(strict=True)==workflow
                 and workflow.is_relative_to(latest.parent),"NATIVE_WORKFLOW_POINTER_CHANGED")
            need(strict_json(workflow.read_bytes()).get("status")!="RUNNING","NATIVE_WORKFLOW_OWNER_BUSY")
        from .retained_work_runner import assert_normal_lifecycle_not_held
        from .ordinary_company_event_command import guard_generic_ordinary_event
        from .runner import active_inbox_cycles,FINISHED
        from .inbox import InventoryInbox
        from .retained_cycle_retirement_control import verified_retired_cycle_ids
        assert_normal_lifecycle_not_held(self.root,self.root/"jobs.sqlite3")
        guard_generic_ordinary_event(self.root/"state.db",fresh=True,skip_manual_holds=True)
        with self.readers() as (_,state),closing(InventoryInbox(self.root/"inventories.sqlite3",self.destination,readonly=True)) as inbox:
            cycles=state.cycles();excluded=verified_retired_cycle_ids(state)|superseded_cycle_ids(cycles)
            need(not any(c["id"] not in excluded and c["status"] not in FINISHED for c in cycles)
                 and not active_inbox_cycles(inbox,state),"NATIVE_ACTIVE_CYCLE_OWNER")
    def projection(self,cid):
        with self.readers() as (repo,state):
            cycle,projection,outcomes=native_cycle_projection(repo,state,cid)
            controls={}
            for company,item in cycle["companies"].items():
                rows=repo.matches("Companies",{"Company ID":company})
                row=rows[0][1] if len(rows)==1 else None
                value=_controls(row) if row is not None else None
                eligible=_eligible(row,item,company) and outcomes.get(company,{}).get("outcome")!="STALE_OR_PAUSED"
                controls[company]={"sha256":digest(value),"eligible":bool(eligible)}
            return projection,controls
    def shadow(self,cid,ledger):
        return run_shadow(cycle_id=cid,state_path=self.root/"state.db",companies_path=self.root/"jobs.sqlite3",
                          inventories_path=self.root/"inventories.sqlite3",ledger_path=ledger,seconds=2,total_seconds=60)
    def diagnostics(self,cid,root,limit,controls,expected,*,skip=()):
        need(self.runtime()==expected,"INSTALLED_RUNTIME_CHANGED")
        def current(company):
            self.safety()
            if self.runtime()!=expected:return None
            before=controls.get(company)
            if not before or before["eligible"] is not True:return None
            with self.readers() as (repo,state):
                rows=repo.matches("Companies",{"Company ID":company})
                if len(rows)!=1:return None
                row=rows[0][1];item=state.cycle(cid)["companies"].get(company,{})
                if digest(_controls(row))!=before["sha256"] or not _eligible(row,item,company):return None
                return {**{k:row.get(k,"") for k in CONTROL},"Claimed By":False,"Claim Token":False}
        return run_diagnostics(ledger=RepairLedger(root/"cases.sqlite3"),owner="company-repair-ordinary-observer",read_current_company=current,
                               evidence_store=DiagnosticEvidenceStore(root/"diagnostics"),capture_vault=CaptureVault(root/"captures"),
                               cycle_id=cid,enabled=True,limit=limit,report_preclaim=True,skip_observation_fingerprints=skip,no_claim_replay=True)

def _observer_result(callback):
    try:
        return callback()
    except (Hold,ValueError,RuntimeError,OSError,sqlite3.Error,KeyError,TypeError) as exc:
        return {"state":"HOLD","reason":str(exc) if isinstance(exc,Hold) else type(exc).__name__}


def _observer_action(args):
    need(args.project is not None and args.private_root is not None, "EXACT_OWNER_SCOPE_REQUIRED")
    root = private_root(args.private_root)
    project = args.project.resolve(strict=True)
    need(root != project and project not in root.parents, "PRIVATE_ROOT_OUTSIDE_PROJECT_REQUIRED")
    terminal_requested = args.authorization is not None or args.expect_authorization_sha256 is not None
    partial_requested = (args.saved_partial_authorization is not None
                         or args.expect_saved_partial_authorization_sha256 is not None)
    need(terminal_requested or partial_requested, "EXACT_OWNER_SCOPE_REQUIRED")
    need(args.action!="renew" or terminal_requested and not partial_requested,"EXACT_TERMINAL_RENEWAL_REQUIRED")

    def terminal():
        need(args.authorization is not None and args.expect_authorization_sha256 is not None,
             "EXACT_OWNER_SCOPE_REQUIRED")
        a=read_authorization(args.authorization,args.expect_authorization_sha256)
        reader=NativeReader(project)
        if args.action=="renew":
            need(args.previous_authorization is not None and args.expect_previous_authorization_sha256 is not None,
                 "EXACT_PREVIOUS_AUTHORIZATION_REQUIRED")
            previous=read_authorization(args.previous_authorization,args.expect_previous_authorization_sha256)
            return renew(root,previous,args.expect_previous_authorization_sha256,a,args.expect_authorization_sha256,reader,enabled=True)
        return (enroll if args.action=="enroll" else tick)(root,a,args.expect_authorization_sha256,reader,enabled=True)

    def saved_partials():
        from .company_repair_parallel_observer import (
            ScheduledSavedPartialReader, read_preimport_runtime, read_saved_partial_approval,
            tick_saved_partials,
        )

        approval_pin = args.expect_saved_partial_authorization_sha256
        need(args.action == "tick" and args.saved_partial_authorization is not None and approval_pin is not None,
             "EXACT_SAVED_PARTIAL_APPROVAL_REQUIRED")
        runtime = read_preimport_runtime(project)
        approval = read_saved_partial_approval(args.saved_partial_authorization, approval_pin,
                                               project=project, root=root)
        return tick_saved_partials(root, approval, approval_pin, ScheduledSavedPartialReader(project),
                                   admitted_runtime=runtime)

    if not partial_requested:
        return terminal()
    partial_result = _observer_result(saved_partials)
    if not terminal_requested:
        return partial_result
    visits=partial_result.get("visits",[])
    if partial_result.get("state") not in ("NO_SAVED_PARTIAL_CANDIDATES","SAVED_PARTIAL_TICK") or any(
            v.get("diagnostic_selected")!=0 for v in visits):
        return {"state":"OBSERVER_TICK","saved_partials":partial_result,"terminal":{"state":"DEFERRED_SHARED_DIAGNOSTIC_BUDGET"}}
    return {"state": "OBSERVER_TICK", "saved_partials": partial_result, "terminal": _observer_result(terminal)}


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("action",choices=("enroll","tick","renew"));p.add_argument("--enable",action="store_true")
    p.add_argument("--project",type=Path);p.add_argument("--private-root",type=Path);p.add_argument("--authorization",type=Path);p.add_argument("--expect-authorization-sha256")
    p.add_argument("--previous-authorization", type=Path)
    p.add_argument("--expect-previous-authorization-sha256")
    p.add_argument("--saved-partial-authorization", type=Path)
    p.add_argument("--expect-saved-partial-authorization-sha256")
    args=p.parse_args()
    if not args.enable:print('{"state":"DISABLED"}');return 0
    result = _observer_result(lambda: _observer_action(args))
    print(json.dumps(result,sort_keys=True));return 0
if __name__=="__main__":raise SystemExit(main())
