"""Recover exact zero-job typed unsupported scoped observations without refetch."""
import json

from .company_events import canonical_company_fact, source_revision
from .company_repair_checkpoint import project_checkpoint, project_publication_evidence
from .exact_cycle_planner import _digest
from .exact_cycle_receipt import derive_receipt
from .exact_legacy_migration import _legacy_shape
from .ordinary_scoped_reservation import _bytes, _path, _write, assert_no_active, digest, read_boundary
from .publication_receipts import _receipt_id, receipt as native_receipt
from .repository import _equivalent
from .scan_request import cycle_metadata
from .sheet_profile import COMPACT_PROFILE, COMPACT_SCHEMAS
from .sheets_sync import SheetsSynchronizer
from .wrapper_handoff import _matched_observation, wrapper_marker, wrapper_request_facts

FIELDS = {'Blocked Reason','Last Scan Result'}
SCHEMA = 'ordinary-scoped-typed-unsupported-zero-recovery-v1'


def inspect(repo,state,inbox,root,reservation,cycle,company_id,revision,request_id,queue_sha256,active_runtime):
    from .ordinary_scoped_terminal_recovery import require,_journal,_stamp
    from .ordinary_scoped_recovery_authority import assert_scoped_recovery_release
    cid=company_id; binding=reservation['binding']; item=cycle['companies'][cid]
    require(cycle.get('status')=='Complete with exceptions' and cycle.get('all') is False
            and list(cycle['companies'])==[cid] and not cycle.get('supersedes')
            and cycle.get('request_fingerprint')==reservation['fingerprint'] and cycle.get('runtime_binding')==binding['runtime']
            and not any(cycle.get(k) is not None for k in ('operator_request','company_event','repair_retry','temporary_retry','recovery_pause','retained_work_exception','selected_retry_reservation_sha256'))
            and item.get('stage')==item.get('inventory_status')=='unsupported'
            and item.get('durable_inventory') is True and item.get('locally_processed') is True
            and item.get('wrapper_observation_sha256') and not item.get('publication_successor'),
            'Typed recovery requires the exact saved terminal unsupported observation.')
    [(rid,company)]=repo.matches('Companies',{'Company ID':cid})
    facts=wrapper_request_facts(cycle,company)
    require(rid==binding['row_id'] and company.get('Active Cycle ID')==cycle['id']
            and source_revision(company)==revision==item.get('outcome_source_revision')
            and canonical_company_fact(company)==item.get('outcome_source_fact')
            and company.get('Next Action')==wrapper_marker(cycle['id']) and facts,
            'Typed recovery lost the genuine current native marker.')
    mirrors=repo.matches('Scan Cycles',{'Cycle ID':cycle['id']})
    require(len(mirrors)==1 and mirrors[0][1].get('Cycle Status')==cycle['status']
            and cycle_metadata(mirrors[0][1]).get('request_fingerprint')==reservation['fingerprint'],
            'Typed recovery cycle mirror differs.')
    projected,count=project_checkpoint(cycle,cid,item); proof=project_publication_evidence(cycle,cid,item)
    require(projected is not None and count==0 and proof,'Typed zero-job recovery lacks retained observation proof.')
    path=_journal(root,request_id); saved=json.loads(_bytes(path)) if path.exists() else None
    inventory=inbox.get(cycle['id'],cid); frozen=inbox.plan(cycle['id'],cid)
    if inventory is not None and frozen is not None:
        payload,blocked=inventory; plan,cursor=frozen
        retained={'inventory':payload,'blocked':bool(blocked),'plan':plan,'cursor':cursor}
        if saved: require(saved.get('retained_inputs')==retained,'Saved typed recovery inputs changed.')
    else:
        require(inventory is None and frozen is None and saved and saved.get('state')=='VERIFIED',
                'Typed recovery original plan/inventory missing without verified archive.')
        retained=saved['retained_inputs']; payload=retained['inventory'];plan=retained['plan'];cursor=retained['cursor']
    _legacy_shape(plan,payload,cursor)
    require(retained['blocked'] is True and payload.get('jobs')==[] and payload.get('inventory_status')=='unsupported'
            and cursor==len(plan['operations'])==1 and plan['final'].get('stage')=='unsupported'
            and _matched_observation(cycle,company,item,payload)==facts
            and proof['inventory_sha256']==_digest(payload) and proof['plan_sha256']==_digest(plan),
            'Typed recovery retained zero-job observation or local plan differs.')
    op=plan['operations'][0]
    require(op['tab']=='Companies' and op['identity']=={'Company ID':cid}
            and op.get('values',{}).get('Next Action')==company['Next Action'] and FIELDS<=set(op['values'])
            and all(_equivalent(h,company.get(h,''),v) for h,v in op['values'].items()),
            'Typed recovery selected Company is not the fully applied frozen plan.')
    for table in ('exact_remote_plans','exact_plan_local_state','exact_sync_chunks','exact_legacy_plan_migrations',
                  'exact_selected_legacy_recoveries','exact_control_before_prefix_recoveries'):
        require(not inbox.connection.execute(f'SELECT 1 FROM {table} WHERE cycle=? AND company=?',(cycle['id'],cid)).fetchone(),
                'Another exact publisher owns typed recovery.')
    rows=inbox.connection.execute("SELECT receipt_id,binding,records,schedule,state,acknowledgement_id,created_at,updated_at FROM publication_receipts WHERE json_extract(binding,'$.request_id')=? AND json_extract(binding,'$.company_id')=?",(cycle['start_request_id'],cid)).fetchall()
    require(len(rows)==1,'Typed original local receipt absent or ambiguous.')
    raw=rows[0]; old_binding=json.loads(raw[1]); old=native_receipt(inbox.connection,old_binding)
    details=derive_receipt(cycle,cid,payload,plan,cycle['started_at'],request_id=cycle['start_request_id'])
    key='Companies:'+json.dumps({'Company ID':cid},sort_keys=True,separators=(',',':'))
    require(old and old['receipt_id']==proof['receipt_id']==_receipt_id(old_binding)
            and old_binding=={**details['binding'],'source_revision_origin':'frozen_inventory'}
            and old['records']==details['records'] and set(old['records'])=={key}
            and proof['binding_sha256']==digest(old_binding) and proof['records_sha256']==digest(old['records'])
            and old['state']=='SYNC_CONFIRMED' and old['acknowledgement_id']=='readback:'+digest({'receipt':old['receipt_id'],'records':old['records']})
            and old['schedule']==details['schedule'] and _stamp(cycle['started_at'])<=_stamp(old['created_at'])<=_stamp(old['updated_at'])<=_stamp(cycle['completed_at']),
            'Typed original local-only receipt differs.')
    current,own=read_boundary(repo,state,inbox,root,cid,revision,request_id,queue_sha256,binding['runtime'],own_cycle=cycle['id'])
    require(current==binding,'Typed selected/protected reservation evidence changed.')
    authority=assert_scoped_recovery_release(root,reservation,cycle,active_runtime)
    require(authority['original_local_receipt_id']==old['receipt_id'] and authority['original_local_receipt_sha256']==digest(list(raw)),
            'Typed corrective authority does not bind exact original local receipt.')
    baseline=repo.baseline('Companies',rid)
    values={h:company.get(h,'') for h in COMPACT_SCHEMAS['Companies']}; base={h:baseline.get(h,'') for h in values}
    differences={h for h in values if not _equivalent(h,values[h],base[h])}
    dirty={h for h, in repo.db.execute("SELECT header FROM dirty WHERE tab='Companies' AND row_id=?",(rid,)) if h in values}
    require(differences==dirty and differences<=FIELDS and all(tab=='Companies' and row_id==rid and table in ('dirty','delivery_attempts') for table,tab,row_id in own),
            'Typed recovery selected visible residual scope differs.')
    attempt=repo.db.execute("SELECT data FROM delivery_attempts WHERE tab='Companies' AND row_id=?",(rid,)).fetchone()
    witness={'schema':SCHEMA,'reservation_fingerprint':reservation['fingerprint'],'terminal_cycle_sha256':digest(cycle),
             'original_local_receipt_id':old['receipt_id'],'original_local_receipt_sha256':digest(list(raw)),
             'old_plan_projection':proof,'authority':authority,'retained_inputs_sha256':digest(retained),
             'current_compact_projection_sha256':digest(values),'row_id':rid,'fields':sorted(FIELDS),'request':facts}
    return dict(reservation=reservation,cycle=cycle,witness=witness,retained=retained,current=values,baseline=base,differences=differences,attempt=attempt,saved=saved)


def recover(repo,state,inbox,remote,root,company_id,revision,request_id,queue_sha256,runtime,data):
    from .ordinary_scoped_terminal_recovery import require,_journal,_remote_rows,_matches,inspect as inspect_current
    reservation=data['reservation']; cycle=data['cycle']; witness=data['witness']; rid=witness['row_id']; cid=company_id
    require(reservation['state']=='RESERVED' and repo.get_meta('sheets_profile')==COMPACT_PROFILE
            and remote.schemas==COMPACT_SCHEMAS and repo.spreadsheet_id==remote.spreadsheet_id,'Typed recovery workbook or reservation differs.')
    assert_no_active(root,permitted_fingerprint=reservation['fingerprint'])
    path=_journal(root,request_id); saved=data['saved']; values=data['current']; base=data['baseline']; diffs=data['differences']; attempt=data['attempt']
    key='Companies:'+json.dumps({'Company ID':cid},sort_keys=True,separators=(',',':'))
    compact={key:{'tab':'Companies','identity':{'Company ID':cid},'row_id':rid,'values':values}}
    current={key:values}; baseline={key:base}
    if saved:
        require(saved['witness']==witness and saved['retained_inputs']==data['retained'] and saved['state'] in ('FROZEN','VERIFIED')
                and (bool(diffs) and saved['baseline_sha256']==digest(baseline) or not diffs and _matches(baseline,current)),
                'Typed frozen recovery projection changed.')
    else:
        require(diffs==FIELDS and not attempt and _matches(_remote_rows(repo,remote,compact),baseline),
                'Typed initial selected residual fields or workbook baseline differ.')
        saved={'witness':witness,'retained_inputs':data['retained'],'baseline_sha256':digest(baseline),'state':'FROZEN','readback_sha256':None}
        _write(path,saved)
    observed=_remote_rows(repo,remote,compact)
    if attempt:
        attempted=json.loads(attempt[0]); require(saved['state']=='FROZEN' and diffs==FIELDS
            and attempted=={h:values[h] for h in FIELDS} and _matches(observed,current),'Uncertain typed selected write not confirmed; retain hold.')
        with repo.transaction():
            old=repo.baseline('Companies',rid); repo._baseline('Companies',rid,{**old,**attempted})
            repo.db.executemany("DELETE FROM dirty WHERE tab='Companies' AND row_id=? AND header=?",[(rid,h) for h in FIELDS])
            repo.db.execute("DELETE FROM delivery_attempts WHERE tab='Companies' AND row_id=? AND data=?",(rid,attempt[0]))
    elif diffs:
        require(saved['state']=='FROZEN' and diffs==FIELDS and _matches(observed,baseline),'Typed selected baseline changed; retain hold.')
        sync=SheetsSynchronizer(repo,remote,ordinary_scoped_fingerprint=reservation['fingerprint']); scope={('Companies',rid):FIELDS}
        planned=sync._operations(row_scope=scope)
        require(len(planned)==1 and planned[0][0:3]==('Companies',rid,FIELDS) and planned[0][4]['values']=={h:values[h] for h in FIELDS},
                'Typed selected publisher exceeds two residual fields.')
        outcome=sync.publish_batch(row_scope=scope,guards=[{'tab':'Companies','identity':{'Company ID':cid},'values':{},'expected':base}])
        require(outcome.get('published_rows')==1,'Typed selected publication not acknowledged.')
    observed=_remote_rows(repo,remote,compact); require(_matches(observed,current),'Typed selected full workbook readback differs.')
    checked=inspect_current(repo,state,inbox,root,cid,revision,request_id,queue_sha256,runtime)
    require(checked['reservation']==reservation and checked['witness']==witness and not checked['differences'] and not checked['attempt'],
            'Typed selected/protected scope changed after native write.')
    readback=digest(observed)
    if saved['state']=='VERIFIED': require(saved['readback_sha256']==readback,'Typed verified recovery readback changed.')
    else: _write(path,{**saved,'state':'VERIFIED','readback_sha256':readback})
    # Archived original bytes and fresh workbook readback are durable BEFORE
    # native removal; a crash after cleanup reuses the VERIFIED archive.
    if inbox.get(cycle['id'],cid) is not None: inbox.acknowledge(cycle['id'],cid)
    require(inbox.get(cycle['id'],cid) is None and inbox.plan(cycle['id'],cid) is None,'Typed native inventory cleanup failed.')
    result={'cycle_id':cycle['id'],'company_id':cid,'stage':'unsupported','state':'ORDINARY_WRAPPER_MARKER_CONFIRMED',
            'evidence_code':witness['request']['evidence_code'],'recovery':{'schema':SCHEMA,'original_local_receipt_id':witness['original_local_receipt_id'],
            'witness_sha256':digest(witness),'workbook_readback_sha256':readback,'recovery_journal_sha256':__import__('hashlib').sha256(_bytes(path)).hexdigest()}}
    _write(_path(root,request_id),{**reservation,'state':'SETTLED','result':result})
    return result
