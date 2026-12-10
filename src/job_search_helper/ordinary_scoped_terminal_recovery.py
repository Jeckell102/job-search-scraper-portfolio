"""Recover an already-terminal scoped untyped partial without fetching again.

The old generic receipt proves local application, not workbook publication.
Its opaque record fingerprints are never presented as a reconstructed plan.
A separate owner-bound recovery freezes the entire current compact projection
of its exact record identities and verifies independently observed workbook rows.
"""
import json
from pathlib import Path
from datetime import datetime

from .company_events import source_revision, canonical_company_fact
from .company_repair_checkpoint import project_checkpoint, project_publication_evidence
from .ordinary_scoped_reservation import (
    _bytes, _path, _write, assert_no_active, digest, read_boundary, read_reservation, SHA, TERMINAL,
)
from .publication_receipts import _receipt_id, receipt as native_receipt
from .repository import _equivalent
from .scan_request import cycle_metadata
from .sheet_profile import COMPACT_PROFILE, COMPACT_SCHEMAS
from .sheets_sync import SheetsSynchronizer


def require(condition, message):
    if not condition:
        raise ValueError(message)


def _stamp(value):
    parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    require(parsed.tzinfo is not None, 'Recovery timestamp is not authoritative.')
    return parsed


def _journal(root, request):
    # Same request validation as native reservation; separate immutable evidence.
    return _path(root, request).parent.parent / 'ordinary-scoped-recoveries' / (request + '.json')


def _projection(repo, selected, records):
    """Prove every old local receipt identity belongs to the selected Company.

    Reconstruct a *new full compact row projection*, never the old per-field
    plan or opaque fingerprint. Exact Job Evidence is local-only by profile.
    """
    resolver = SheetsSynchronizer(repo, repo)
    cid = selected['Company ID']
    selected_rid, _ = repo.matches('Companies', {'Company ID': cid})[0]
    ids, compact, baselines = set(), {}, {}
    evidence_keys, history_keys = set(), set()
    for label, fingerprint in sorted(records.items()):
        require(isinstance(label, str) and isinstance(fingerprint, str) and SHA.fullmatch(fingerprint),
                'Old local receipt has malformed record fingerprints.')
        tab, sep, raw = label.partition(':')
        identity = json.loads(raw) if sep else None
        fields = {'Companies': {'Company ID'}, 'Job History': {'Job Key'},
                  'Job Evidence': {'Job Key', 'Source Hash'}}.get(tab)
        require(fields and isinstance(identity, dict) and set(identity) == fields
                and all(isinstance(v, str) and v for v in identity.values())
                and raw==json.dumps(identity,sort_keys=True,ensure_ascii=False,separators=(',',':')),
                'Old receipt has an unsupported or ambiguous record identity.')
        matches = repo.matches(tab, identity)
        require(len(matches) == 1, 'Old receipt identity is not uniquely current.')
        local_id, row = matches[0]
        require((tab, local_id) not in ids and all(_equivalent(h,row.get(h,''),v)
                                                   for h,v in identity.items()),
                'Old receipt identities alias or changed.')
        ids.add((tab, local_id))
        owner = resolver._company_context(tab, local_id, row)
        require(owner and owner[0] == selected_rid and owner[2] is not None,
                'Old receipt identity has a different or ambiguous Company owner.')
        if tab == 'Companies':
            require(identity == {'Company ID': cid}, 'Old receipt Company differs.')
        elif tab == 'Job Evidence':
            evidence_keys.add(identity['Job Key'])
        else:
            history_keys.add(identity['Job Key'])
        if tab in COMPACT_SCHEMAS:
            baseline = repo.baseline(tab, local_id)
            require(baseline and all(_equivalent(h,baseline.get(h,''),v) for h,v in identity.items()),
                    'Visible old receipt identity lacks an exact synchronized baseline.')
            current_values = {h:row.get(h,'') for h in COMPACT_SCHEMAS[tab]}
            baseline_values = {h:baseline.get(h,'') for h in COMPACT_SCHEMAS[tab]}
            compact[label] = {'tab':tab, 'identity':identity, 'row_id':local_id, 'values':current_values}
            baselines[label] = baseline_values
    require(sum(r['tab']=='Companies' for r in compact.values()) == 1 and history_keys
            and evidence_keys == history_keys
            and sum(tab=='Job Evidence' for tab,_ in ids)==len(history_keys),
            'Old receipt does not prove a complete selected visible/local-evidence identity scope.')
    return compact, baselines


def inspect(repo, state, inbox, root, company_id, revision, request_id, queue_sha256,
            active_runtime):
    """Existing reservation/terminal proof only; no remote object or write."""
    from .ordinary_scoped_recovery_authority import assert_scoped_recovery_release
    reservation = read_reservation(root, request_id)
    require(reservation and reservation['state'] in {'RESERVED','SETTLED'},
            'No exact native scoped reservation to recover.')
    binding = reservation['binding']
    require((binding['company_id'],binding['source_revision'],binding['request_id'],binding['queue_sha256'])
            == (company_id,revision,request_id,queue_sha256),
            'Recovery command differs from original reserved identity.')
    cycles = [c for c in state.cycles() if c.get('start_request_id') == 'ordinary-scoped:'+request_id]
    require(len(cycles)==1, 'Recovery requires one existing native cycle.')
    cycle = cycles[0]; cid = company_id
    if (cycle.get('status')=='In Progress'
            and cycle.get('companies',{}).get(cid,{}).get('stage')=='inventory'):
        from .ordinary_scoped_pending_recovery import inspect as inspect_pending
        return inspect_pending(repo,state,inbox,root,cid,revision,request_id,queue_sha256,active_runtime)
    if (cycle.get('companies',{}).get(cid,{}).get('inventory_status')=='unsupported'
            and cycle.get('companies',{}).get(cid,{}).get('wrapper_observation_sha256')):
        from .ordinary_scoped_typed_terminal import inspect as inspect_typed
        return inspect_typed(repo,state,inbox,root,reservation,cycle,cid,revision,request_id,queue_sha256,active_runtime)
    require(cycle.get('status') == 'Complete with exceptions' and cycle.get('all') is False
            and list(cycle.get('companies',{})) == [cid] and not cycle.get('supersedes')
            and cycle.get('request_fingerprint') == reservation['fingerprint']
            and cycle.get('runtime_binding') == binding['runtime']
            and not any(cycle.get(k) is not None for k in ('operator_request','company_event','repair_retry',
                'temporary_retry','recovery_pause','retained_work_exception','selected_retry_reservation_sha256')),
            'Recovery requires the exact original terminal ordinary scoped cycle.')
    item = cycle['companies'][cid]
    require(item.get('stage') == 'partial' and item.get('inventory_status') == 'partial'
            and item.get('durable_inventory') is True and item.get('locally_processed') is True
            and item.get('outcome_source_revision') == revision
            and item.get('outcome_failure') is None and not item.get('wrapper_observation_sha256')
            and not item.get('publication_successor'),
            'Recovery supports only the actual untyped locally applied terminal partial.')
    rows = repo.matches('Companies', {'Company ID':cid})
    require(len(rows)==1, 'Recovery Company identity changed.')
    company_rid, company = rows[0]
    require(company_rid == binding['row_id'] and company.get('Active Cycle ID') == cycle['id']
            and source_revision(company) == revision and canonical_company_fact(company) == item.get('outcome_source_fact')
            and not str(company.get('Next Action','')).startswith('Needs wrapper ['),
            'Recovery Company/current source differs.')
    mirrors = repo.matches('Scan Cycles', {'Cycle ID':cycle['id']})
    require(len(mirrors)==1 and mirrors[0][1].get('Cycle Status')==cycle['status']
            and cycle_metadata(mirrors[0][1]).get('request_fingerprint')==reservation['fingerprint'],
            'Recovery original cycle mirror differs.')
    require(not inbox.get(cycle['id'],cid) and not inbox.plan(cycle['id'],cid),
            'Frozen original plan still exists; use its ordinary selected publication path.')
    from .ordinary_partial_publication import _frozen
    require(not _frozen(inbox.connection,cycle['id'],cid), 'Original selected archive exists; use its own settlement.')
    projected,count = project_checkpoint(cycle,cid,item)
    proof = project_publication_evidence(cycle,cid,item)
    require(projected is not None and count > 0 and proof, 'No exact terminal inventory/plan proof.')
    rows = inbox.connection.execute("SELECT receipt_id,binding,records,schedule,state,acknowledgement_id,created_at,updated_at "
        "FROM publication_receipts WHERE json_extract(binding,'$.request_id')=? AND json_extract(binding,'$.company_id')=?",
        (cycle['start_request_id'],cid)).fetchall()
    require(len(rows)==1, 'Original local application receipt absent or ambiguous.')
    raw_receipt=rows[0]
    old_binding = json.loads(raw_receipt[1]); old = native_receipt(inbox.connection,old_binding)
    require(old and old['receipt_id']==proof['receipt_id']==_receipt_id(old_binding)
            and set(old_binding)=={'request_id','company_id','source_revision','source_revision_origin','release_id'}
            and old_binding['request_id']==cycle['start_request_id'] and old_binding['company_id']==cid
            and old_binding['source_revision_origin']=='frozen_inventory'
            and old_binding['source_revision']=='frozen-inventory:'+proof['inventory_sha256']
            and SHA.fullmatch(old_binding['release_id']) and proof['binding_sha256']==digest(old_binding)
            and proof['records_sha256']==digest(old['records']) and old['state']=='SYNC_CONFIRMED'
            and old['acknowledgement_id']=='readback:'+digest({'receipt':old['receipt_id'],'records':old['records']})
            and old['schedule']=={'boundary':'idle','enqueued_at':item['fetched_at']}
            and _stamp(cycle['started_at'])<=_stamp(old['created_at'])<=_stamp(old['updated_at'])<=_stamp(cycle['completed_at']),
            'Original local receipt binding, timing, records or ACK differs.')
    current, own = read_boundary(repo,state,inbox,root,cid,revision,request_id,queue_sha256,
                                 binding['runtime'],own_cycle=cycle['id'])
    require(current==binding, 'Selected or protected original reservation evidence changed.')
    compact, baselines = _projection(repo,company,old['records'])
    authority = assert_scoped_recovery_release(root,reservation,cycle,active_runtime)
    require(isinstance(authority,dict)
            and authority.get('schema')=='ordinary-scoped-recovery-release-authority-v1'
            and authority.get('reservation_fingerprint')==reservation['fingerprint']
            and authority.get('original_runtime')==binding['runtime']
            and authority.get('corrective_runtime')==active_runtime
            and authority.get('terminal_cycle_sha256')==digest(cycle)
            and authority.get('original_local_receipt_id')==old['receipt_id']
            and authority.get('original_local_receipt_sha256')==digest(list(raw_receipt)),
            'Exact corrective native authority does not bind original local-only receipt.')
    # Only old local receipt identities and exactly one tracked scan-output
    # Company field are supported; all other scopes fail closed.
    expected=('Companies',company_rid)
    differences={(r['tab'],r['row_id'],h) for label,r in compact.items() for h,v in r['values'].items()
                 if not _equivalent(h,v,baselines[label].get(h,''))}
    dirty={(tab,rid,h) for tab,rid,h in repo.db.execute('SELECT tab,row_id,header FROM dirty')
           if (tab,rid)==expected or (tab,rid) in {(r['tab'],r['row_id']) for r in compact.values()}}
    require(differences==dirty and differences <= {(*expected,'Last Scan Result')},
            'Visible selected delta is not the exact tracked residual scan field.')
    require(all((tab,rid)==expected and table in ('dirty','delivery_attempts') for table,tab,rid in own),
            'Selected recovery has unrelated residual local ownership.')
    attempt=repo.db.execute('SELECT data FROM delivery_attempts WHERE tab=? AND row_id=?',expected).fetchone()
    target_key=next(label for label,r in compact.items() if r['tab']=='Companies')
    witness={'schema':'ordinary-scoped-current-projection-recovery-v1',
             'reservation_fingerprint':reservation['fingerprint'],'terminal_cycle_sha256':digest(cycle),
             'original_local_receipt_id':old['receipt_id'],'original_local_receipt_sha256':digest(list(raw_receipt)),
             'old_plan_projection':proof,'authority':authority,
             'identity_scope_sha256':digest({k:(v['tab'],v['identity'],v['row_id']) for k,v in compact.items()}),
             'current_compact_projection_sha256':digest({k:v['values'] for k,v in compact.items()}),
             'selected_field':{'tab':'Companies','row_id':company_rid,'header':'Last Scan Result',
                               'target_sha256':digest(compact[target_key]['values']['Last Scan Result'])}}
    return reservation,cycle,witness,compact,baselines,differences,attempt


def _remote_rows(repo, remote, compact):
    targets=[(v['tab'],v['identity']) for v in compact.values()]
    selected=SheetsSynchronizer(repo,remote)._readback_exact_rows(targets)
    require(len(selected)==len(compact), 'Selected workbook readback scope is incomplete.')
    rows={}
    for (label,v),row in zip(compact.items(),selected):
        require(isinstance(row,dict)
                and set(COMPACT_SCHEMAS[v['tab']]) <= set(row)
                and all(_equivalent(h,row[h],value) for h,value in v['identity'].items()),
                'Selected workbook identity/field layout moved or is incomplete.')
        rows[label]={h:row[h] for h in COMPACT_SCHEMAS[v['tab']]}
    return rows


def _matches(observed, expected):
    return set(observed)==set(expected) and all(
        _equivalent(h,observed[k].get(h,''),v) for k,row in expected.items() for h,v in row.items())


def recover(repo,state,inbox,remote,root,company_id,revision,request_id,queue_sha256,active_runtime,
            ):
    """No fetch/plan replay: exact current compact projection and one residual field."""
    data=inspect(repo,state,inbox,root,company_id,revision,request_id,queue_sha256,active_runtime)
    if isinstance(data,dict) and data.get('pending_scoped') is True:
        from .ordinary_scoped_pending_recovery import recover as recover_pending
        return recover_pending(repo,state,inbox,remote,root,company_id,revision,request_id,queue_sha256,active_runtime)
    if isinstance(data,dict):
        from .ordinary_scoped_typed_terminal import recover as recover_typed
        return recover_typed(repo,state,inbox,remote,root,company_id,revision,request_id,queue_sha256,active_runtime,data)
    reservation,cycle,witness,compact,baseline,differences,attempt=data
    require(repo.get_meta('sheets_profile')==COMPACT_PROFILE and remote.schemas==COMPACT_SCHEMAS
            and repo.spreadsheet_id==remote.spreadsheet_id, 'Recovery workbook differs.')
    require(reservation['state']=='RESERVED', 'Recovery already settled; read its historical result.')
    assert_no_active(root,permitted_fingerprint=reservation['fingerprint'])
    path=_journal(root,request_id)
    saved=json.loads(_bytes(path)) if path.exists() else None
    current={k:v['values'] for k,v in compact.items()}
    target_label=next(k for k,v in compact.items() if v['tab']=='Companies')
    rid=witness['selected_field']['row_id']; field='Last Scan Result'
    if saved:
        require(set(saved)=={'witness','baseline_sha256','state','readback_sha256'}
                and saved['witness']==witness and saved['state'] in ('FROZEN','VERIFIED')
                and (bool(differences) and saved['baseline_sha256']==digest(baseline)
                     or not differences and _matches(baseline,current)),
                'Frozen recovery projection or selected local baseline changed.')
    else:
        require(differences=={('Companies',rid,field)} and not attempt,
                'Recovery initial exact residual field was not retained.')
        saved={'witness':witness,'baseline_sha256':digest(baseline),'state':'FROZEN','readback_sha256':None}
        observed=_remote_rows(repo,remote,compact)
        require(_matches(observed,baseline), 'Selected workbook differs from full synchronized baseline; HOLD.')
        _write(path,saved)
    observed=_remote_rows(repo,remote,compact)
    if attempt:
        attempted=json.loads(attempt[0])
        require(saved['state']=='FROZEN' and differences=={('Companies',rid,field)}
                and attempted=={field:current[target_label][field]} and _matches(observed,current),
                'Uncertain residual selected write not confirmed; HOLD without replay.')
        with repo.transaction():
            base=repo.baseline('Companies',rid)
            repo._baseline('Companies',rid,{**base,field:current[target_label][field]})
            repo.db.execute("DELETE FROM dirty WHERE tab='Companies' AND row_id=? AND header=?",(rid,field))
            repo.db.execute("DELETE FROM delivery_attempts WHERE tab='Companies' AND row_id=? AND data=?",(rid,attempt[0]))
    elif differences:
        require(saved['state']=='FROZEN' and _matches(observed,baseline),
                'Residual write baseline changed; HOLD without replay.')
        # Bound commit guard includes every selected visible row, including
        # manual review fields; exactly one dirty field can be written.
        guards=[{'tab':v['tab'],'identity':v['identity'],'values':{},
                 'expected':baseline[label]} for label,v in compact.items()]
        sync=SheetsSynchronizer(repo,remote,ordinary_scoped_fingerprint=reservation['fingerprint'])
        scope={('Companies',rid):{field}}
        planned=sync._operations(row_scope=scope)
        require(len(planned)==1 and planned[0][0:3]==('Companies',rid,{field})
                and planned[0][4]['values']=={field:current[target_label][field]},
                'Native selected publisher exceeds residual field.')
        outcome=sync.publish_batch(row_scope=scope,guards=guards)
        require(outcome.get('published_rows')==1, 'Residual selected publication not acknowledged.')
    observed=_remote_rows(repo,remote,compact)
    require(_matches(observed,current), 'Selected current compact projection failed fresh workbook readback.')
    rechecked=inspect(repo,state,inbox,root,company_id,revision,request_id,queue_sha256,active_runtime)
    require(rechecked[0]==reservation and rechecked[2]==witness and not rechecked[5] and not rechecked[6],
            'Protected or selected scope changed after exact recovery publication.')
    readback=digest(observed)
    if saved['state']=='VERIFIED':
        require(saved['readback_sha256']==readback, 'Verified recovery readback changed.')
    else:
        _write(path,{**saved,'state':'VERIFIED','readback_sha256':readback})
    result={'cycle_id':cycle['id'],'company_id':company_id,'stage':'partial',
            'state':'NO_QUALIFYING_WRAPPER_OBSERVATION',
            'recovery':{'schema':witness['schema'],'origin_runtime':reservation['binding']['runtime'],
                        'corrective_runtime':active_runtime,'terminal_cycle_sha256':witness['terminal_cycle_sha256'],
                        'local_receipt_id':witness['original_local_receipt_id'],
                        'recovery_witness_sha256':digest(witness),'workbook_readback_sha256':readback,
                        'recovery_journal_sha256':__import__('hashlib').sha256(_bytes(path)).hexdigest()}}
    _write(_path(root,request_id),{**reservation,'state':'SETTLED','result':result})
    return result
