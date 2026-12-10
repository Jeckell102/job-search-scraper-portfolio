"""Settle compact workbook publication for one genuinely observed ordinary partial result."""
import json

from .company_events import source_revision
from .exact_cycle_planner import _digest
from .exact_legacy_migration import build_legacy_v2_plan, preview_legacy_migration_binding
from .exact_legacy_migration_runner import _controls
from .exact_local_plan import _final_identity
from .ordinary_pending_marker import (pending_marker_proof, pending_complete_proof,
                                      pending_untyped_partial_proof, pending_typed_unsupported_proof,
                                      pending_typed_zero_partial_proof)
from .publication_receipts import record_fingerprints
from .repository import RepositoryError, _equivalent
from .sheet_profile import COMPACT_PROFILE, profile_schemas
from .sheets_sync import COMPANY_CONTROLS, SheetsSynchronizer
from .wrapper_handoff import wrapper_marker


TABLE = 'ordinary_partial_publications'
SCHEMA = '''CREATE TABLE IF NOT EXISTS ordinary_partial_publications (
    cycle TEXT NOT NULL, company TEXT NOT NULL, successor TEXT NOT NULL,
    evidence TEXT NOT NULL, inventory TEXT NOT NULL, plan TEXT NOT NULL,
    state TEXT NOT NULL, observed TEXT, attempted TEXT, PRIMARY KEY(cycle, company))'''


def require(condition, message):
    if not condition:
        raise ValueError(message)


def selected_rows(remote, ops):
    """Resolve only frozen row identities, with one column read and one batch read per tab."""
    identities = {}
    for op in ops:
        identity = _final_identity(op)
        identities.setdefault(op['tab'],[]).append(identity)
    result = {}
    for tab, selected in identities.items():
        headers = sorted({key for identity in selected for key in identity})
        columns = list(remote.read_columns(tab,headers))
        matches = {}
        for identity in selected:
            hits = [n for n,row in columns if all(_equivalent(h,row.get(h,''),v) for h,v in identity.items())]
            require(len(hits) <= 1, 'Selected workbook identity is ambiguous.')
            if hits:
                require(hits[0] not in matches,'Two selected identities resolve to one row.')
                matches[hits[0]] = identity
        rows = remote.read_rows(tab,sorted(matches)) if matches else {}
        for number, identity in matches.items():
            row = rows.get(number)
            require(row is not None and all(_equivalent(h,row.get(h,''),v) for h,v in identity.items()),
                    'Selected workbook row moved.')
            result[tab,tuple(sorted(identity.items()))] = row
    return result


class SelectedPublisher(SheetsSynchronizer):
    def _operations(self, *args, **kwargs):
        plans = super()._operations(*args, **kwargs)
        for tab, _, _, _, op in plans:
            if op['append_if_missing']:
                require(tab == 'Job History' and set(op['identity']) == {'Job Key'} and 'Job Key' not in op['values'],
                        'Unexpected compact insert identity.')
                op['expected']['Job Key'] = ''
        return plans


def candidate_item(item):
    return (item.get('stage') == 'inventory' and item.get('inventory_status') == 'partial'
            and item.get('locally_processed') is True and item.get('durable_inventory') is True
            and bool(item.get('wrapper_observation_sha256')))


def pending_companies(engine, cycle_id):
    cycle = engine.state.cycle(cycle_id)
    return [cid for cid, item in cycle['companies'].items()
            if (candidate_item(item) or item.get('publication_successor')) and engine.inbox.plan(cycle_id, cid)]


def _frozen(db, cycle_id, cid):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (TABLE,)).fetchone():
        return None
    return db.execute('SELECT successor,evidence,inventory,plan,state,observed,attempted FROM ordinary_partial_publications '
                      'WHERE cycle=? AND company=?', (cycle_id,cid)).fetchone()


def _close(engine, cycle_id, cid, saved):
    successor, evidence, archived_inventory, archived_plan, state, observed, _ = saved
    facts = json.loads(evidence)
    require(state == 'VERIFIED' and observed == _digest(facts['records']) and successor == _digest(facts),
            'A verified compact publication is required before cycle closeout.')
    plan = json.loads(archived_plan)
    require(_digest(plan) == facts['proof']['plan_sha256'] and _digest(json.loads(archived_inventory)) == facts['proof']['inventory_sha256'],
            'Archived source inputs disagree with the verified publication.')
    cycle = engine.state.cycle(cycle_id)
    item = cycle['companies'][cid]
    if item.get('publication_successor') != successor:
        if facts['request'].get('inventory_status') == 'complete':
            [(_, company)] = engine.repo.matches('Companies', {'Company ID':cid})
            actual, proof = pending_complete_proof(engine.repo,cycle,company,engine.inbox.connection)
            require(actual == facts['request'] and proof == facts['proof'], 'Complete checkpoint changed before closeout.')
        elif facts['request'].get('untyped_scoped_partial') is True:
            [(_, company)] = engine.repo.matches('Companies', {'Company ID':cid})
            actual, proof = pending_untyped_partial_proof(engine.repo,cycle,company,engine.inbox.connection)
            require(actual == facts['request'] and proof == facts['proof'], 'Untyped partial checkpoint changed before closeout.')
        elif facts['request'].get('typed_scoped_unsupported') is True:
            [(_, company)] = engine.repo.matches('Companies', {'Company ID':cid})
            actual, proof = pending_typed_unsupported_proof(engine.repo,cycle,company,engine.inbox.connection)
            require(actual == facts['request'] and proof == facts['proof'], 'Typed unsupported checkpoint changed before closeout.')
            from .ordinary_wrapper_queue import present
            request = {k:v for k,v in actual.items() if k!='typed_scoped_unsupported'}
            require(present(engine.state.connection,request,item['wrapper_observation_sha256']),
                    'Typed unsupported native request index differs.')
        elif facts['request'].get('typed_scoped_zero_partial') is True:
            from .ordinary_scoped_reservation import assert_no_active
            reservation = assert_no_active(engine.repo.path.parent,
                                            permitted_fingerprint=cycle['request_fingerprint'])
            require(reservation and cycle.get('runtime_binding') == reservation['binding']['runtime']
                    and cycle['start_request_id'] == 'ordinary-scoped:' + reservation['binding']['request_id']
                    and cid == reservation['binding']['company_id'],
                    'Typed zero-job partial reservation differs before closeout.')
            [(_, company)] = engine.repo.matches('Companies', {'Company ID':cid})
            actual, proof = pending_typed_zero_partial_proof(
                engine.repo, cycle, company, engine.inbox.connection,
                state_connection=engine.state.connection,
                reservation_fingerprint=reservation['fingerprint'])
            require(actual == facts['request'] and proof == facts['proof'],
                    'Typed zero-job partial checkpoint changed before closeout.')
        else:
            require(candidate_item(item), 'Company checkpoint changed before publication closeout.')
        item.update(plan['final'], publication_successor=successor)
        # Retain bounded ordinary collection evidence from the already
        # verified archive before the native inbox acknowledgement. Do not
        # add companion fields to frozen plan/receipt bytes.
        from .company_repair_checkpoint import FIELD, capture_checkpoint, project_checkpoint
        archived = json.loads(archived_inventory)
        if project_checkpoint(cycle, cid, item)[0] is None:
            if all(item.get(key) == archived.get(key) for key in (
                    'fetched_at','requested_url','source_url','inventory_status',
                    'browser_pending_urls','browser_discovery_incomplete')):
                item['durable_inventory'] = True
                proof = capture_checkpoint(cycle, cid, item, archived)
                if proof is not None:
                    item[FIELD] = proof
        engine._sync_cycle(cycle)
    current = engine.inbox.plan(cycle_id, cid)
    if current:
        inventory = engine.inbox.get(cycle_id, cid)
        require(inventory and not inventory[1] and _digest(inventory[0]) == facts['proof']['inventory_sha256']
                and current == (plan, len(plan['operations'])), 'Pending inbox changed before acknowledgement.')
        engine.inbox.acknowledge(cycle_id,cid)
    return {'state':'WORKBOOK_CONFIRMED', 'successor':successor, 'original_receipt':facts['proof']['receipt_id'],
            'workbook_records':len(facts['records']), 'evidence_code':facts['request'].get('evidence_code')}


def settle(engine, remote, cycle_id, cid, *, complete=False, ordinary_scoped_fingerprint=None, pending_correction=None):
    """Production callers own ordinary admission, Sheets writer and review-writeback locks."""
    repo, inbox = engine.repo, engine.inbox
    db = inbox.connection
    cycle = engine.state.cycle(cycle_id)
    from .ordinary_scoped_reservation import assert_no_active
    root = getattr(repo, 'path', None)
    if root is not None:
        reservation = assert_no_active(root.parent, permitted_fingerprint=ordinary_scoped_fingerprint)
        if reservation is not None:
            binding = reservation['binding']
            require(cycle and cid == binding['company_id'] and list(cycle['companies']) == [cid]
                    and cycle.get('start_request_id') == 'ordinary-scoped:' + binding['request_id']
                    and cycle.get('request_fingerprint') == reservation['fingerprint']
                    and cycle.get('runtime_binding') == binding['runtime'],
                    'Selected ordinary publication does not match the exact reserved cycle.')
    elif ordinary_scoped_fingerprint is not None:
        raise ValueError('Scoped ordinary publication requires the native SQLite reservation authority.')
    if pending_correction is not None:
        # An exact native correction's completed receipt authorizes only this
        # pending original reservation. Engine identity remains the actually
        # installed corrective runtime, never the historical runtime.
        require(root is not None and ordinary_scoped_fingerprint is not None
                and reservation is not None
                and complete == (pending_correction.get('observation', {}).get('inventory_status') == 'complete'),
                'Pending correction requires an exact native scoped result.')
        from .ordinary_scoped_pending_recovery import inspect as inspect_correction
        checked=inspect_correction(repo,engine.state,inbox,root.parent,cid,
            binding['source_revision'],binding['request_id'],binding['queue_sha256'],
            engine.runtime_binding)
        require(checked.get('snapshot')==pending_correction
                and pending_correction['cycle_id']==cycle_id,
                'Pending correction invocation differs from exact native receipt.')
    else:
        require(cycle and cid in cycle['companies'] and cycle.get('runtime_binding') == engine.runtime_binding,
                'Ordinary partial no longer belongs to this runtime.')
    require(repo.get_meta('sheets_profile') == COMPACT_PROFILE and remote.schemas == profile_schemas(COMPACT_PROFILE)
            and repo.spreadsheet_id == remote.spreadsheet_id, 'Ordinary publication workbook changed.')
    saved = _frozen(db,cycle_id,cid)
    if saved and saved[4]=='VERIFIED':
        return _close(engine,cycle_id,cid,saved)
    for table in ('exact_remote_plans','exact_plan_local_state','exact_sync_chunks','exact_legacy_plan_migrations',
                  'exact_selected_legacy_recoveries','exact_control_before_prefix_recoveries'):
        require(not db.execute(f'SELECT 1 FROM {table} WHERE cycle=? AND company=?',(cycle_id,cid)).fetchone(),
                'Another publisher owns the selected plan.')
    [(company_rid, company)] = repo.matches('Companies', {'Company ID':cid})
    untyped_partial = (not complete and ordinary_scoped_fingerprint is not None
                       and not cycle['companies'][cid].get('wrapper_observation_sha256'))
    typed_unsupported = (not complete and ordinary_scoped_fingerprint is not None
                         and cycle['companies'][cid].get('inventory_status') == 'unsupported'
                         and bool(cycle['companies'][cid].get('wrapper_observation_sha256')))
    saved_inventory = inbox.get(cycle_id,cid)
    typed_zero_partial = (not complete and ordinary_scoped_fingerprint is not None
                          and cycle['companies'][cid].get('inventory_status') == 'partial'
                          and bool(cycle['companies'][cid].get('wrapper_observation_sha256'))
                          and saved_inventory is not None and saved_inventory[0].get('jobs') == [])
    read_proof = (pending_complete_proof if complete else
                  pending_typed_unsupported_proof if typed_unsupported else
                  pending_untyped_partial_proof if untyped_partial else pending_marker_proof)
    if typed_zero_partial:
        request, proof = pending_typed_zero_partial_proof(
            repo, cycle, company, db, state_connection=engine.state.connection,
            reservation_fingerprint=ordinary_scoped_fingerprint)
    else:
        request, proof = read_proof(repo,cycle,company,db)
    if typed_unsupported:
        from .ordinary_wrapper_queue import present
        indexed = {k:v for k,v in request.items() if k!='typed_scoped_unsupported'}
        require(present(engine.state.connection,indexed,cycle['companies'][cid]['wrapper_observation_sha256']),
                'Typed unsupported native request index differs.')
    plan, cursor = inbox.plan(cycle_id,cid)
    payload = inbox.get(cycle_id,cid)[0]
    kwargs = dict(cycle_id=cycle_id, company_id=cid, payload=payload, legacy_plan=plan, cursor=cursor,
                  controls=_controls(repo,cid,plan['requested_url']),
                  ordinary_scoped_complete=complete)
    if typed_unsupported:
        kwargs['typed_scoped_unsupported'] = indexed
    binding = preview_legacy_migration_binding(repo, **kwargs)
    sealed,_ = build_legacy_v2_plan(repo, **kwargs, binding=binding)
    ops = sealed['remote_projection']
    evidence = {'request':request,'request_id':cycle.get('start_request_id') or cycle_id,
                'destination':_digest(repo.spreadsheet_id),'proof':proof,'projection':ops,'records':sealed['remote_records']}
    successor = _digest(evidence)
    if saved:
        require(saved[0] == successor and json.loads(saved[1]) == evidence and saved[4] == 'FROZEN',
                'Frozen publication no longer matches selected inputs.')
    else:
        with db:
            db.execute(SCHEMA)
            db.execute('INSERT INTO ordinary_partial_publications VALUES (?,?,?,?,?,?,?,NULL,NULL)',
                       (cycle_id,cid,successor,json.dumps(evidence),json.dumps(payload),json.dumps(plan),'FROZEN'))
    before_rows = selected_rows(remote,ops)
    remote_company = before_rows.get(('Companies',(('Company ID',cid),)))
    require(remote_company and source_revision(remote_company) == request['source_revision']
            and str(remote_company.get('Company Status','')).casefold() == 'active'
            and not remote_company.get('Claimed By') and not remote_company.get('Claim Token')
            and remote_company['Company'] == company['Company'], 'Workbook company changed or is held.')
    guards = [{'tab':'Companies','identity':{'Company ID':cid},'values':{},'expected':{
        h:remote_company.get(h,'') for h in (*COMPANY_CONTROLS,'Company','Next Action') if h in remote.schemas['Companies']}}]
    scope, by_key = {}, {}
    attempted = json.loads(saved[6]) if saved and saved[6] else {}
    row_guards = {}
    for op in ops:
        tab, identity = op['tab'], _final_identity(op)
        [(rid, row)] = repo.matches(tab, identity)
        require(not repo.db.execute('SELECT 1 FROM conflicts WHERE tab=? AND row_id=?',(tab,rid)).fetchone(),
                'Selected row has a workbook conflict.')
        fields = set(op['values']) | set(op['on_insert']) | set(op['append_notes'])
        scope[tab,rid] = fields
        by_key[tab,rid] = op
        base = repo.baseline(tab,rid)
        live = before_rows.get((tab,tuple(sorted(identity.items()))))
        attempt = repo.db.execute('SELECT data FROM delivery_attempts WHERE tab=? AND row_id=?',(tab,rid)).fetchone()
        if attempt:
            require(saved and live, 'Prior selected delivery cannot be attributed to this successor.')
            values = json.loads(attempt[0])
            expected = {**op['on_insert'], **op['values'], **op['identity']}
            require(attempted.get(tab, {}).get(str(rid)) == values and set(values) <= fields and all(
                h in expected and _equivalent(h,v,expected[h]) and _equivalent(h,live.get(h,''),v)
                and _equivalent(h,row.get(h,''),v) for h,v in values.items()),
                'Uncertain selected delivery has not reached its frozen target.')
            require(record_fingerprints([op], {tab:[live]},include_guard_only=True) ==
                    record_fingerprints([op],include_guard_only=True), 'Uncertain selected row failed fresh readback.')
            with repo.transaction():
                repo._baseline(tab,rid,{**(base or {}),**identity,**values})
                repo.db.executemany('DELETE FROM dirty WHERE tab=? AND row_id=? AND header=?',[(tab,rid,h) for h in values])
                repo.db.execute('DELETE FROM delivery_attempts WHERE tab=? AND row_id=? AND data=?',(tab,rid,attempt[0]))
            base = repo.baseline(tab,rid)
        require(bool(base) == bool(live), 'Selected workbook row appeared or disappeared.')
        if base:
            expected = {h:base.get(h,'') for h in fields | set(op['expected'])}
            require(all(_equivalent(h,live.get(h,''),v) for h,v in expected.items()), 'Selected workbook baseline changed.')
            if expected:
                row_guards[tab,rid] = {'tab':tab,'identity':identity,'values':{},'expected':expected}
    sync = SelectedPublisher(repo, remote, ordinary_scoped_fingerprint=ordinary_scoped_fingerprint)
    while pending := sync._operations(row_scope=scope):
        for tab,rid,fields,_,op in pending:
            frozen = by_key[tab,rid]
            require(fields <= scope[tab,rid] and all(v in (None,'') or h in fields or h in frozen['values'] or h in frozen['identity']
                    for h,v in op.get('on_insert',{}).items()), 'Scoped writer would exceed frozen projection.')
        batch = {}
        batch_guards = list(guards)
        for tab,rid,fields,sent,_ in pending:
            batch.setdefault(tab,{})[str(rid)] = {h:sent.get(h,'') for h in fields}
            if (tab,rid) in row_guards:
                batch_guards.append(row_guards[tab,rid])
        with db:
            db.execute("UPDATE ordinary_partial_publications SET attempted=? WHERE cycle=? AND company=? AND successor=?",
                       (json.dumps(batch),cycle_id,cid,successor))
        outcome = sync.publish_batch(row_scope=scope, guards=batch_guards)
        require(outcome.get('published_rows',0) == len(pending), 'Selected batch was not acknowledged.')
        for tab,rid,_,_,_ in pending:
            scope.pop((tab,rid))
            if tab == 'Companies':
                guards[0]['expected']['Next Action'] = company['Next Action']
    rows = {}
    after_rows = selected_rows(remote,ops)
    for op in ops:
        row = after_rows.get((op['tab'],tuple(sorted(_final_identity(op).items()))))
        require(row is not None, 'Selected workbook row is missing at final readback.')
        rows.setdefault(op['tab'],[]).append(row)
    observed = record_fingerprints(ops,rows,include_guard_only=True)
    require(observed == evidence['records'],'Selected workbook readback differs from frozen compact projection.')
    with db:
        db.execute("UPDATE ordinary_partial_publications SET state='VERIFIED',observed=? WHERE cycle=? AND company=? AND successor=?",
                   (_digest(observed),cycle_id,cid,successor))
    return _close(engine,cycle_id,cid,_frozen(db,cycle_id,cid))


def settle_after_scan(engine, cycle_id, database, request_interval):
    """After the fetch workers return, take the normal Sheets writer lock per selected Company."""
    from .cli import get_remote_repository, writer_lock
    selected = pending_companies(engine,cycle_id)
    remote = None
    settled = []
    for cid in selected:
        stage = engine.state.cycle(cycle_id)['companies'][cid]['stage']
        try:
            with writer_lock(database.parent/'writer.lock',timeout=30), writer_lock(database.parent/'review-writeback.lock'):
                if remote is None:
                    remote = get_remote_repository(write=True,interactive=False,min_request_interval=request_interval,
                                                 schemas=profile_schemas(COMPACT_PROFILE),evidence_archives=False)
                settle(engine,remote,cycle_id,cid)
        except (ValueError,RepositoryError,RuntimeError) as error:
            print(f'Ordinary job publication held for {cid}: {error}',flush=True)
            continue
        if stage == 'inventory':
            settled.append(cid)
    return settled
