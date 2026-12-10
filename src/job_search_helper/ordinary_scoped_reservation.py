"""Durable reservation for an explicitly selected scan beside a held event.

The normal lifecycle remains held from reservation until exact scoped settlement.
All mutation functions require native scraper/writer/controller/review ownership.
"""
import hashlib
import json
import os
import re
import stat
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

from .company_events import (read_verified_queued_event, company_has_manual_scan_hold,
                             source_revision)
from .company_sources import repair_source
from .retained_work_exception import _endpoint, _provider_identity
from .scan_request import cycle_metadata, _cycle_views, _unfinished_from_views
from .retained_cycle_retirement_control import verified_retired_cycle_ids

TERMINAL = {'Complete', 'Complete with exceptions'}
EMPTY_QUEUE_SCHEMA = 'ordinary-scoped-pending-intake-v1'
REQUEST = re.compile(r'[a-zA-Z0-9][a-zA-Z0-9._-]{0,80}')
SHA = re.compile(r'[a-f0-9]{64}')
BINDING_FIELDS = {'schema', 'request_id', 'company_id', 'source_revision', 'row_id',
                  'company_name', 'runtime', 'queue_sha256', 'queue_owner',
                  'workflow_pointer_sha256', 'workflow_sha256', 'old_cycle_id',
                  'old_cycle_sha256', 'old_mirror_sha256', 'protected_rows'}


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     separators=(',', ':')).encode()).hexdigest()


def _bytes(path):
    path = Path(path)
    if path.resolve() != path:
        raise ValueError('Scoped reservation evidence path is not canonical.')
    mode = path.stat()
    if not stat.S_ISREG(mode.st_mode) or mode.st_nlink != 1 or mode.st_size > 4 * 1024 * 1024:
        raise ValueError('Scoped reservation evidence is not a bounded private regular file.')
    return path.read_bytes()


def _sha(payload):
    return hashlib.sha256(payload).hexdigest()


def _path(root, request):
    if not isinstance(request, str) or not REQUEST.fullmatch(request):
        raise ValueError('Scoped reservation request ID is malformed.')
    return Path(root).resolve() / 'ordinary-scoped-reservations' / (request + '.json')


def _load(path):
    record = json.loads(_bytes(path))
    if (not isinstance(record, dict) or set(record) != {'binding', 'fingerprint', 'state', 'result'}
            or not isinstance(record['binding'], dict)
            or set(record['binding']) != BINDING_FIELDS
            or record['binding'].get('schema') not in {'ordinary-scoped-held-event-v1', EMPTY_QUEUE_SCHEMA}
            or (record['binding'].get('schema') == EMPTY_QUEUE_SCHEMA) != (record['binding']['queue_sha256'] is None)
            or not isinstance(record['binding'].get('protected_rows'), list)
            or record['fingerprint'] != digest(record['binding'])
            or record['binding'].get('request_id') != path.stem
            or record['state'] not in {'RESERVED', 'SETTLED'}
            or (record['state'] == 'RESERVED') != (record['result'] is None)
            or (record['result'] is not None and not isinstance(record['result'], dict))):
        raise ValueError('Scoped reservation is unreadable or inconsistent.')
    return record


def assert_no_active(root, *, permitted_request_id=None, permitted_fingerprint=None):
    directory = Path(root).resolve() / 'ordinary-scoped-reservations'
    if not directory.exists() and not directory.is_symlink():
        if permitted_fingerprint is not None:
            raise ValueError('Exact ordinary scoped publication lacks an active reservation.')
        return
    if directory.resolve() != directory or not directory.is_dir():
        raise ValueError('Scoped reservation directory is invalid.')
    entries = list(directory.iterdir())
    if len(entries) > 500:
        raise ValueError('Scoped reservation history requires reconciliation.')
    active = []
    for path in entries:
        if path.suffix != '.json' or not REQUEST.fullmatch(path.stem):
            raise ValueError('Incomplete scoped reservation requires reconciliation.')
        record = _load(path)
        if record['state'] == 'RESERVED':
            active.append((path.stem, record['fingerprint'], record))
    if active and (len(active) != 1 or not (
            (permitted_request_id is not None and active[0][0] == permitted_request_id)
            or (permitted_fingerprint is not None and active[0][1] == permitted_fingerprint))):
        raise ValueError('An exact ordinary scoped scan owns the native lifecycle.')
    if permitted_fingerprint is not None and not active:
        raise ValueError('Exact ordinary scoped publication lacks an active reservation.')
    return active[0][2] if active else None


def read_reservation(root, request_id):
    """Read one immutable reservation, or None if no record has been created."""
    path = _path(root, request_id)
    if not path.exists() and not path.is_symlink():
        return None
    return _load(path)


def _write(path, value):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if path.parent.resolve() != path.parent:
        raise ValueError('Scoped reservation directory is invalid.')
    # Fsync the root before any cycle can be created. A crash before rename
    # leaves only a private orphan outside the reservation authority, never
    # an ambiguous active request or duplicate native membership.
    fd = os.open(path.parent.parent, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    fd, temporary = tempfile.mkstemp(prefix='.ordinary-scoped-reservation-', suffix='.tmp',
                                     dir=path.parent.parent)
    try:
        with os.fdopen(fd, 'w') as handle:
            json.dump(value, handle, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        fd = os.open(path.parent, os.O_DIRECTORY | os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        Path(temporary).unlink(missing_ok=True)


def _identity(row):
    cid, name, url, ats = (row.get(k, '') for k in
                         ('Company ID', 'Company', 'Official Careers URL', 'ATS / Source'))
    if not cid or not name or not url:
        raise ValueError('A protected company identity is incomplete.')
    mapped_ats, mapped_url, _ = repair_source(ats, url, cid, name)
    endpoints = {_endpoint(url), _endpoint(mapped_url)}
    boards = {_provider_identity(ats, url), _provider_identity(mapped_ats, mapped_url)}
    if '' in endpoints or '' in boards:
        raise ValueError('A protected company source identity is incomplete.')
    scheme_independent = {urlsplit(endpoint).netloc + urlsplit(endpoint).path for endpoint in endpoints}
    return cid, name.strip().casefold(), endpoints | boards | scheme_independent


def _disjoint(selected, other):
    a, b = _identity(selected), _identity(other)
    if a[0] == b[0] or a[1] == b[1] or a[2] & b[2]:
        raise ValueError('A retained company/source owner overlaps the selected scope.')


def _single(repo, tab, identity):
    rows = repo.matches(tab, identity)
    if len(rows) != 1:
        raise ValueError('Scoped boundary identity is missing or ambiguous.')
    return rows[0]


def _protected(repo, selected, own_cycle, *, selected_only=False):
    """Pin preexisting attempts/conflicts, narrowly permit own resumed rows."""
    from .sheets_sync import SheetsSynchronizer
    # Existing native owner resolver uses exact current names plus saved aliases.
    resolver = SheetsSynchronizer(repo, repo)
    selected_rid, _ = _single(repo, 'Companies', {'Company ID': selected['Company ID']})
    records, own = [], []
    for table in ('delivery_attempts', 'conflicts', 'dirty'):
        for values in repo.db.execute(f'SELECT * FROM {table} ORDER BY 1,2,3'):
            tab, rid = values[:2]
            row = repo.row(tab, rid)
            if row is None:
                raise ValueError('A protected local row no longer exists.')
            if own_cycle and table != 'conflicts' and tab == 'Scan Cycles' and row.get('Cycle ID') == own_cycle:
                own.append((table, tab, rid))
                continue
            owner = resolver._company_context(tab, rid, row)
            if selected_only and (owner is None or owner[0] != selected_rid):
                continue
            if owner is None or owner[2] is None:
                raise ValueError('A retained local row lacks exact company provenance.')
            owner_rid, company, baseline = owner
            if owner_rid == selected_rid:
                if not own_cycle or table == 'conflicts':
                    raise ValueError('Selected company has preexisting or conflicting publication work.')
                own.append((table, tab, rid))
                continue
            if table == 'dirty' or tab != 'Companies':
                raise ValueError('Unrelated dirty or non-Company retained work is not supported by this reservation.')
            _disjoint(selected, company)
            _disjoint(selected, baseline)
            records.append(digest([table, list(values), row, baseline]))
    return sorted(records), own


def _empty_queue_boundary(repo, state, inbox, root, company_id, revision, request_id, runtime, own_cycle):
    """Bind an exact singleton with no queued request and no active competing scan."""
    from .ordinary_company_event_command import _request_file
    from .runner import active_inbox_cycles
    from .sheets_sync import SheetsSynchronizer

    if _request_file(root) is not None:
        raise ValueError('An existing queued request owns the next scan.')
    local, mirrors = _cycle_views(repo, state)
    if (_unfinished_from_views(local, mirrors) | set(active_inbox_cycles(inbox, state))) - {own_cycle}:
        raise ValueError('Another cycle still owns the scraper.')
    pointer_path = root / 'scrape-first-pass' / 'latest.json'
    pointer, workflow = None, None
    if pointer_path.exists() or pointer_path.is_symlink():
        pointer = _bytes(pointer_path)
        workflow_path = Path(json.loads(pointer)['workflow'])
        if (not workflow_path.is_absolute() or not workflow_path.is_relative_to(pointer_path.parent)
                or workflow_path == pointer_path):
            raise ValueError('Scrape workflow pointer is outside its managed scope.')
        workflow = _bytes(workflow_path)
        if json.loads(workflow).get('status') == 'RUNNING':
            raise ValueError('A running workflow owns the scraper.')
    rid, company = _single(repo, 'Companies', {'Company ID': company_id})
    base = repo.baseline('Companies', rid)
    owner = SheetsSynchronizer(repo, repo)._company_context('Job History', 0, {'Company': company['Company']})
    if (not base or not owner or owner[0] != rid or source_revision(company) != revision
            or source_revision(base) != revision or company.get('Company Status', '').strip().casefold() != 'active'
            or company.get('Claimed By') or company.get('Claim Token')
            or (own_cycle and company.get('Active Cycle ID') != own_cycle)):
        raise ValueError('Selected company is not current, synchronized and eligible.')
    _require_exact_history_settled(repo, state, inbox, company_id, own_cycle)
    protected, own = _protected(repo, company, own_cycle, selected_only=True)
    return {'schema': EMPTY_QUEUE_SCHEMA, 'request_id': request_id, 'company_id': company_id,
            'source_revision': revision, 'row_id': rid, 'company_name': company['Company'], 'runtime': runtime,
            'queue_sha256': None, 'queue_owner': None,
            'workflow_pointer_sha256': _sha(pointer) if pointer is not None else None,
            'workflow_sha256': _sha(workflow) if workflow is not None else None,
            'old_cycle_id': None, 'old_cycle_sha256': None, 'old_mirror_sha256': None,
            'protected_rows': protected}, own


def _require_exact_history_settled(repo, state, inbox, company_id, own_cycle):
    """Keep unresolved ownership fenced, but do not reject confirmed history."""
    if not repo.db.execute("SELECT 1 FROM sqlite_master WHERE name='exact_local_applications'").fetchone():
        return
    message = 'Selected company overlaps an exact retained local application.'
    if repo.db.execute("SELECT 1 FROM exact_local_applications WHERE state!='VERIFIED' LIMIT 1").fetchone():
        raise ValueError(message)
    historical = repo.db.execute('SELECT apply_id,cycle,plan_digest,verified_at FROM exact_local_applications '
                                 'WHERE company=? AND cycle!=?', (company_id, own_cycle or '')).fetchall()
    if not historical:
        return
    from . import publication_receipts
    from .exact_cycle_receipt import repair_retry_has_confirmed_publication
    for apply_id, cycle_id, plan_digest, verified_at in historical:
        cycle = state.cycle(cycle_id)
        mirrors = repo.matches('Scan Cycles', {'Cycle ID': cycle_id})
        if (not verified_at or not cycle or cycle.get('id') != cycle_id
                or cycle.get('status') not in TERMINAL or company_id not in cycle.get('companies', {})
                or len(mirrors) != 1 or mirrors[0][1].get('Cycle Status') != cycle['status']
                or set(cycle_metadata(mirrors[0][1]).get('company_ids', [])) != set(cycle['companies'])
                or inbox.get(cycle_id, company_id) is not None or inbox.plan(cycle_id, company_id) is not None
                or inbox.exact_remote_state(cycle_id, company_id) is not None):
            raise ValueError(message)
        if cycle.get('repair_retry') is not None:
            # Reuse the exact retry-specific binding and native confirmed receipt.
            if not repair_retry_has_confirmed_publication(inbox, repo, cycle, company_id):
                raise ValueError(message)
            continue
        acks = repo.db.execute('SELECT receipt_id,acknowledgement_id FROM exact_local_acknowledgements '
                               'WHERE apply_id=?', (apply_id,)).fetchall()
        if len(acks) != 1:
            raise ValueError(message)
        receipt_id, acknowledgement_id = acks[0]
        saved = inbox.connection.execute('SELECT binding FROM publication_receipts WHERE receipt_id=?', (receipt_id,)).fetchone()
        if not saved:
            raise ValueError(message)
        binding = json.loads(saved[0])
        receipt = inbox.receipt({'binding': binding})
        if (binding.get('company_id') != company_id or not receipt or receipt['receipt_id'] != receipt_id
                or receipt['state'] != publication_receipts.SYNC_CONFIRMED or not receipt['records']
                or receipt['acknowledgement_id'] != acknowledgement_id):
            raise ValueError(message)
        inbox._require_exact_local_acknowledgement(repo, cycle_id, company_id, plan_digest, receipt_id,
                                                  acknowledgement_id, expected_apply_id=apply_id)


def _settled_scoped_cycle(repo, inbox, root, cycle, pointer, workflow_bytes, queue_sha256):
    """Recognize independent settled work admitted against this paused workflow."""
    request = cycle.get('start_request_id') or ''
    if (not request.startswith('ordinary-scoped:') or cycle.get('status') not in TERMINAL
            or cycle.get('all') is not False or len(cycle.get('companies', {})) != 1):
        return False
    request_id = request.removeprefix('ordinary-scoped:')
    if not REQUEST.fullmatch(request_id) or repo is None or inbox is None:
        return False
    saved = read_reservation(root, request_id)
    if not saved or saved['state'] != 'SETTLED':
        return False
    binding, result = saved['binding'], saved['result']
    cid, item = next(iter(cycle['companies'].items()))
    if (binding['old_cycle_id'] is not None or binding['workflow_pointer_sha256'] != _sha(pointer)
            or binding['workflow_sha256'] != _sha(workflow_bytes)
            or binding['queue_sha256'] != queue_sha256
            or binding['company_id'] != cid or binding['source_revision'] != item.get('outcome_source_revision')
            or binding['runtime'] != cycle.get('runtime_binding')
            or saved['fingerprint'] != cycle.get('request_fingerprint')
            or result.get('cycle_id') != cycle['id'] or result.get('company_id') != cid
            or result.get('stage') != item.get('stage')):
        return False
    _, mirror = _single(repo, 'Scan Cycles', {'Cycle ID': cycle['id']})
    if (mirror.get('Cycle Status') != cycle['status']
            or cycle_metadata(mirror).get('request_fingerprint') != saved['fingerprint']
            or cycle_metadata(mirror).get('company_ids') != [cid]
            or inbox.get(cycle['id'], cid) is not None or inbox.plan(cycle['id'], cid) is not None):
        return False
    from .ordinary_partial_publication import _frozen
    from .exact_cycle_planner import _digest
    archived = _frozen(inbox.connection, cycle['id'], cid)
    if not archived or archived[4] != 'VERIFIED' or archived[0] != item.get('publication_successor'):
        return False
    evidence = json.loads(archived[1])
    return archived[0] == _digest(evidence) and archived[5] == _digest(evidence['records'])


def _paused_workflow_boundary(repo, state, root, own_cycle, inbox=None, queue_sha256=None):
    # Bind either an exact settled prior cycle or a failed start that
    # acquired no cycle. Exclude only this reservation's own cycle on replay.
    pointer_path = root / 'scrape-first-pass' / 'latest.json'
    pointer = _bytes(pointer_path)
    workflow_path = Path(json.loads(pointer)['workflow'])
    if (not workflow_path.is_absolute() or workflow_path.resolve() != workflow_path
            or not workflow_path.is_relative_to(pointer_path.parent) or workflow_path == pointer_path):
        raise ValueError('Paused workflow pointer is outside its exact managed scope.')
    workflow_bytes = _bytes(workflow_path)
    workflow = json.loads(workflow_bytes)
    if (workflow.get('status') != 'PAUSED_NOT_COMPLETE' or workflow.get('stage') != 'SCRAPING'
            or workflow.get('review_run_id') or workflow.get('review_only')):
        raise ValueError('Existing workflow is not the supported paused scrape boundary.')
    old_cycle_id = workflow.get('cycle_id')
    if old_cycle_id is None:
        before = workflow.get('before_cycles')
        current = {cycle['id']: cycle for cycle in state.cycles() if cycle['id'] != own_cycle}
        current_ids = sorted(current)
        local, mirrors = _cycle_views(repo, state)
        unfinished = _unfinished_from_views(local, mirrors) - {own_cycle}
        if (not isinstance(before, list) or any(not isinstance(cid, str) or not cid for cid in before)
                or len(set(before)) != len(before) or not set(before).issubset(current)
                or unfinished):
            raise ValueError('Could not prove that the paused workflow acquired no cycle.')
        for extra in set(current) - set(before):
            cycle = current[extra]
            if not _settled_scoped_cycle(repo, inbox, root, cycle, pointer, workflow_bytes, queue_sha256):
                raise ValueError('Could not prove that the paused workflow acquired no cycle.')
        old_cycle = current_ids
        mirror = sorted(row['Cycle ID'] for row in mirrors if row.get('Cycle ID') != own_cycle)
    else:
        retired_workflow = (old_cycle_id in verified_retired_cycle_ids(state)
                            and workflow.get('scrape_exit_code') == -15)
        if workflow.get('scrape_status') not in TERMINAL and not retired_workflow:
            raise ValueError('Existing workflow is not the supported paused terminal-scrape boundary.')
        old_cycle = state.cycle(old_cycle_id)
        _, mirror = _single(repo, 'Scan Cycles', {'Cycle ID': old_cycle_id})
        if (not old_cycle or (old_cycle.get('status') not in TERMINAL and not retired_workflow)
                or mirror.get('Cycle Status') != old_cycle['status']
                or set(cycle_metadata(mirror).get('company_ids', [])) != set(old_cycle['companies'])
                or old_cycle_id == own_cycle):
            raise ValueError('Existing workflow cycle is not an exact separate terminal cycle.')
    return old_cycle_id, old_cycle, mirror, pointer, workflow_bytes


def _protected_historical_plans(repo, state, inbox, company_id, own_cycle):
    """Pin fully applied, inactive legacy evidence; never replay or remove it."""
    db = inbox.connection
    retired_ids = verified_retired_cycle_ids(state)
    ids = set()
    for table in ('inventories', 'sync_plans'):
        ids.update(row[0] for row in db.execute(
            f'SELECT cycle FROM {table} WHERE company=? AND cycle!=?',
            (company_id, own_cycle or '')))
    result = []
    for cid in sorted(ids - retired_ids):
        message = 'Selected company overlaps unresolved retained inventory or publication plans.'
        cycle = state.cycle(cid)
        if not cycle or company_id not in cycle.get('companies', {}):
            raise ValueError(message)
        item = cycle['companies'][company_id]
        _, mirror = _single(repo, 'Scan Cycles', {'Cycle ID': cid})
        if (mirror.get('Cycle Status') != cycle.get('status')
                or set(cycle_metadata(mirror).get('company_ids', [])) != set(cycle['companies'])
                or item.get('locally_processed') is not True or item.get('durable_inventory') is not True):
            raise ValueError(message)
        saved = db.execute('SELECT payload,blocked,outcome_failure,case_evidence FROM inventories '
                           'WHERE cycle=? AND company=?', (cid, company_id)).fetchone()
        plan_row = db.execute('SELECT payload,cursor FROM sync_plans WHERE cycle=? AND company=?',
                              (cid, company_id)).fetchone()
        if not saved or not plan_row:
            raise ValueError(message)
        inventory, plan = json.loads(saved[0]), json.loads(plan_row[0])
        ops = plan.get('operations')
        final = plan.get('final', {})
        if (not isinstance(ops, list) or not ops or plan_row[1] != len(ops)
                or plan.get('exact_plan_version') is not None
                or inventory.get('inventory_status') != item.get('inventory_status')
                or final.get('inventory_status') != item.get('inventory_status')
                or plan.get('requested_url') != inventory.get('requested_url')):
            raise ValueError(message)
        superseder = None
        if cycle.get('status') in TERMINAL:
            # Prior failures may retain their already-applied Company status.
            if (not saved[1] or item.get('stage') != 'blocked' or final.get('stage') != 'blocked'
                    or any(op.get('tab') != 'Companies'
                           or op.get('identity') != {'Company ID': company_id} for op in ops)):
                raise ValueError(message)
        else:
            # An unfinished plan is inert only if a later exact full-scan
            # checkpoint superseded it and both stores corroborate the fence.
            successors = [c for c in state.cycles() if cid in c.get('supersedes', [])]
            if (len(successors) != 1 or saved[1] or item.get('stage') != 'inventory'
                    or final.get('stage') != 'complete' or inventory.get('inventory_status') != 'complete'):
                raise ValueError(message)
            successor = successors[0]
            _, successor_mirror = _single(repo, 'Scan Cycles', {'Cycle ID': successor['id']})
            if (successor.get('status') not in TERMINAL
                    or successor_mirror.get('Cycle Status') != successor['status']
                    or cid not in cycle_metadata(successor_mirror).get('supersedes', [])
                    or set(cycle_metadata(successor_mirror).get('company_ids', [])) != set(successor['companies'])
                    or company_id not in successor['companies']):
                raise ValueError(message)
            superseder = digest([successor, successor_mirror])
        for table in ('browser_progress', 'exact_sync_chunks', 'exact_plan_local_state',
                      'exact_legacy_plan_migrations', 'exact_remote_plans',
                      'exact_legacy_plan_migration_archive', 'exact_legacy_delivery_evidence',
                      'exact_legacy_delivery_evidence_archive', 'exact_selected_legacy_recoveries',
                      'exact_selected_legacy_recovery_archive', 'exact_control_before_prefix_recoveries',
                      'rejected_retry_plan_archive', 'ordinary_event_publication_archive',
                      'ordinary_partial_publications'):
            if (db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
                    and db.execute(f'SELECT 1 FROM {table} WHERE cycle=? AND company=?',
                                   (cid, company_id)).fetchone()):
                raise ValueError(message)
        if db.execute("SELECT 1 FROM publication_receipts WHERE json_extract(binding,'$.cycle_id')=? "
                      "AND json_extract(binding,'$.company_id')=?", (cid, company_id)).fetchone():
            raise ValueError(message)
        result.append(digest(['inactive-legacy-plan', cid, cycle, mirror, superseder, list(saved), list(plan_row)]))
    return result


def read_boundary(repo, state, inbox, root, company_id, revision, request_id, queue_sha256,
                  runtime, *, own_cycle=None):
    """Read the exact native preflight; no new reservation or remote access."""
    if not isinstance(request_id, str) or not REQUEST.fullmatch(request_id):
        raise ValueError('Scoped reservation request ID is malformed.')
    if queue_sha256 is None:
        return _empty_queue_boundary(repo, state, inbox, Path(root).resolve(), company_id, revision,
                                    request_id, runtime, own_cycle)
    if not isinstance(queue_sha256, str) or not SHA.fullmatch(queue_sha256):
        raise ValueError('Provide the exact held queue byte SHA-256.')
    root = Path(root).resolve()
    queue, request = read_verified_queued_event(repo, root)
    if _sha(queue) != queue_sha256 or _bytes(root / 'next-scan.json') != queue:
        raise ValueError('Held Company-event queue bytes changed.')
    held_company = request['company_event']['company_id']
    if request['company_ids'] != [held_company] or not company_has_manual_scan_hold(repo, held_company):
        raise ValueError('Queue is not one verified manually held unrelated Company-event.')
    held_rid, held = _single(repo, 'Companies', {'Company ID': held_company})
    rid, selected = _single(repo, 'Companies', {'Company ID': company_id})
    from .sheets_sync import SheetsSynchronizer
    owners = SheetsSynchronizer(repo, repo)
    for owner_rid, company in ((held_rid, held), (rid, selected)):
        owner = owners._company_context('Job History', 0, {'Company': company['Company']})
        if not owner or owner[0] != owner_rid or owner[2] is None:
            raise ValueError('Selected or queued company has ambiguous native aliases.')
    baseline = repo.baseline('Companies', rid)
    held_baseline = repo.baseline('Companies', held_rid)
    if (not baseline or source_revision(selected) != revision or source_revision(baseline) != revision
            or selected.get('Company Status', '').strip().casefold() != 'active'
            or selected.get('Claimed By') or selected.get('Claim Token')
            or (own_cycle and selected.get('Active Cycle ID') != own_cycle)):
        raise ValueError('Selected company is not current, synchronized and eligible.')
    _disjoint(selected, held)
    _disjoint(selected, held_baseline)
    if not own_cycle:
        prior_cycle = selected.get('Active Cycle ID')
        retired_marker = (bool(prior_cycle)
                          and selected.get('Next Action') == baseline.get('Next Action')
                          and selected.get('Next Action') == f'Needs wrapper [{prior_cycle}]'
                          and prior_cycle in verified_retired_cycle_ids(state))
        if (selected.get('Next Action') != baseline.get('Next Action')
                or (str(selected.get('Next Action', '')).startswith('Needs wrapper [') and not retired_marker)
                or (prior_cycle and not state.cycle(prior_cycle)
                    and not repo.matches('Scan Cycles', {'Cycle ID': prior_cycle}))):
            raise ValueError('Selected company has an unpublished action or unknown prior cycle.')
    old_cycle_id, old_cycle, mirror, pointer, workflow_bytes = _paused_workflow_boundary(
        repo, state, root, own_cycle, inbox, queue_sha256)
    history = _protected_historical_plans(repo, state, inbox, company_id, own_cycle)
    for name in ('company-intake-dispatch.sqlite3', 'retained-work-exceptions.sqlite3'):
        if (root / name).exists() or (root / name).is_symlink():
            raise ValueError('Additional retained owner store requires dedicated admission.')
    if repo.db.execute("SELECT 1 FROM sqlite_master WHERE name='retained_publications'").fetchone():
        if repo.db.execute("SELECT 1 FROM retained_publications WHERE state!='FIRST_PASS_RELEASED' OR company=? LIMIT 1",
                           (company_id,)).fetchone():
            raise ValueError('Selected company or native lifecycle overlaps retained publication.')
    _require_exact_history_settled(repo, state, inbox, company_id, own_cycle)
    protected, own = _protected(repo, selected, own_cycle)
    protected = sorted(protected + history)
    binding = {'schema': 'ordinary-scoped-held-event-v1', 'request_id': request_id,
               'company_id': company_id, 'source_revision': revision, 'row_id': rid,
               'company_name': selected['Company'], 'runtime': runtime,
               'queue_sha256': queue_sha256, 'queue_owner': digest([held, held_baseline]),
               'workflow_pointer_sha256': _sha(pointer), 'workflow_sha256': _sha(workflow_bytes),
               'old_cycle_id': old_cycle_id, 'old_cycle_sha256': digest(old_cycle),
               'old_mirror_sha256': digest(mirror), 'protected_rows': protected}
    return binding, own


def reserve(repo, state, inbox, root, company_id, revision, request_id, queue_sha256, runtime):
    assert_no_active(root, permitted_request_id=request_id)
    path = _path(root, request_id)
    saved = _load(path) if path.exists() else None
    cycles = state.cycles_for_request('ordinary-scoped:' + request_id)
    if len(cycles) > 1 or (cycles and not saved):
        raise ValueError('Scoped request already belongs to different or unreserved work.')
    cycle = cycles[0] if cycles else None
    if saved and saved['state'] == 'SETTLED':
        if (saved['binding']['company_id'], saved['binding']['source_revision'],
            saved['binding']['queue_sha256'], saved['binding']['runtime']) != (company_id, revision, queue_sha256, runtime):
            raise ValueError('Settled scoped reservation identity differs.')
        queue_path = Path(root).resolve() / 'next-scan.json'
        changed = (queue_path.exists() or queue_path.is_symlink()) if queue_sha256 is None else (
            _sha(_bytes(queue_path)) != queue_sha256)
        if changed:
            raise ValueError('Settled reservation queue bytes changed; use its historical receipt.')
        return saved
    binding, _ = read_boundary(repo, state, inbox, root, company_id, revision, request_id,
                              queue_sha256, runtime, own_cycle=cycle['id'] if cycle else None)
    fingerprint = digest(binding)
    if saved:
        if saved['binding'] != binding:
            raise ValueError('Scoped reservation preflight evidence changed.')
        if cycle:
            _, mirror = _single(repo, 'Scan Cycles', {'Cycle ID': cycle['id']})
            if (cycle.get('request_fingerprint') != fingerprint
                    or cycle_metadata(mirror).get('request_fingerprint') != fingerprint):
                raise ValueError('Saved scoped cycle reservation fingerprint differs.')
        return saved
    saved = {'binding': binding, 'fingerprint': fingerprint, 'state': 'RESERVED', 'result': None}
    _write(path, saved)
    return saved


def settle(repo, state, inbox, root, reservation, result):
    binding = reservation['binding']
    cycle = state.cycle(result['cycle_id'])
    if (result.get('company_id') != binding['company_id']
            or result.get('state') not in {'ORDINARY_WRAPPER_MARKER_CONFIRMED', 'NO_QUALIFYING_WRAPPER_OBSERVATION'}
            or not cycle or cycle.get('status') not in TERMINAL
            or cycle.get('request_fingerprint') != reservation['fingerprint']
            or cycle.get('start_request_id') != 'ordinary-scoped:' + binding['request_id']
            or list(cycle['companies']) != [binding['company_id']]
            or cycle['companies'][binding['company_id']].get('stage') != result.get('stage')):
        raise ValueError('Scoped result has no exact terminal reserved cycle.')
    _, mirror = _single(repo, 'Scan Cycles', {'Cycle ID': cycle['id']})
    if (cycle_metadata(mirror).get('request_fingerprint') != reservation['fingerprint']
            or mirror.get('Cycle Status') != cycle['status']):
        raise ValueError('Exact terminal scoped mirror differs.')
    from .ordinary_partial_publication import _frozen
    item = cycle['companies'][binding['company_id']]
    archived = _frozen(inbox.connection, cycle['id'], binding['company_id'])
    if (not archived or archived[4] != 'VERIFIED'
            or not item.get('publication_successor') or archived[0] != item['publication_successor']):
        raise ValueError('Scoped result lacks verified selected publication; retain reservation.')
    from .exact_cycle_planner import _digest
    evidence = json.loads(archived[1])
    if archived[0] != _digest(evidence) or archived[5] != _digest(evidence['records']):
        raise ValueError('Selected publication archive failed exact readback binding.')
    current, own = read_boundary(repo, state, inbox, root, binding['company_id'],
                                 binding['source_revision'], binding['request_id'],
                                 binding['queue_sha256'], binding['runtime'], own_cycle=cycle['id'])
    if (current != binding or own
            or inbox.get(cycle['id'], binding['company_id'])
            or inbox.plan(cycle['id'], binding['company_id'])):
        raise ValueError('Scoped result has unresolved publication or changed protected evidence.')
    _write(_path(root, binding['request_id']),
           {**reservation, 'state': 'SETTLED', 'result': result})
