"""Durable admission and readback for ordinary scrape wrapper repair."""

from contextlib import closing, contextmanager
import fcntl
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import time

from .ats import _OUTCOME_FAILURE_CODES
from .company_events import canonical_company_fact
from .engine import State
from .integration_release import _write_json, canonical_manifest, digest, release_binding
from .release_controller import _read_qualified_retry_intent, _retry_binding
from .repair_retry_status import read_repair_retry_status
from .sqlite_repository import SQLiteRepository
from .wrapper_handoff import (CYCLE_ID, WRAPPER_CATEGORIES, allows_ordinary_wrapper_successor,
                              allows_scoped_wrapper_successor, ordinary_wrapper_successor_receipts,
                              wrapper_marker, wrapper_request_facts)


PILOT_COMPANY = 'COMP-90146'
PILOT_REVISION = '0000000000000000000000000000000000000000000000000000000000000000'
PILOT_FINGERPRINT = '0000000000000000000000000000000000000000000000000000000000000000'
REPAIR_TARGET_ENV = 'JOB_SEARCH_REPAIR_TARGET'
REPAIR_WAIT_ENV = 'JOB_SEARCH_REPAIR_WAIT_SECONDS'
STANDING_POLICY_NAME = 'automatic-repair.json'
STANDING_POLICY_SCHEMA = 'job-search-automatic-repair-v1'
ORDINARY_POLICY_SCHEMA = 'job-search-automatic-repair-v2'
ORDINARY_REPAIR_MODE = 'ordinary'
COMPANY_ID = re.compile(r'COMP-[0-9]{4,}')
SHA256 = re.compile(r'[0-9a-f]{64}')
WORKFLOW_ID = re.compile(r'run-[0-9a-f]{32}')
RELEASE_ID = re.compile(r'REL-[0-9a-f]{24}')
TASK_ID = re.compile(r'WRAP-[0-9a-f]{10}')
FINISHED = {'Complete', 'Complete with exceptions'}
STOPPED_TASKS = {'PAUSED_TEST_FAILURE', 'PAUSED_BUDGET', 'PAUSED_BLOCKED', 'PAUSED_ERROR',
                 'PAUSED_NO_PROGRESS', 'PAUSED_FILES_CHANGED'}
TARGET_FIELDS = {'company_id', 'source_revision', 'category', 'evidence_code'}
REQUEST_FIELDS = TARGET_FIELDS | {'cycle_id', 'failure_fingerprint'}
SUCCESSFACTORS_SOURCES = {'successfactors', 'successfactors / official careers'}
ORIGIN_FIELDS = ('repair_origin_request_id', 'repair_origin_request_fingerprint')


def _read_object(path, *, private=False):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, encoding='utf-8') as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 2_000_000:
            raise ValueError('Invalid workflow repair evidence file.')
        if private and (info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600):
            raise ValueError('Private repair evidence must be owned by the workflow owner and have mode 0600.')
        value = json.load(handle)
        if private and not os.path.samestat(info, path.lstat()):
            raise ValueError('Private repair evidence changed during read.')
    if not isinstance(value, dict):
        raise ValueError('Invalid workflow repair evidence.')
    return value


def _identity(value, pattern):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def canonical_repair_target(value):
    """Opt a fresh workflow into one SuccessFactors company and failure type."""
    if (not isinstance(value, dict) or set(value) != TARGET_FIELDS | {'provider'}
            or value['provider'] != 'successfactors'
            or not _identity(value['company_id'], COMPANY_ID)
            or not _identity(value['source_revision'], SHA256)
            or not isinstance(value['category'], str) or value['category'] not in WRAPPER_CATEGORIES
            or not isinstance(value['evidence_code'], str)
            or value['evidence_code'] not in _OUTCOME_FAILURE_CODES[value['category']]):
        raise ValueError('Repair target requires one SuccessFactors Company ID, current source revision, and supported failure.')
    return dict(value)


def configured_repair_target():
    try:
        return canonical_repair_target(json.loads(os.environ.get(REPAIR_TARGET_ENV, '')))
    except ValueError as exc:
        raise ValueError(f'{REPAIR_TARGET_ENV} must specify one valid SuccessFactors repair target as JSON.') from exc


def configured_repair_options(directory):
    """Read the explicit override or the owner's standing policy for a new run."""
    if REPAIR_WAIT_ENV in os.environ or REPAIR_TARGET_ENV in os.environ:
        try:
            wait = int(os.environ.get(REPAIR_WAIT_ENV, '0'))
            if wait < 0 or not math.isfinite(wait):
                raise ValueError
        except (ValueError, OverflowError) as exc:
            raise ValueError(f'{REPAIR_WAIT_ENV} must be a nonnegative integer.') from exc
        return {'repair_wait_seconds': wait, 'repair_target': configured_repair_target()} if wait else {}
    directory = Path(directory)
    policy_path = directory / STANDING_POLICY_NAME
    try:
        policy_path.lstat()
    except FileNotFoundError:
        return {}
    owner = directory.lstat()
    if (directory.resolve() != directory.absolute() or not stat.S_ISDIR(owner.st_mode)
            or owner.st_uid != os.geteuid() or owner.st_mode & 0o077):
        raise ValueError('Standing repair policy requires a physical private workflow directory.')
    policy = _read_object(policy_path, private=True)
    if policy is None:
        raise ValueError('Standing repair policy disappeared during read.')
    wait = policy.get('wait_seconds')
    try:
        valid_wait = type(wait) is int and wait > 0 and math.isfinite(wait)
    except OverflowError:
        valid_wait = False
    if valid_wait and set(policy) == {'schema', 'wait_seconds'} and policy['schema'] == ORDINARY_POLICY_SCHEMA:
        return {'repair_wait_seconds': wait, 'repair_mode': ORDINARY_REPAIR_MODE}
    if valid_wait and set(policy) == {'schema', 'wait_seconds', 'target'} and policy['schema'] == STANDING_POLICY_SCHEMA:
        return {'repair_wait_seconds': wait, 'repair_target': canonical_repair_target(policy['target'])}
    raise ValueError('Standing repair policy requires a recognized schema and positive wait seconds.')


def _latest(database, workflow_id=None, *, saved_pilot=False):
    directory = 'saved-wrapper-pilot' if saved_pilot else 'scrape-first-pass'
    root = database.parent / directory
    latest = _read_object(root / 'latest.json')
    if latest is None:
        return None, None
    pointer = latest.get('workflow')
    if not isinstance(pointer, str):
        raise ValueError('Invalid latest workflow pointer.')
    path = Path(pointer)
    if (path.parent.parent != root or not _identity(path.parent.name, WORKFLOW_ID)
            or path.name != 'workflow.json' or path.resolve() != path):
        raise ValueError('Latest workflow pointer is outside its managed directory.')
    if workflow_id is not None and path.parent.name != workflow_id:
        raise ValueError('A newer workflow replaced this repair window.')
    state = _read_object(path)
    if (state is None or state.get('workflow_id') != path.parent.name
            or bool(state.get('saved_pilot')) != saved_pilot):
        raise ValueError('Repair window workflow identity does not match its saved state.')
    return path.parent, state


def _owns_company_event_slot(state):
    if state is None or not state.get('repair_wait_seconds'):
        return False
    if state.get('company_intake') or state.get('review_only'):
        raise ValueError('An opted-in repair requires an ordinary workflow.')
    return True


def _company_event_slot_settled(folder, state):
    if state['stage'] != 'COMPLETE' or state.get('status') not in {'SCRAPE_COMPLETE', 'DRAINED', 'DRAINED_WITH_EXCEPTIONS'}:
        return False
    if 'repair_window' in state:
        outcomes = state.get('repair_outcomes') or {}
        window = _window(state)
        ordinary = window.get('repair_mode') == ORDINARY_REPAIR_MODE
        receipt = _read_object(folder / 'repair-closed.json', private=ordinary)
        if (outcomes.get('admission_closed') is not True or outcomes.get('busy') is not False
                or receipt != {'window': window, 'repairs': outcomes.get('repairs')}):
            raise ValueError('The completed workflow lost its verified repair closeout.')
        if ordinary:
            _closed_repairs(folder, window, receipt)
    return True


def hold_company_event_dispatch(database):
    """Keep eligible notifications in the outbox while the normal workflow is resumable."""
    folder, state = _latest(Path(database))
    return _owns_company_event_slot(state) and not _company_event_slot_settled(folder, state)


def require_company_event_closeout(database, workflow_id):
    """Select the exact verified workflow before releasing its deferred events."""
    if not _identity(workflow_id, WORKFLOW_ID):
        raise ValueError('Company event closeout needs an exact workflow ID.')
    folder, state = _latest(Path(database), workflow_id)
    if not _owns_company_event_slot(state) or not _company_event_slot_settled(folder, state):
        raise ValueError('Company events remain deferred until the opted-in workflow completes.')


@contextmanager
def _admission(folder):
    path = folder / 'repair-admission.lock'
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077 or info.st_nlink != 1
                or not os.path.samestat(info, path.lstat())):
            raise ValueError('Repair admission requires its private workflow lock.')
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        yield True
    finally:
        os.close(fd)


def _window(state):
    cycle_id = state.get('cycle_id')
    window = state.get('repair_window')
    if not isinstance(window, dict):
        raise ValueError('The saved workflow has no repair deadline.')
    deadline = window.get('deadline')
    if (state.get('company_intake') or state.get('review_only') or not _identity(cycle_id, CYCLE_ID)
            or type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0):
        raise ValueError('The saved workflow has no eligible ordinary repair window.')
    result = {'workflow_id': state['workflow_id'], 'origin_cycle_id': cycle_id, 'deadline': deadline}
    if 'repair_mode' in state:
        if (state['repair_mode'] != ORDINARY_REPAIR_MODE or 'repair_target' in state or state.get('saved_pilot')
                or type(state.get('repair_wait_seconds')) is not int or state['repair_wait_seconds'] <= 0):
            raise ValueError('Invalid standing ordinary workflow repair mode.')
        result['repair_mode'] = ORDINARY_REPAIR_MODE
    if 'repair_target' in state:
        result['repair_target'] = canonical_repair_target(state['repair_target'])
    if any(field in state for field in ORIGIN_FIELDS):
        from .wrapper_handoff import SCOPED_WRAPPER_REQUEST_ID

        if (not {'repair_target', 'repair_mode'}.intersection(result)
                or not _identity(state.get('repair_origin_request_id'), SCOPED_WRAPPER_REQUEST_ID)
                or not _identity(state.get('repair_origin_request_fingerprint'), SHA256)):
            raise ValueError('Saved scoped repair has no exact original scan request.')
        result.update({field: state[field] for field in ORIGIN_FIELDS})
    return result


def _matches_target(request, cycle_id, target):
    if target is None:
        # Earlier saved windows have receipts bound to this exact trial.
        return request == {
            'company_id': PILOT_COMPANY, 'cycle_id': cycle_id, 'source_revision': PILOT_REVISION,
            'failure_fingerprint': PILOT_FINGERPRINT, 'category': 'adapter_regression',
            'evidence_code': 'unhandled_public_job_links',
        }
    return (isinstance(request, dict) and set(request) == REQUEST_FIELDS
            and request['cycle_id'] == cycle_id and _identity(request['failure_fingerprint'], SHA256)
            and all(request[field] == target[field] for field in TARGET_FIELDS))


def _find_request(database, jobs_path, spreadsheet_id, cycle_id, *, target=None, origin=None):
    with (closing(State(database, readonly=True)) as state,
          closing(SQLiteRepository(jobs_path, spreadsheet_id, readonly=True)) as jobs):
        cycle = state.cycle(cycle_id)
        if cycle is None or cycle.get('status') not in FINISHED:
            raise ValueError('The originating scrape has not closed.')
        if origin is not None and (cycle.get('start_request_id'), cycle.get('request_fingerprint')) != origin:
            raise ValueError('The originating scrape differs from its saved scoped request.')
        company_id = target['company_id'] if target is not None else PILOT_COMPANY
        matches = jobs.matches('Companies', {'Company ID': company_id})
        if len(matches) != 1:
            return None, None
        company = matches[0][1]
        request = wrapper_request_facts(cycle, company)
        if (company.get('Active Cycle ID') != cycle_id
                or company.get('Next Action') != wrapper_marker(cycle_id)
                or not _matches_target(request, cycle_id, target)
                or target is not None and canonical_company_fact(company)['ats_source'] not in SUCCESSFACTORS_SOURCES):
            return None, None
        return request, cycle.get('start_request_id') or cycle_id


def _ordinary_request(request, cycle_id):
    return (isinstance(request, dict) and set(request) == REQUEST_FIELDS and request['cycle_id'] == cycle_id
            and _identity(request['company_id'], COMPANY_ID) and _identity(request['source_revision'], SHA256)
            and _identity(request['failure_fingerprint'], SHA256)
            and isinstance(request['category'], str) and request['category'] in WRAPPER_CATEGORIES
            and isinstance(request['evidence_code'], str)
            and request['evidence_code'] in _OUTCOME_FAILURE_CODES[request['category']])


def _find_ordinary_requests(database, jobs_path, spreadsheet_id, cycle_id, *, origin):
    from .wrapper_handoff import has_scoped_wrapper_origin, scoped_wrapper_origin

    with (closing(State(database, readonly=True)) as state,
          closing(SQLiteRepository(jobs_path, spreadsheet_id, readonly=True)) as jobs):
        cycle = state.cycle(cycle_id)
        if not cycle or cycle.get('id') != cycle_id or cycle.get('status') not in FINISHED:
            raise ValueError('The originating ordinary scrape has not closed.')
        failed_id = cycle.get('start_request_id') or cycle_id
        if origin is not None:
            if (scoped_wrapper_origin(cycle) is None
                    or (cycle.get('start_request_id'), cycle.get('request_fingerprint')) != origin):
                raise ValueError('The originating ordinary scrape differs from its saved scoped request.')
        elif has_scoped_wrapper_origin(cycle):
            raise ValueError('A scoped origin requires its saved scan request.')
        elif cycle.get('all') is not True:
            return [], failed_id
        jobs.db.execute('BEGIN')
        requests = []
        marker = wrapper_marker(cycle_id)
        for company_id, item in sorted(cycle['companies'].items()):
            if not _identity(company_id, COMPANY_ID) or not item.get('wrapper_observation_sha256'):
                continue
            matches = jobs.matches('Companies', {'Company ID': company_id})
            if len(matches) != 1:
                continue
            company = matches[0][1]
            if (company.get('Company ID') != company_id or company.get('Active Cycle ID') != cycle_id
                    or company.get('Next Action') != marker):
                continue
            request = wrapper_request_facts(cycle, company)
            if _ordinary_request(request, cycle_id):
                requests.append(request)
        return requests, failed_id


def _load_scope(folder, window):
    ordinary = window.get('repair_mode') == ORDINARY_REPAIR_MODE
    scope = _read_object(folder / 'repair-scope.json', private=ordinary)
    if scope is not None:
        request_key = 'requests' if ordinary else 'request'
        if (set(scope) != {*window, request_key, 'failed_request_id'}
                or any(scope.get(k) != v for k, v in window.items())):
            raise ValueError('The persisted repair scope differs from its original workflow.')
        request, failed_id = scope[request_key], scope['failed_request_id']
        if ordinary:
            if (not isinstance(request, list) or not isinstance(failed_id, str) or not failed_id
                    or ORIGIN_FIELDS[0] in window and failed_id != window[ORIGIN_FIELDS[0]]
                    or any(not _ordinary_request(item, window['origin_cycle_id']) for item in request)
                    or [item['company_id'] for item in request] != sorted({item['company_id'] for item in request})):
                raise ValueError('The persisted ordinary repair scope contains invalid or duplicate requests.')
            return scope
        if request is None:
            if failed_id is not None:
                raise ValueError('Empty repair scope has an unexpected failure identity.')
        elif (not _matches_target(request, window['origin_cycle_id'], window.get('repair_target'))
              or not isinstance(failed_id, str) or not failed_id
              or ORIGIN_FIELDS[0] in window and failed_id != window[ORIGIN_FIELDS[0]]):
            raise ValueError('Repair scope does not describe the permitted company and failure.')
    return scope


def _scope_items(scope):
    if scope is None:
        return ()
    if scope.get('repair_mode') != ORDINARY_REPAIR_MODE:
        return (scope,) if scope['request'] is not None else ()
    common = {key: value for key, value in scope.items() if key != 'requests'}
    return tuple(dict(common, request=request) for request in scope['requests'])


@contextmanager
def _admit(database, *, ordinary, saved_pilot, now):
    database = Path(database).resolve(strict=True)
    folder, state = _latest(database, saved_pilot=saved_pilot)
    if state is None or state.get('stage') != 'REPAIRING':
        yield ()
        return
    with _admission(folder) as locked:
        if not locked:
            yield ()
            return
        _, current = _latest(database, saved_pilot=saved_pilot)
        if (current is None or current.get('workflow_id') != state.get('workflow_id')
                or current.get('stage') != 'REPAIRING'):
            yield ()
            return
        window = _window(current)
        if ((window.get('repair_mode') == ORDINARY_REPAIR_MODE) != ordinary
                or _read_object(folder / 'repair-closed.json') is not None):
            yield ()
            return
        expired = now() >= window['deadline']
        yield tuple(dict(item, expired=expired) for item in _scope_items(_load_scope(folder, window)))


@contextmanager
def admit_pilot(database, *, saved_pilot=False, now=time.time):
    """Read the original single-request format for a saved pilot."""
    with _admit(database, ordinary=False, saved_pilot=saved_pilot, now=now) as scopes:
        yield scopes[0] if scopes else None


@contextmanager
def admit_ordinary_repairs(database, *, now=time.time):
    """Hold the exact workflow's sealed request batch through one supervisor action."""
    with _admit(database, ordinary=True, saved_pilot=False, now=now) as scopes:
        yield scopes


def _task(project, request, *, scoped=False, ordinary=False):
    path = project / 'dev/wrapper-coder/tasks/tasks.sqlite3'
    if not path.is_file():
        return None
    key_fields = [request[k] for k in ('company_id', 'source_revision', 'failure_fingerprint')]
    key_digest = sha256(json.dumps(key_fields).encode()).hexdigest()
    key = 'ordinary_wrapper_request:' + key_digest
    successor_key = 'ordinary_wrapper_request:successor:' + key_digest
    with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)) as db:
        db.execute('BEGIN')
        if ordinary:
            from .ordinary_wrapper_attempts import registration
            # Keep a retryable failure visible to the existing workflow caller.
            return registration(db, request, wait_for_cooldown=False)[0]
        rows = db.execute(
            "SELECT s.key,t.id,t.state FROM settings s LEFT JOIN tasks t ON t.id=json_extract(s.value,'$') "
            "WHERE s.key IN (?,?)", (key, successor_key)).fetchall()
        tasks = {}
        for task_key, task_id, raw in rows:
            if raw is None:
                raise ValueError('The wrapper task registry points to a missing task.')
            task = json.loads(raw)
            if not isinstance(task, dict) or task.get('id') != task_id:
                raise ValueError('The wrapper task registry does not identify its saved task.')
            tasks[task_key] = task
        primary, successor = tasks.get(key), tasks.get(successor_key)
        if successor is not None and primary is None:
            raise ValueError('The wrapper successor registry has no original task.')
        matches = [task for task in tasks.values() if task.get('sheet_wrapper_request') == request]
        if len(matches) > 1:
            raise ValueError('Two wrapper tasks claim this exact scrape failure.')
        if matches:
            return matches[0]
        if successor is None:
            if scoped and allows_scoped_wrapper_successor(primary, request):
                return None
            if (ordinary and allows_ordinary_wrapper_successor(primary, request)
                    and ordinary_wrapper_successor_receipts(db, primary)):
                return None
        return primary


def _release(database, scope, task):
    """Find an exact installed release even if the host lost the install response."""
    request = scope['request']
    records = database.parent / 'integration-releases'
    matching = []
    for folder in sorted(records.glob('REL-*')):
        if not _identity(folder.name, RELEASE_ID):
            continue
        record = _read_object(folder / 'receipt.json')
        verification = record.get('verification', {}) if record else {}
        if verification.get('request') != request:
            continue
        if task is None or verification.get('task_id') != task['id']:
            raise ValueError('The installed pilot wrapper has lost its original task ownership.')
        manifest = canonical_manifest(_read_object(folder / 'manifest.json'))
        if (record.get('state') != 'COMPLETE' or record.get('release_id') != folder.name
                or manifest['release_id'] != folder.name or record.get('manifest_sha256') != digest(manifest)
                or record.get('release') != release_binding(manifest)
                or digest(verification) != manifest['validation_receipt_sha256']
                or record['failed_request_id'] != manifest['failed_request_id']
                or record['failed_request_id'] != scope['failed_request_id']
                or record['company_id'] != request['company_id'] or record['source_revision'] != request['source_revision']):
            raise ValueError('Installed wrapper receipt differs from this repair request.')
        matching.append((manifest, _retry_binding(record)))
    if len(matching) > 1:
        raise ValueError('More than one installation claims the same pilot repair.')
    return matching[0] if matching else None


def _installed_retry(database, scope, task):
    installed = _release(database, scope, task)
    if installed is None:
        return None, None
    manifest, binding = installed
    attempt_id = binding['attempt_id']
    intent = database.parent / 'repair-retry' / 'intents' / (attempt_id + '.json')
    if _read_object(intent) is None:
        return manifest, None
    if _read_qualified_retry_intent(database, attempt_id) != binding:
        raise ValueError('Company retry intent differs from the installed pilot release.')
    return manifest, attempt_id


def settle_published_after_deadline(project, database, jobs_path, scope, acknowledge):
    """Permit only receipt delivery for work already proven published at the deadline."""
    if scope['expired'] is not True:
        raise ValueError('Receipt-only recovery requires an expired window.')
    database, project = Path(database), Path(project)
    task = _task(project, scope['request'], scoped='repair_target' in scope,
                 ordinary=scope.get('repair_mode') == ORDINARY_REPAIR_MODE)
    manifest, attempt_id = _installed_retry(database, scope, task)
    if attempt_id is not None:
        proof = read_repair_retry_status(database, jobs_path, attempt_id)
        if proof['status'] == 'SYNC_CONFIRMED' and _identity(proof['cycle_id'], CYCLE_ID):
            return acknowledge(manifest, attempt_id)
    return {'state': 'WORKFLOW_REPAIR_WINDOW_EXPIRED'}


def _ordinary_host_disposition(project, request, task, *, expired):
    task_id = task['id']
    if not _identity(task_id, TASK_ID):
        raise ValueError('Standing wrapper repair requires an exact task ID.')
    path = project / 'dev/wrapper-coder/tasks' / task_id / 'ordinary-release/status.json'
    report = _read_object(path)
    if report is None or report.get('state') not in {'VALIDATOR_UNAVAILABLE', 'PUBLIC_VALIDATION_HELD'}:
        return None
    if report.get('task_id') != task_id or report.get('company_id') != request['company_id']:
        raise ValueError('Wrapper disposition does not match the exact company and task.')
    reason = report.get('reason')
    if report['state'] == 'VALIDATOR_UNAVAILABLE':
        detail = 'The wrapper draft has no reviewed public verifier for this provider.'
        return 'exception', reason[:500] if isinstance(reason, str) and reason else detail
    if not isinstance(reason, str) or not reason or type(report.get('transport_retryable', False)) is not bool:
        raise ValueError('Wrapper validation disposition is missing its reason or retry evidence.')
    if report.get('transport_retryable') and not expired:
        return 'pending', reason[:500]
    return 'exception', reason[:500]


def _progress(project, database, jobs_path, scope, completion, *, expired):
    request = scope['request']
    item = {'request_id': scope['failed_request_id'], 'company_id': request['company_id']}
    journal = _read_object(database.parent / 'integration-release-journal.json')
    if journal is not None and journal.get('state') not in {'COMPLETE', 'ROLLED_BACK'}:
        return dict(item, state='pending', detail='A source release needs recovery.'), True
    task = _task(project, request, scoped='repair_target' in scope,
                 ordinary=scope.get('repair_mode') == ORDINARY_REPAIR_MODE)
    if task is not None and task.get('sheet_wrapper_request') != request:
        return dict(item, state='exception', detail='A previous scrape owns the same recorded wrapper failure.'), False
    manifest, attempt_id = _installed_retry(database, scope, task)
    if manifest is not None:
        if attempt_id is None:
            return dict(item, state='pending', detail='Installed wrapper has no settled retry intent.'), True
        proof = completion(project, database, jobs_path, manifest, attempt_id)
        if proof.get('attempt_id') != attempt_id:
            raise ValueError('The confirmed company retry belongs to a different release attempt.')
        if proof['state'] == 'CONFIRMED' and _identity(proof['cycle_id'], CYCLE_ID):
            return dict(item, state='confirmed', detail='Inventory, Sheets publication and outcome receipt verified.',
                        retry_cycle_id=proof['cycle_id']), False
        return dict(item, state='pending', detail=f"Installed retry still needs closeout ({proof['state']})."), True
    if task is not None:
        status = task.get('status')
        if status in STOPPED_TASKS:
            return dict(item, state='exception', detail=f'Wrapper task stopped ({status}).'), False
        if scope.get('repair_mode') == ORDINARY_REPAIR_MODE:
            disposition = _ordinary_host_disposition(project, request, task, expired=expired)
            if disposition is not None:
                state, detail = disposition
                return dict(item, state=state, detail=detail), False
    if expired:
        detail = ('Repair deadline reached during the wrapper task.' if task and task.get('calls', 0) > 0
                  else 'Repair deadline reached before a Jetson draft was verified.')
        return dict(item, state='exception', detail=detail), False
    return dict(item, state='pending', detail='Waiting for a qualified wrapper and confirmed retry.'), False


def _closed_repairs(folder, window, closed):
    repairs = closed.get('repairs')
    if closed.get('window') != window or not isinstance(repairs, list):
        raise ValueError('Repair closure does not match the saved window.')
    if window.get('repair_mode') != ORDINARY_REPAIR_MODE:
        return repairs
    scope = _load_scope(folder, window)
    if scope is None or len(repairs) != len(scope['requests']):
        raise ValueError('Ordinary repair closure does not cover all sealed requests.')
    children = set()
    for row, request in zip(repairs, scope['requests']):
        if (not isinstance(row, dict) or row.get('company_id') != request['company_id']
                or row.get('request_id') != scope['failed_request_id'] or not isinstance(row.get('detail'), str)):
            raise ValueError('Ordinary repair closure does not identify the sealed company request.')
        retry = row.get('retry_cycle_id')
        if (row.get('state') not in {'confirmed', 'exception'}
                or row['state'] == 'confirmed' and not _identity(retry, CYCLE_ID)
                or row['state'] == 'exception' and retry is not None
                or retry is not None and (retry in children or retry == window['origin_cycle_id'])):
            raise ValueError('Ordinary repair closure contains an unverified retry or outcome.')
        if retry is not None:
            children.add(retry)
    return repairs


def inspect_window(project, database, jobs_path, spreadsheet_id, workflow_id, origin_cycle_id,
                   *, completion, close=False, saved_pilot=False, now=time.time):
    """Observe the exact workflow and seal its repair admission under the same lock."""
    project, database = Path(project), Path(database).resolve(strict=True)
    jobs_path = Path(jobs_path).resolve(strict=True)
    if (not _identity(workflow_id, WORKFLOW_ID) or not _identity(origin_cycle_id, CYCLE_ID)
            or database.name != 'state.db' or jobs_path != database.with_name('jobs.sqlite3')):
        raise ValueError('Repair inspection needs the canonical workflow, cycle and local SQLite stores.')
    folder, state = _latest(database, workflow_id, saved_pilot=saved_pilot)
    if folder is None:
        raise ValueError('Repair workflow does not exist.')
    info = {'origin_cycle_id': origin_cycle_id, 'repairs': [], 'admission_closed': False, 'busy': False}
    with _admission(folder) as locked:
        if not locked:
            return dict(info, busy=True)
        _, state = _latest(database, workflow_id, saved_pilot=saved_pilot)
        window = _window(state)
        if window['origin_cycle_id'] != origin_cycle_id:
            raise ValueError('Repair window belongs to a different original scrape.')
        closed_path = folder / 'repair-closed.json'
        ordinary = window.get('repair_mode') == ORDINARY_REPAIR_MODE
        closed = _read_object(closed_path, private=ordinary)
        if closed is not None:
            return dict(info, admission_closed=True, repairs=_closed_repairs(folder, window, closed))
        if state.get('stage') != 'REPAIRING':
            raise ValueError('The workflow has no active repair phase or verified closure.')
        scope = _load_scope(folder, window)
        if scope is None:
            origin = tuple(window[field] for field in ORIGIN_FIELDS) if ORIGIN_FIELDS[0] in window else None
            if ordinary:
                requests, failed_id = _find_ordinary_requests(database, jobs_path, spreadsheet_id, origin_cycle_id,
                                                              origin=origin)
                scope = dict(window, requests=requests, failed_request_id=failed_id)
            else:
                request, failed_id = _find_request(database, jobs_path, spreadsheet_id, origin_cycle_id,
                                                    target=window.get('repair_target'), origin=origin)
                scope = dict(window, request=request, failed_request_id=failed_id)
            _write_json(folder / 'repair-scope.json', scope)
        blocked = False
        expired = now() >= window['deadline']
        for entry in _scope_items(scope):
            item, held = _progress(project, database, jobs_path, entry, completion, expired=expired)
            info['repairs'].append(item)
            blocked |= held
        if close and not blocked and all(item['state'] != 'pending' for item in info['repairs']):
            closure = {'window': window, 'repairs': info['repairs']}
            _closed_repairs(folder, window, closure)
            _write_json(closed_path, closure)
            info['admission_closed'] = True
        if close and blocked:
            info['busy'] = True
        return info
