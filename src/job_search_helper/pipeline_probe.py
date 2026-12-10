"""Read-only, compact inspection using the installed scraper's configuration."""
import fcntl
import json
import os
import sqlite3
import sys
import hashlib
from collections import Counter

from job_search_helper.runner import _load_environment
from job_search_helper.cli import state_path, job_database_path, storage_backend, PROJECT_ROOT
from job_search_helper.exact_cycle_receipt import has_repair_retry_scope, repair_retry_receipt_binding
from job_search_helper.repair_retry import retry_request
from job_search_helper.scan_request import request_fingerprint
from job_search_helper.wrapper_handoff import has_scoped_wrapper_origin, scoped_wrapper_origin


def locked(path):
    if not path.exists():
        return False
    with path.open('r') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(handle, fcntl.LOCK_UN)
    return False


def compact_cycle(item):
    companies = item.get('companies', {})
    summary = {'id': item['id'], 'status': item['status'], 'started_at': item.get('started_at'),
               'stages': dict(Counter(company['stage'] for company in companies.values()))}
    if has_repair_retry_scope(item):
        summary['kind'] = 'unverified_repair_retry'
        try:
            binding = repair_retry_receipt_binding(item, next(iter(companies), None))
            retry = item['repair_retry']
            request = retry_request(retry, enqueued_at=retry['activated_at'])
        except ValueError:
            return summary
        if item.get('request_fingerprint') == request_fingerprint(request, [binding['company_id']]):
            summary['kind'] = 'repair_retry'
    elif has_scoped_wrapper_origin(item):
        operator = scoped_wrapper_origin(item)
        if operator is None:
            summary['kind'] = 'unverified_scoped_wrapper_origin'
        else:
            summary.update(kind='scoped_wrapper_origin', request_id=operator['request_id'],
                           request_fingerprint=item['request_fingerprint'])
    return summary


def inspect():
    _load_environment()
    path = state_path()
    cycles = []
    if path.exists():
        with sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True) as db:
            for (raw,) in db.execute('SELECT data FROM cycles ORDER BY rowid'):
                cycles.append(compact_cycle(json.loads(raw)))
    return {'state_dir': str(path.parent), 'backend': storage_backend(),
            'job_database': str(job_database_path()), 'cycles': cycles,
            'scraper_busy': locked(path.parent / ('scraper.lock' if storage_backend() == 'sqlite' else 'writer.lock'))}


def repair_completion(project, database, jobs_path, manifest, attempt_id):
    # Read the very same exact sender/receiver proof as the wrapper host.
    sys.path.insert(0, str(project / 'dev/wrapper-coder/tools'))
    from sheet_wrapper_completion import observe_installed_completion
    return observe_installed_completion(project, database, jobs_path, manifest, attempt_id)


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == 'review-proof':
        run_id = sys.argv[2]
        directory = PROJECT_ROOT / '.state/review-queue/concurrent'
        with sqlite3.connect((directory / 'review-runtime.sqlite3').resolve().as_uri() + '?mode=ro', uri=True) as db:
            db.row_factory = sqlite3.Row
            row = db.execute('SELECT * FROM review_runs WHERE stage=1 AND run_id=?', (run_id,)).fetchone()
            if row is None:
                raise ValueError('No matching FIRST PASS run in the managed runtime')
            started = db.execute("SELECT MIN(at) FROM events WHERE stage=1 AND event='run_started' AND detail=?", (run_id,)).fetchone()[0]
        digest = hashlib.sha256(json.dumps(run_id, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        checkpoint = json.loads((directory / 'run-checkpoints' / f'pass-1-{digest}.json').read_text())
        print(json.dumps({'run': dict(row), 'started_at': started, 'checkpoint': checkpoint}))
    elif sys.argv[1:] == ['remote-preflight']:
        from job_search_helper.cli import get_repository, get_remote_repository
        from job_search_helper.sheet_profile import profile_schemas
        _load_environment()
        local = get_repository(write=False)
        try:
            schemas = profile_schemas(local.get_meta('sheets_profile'))
        finally:
            local.close()
        # Renew both saved grants, but perform only schema/header reads.
        remote = get_remote_repository(write=True, interactive=False, renew_both=True,
                                       schemas=schemas, evidence_archives=False)
        print(json.dumps({'remote_schema': remote.validate_schema(), 'write_test': 'not performed'}))
    elif sys.argv[1:2] == ['repair-status']:
        from job_search_helper.workflow_repair import inspect_window
        if len(sys.argv) not in (4, 5) or sys.argv[4:] not in ([], ['--close']):
            raise ValueError('Use repair-status WORKFLOW_ID ORIGIN_CYCLE_ID [--close].')
        _load_environment()
        if storage_backend() != 'sqlite':
            raise ValueError('Repair inspection requires the SQLite runtime.')
        print(json.dumps(inspect_window(
            PROJECT_ROOT, state_path(), job_database_path(), os.environ['SPREADSHEET_ID'].strip(),
            *sys.argv[2:4], completion=repair_completion, close=len(sys.argv) == 5)))
    else:
        print(json.dumps(inspect()))
