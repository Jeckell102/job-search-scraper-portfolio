"""Bounded, local-only aggregate of current ordinary engineering requests.

The host launcher invokes this fixed-purpose process with a hard deadline.
No producer command or coordinator store is constructed, and all three
database connections are explicitly read-only. Output is limited to counts
and scan/company IDs grouped by an allowlisted partial disposition.
"""
from contextlib import closing
from datetime import datetime, timezone
from functools import lru_cache
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
from collections import Counter
from monitoring_dashboard.contract import PARTIAL_HOLDS, PARTIAL_QUESTIONS, checked_partial_scans
from monitoring_dashboard.optional_sources import PAUSED_STATES, TASK_STATES

MAX_COMPANIES = 2000
MAX_TASKS = 2000
MAX_CASES = 2000
MAX_OCCURRENCES = 8000
QUEUE_SQL_SECONDS = 3.0
PARTIAL_SQL_SECONDS = 0.4
KEYS = ('total', 'waiting', 'selected', 'blocked', 'other_holds', 'awaiting_validation', 'validated')


def classify(db, rows, *, registered, unused, resumable, prior, pilot, dispositions=None):
    counts = dict.fromkeys(KEYS, 0)
    for row in rows:
        owner = registered(db, row)
        if owner and owner['id'] == pilot and owner['status'] in {'QUEUED', 'RUNNING', 'PAUSING'}:
            key = 'selected'
        elif owner and not (unused(owner) or resumable(owner, row)):
            key = {'PAUSED_BLOCKED': 'blocked',
                   'AWAITING_LIVE_VALIDATION': 'awaiting_validation',
                   'LIVE_VALIDATED': 'validated'}.get(owner['status'], 'other_holds')
        elif prior(db, row):
            key = 'other_holds'
        else:
            key = 'waiting'
        if (key == 'awaiting_validation' and dispositions is not None
                and dispositions.get(owner['id']) != 'eligible'):
            key = 'other_holds'
        counts[key] += 1
        counts['total'] += 1
    return counts



SPECIAL_CYCLE_KEYS = ('company_event', 'repair_retry', 'temporary_retry', 'recovery_pause',
                      'retained_work_exception', 'selected_retry_reservation_sha256', 'operator_request')
VALIDATION_DISPOSITIONS = ('eligible', 'historical_special_cycle', 'superseded', 'operator_stopped', 'other_hold')


def validation_disposition(db, task, *, registered, read_cycle, read_company):
    """Read-only admission precheck, never a claim or authorization."""
    from job_search_helper.company_events import source_revision
    from job_search_helper.company_repair_intake import freeze_observation
    from job_search_helper.wrapper_handoff import wrapper_marker, wrapper_request_facts
    if task.get('stop_requested'):
        return 'operator_stopped'
    request = task.get('sheet_wrapper_request')
    if not isinstance(request, dict):
        return 'other_hold'
    try:
        owner = registered(db, request)
        if not owner:
            return 'other_hold'
        if owner['id'] != task['id']:
            return 'superseded'
        if owner.get('sheet_wrapper_request') != request:
            return 'other_hold'
        cycle = read_cycle(request['cycle_id'])
        if not cycle:
            return 'other_hold'
        if any(cycle.get(key) is not None for key in SPECIAL_CYCLE_KEYS):
            return 'historical_special_cycle'
        company = read_company(request['company_id'])
        if (not company or source_revision(company) != request['source_revision']
                or str(company.get('Company Status', '')).strip().casefold() != 'active'
                or company.get('Claimed By') or company.get('Claim Token')
                or str(company.get('Scan State', '')).strip().casefold() == 'blocked / manual review'
                or company.get('Active Cycle ID') == request['cycle_id']
                and company.get('Next Action') != wrapper_marker(request['cycle_id'])
                or task.get('inference_session_open')
                or db.execute('SELECT 1 FROM receipts WHERE task=? AND result IS NULL LIMIT 1',(task['id'],)).fetchone()
                or db.execute("SELECT 1 FROM inference_receipts WHERE task=? AND status IN ('DISPATCHING','UNCERTAIN') LIMIT 1",(task['id'],)).fetchone()):
            return 'other_hold'
        item = cycle.get('companies', {}).get(request['company_id'])
        if not isinstance(item, dict) or wrapper_request_facts(cycle, company) != request:
            return 'other_hold'
        freeze_observation(cycle, company, item, item, employer_scope=company['Company'],
                           positive_count=len(item['jobs']) if 'jobs' in item else None)
        return 'eligible'
    except (KeyError, TypeError, ValueError, OSError):
        return 'other_hold'


def validation_dispositions(db, *, registered, read_cycle, read_company):
    rows = db.execute("""SELECT id,state FROM tasks
        WHERE json_extract(state,'$.status')='AWAITING_LIVE_VALIDATION' LIMIT ?""",(MAX_TASKS+1,)).fetchall()
    if len(rows)>MAX_TASKS:
        raise ValueError('Validation task cap')
    return {task_id: validation_disposition(db, json.loads(raw), registered=registered,
               read_cycle=read_cycle, read_company=read_company) for task_id,raw in rows}

def task_counts(db):
    counts = Counter(row[0] for row in db.execute(
        "SELECT json_extract(state,'$.status') FROM tasks LIMIT ?", (MAX_TASKS+1,)))
    if sum(counts.values()) > MAX_TASKS or not set(counts) <= TASK_STATES:
        raise ValueError("Task cap or unknown status")
    return {
        'task_queued': counts['QUEUED'],
        'task_active': counts['RUNNING'] + counts['PAUSING'],
        'task_blocked': counts['PAUSED_BLOCKED'],
        'task_other_holds': sum(counts[key] for key in PAUSED_STATES if key != 'PAUSED_BLOCKED'),
        'task_awaiting_validation': counts['AWAITING_LIVE_VALIDATION'],
    }


def partial_counts(cases):
    """Count local evidence links and project a bounded employer list per scan."""
    states = Counter()
    reasons = Counter()
    questions = Counter()
    employers_by_request = {}
    current_requests = set()
    occurrences = set()
    with_evidence = set()
    scans = {}
    seen = set()
    for case in cases:
        case_id = case['case_id']
        if case_id in seen:
            raise ValueError('Duplicate partial case')
        seen.add(case_id)
        status = case['status']
        code = case['reason_code']
        if status == 'hold' and code in PARTIAL_HOLDS:
            reasons[code] += 1
        elif status == 'investigation' and code in PARTIAL_QUESTIONS:
            questions[code] += 1
        elif status != 'request' or not case.get('request_id'):
            raise ValueError('Unknown partial case disposition')
        states[status] += 1
        if case.get('request_id'):
            employers_by_request.setdefault(case['request_id'], set()).add(case['company_id'])
            if status == 'request':
                current_requests.add(case['request_id'])
        for observation in case['occurrences']:
            key = (observation['cycle_id'], case['company_id'])
            occurrences.add(key)
            scans.setdefault(key[0], {}).setdefault(code, []).append(key[1])
            if observation.get('checkpoint_ref') or observation.get('evidence_id'):
                with_evidence.add(key)
    result = {
        'cases': len(seen), 'occurrences': len(occurrences), 'with_evidence': len(with_evidence),
        'request_cases': states['request'], 'investigations': states['investigation'],
        'holds': states['hold'], 'requests': len(employers_by_request),
        'current_requests': len(current_requests),
        'shared_requests': sum(len(companies) > 1 for companies in employers_by_request.values()),
        'reasons': dict(reasons), 'questions': dict(questions),
    }
    result['scans'] = checked_partial_scans(scans, result)
    return result


def read_partial_counts(db, company_db):
    """A missing ledger on an older installation has unknown coverage."""
    pending_table = db.execute(
        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pending_partial_intake'").fetchone()
    if pending_table and db.execute("SELECT 1 FROM pending_partial_intake LIMIT 1").fetchone():
        return None
    for table, cap in (('partial_wrapper_cases', MAX_CASES),
                       ('partial_wrapper_occurrences', MAX_OCCURRENCES)):
        if not db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?",
                          (table,)).fetchone():
            return None
        count, = db.execute(f"SELECT count(*) FROM (SELECT 1 FROM {table} LIMIT ?)",
                            (cap + 1,)).fetchone()
        if count > cap:
            return None
    from job_search_helper.ordinary_wrapper_queue import current_company_controls, read_partial_cases

    companies = current_company_controls(company_db)
    return partial_counts(read_partial_cases(db, companies=companies))


def observe(project):
    from job_search_helper.engine import State
    from job_search_helper.sqlite_repository import SQLiteRepository
    from job_search_helper.ordinary_wrapper_queue import FIELDS, present
    from sheet_wrapper_rows import _local_candidates
    from sheet_wrapper_pickup import registered, unused, resumable, prior_engineering_attempt
    root = project / '.state'
    end = time.monotonic() + QUEUE_SQL_SECONDS
    def expired():
        return int(time.monotonic() >= end)

    def connect(path):
        db = sqlite3.connect(path.resolve(strict=True).as_uri() + '?mode=ro', uri=True, timeout=.1)
        db.execute('PRAGMA query_only=ON')
        db.execute('PRAGMA busy_timeout=100')
        db.set_progress_handler(expired, 200)
        return db
    with closing(connect(root/'jobs.sqlite3')) as seed:
        dest = seed.execute("SELECT value FROM meta WHERE key='spreadsheet_id'").fetchone()[0]
        if len(seed.execute("SELECT row_id FROM records WHERE tab='Companies' LIMIT ?",(MAX_COMPANIES+1,)).fetchall()) > MAX_COMPANIES:
            raise ValueError('Company cap')
    with closing(SQLiteRepository(root/'jobs.sqlite3', dest, readonly=True)) as repo, closing(State(root/'state.db', readonly=True)) as state, closing(connect(project/'dev/wrapper-coder/tasks/tasks.sqlite3')) as db:
        for connection in (repo.db,state.connection):
            connection.execute('PRAGMA query_only=ON')
            connection.execute('PRAGMA busy_timeout=100')
            connection.set_progress_handler(expired, 200)
            connection.execute('BEGIN')
        db.execute('BEGIN')
        if len(db.execute('SELECT id FROM tasks LIMIT ?', (MAX_TASKS+1,)).fetchall()) > MAX_TASKS:
            raise ValueError('Task cap')
        raw = db.execute("SELECT value FROM settings WHERE key='pilot_task'").fetchone()
        pilot = json.loads(raw[0]) if raw else None
        observations = {}
        candidates = _local_candidates(repo, state, observations=observations, engineering=True)
        rows = [row for company,row in candidates.items()
                if present(state.connection, {key:row[key] for key in FIELDS}, observations[company])]
        def read_company(cid):
            matched = repo.matches('Companies', {'Company ID':cid})
            return dict(matched[0][1]) if len(matched)==1 else None
        # Several validation tasks may refer to one full scan. Decode its
        # checkpoint only once within this read-only transaction.
        read_cycle = lru_cache(maxsize=4)(state.cycle)
        dispositions = validation_dispositions(db, registered=registered, read_cycle=read_cycle,
                                               read_company=read_company)
        result = classify(db, rows, registered=registered, unused=unused, resumable=resumable,
                          prior=prior_engineering_attempt, pilot=pilot, dispositions=dispositions)
        result.update(task_counts(db))
        counts = Counter(dispositions.values())
        result['validation_dispositions'] = {key: counts[key] for key in VALIDATION_DISPOSITIONS}
        if sum(counts.values()) != result['task_awaiting_validation']:
            raise ValueError('Validation disposition count changed')
        if expired():
            raise TimeoutError('Repair queue snapshot exceeded its database budget')
        has_partial_ledger = state.connection.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='partial_wrapper_cases'"
        ).fetchone()
        # A slow optional ledger read must not prevent the already verified
        # queue counts from reaching the dashboard.
        end = min(end, time.monotonic() + PARTIAL_SQL_SECONDS)
        try:
            result['partials'] = read_partial_counts(state.connection, repo.db)
        except (ImportError, sqlite3.Error, KeyError, TypeError, ValueError):
            result['partials'] = None
        # This static replay is separate from current request and task counts.
        # Never use it to mask a pending or failed installed intake.
        if not has_partial_ledger:
            try:
                with (project / 'monitoring_dashboard/partial_intake_preview.json').open('rb') as stream:
                    raw = stream.read(40 * 1024 + 1)
                if len(raw) <= 40 * 1024:
                    from monitoring_dashboard.contract import _partial_cases
                    result['partial_preview'] = _partial_cases(json.loads(raw))
            except (OSError, TypeError, ValueError, KeyError):
                pass
        return result


def main():
    # Do not load the producer environment, credentials, or any host approval.
    os.environ['WRAPPER_WORKFLOW_REPAIR_PILOT'] = 'ordinary'
    project = Path(__file__).resolve().parents[1]
    try:
        data = observe(project)
        source = {'status':'ok','sampled_at':datetime.now(timezone.utc).isoformat().replace('+00:00','Z'),
                  'interval_seconds':60,'data':data}
    except Exception:
        source = {'status':'error','sampled_at':None,'interval_seconds':60,'data':{}}
    print(json.dumps(source, separators=(',',':')))
    return 0


if __name__ == '__main__':
    sys.exit(main())
