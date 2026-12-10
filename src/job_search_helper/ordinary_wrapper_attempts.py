"""Read ordinary engineering attempts and schedule successors from settled receipts."""
import hashlib
import json
from pathlib import Path
import re
import time

from job_search_helper.wrapper_handoff import _ordinary_failure_request


SCHEDULER_CONFLICT_PAUSE = 'Scheduler controls changed before result publication; selection retained.'


def scheduler_conflict_pause(task):
    """Only a settled ordinary scheduler pause, never a manual or validation hold."""
    request = task.get('sheet_wrapper_request')
    return (task.get('status') == 'PAUSED' and task.get('reason') == SCHEDULER_CONFLICT_PAUSE
            and task.get('stop_requested') is False and not task.get('inference_session_open')
            and task.get('mode') == 'develop' and task.get('workflow_version') == 2
            and task.get('isolated_workspace') is True and task.get('campaign_id') is None
            and task.get('activated_at') is not None and _ordinary_failure_request(request)
            and task.get('integration', {}).get('work_order') ==
            f"ordinary-wrapper/{request['category']}/{request['evidence_code']}")


RETRYABLE_STATUSES = {'PAUSED_TEST_FAILURE', 'PAUSED_BUDGET', 'PAUSED_ERROR', 'PAUSED_NO_PROGRESS'}
# A new cycle repeating the same typed failure is not new engineering evidence.
# Keep historical rows and allow a genuinely different revision/fingerprint to
# get its own lineage; do not spend another model turn on unchanged failures.
NO_PROGRESS_REASONS = {
    'The focused implementation turn produced no verified source change.',
    'The single continuation returned no acceptable target edit.',
    'Worker blocked: Repeated actions added no source coverage or changes.; '
    'next: Inspect the saved work plan and missing evidence.',
}
def no_progress_exhausted(db, attempts):
    """A settled no-progress outcome exhausts this unchanged failure identity."""
    return any(
        (task.get('status') == 'PAUSED_NO_PROGRESS' or
         task.get('status') == 'PAUSED_BLOCKED' and task.get('reason') in NO_PROGRESS_REASONS)
        and retryable_failure(db, task) and not unsettled(db, task['id'])
        for task in attempts
    )


PROTECTED_REASON = re.compile(
    r'(?i)\b(captcha|challenge page|human verification|verify (?:you are|you.re) human|'
    r'login required|requires? (?:a )?login|sign.in required|authentication required|'
    r'forbidden|access denied|unauthorized|(?:HTTP )?40[13]|operator (?:hold|pause|stop)|'
    r'stop.required|identity (?:conflict|contradict\w*)|source (?:conflict|contradict\w*)|'
    r'(?:integrity|release|publication) (?:check|gate|safeguard)|'
    r'(?:controller|Jetson|database|runtime|disk) (?:unavailable|failure|error|hold)|'
    r'validator unavailable)\b')

def attempt_key(request, number):
    fields = [request[k] for k in ('company_id', 'source_revision', 'failure_fingerprint')]
    digest = hashlib.sha256(json.dumps(fields).encode()).hexdigest()
    prefix = '' if number == 1 else 'successor:' if number == 2 else f'attempt:{number}:'
    return f'ordinary_wrapper_request:{prefix}{digest}'


def _lineage(db, request):
    attempts = []
    while True:
        key = attempt_key(request, len(attempts) + 1)
        row = db.execute("""SELECT t.id,t.state FROM settings s LEFT JOIN tasks t
            ON t.id=json_extract(s.value,'$') WHERE s.key=?""", (key,)).fetchone()
        if row is None:
            return attempts, key
        if row[1] is None:
            raise ValueError('Ordinary wrapper registry points to a missing task.')
        state = json.loads(row[1])
        original = state.get('sheet_wrapper_request')
        if (state.get('id') != row[0] or not _ordinary_failure_request(original)
                or any(original[k] != request[k] for k in original if k != 'cycle_id')
                or state.get('ordinary_wrapper_predecessor') != (attempts[-1]['id'] if attempts else None)):
            raise ValueError('Ordinary wrapper attempt lineage differs from its registered failure.')
        attempts.append(state)


def unsettled(db, owner):
    return bool(db.execute('SELECT 1 FROM receipts WHERE task=? AND result IS NULL LIMIT 1', (owner,)).fetchone()
                or db.execute("""SELECT 1 FROM inference_receipts WHERE task=?
                    AND status IN ('DISPATCHING','UNCERTAIN') LIMIT 1""", (owner,)).fetchone())


def active_lease(db, task):
    """Return true only while this task still owns live controller work.

    Historical task rows and completed receipts are deliberately not ownership
    records.  Scheduler states are live leases; unfinished tool/model work is
    also treated as live until it is reconciled.
    """
    if unsettled(db, task['id']):
        return True
    if task.get('status') in {'RUNNING', 'PAUSING'}:
        return True
    if task.get('status') == 'QUEUED':
        row = db.execute("SELECT value FROM settings WHERE key='pilot_task'").fetchone()
        return row is not None and json.loads(row[0]) == task['id']
    return False


def retryable_failure(db, task):
    """Classify a settled engineering failure without attempt or time gates."""
    request = task.get('sheet_wrapper_request') or {}
    if task.get('stop_requested') or task.get('inference_session_open'):
        return False
    if request and (task.get('mode') != 'develop' or task.get('workflow_version') != 2
                    or task.get('isolated_workspace') is not True or task.get('campaign_id') is not None
                    or task.get('integration', {}).get('work_order') !=
                    f"ordinary-wrapper/{request.get('category')}/{request.get('evidence_code')}" ):
        return False
    details = ' '.join(str(value) for value in (
        task.get('reason', ''), (task.get('checkpoint') or {}).get('summary'),
        (task.get('checkpoint') or {}).get('next_action')))
    normalized = details.casefold()
    if (PROTECTED_REASON.search(details)
            or 'identity' in normalized and 'contradict' in normalized):
        return False
    if task.get('status') in RETRYABLE_STATUSES:
        return True
    if task.get('status') == 'PAUSED_BLOCKED':
        return task.get('reason') in NO_PROGRESS_REASONS or bool(planned_public_edit(db, task))
    return False


def planned_public_edit(db, task):
    """Identify an inspect checkpoint mislabelled blocked after a host-verified employer read."""
    checkpoint = task.get('checkpoint') or {}
    integration = task.get('integration') or {}
    plan = (task.get('workflow') or {}).get('plan') or {}
    action = checkpoint.get('next_action', '')
    if (task.get('phase') != 'inspect' or checkpoint.get('outcome') != 'blocked'
            or not task.get('reason', '').startswith('Worker blocked: ')
            or plan.get('remaining') != [] or plan.get('next') is not None
            or integration.get('company_id') != task['sheet_wrapper_request']['company_id']
            or not re.match(r'(?i)^(edit|modify|update|implement|patch|add|fix)\b', action)
            or not any(path in action for path in (task.get('edit_scope') or {}).get('paths', []))
            or not any(test in action for test in integration.get('tests', []))):
        return []
    url = integration.get('configured_url')
    selected = next((s for s in plan.get('sources', []) if s.get('url') == url), {})
    targets = (task.get('evidence_requirements') or {}).get('source_targets', [])
    target = next((t for t in targets if t.get('url') == url), {})
    terms = target.get('identity_terms') or []
    latest = db.execute("""SELECT MAX(id) FROM receipts WHERE task=? AND phase='inspect'
        AND name IN ('web_read','rendered_web_read') AND json_extract(arguments,'$.url')=?""", (task['id'], url)).fetchone()[0]
    for rid in reversed(selected.get('receipt_ids', [])):
        if rid != latest:
            continue
        row = db.execute("""SELECT arguments,result FROM receipts WHERE id=? AND task=? AND phase='inspect'
            AND name IN ('web_read','rendered_web_read') AND result IS NOT NULL""", (rid, task['id'])).fetchone()
        if not row:
            continue
        args, result = map(json.loads, row)
        page = result.get('result') or {}
        title = str(page.get('title') or '')
        body = title + ' ' + str(page.get('text') or '')
        if (result.get('ok') is not True or args.get('url') != url or page.get('url') != url
                or type(page.get('status')) is not int or not 200 <= page['status'] < 300
                or not terms or not any(str(term).casefold() in body.casefold() for term in terms)
                or re.search(r'(?i)captcha|access denied|just a moment|verify (?:that )?you are human|sign in required', body)
                or not any(isinstance(link, dict) and link.get('url') and
                           re.search(r'(?i)jobs?|positions?|careers?', str(link.get('text') or ''))
                           for link in page.get('links', []))):
            continue
        return [rid]
    return []


def retry_after(db, task, number):
    """Return an optional pacing timestamp for a settled eligible failure."""
    if not retryable_failure(db, task):
        return None
    owner = task['id']
    if unsettled(db, owner):
        return None
    last_tool, = db.execute('SELECT MAX(created) FROM receipts WHERE task=?', (owner,)).fetchone()
    last_inference, = db.execute("""SELECT MAX(json_extract(data,'$.finished'))
        FROM inference_receipts WHERE task=?""", (owner,)).fetchone()
    last_action = max(last_tool or 0, last_inference or 0, task.get('activated_at') or 0)
    return last_action + min(3600, 60 * 2 ** min(6, number - 1)) if last_action else time.time()


def closed_validation_observation(db, task):
    """Find a finished negative check with no saved release, retry or active check."""
    from job_search_helper.workflow_repair import _read_object

    if (task.get('status') != 'AWAITING_LIVE_VALIDATION' or task.get('stop_requested') is not False
            or task.get('inference_session_open') is not False or not re.fullmatch(r'WRAP-[a-f0-9]{10}', task['id'])
            or unsettled(db, task['id'])):
        return None
    _, _, path = db.execute("PRAGMA database_list").fetchone()
    if not path:
        return None
    task_dir = Path(path).parent / task['id']
    rounds = [c['round'] for c in task.get('sheet_verification_corrections', []) if c.get('public_defect')]
    current = 'ordinary-release' if not rounds else f'ordinary-release-correction-{rounds[-1]}'
    observed = None
    for folder in task_dir.glob('ordinary-release*'):
        if (task_dir.is_symlink() or folder.is_symlink() or not folder.is_dir()
                or any((folder / name).exists() for name in ('manifest.json', 'public-validation.json'))):
            return None
        report = _read_object(folder / 'status.json')
        if (not report or report.get('state') != 'PUBLIC_VALIDATION_HELD' or report.get('transport_retryable')
                or report.get('company_id') != task['sheet_wrapper_request']['company_id']
                or report.get('task_id') != task['id'] or report.get('release_id') or report.get('attempt_id')):
            return None
        if folder.name == current:
            reason = report.get('reason', '')
            if (reason == 'Classic board result range or total changed.'
                    or re.fullmatch(r'Independent [^\n]{1,100} full-inventory fixture failed\.', reason)):
                observed = reason
    return observed


REVIEWED_SINGLE_ASSIGNMENTS = (
    'ordinary_wrapper_successor_approval', 'independent_company_wrapper',
    'renesas_reviewed_correction', 'iteris_reviewed_correction', 'starship_reviewed_route',
)


def reviewed_single_assignment(task):
    staged = (task.get('staged_pipeline') or {}).get('case') or {}
    return (any(task.get(flag) for flag in REVIEWED_SINGLE_ASSIGNMENTS)
            or staged.get('typed_callback_hostfirst') is True)


def registration(db, request, *, wait_for_cooldown=True, now=None, epoch_successor=None,
                 reviewed_successor=None):
    """Resolve the immutable owner of an ordinary failure; never retry by cloning it.

    A new turn resumes the existing task, including settled no-progress and
    candidate-defect outcomes. Registration is intentionally separate from
    activation: reading an owner does not authorize it to run. Historical
    requests still resolve to their exact owner for receipt/release readback.

    Only the native, current-row admission path may offer a successor for a
    *different* producer cycle, or a separately verified measured failure of
    a one-shot reviewed assignment that cannot edit again under old authority.
    Callbacks must verify predecessor provenance and fresh source evidence.
    Other callers are read-only registry observers
    and cannot infer successor authority from a status string or a retry
    count. Legacy keyword arguments are retained for those callers.
    """
    attempts, key = _lineage(db, request)
    if not attempts:
        return None, key, None
    latest = attempts[-1]
    latest_key = attempt_key(request, len(attempts))
    if latest['sheet_wrapper_request'] == request:
        if (reviewed_successor is not None and reviewed_single_assignment(latest)
                and latest.get('status') == 'PAUSED_TEST_FAILURE'
                and latest.get('stop_requested') is False
                and not latest.get('inference_session_open')
                and latest.get('mode') == 'develop' and latest.get('workflow_version') == 2
                and latest.get('authorization_version') == 1
                and latest.get('isolated_workspace') is True
                and not latest.get('campaign_id') and not latest.get('continuation_authorization_id')
                and not active_lease(db, latest)
                and reviewed_successor(db, latest, request)):
            return None, key, latest
        return latest, latest_key, None
    for index in range(len(attempts) - 2, -1, -1):
        if attempts[index]['sheet_wrapper_request'] == request:
            return attempts[index], attempt_key(request, index + 1), None
    # A cycle advance is not a new source/failure identity. It can change
    # only through independently verified handoff, not by rewriting old
    # task ownership or interpreting no-progress history as a lifetime cap.
    if (epoch_successor is not None and not latest.get('stop_requested')
            and not latest.get('inference_session_open') and not active_lease(db, latest)
            and epoch_successor(db, latest, request)):
        return None, key, latest
    return latest, latest_key, None


def attempt_feedback(db, task):
    """Supply checkpoint and exact receipt references without copying an old candidate."""
    data = {'task_id': task['id'], 'status': task['status'], 'reason': task['reason'][:500],
            'checkpoint': {k: str((task.get('checkpoint') or {}).get(k, ''))[:700]
                           for k in ('summary', 'next_action')}, 'receipts': []}
    if task.get('status') == 'PAUSED_BLOCKED':
        public_receipts = planned_public_edit(db, task)
        if public_receipts:
            data['public_source_receipt_ids'] = public_receipts
    observation = closed_validation_observation(db, task)
    if observation:
        data['prior_validation_observation'] = observation
    for receipt_id, name, args, raw in db.execute("""SELECT id,name,arguments,result FROM receipts
        WHERE task=? AND name IN ('code_test','acceptance_test','code_edit','code_create','code_diff')
        AND result IS NOT NULL ORDER BY id DESC LIMIT 8""", (task['id'],)):
        result = json.loads(raw)
        detail = result.get('result') or {}
        if not isinstance(detail, dict):
            continue
        row = {'id': receipt_id, 'tool': name, 'ok': result.get('ok')}
        if name in ('code_test', 'acceptance_test'):
            row.update(exit_code=detail.get('exit_code'), output=str(detail.get('output', ''))[-900:])
        elif name in ('code_edit', 'code_create'):
            row.update(path=json.loads(args).get('path'), error=str(result.get('error') or '')[:240])
        elif name == 'code_diff':
            row.update(candidate_manifest=result.get('source_manifest_sha256'))
        data['receipts'].append(row)
    return data
