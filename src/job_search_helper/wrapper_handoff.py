"""Bind a Companies review marker to one freshly observed ordinary provider failure."""

import hashlib
import json
import re

from .ats import _OUTCOME_FAILURE_CODES, validate_outcome_failure
from .company_events import source_revision


CYCLE_ID = re.compile(r'CYC-[0-9A-F]{12}')
SCOPED_WRAPPER_PREFIX = 'ordinary-wrapper:'
SCOPED_WRAPPER_REQUEST_ID = re.compile(SCOPED_WRAPPER_PREFIX + r'[A-Za-z0-9][A-Za-z0-9._-]{0,80}')
WRAPPER_CATEGORIES = frozenset({'adapter_regression', 'pagination_regression', 'full_description_regression'})
_REQUEST_FIELDS = {'company_id', 'cycle_id', 'source_revision', 'category', 'evidence_code', 'failure_fingerprint'}
_COMPANY_ID = re.compile(r'COMP-[0-9]{4,}')
_TASK_ID = re.compile(r'WRAP-[a-f0-9]{10}')
_SHA256 = re.compile(r'[a-f0-9]{64}')
_SOURCE_PATH = re.compile(r'src/job_search_helper/[A-Za-z_][A-Za-z0-9_]*\.py')
_TEST_PATH = re.compile(r'tests/(?:[A-Za-z0-9_]+/)*test_[A-Za-z0-9_]+\.py')
_OTHER_WORK = ('company_event', 'repair_retry', 'temporary_retry',
               'recovery_pause', 'retained_work_exception', 'selected_retry_reservation_sha256')
_VICOR_SUCCESSOR_FAILURE = {
    'company_id': 'COMP-75431',
    'source_revision': '0000000000000000000000000000000000000000000000000000000000000000',
    'category': 'adapter_regression',
    'evidence_code': 'unhandled_public_job_links',
    'failure_fingerprint': '0000000000000000000000000000000000000000000000000000000000000000',
}
_VICOR_TESTS = ['tests/test_ats.py', 'tests/test_successfactors.py', 'tests/test_vicor_ordinary.py']
_VICOR_UNDEFINED_SOURCE = (
    "NameError: name 'ats_source' is not defined",
    'FAILED tests/test_vicor_ordinary.py::test_vicor_normal_dispatch_retrieves_every_public_description',
    'FAILED tests/test_vicor_ordinary.py::test_vicor_dispatch_leaves_alternate_ats_untouched',
)
_NO_PROGRESS_BLOCK_REASON = ('Worker blocked: Repeated actions added no source coverage or changes.; '
                             'next: Inspect the saved work plan and missing evidence.')


def allows_scoped_wrapper_successor(prior, request):
    """Recognize the settled Vicor draft failure eligible for one fresh successor."""
    if not isinstance(prior, dict) or not isinstance(request, dict):
        return False
    for facts in (prior.get('sheet_wrapper_request'), request):
        if (not isinstance(facts, dict) or set(facts) != {*_VICOR_SUCCESSOR_FAILURE, 'cycle_id'}
                or not isinstance(facts['cycle_id'], str) or not CYCLE_ID.fullmatch(facts['cycle_id'])
                or any(facts[field] != value for field, value in _VICOR_SUCCESSOR_FAILURE.items())):
            return False
    if (prior['sheet_wrapper_request']['cycle_id'] == request['cycle_id']
            or prior.get('mode') != 'develop' or prior.get('phase') != 'implement'
            or prior.get('status') != 'PAUSED_BLOCKED' or prior.get('reason') != _NO_PROGRESS_BLOCK_REASON
            or prior.get('stop_requested') is not False or prior.get('inference_session_open') is not False
            or prior.get('tests') != _VICOR_TESTS):
        return False
    scope = prior.get('edit_scope')
    if (not isinstance(scope, dict) or type(scope.get('version')) is not int or scope['version'] != 1
            or scope.get('paths') != ['src/job_search_helper/ats.py'] or scope.get('history') != []):
        return False
    corrections = prior.get('sheet_verification_corrections')
    if not isinstance(corrections, list) or len(corrections) != 1 or not isinstance(corrections[0], dict):
        return False
    correction = corrections[0]
    manifest = correction.get('candidate_manifest_sha256')
    diff_receipt = correction.get('diff_receipt_id')
    results = correction.get('results')
    if (type(correction.get('round')) is not int or correction['round'] != 1
            or correction.get('tests') != _VICOR_TESTS
            or not isinstance(manifest, str) or not re.fullmatch(r'[0-9a-f]{64}', manifest)
            or type(diff_receipt) is not int or diff_receipt <= 0
            or not isinstance(results, list) or len(results) != 2):
        return False
    receipt_ids = []
    for runner, result in zip(('code_test', 'acceptance_test'), results):
        if not isinstance(result, dict):
            return False
        receipt = result.get('receipt_id')
        output = result.get('output')
        if (result.get('runner') != runner or type(result.get('exit_code')) is not int or result['exit_code'] != 1
                or type(receipt) is not int or receipt <= 0 or not isinstance(output, str)
                or not all(evidence in output for evidence in _VICOR_UNDEFINED_SOURCE)
                or not re.search(r'(?m)^src/job_search_helper/ats\.py:\d+: NameError$', output)):
            return False
        receipt_ids.append(receipt)
    return receipt_ids[0] < receipt_ids[1] < diff_receipt


def _identity(value, pattern):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _ordinary_failure_request(request):
    return (isinstance(request, dict) and set(request) == _REQUEST_FIELDS
            and _identity(request['company_id'], _COMPANY_ID) and _identity(request['cycle_id'], CYCLE_ID)
            and _identity(request['source_revision'], _SHA256) and _identity(request['failure_fingerprint'], _SHA256)
            and isinstance(request['category'], str) and request['category'] in WRAPPER_CATEGORIES
            and isinstance(request['evidence_code'], str)
            and request['evidence_code'] in _OUTCOME_FAILURE_CODES[request['category']])


def _assigned_failure(output, tests):
    if not isinstance(output, str):
        return ()
    nodes = set(re.findall(r'^FAILED (?:\./)?(.+?)(?: - .*)?$', output, re.MULTILINE))
    return tuple(sorted(nodes)) if all('::' in item and item.split('::', 1)[0] in tests for item in nodes) else ()


def _saved_wrapper_correction(prior):
    workflow = prior.get('workflow')
    corrections = prior.get('sheet_verification_corrections')
    if (not isinstance(corrections, list) or not 1 <= len(corrections) <= 2 or not isinstance(workflow, dict)
            or type(workflow.get('verification_correction_round')) is not int
            or workflow['verification_correction_round'] != len(corrections)):
        return None
    previous_diff = 0
    for number, correction in enumerate(corrections, 1):
        if (not isinstance(correction, dict) or correction.get('public_defect')
                or type(correction.get('round')) is not int or correction['round'] != number
                or correction.get('tests') != prior['tests']
                or not _identity(correction.get('candidate_manifest_sha256'), _SHA256)
                or type(correction.get('diff_receipt_id')) is not int):
            return None
        results = correction.get('results')
        if not isinstance(results, list) or len(results) != 2:
            return None
        signatures = []
        for runner, result in zip(('code_test', 'acceptance_test'), results):
            if (not isinstance(result, dict) or result.get('runner') != runner
                    or type(result.get('receipt_id')) is not int or not previous_diff < result['receipt_id']
                    or type(result.get('exit_code')) is not int or result['exit_code'] != 1):
                return None
            signatures.append(_assigned_failure(result.get('output'), prior['tests']))
            previous_diff = result['receipt_id']
        if not signatures[0] or signatures[0] != signatures[1] or previous_diff >= correction['diff_receipt_id']:
            return None
        previous_diff = correction['diff_receipt_id']
    return corrections[-1]


def allows_ordinary_wrapper_successor(prior, request):
    """Recognize an unpromoted ordinary draft with a verified correction and a fresh matching failure."""
    if not isinstance(prior, dict) or not _ordinary_failure_request(request):
        return False
    old = prior.get('sheet_wrapper_request')
    if (not _ordinary_failure_request(old) or old['cycle_id'] == request['cycle_id']
            or any(old[field] != request[field] for field in _REQUEST_FIELDS - {'cycle_id'})
            or not _identity(prior.get('id'), _TASK_ID) or prior.get('ordinary_wrapper_predecessor') is not None
            or prior.get('mode') != 'develop' or prior.get('workflow_version') != 2
            or prior.get('isolated_workspace') is not True or prior.get('campaign_id') is not None
            or prior.get('campaign_disposition') is not None or prior.get('stop_requested') is not False
            or prior.get('inference_session_open') is not False):
        return False
    stopped = prior.get('status')
    if stopped == 'PAUSED_BLOCKED':
        if prior.get('phase') != 'implement' or prior.get('reason') != _NO_PROGRESS_BLOCK_REASON:
            return False
    elif stopped == 'PAUSED_NO_PROGRESS':
        if (prior.get('phase') != 'implement' or type(prior.get('no_progress')) is not int
                or prior['no_progress'] < 3 or prior.get('reason') != 'Worker checkpoint saved on Collector host.'):
            return False
    elif stopped == 'PAUSED_TEST_FAILURE':
        if (prior.get('phase') != 'verify' or prior.get('reason') !=
                'Verification still failed after two correction rounds; inspect the retained test receipts.'):
            return False
    else:
        return False
    tests = prior.get('tests')
    scope = prior.get('edit_scope')
    identity = prior.get('integration_identity')
    integration = prior.get('integration')
    if (not isinstance(tests, list) or not tests or not all(_identity(path, _TEST_PATH) for path in tests)
            or len(tests) != len(set(tests)) or not isinstance(scope, dict)
            or type(scope.get('version')) is not int or scope['version'] != 1 or scope.get('history') != []
            or not isinstance(identity, dict) or identity.get('company_id') != request['company_id']
            or identity.get('tests') != tests or not isinstance(integration, dict)
            or integration.get('work_order') != f"ordinary-wrapper/{request['category']}/{request['evidence_code']}"):
        return False
    targets = identity.get('source_targets')
    if not isinstance(targets, list) or not targets or not all(_identity(path, _SOURCE_PATH) for path in targets):
        return False
    paths = scope.get('paths')
    expected_paths = sorted(set(targets))
    generated_adapter = 'src/job_search_helper/company_' + request['company_id'].lower().replace('-', '_') + '.py'
    allowed_paths = [expected_paths]
    if request['category'] == 'adapter_regression':
        allowed_paths.append(sorted({*targets, generated_adapter}))
    if paths not in allowed_paths or scope.get('digest') != _digest(paths):
        return False
    correction = _saved_wrapper_correction(prior)
    return correction is not None and (stopped != 'PAUSED_TEST_FAILURE' or correction['round'] == 2)


def ordinary_wrapper_successor_receipts(db, prior):
    """Verify the latest correction against immutable coordinator receipts in the caller's snapshot."""
    task = prior['id']
    correction = prior['sheet_verification_corrections'][-1]
    saved_results = correction['results']
    ids = [row['receipt_id'] for row in saved_results] + [correction['diff_receipt_id']]
    if db.execute('SELECT 1 FROM receipts WHERE task=? AND result IS NULL LIMIT 1', (task,)).fetchone():
        return False
    if db.execute("SELECT 1 FROM inference_receipts WHERE task=? AND status IN ('DISPATCHING','UNCERTAIN') LIMIT 1",
                  (task,)).fetchone():
        return False
    rows = db.execute('SELECT phase,name,arguments,result FROM receipts WHERE task=? AND id IN (?,?,?) ORDER BY id',
                      (task, *ids)).fetchall()
    if [(row[0], row[1]) for row in rows] != [('verify', 'code_test'), ('verify', 'acceptance_test'),
                                            ('verify', 'code_diff')]:
        return False
    arguments = [json.loads(row[2]) for row in rows]
    if arguments != [{'paths': ' '.join(prior['tests'])}, {}, {}]:
        return False
    reports = [json.loads(row[3]) for row in rows]
    if not all(isinstance(report, dict) and report.get('ok') is True for report in reports):
        return False
    candidate, acceptance, diff = reports
    candidate_digest = correction['candidate_manifest_sha256']
    if (candidate.get('source_manifest_sha256') != candidate_digest or diff.get('source_manifest_sha256') != candidate_digest
            or candidate.get('source_unchanged_during_test') is not True
            or diff.get('source_unchanged_during_diff') is not True):
        return False
    for report, saved in zip(reports[:2], saved_results):
        result = report.get('result')
        if (not isinstance(result, dict) or result.get('timed_out') is not False
                or type(result.get('exit_code')) is not int or result['exit_code'] != saved['exit_code']
                or _assigned_failure(result.get('output'), prior['tests']) !=
                _assigned_failure(saved['output'], prior['tests'])):
            return False
    proof = acceptance['result']
    bundle = prior.get('acceptance_bundle')
    source = proof.get('source_manifest')
    baseline = (prior.get('assignment_baseline') or {}).get('manifest')
    scope = prior['edit_scope']
    if (not isinstance(bundle, dict) or bundle.get('tests') != prior['tests']
            or not isinstance(bundle.get('manifest'), dict) or bundle.get('digest') != _digest(bundle['manifest'])
            or proof.get('acceptance_bundle_digest') != bundle['digest']
            or proof.get('edit_scope_digest') != scope['digest'] or proof.get('edit_scope_version') != scope['version']
            or not isinstance(source, dict) or not source or proof.get('source_manifest_digest') != _digest(source)
            or not all(path.startswith('src/') and _identity(digest, _SHA256) for path, digest in source.items())
            or not isinstance(baseline, dict)):
        return False
    changed = {path for path in set(source) | {path for path in baseline if path.startswith('src/')}
               if source.get(path) != baseline.get(path)}
    if not changed.intersection(prior['integration_identity']['source_targets']) or changed - set(scope['paths']):
        return False
    reconstructed = {**{path: digest for path, digest in baseline.items() if not path.startswith('src/')}, **source}
    return hashlib.sha256(json.dumps(reconstructed, sort_keys=True).encode()).hexdigest() == candidate_digest


def wrapper_marker(cycle_id):
    if not isinstance(cycle_id, str) or not CYCLE_ID.fullmatch(cycle_id):
        raise ValueError('A wrapper review marker requires an exact cycle ID.')
    return f'Needs wrapper [{cycle_id}]'


def _digest(value):
    data = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(data.encode('utf-8')).hexdigest()


def has_scoped_wrapper_origin(cycle):
    operator = cycle.get('operator_request')
    return any(isinstance(value, str) and value.startswith(SCOPED_WRAPPER_PREFIX) for value in (
        cycle.get('start_request_id'), operator.get('request_id') if isinstance(operator, dict) else None,
    ))


def scoped_wrapper_origin(cycle):
    """Reconstruct the immutable request that admitted a one-company ordinary scrape."""
    from .scan_request import COMPANY_ONLY_MODE, _enqueued_at, _operator_request, request_fingerprint

    request_id = cycle.get('start_request_id')
    companies = cycle.get('companies')
    operator = cycle.get('operator_request')
    operator_id = (operator.get('request_id') if isinstance(operator, dict) else None)
    scoped_id = (SCOPED_WRAPPER_REQUEST_ID.fullmatch(request_id)
                 if isinstance(request_id, str) else None)
    operator_scope = (isinstance(request_id, str) and request_id.startswith('operator-company:')
                      and operator_id == request_id)
    if (not isinstance(request_id, str) or not (scoped_id or operator_scope)
            or not isinstance(companies, dict) or len(companies) != 1 or cycle.get('all') is not False
            or cycle.get('supersedes') or any(cycle.get(key) is not None for key in _OTHER_WORK)):
        return None
    cid, item = next(iter(companies.items()))
    revision = item.get('outcome_source_revision') if isinstance(item, dict) else None
    if not isinstance(revision, str) or not re.fullmatch(r'[0-9a-f]{64}', revision):
        return None
    enqueued_at = cycle.get('wrapper_enqueued_at') or \
                  cycle.get('intake_start_measurement', {}).get('enqueued_at')
    if isinstance(enqueued_at, str) and enqueued_at.endswith('+00:00'):
        enqueued_at = enqueued_at[:-6] + 'Z'
    request = {
        'mode': COMPANY_ONLY_MODE, 'request_id': request_id, 'source_revision': revision,
        'operator_request': operator,
        'enqueued_at': enqueued_at,
    }
    try:
        if _operator_request(request, [cid]) is None:
            return None
        _enqueued_at(request)
    except ValueError:
        return None
    if request_fingerprint(request, [cid]) != cycle.get('request_fingerprint'):
        return None
    return request['operator_request']


def _fresh_evidence(cycle, company, item, inventory):
    cid = company.get('Company ID')
    cycle_id = cycle.get('id')
    if (not isinstance(cycle_id, str) or not CYCLE_ID.fullmatch(cycle_id)
            or not cid or any(cycle.get(key) is not None for key in _OTHER_WORK)
            or inventory.get('inventory_status') not in {'partial', 'unsupported', 'failed'}
            or str(company.get('Company Status', '')).strip().casefold() != 'active'
            or company.get('Claimed By') or company.get('Claim Token')
            or inventory.get('requested_url') != company.get('Official Careers URL')
            or not inventory.get('fetched_at') or not inventory.get('source_url')):
        return None
    revision = source_revision(company)
    if cycle.get('operator_request') is not None or has_scoped_wrapper_origin(cycle):
        scoped = scoped_wrapper_origin(cycle)
        if scoped is None or scoped['company_id'] != cid or scoped['source_revision'] != revision:
            return None
    failure = validate_outcome_failure(item.get('outcome_failure'))
    if (item.get('outcome_source_revision') != revision or failure is None
            or failure['category'] not in WRAPPER_CATEGORIES):
        return None
    proof = failure.get('evidence', {})
    if ('company_id' in proof and proof['company_id'] != cid
            or 'source' in proof and proof['source'] != company.get('Official Careers URL')
            or 'board' in proof and proof['board'] != inventory['source_url']):
        return None
    failure_id = _digest([cid, revision, inventory['source_url'], failure['category'], failure['evidence_code']])
    facts = {'cycle_id': cycle_id, 'company_id': cid, 'source_revision': revision,
             'category': failure['category'], 'failure_fingerprint': failure_id, 'evidence_code': failure['evidence_code']}
    fingerprint = _digest([facts, failure, inventory['fetched_at'], inventory['inventory_status'],
                           inventory['requested_url'], inventory['source_url']])
    return facts, fingerprint


def capture_wrapper_observation(cycle, company, item, inventory):
    """Call only on a fresh worker handoff after its result reached the Inbox."""
    evidence = _fresh_evidence(cycle, company, item, inventory)
    if evidence is None:
        item.pop('wrapper_observation_sha256', None)
    else:
        item['wrapper_observation_sha256'] = evidence[1]
        if _ordinary_failure_request(evidence[0]):
            return evidence[0]


def _matched_observation(cycle, company, item, inventory):
    if not item.get('wrapper_observation_sha256'):
        return None
    evidence = _fresh_evidence(cycle, company, item, inventory)
    if evidence and evidence[1] == item['wrapper_observation_sha256']:
        return evidence[0]
    return None


def wrapper_next_action(cycle, company, item, inventory):
    if _matched_observation(cycle, company, item, inventory):
        return wrapper_marker(cycle['id'])
    return None


def wrapper_request_facts(cycle, company):
    """Verify the saved terminal Company item, including a fresh producer stamp."""
    cid = company.get('Company ID')
    item = cycle.get('companies', {}).get(cid)
    if (not isinstance(item, dict) or item.get('stage') not in {'partial', 'failed', 'unsupported'}
            or item.get('durable_inventory') is not True or item.get('locally_processed') is not True):
        return None
    return _matched_observation(cycle, company, item, item)
