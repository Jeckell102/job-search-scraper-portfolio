"""Account for saved ordinary partials and evidence-backed repair requests.

All writes use the caller's State database and transaction. These records
carry no scheduler or publication authority.
"""
from datetime import datetime
import hashlib
import json
import re

from .ats import validate_outcome_failure
from .company_events import source_revision
from .company_repair_checkpoint import project_saved_partial
from .company_repair_shadow import _frozen_company
from .ordinary_wrapper_queue import present
from .partial_wrapper_evidence import bind_checkpoint_evidence, bind_supplied_evidence, verified_defect
from .wrapper_handoff import CYCLE_ID, WRAPPER_CATEGORIES, scoped_wrapper_origin, wrapper_request_facts


_REASONS = {
    'existing_request': 'The scraper already recorded a repair request for this failure.',
    'verified_defect': 'A saved listing example shows which page-size check rejected the published range.',
    'inspect_details': 'Which pending links were attempted, and what prevented collection of a verified posting?',
    'inspect_listing': 'Where did listing discovery stop, and what evidence identifies the next listing page?',
    'inspect_coverage': 'Which part of the employer listing or job detail was incomplete?',
    'missing_source': 'The saved result lacks verified employer and source information.',
    'missing_checkpoint': 'The saved collection checkpoint is missing or does not verify.',
    'access': 'The saved source observation records an access restriction.',
    'transport': 'The saved source observation records a temporary connection failure.',
    'unconfirmed_request': 'The original repair request and its saved producer evidence could not be matched.',
    'unavailable': 'Current company controls could not be verified.',
    'claimed': 'Another owner has a claim on this company.',
    'manual_hold': 'The company is on manual hold.',
    'source_changed': 'The current employer, active status or configured source differs from the saved observation.',
    'later_cycle': 'The current company points to another scan. The saved issue needs current evidence.',
}
_HOLDS = set(_REASONS) - {'existing_request', 'verified_defect', 'inspect_details', 'inspect_listing', 'inspect_coverage'}
_SPECIAL = ('company_event', 'operator_request', 'repair_retry', 'temporary_retry',
            'recovery_pause', 'retained_work_exception', 'selected_retry_reservation_sha256')


def _digest(value):
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(encoded.encode()).hexdigest()


def install(db):
    db.execute("""CREATE TABLE IF NOT EXISTS partial_wrapper_cases(
        case_id TEXT PRIMARY KEY, company_id TEXT NOT NULL, company TEXT NOT NULL,
        source_revision TEXT NOT NULL, configured_source TEXT NOT NULL,
        status TEXT NOT NULL, reason_code TEXT NOT NULL, request_id TEXT, request TEXT)""")
    db.execute("""CREATE INDEX IF NOT EXISTS partial_wrapper_case_request
        ON partial_wrapper_cases(request_id)""")
    db.execute("""CREATE TABLE IF NOT EXISTS partial_wrapper_occurrences(
        cycle_id TEXT NOT NULL, company_id TEXT NOT NULL, case_id TEXT NOT NULL,
        observed_at TEXT NOT NULL, checkpoint_ref TEXT, evidence_id TEXT,
        producer_evidence TEXT, native_request TEXT, evidence_origin TEXT, PRIMARY KEY(cycle_id,company_id))""")
    db.execute("""CREATE INDEX IF NOT EXISTS partial_wrapper_occurrence_case
        ON partial_wrapper_occurrences(case_id)""")
    db.execute("""CREATE TABLE IF NOT EXISTS partial_wrapper_requests(
        request_id TEXT PRIMARY KEY, defect_key TEXT NOT NULL UNIQUE)""")


def is_ordinary_terminal(cycle):
    cycle_id, members = cycle.get('id'), cycle.get('companies')
    operator_origin = (cycle.get('operator_request') is not None
                       and scoped_wrapper_origin(cycle) is not None)
    if (not isinstance(cycle_id, str) or not CYCLE_ID.fullmatch(cycle_id)
            or cycle.get('status') not in {'Complete', 'Complete with exceptions'}
            or not isinstance(members, dict) or not members or not cycle.get('completed_at')
            or any(cycle.get(k) is not None for k in _SPECIAL if k != 'operator_request')
            or (cycle.get('operator_request') is not None and not operator_origin)
            or any(not isinstance(v, dict) or v.get('stage') not in
                   {'complete','partial','blocked','failed','unsupported','paused'} for v in members.values())):
        return False
    request = cycle.get('start_request_id')
    if not isinstance(request, str):
        return False
    if cycle.get('all') is True:
        return request.startswith('start-')
    return (cycle.get('all') is False and len(members) == 1
            and (re.fullmatch(r'ordinary-scoped:[A-Za-z0-9][A-Za-z0-9._-]{0,80}', request) is not None
                 or (request.startswith('operator-company:') and operator_origin)))


def _controls(company, name, revision, configured_source, row, cycles):
    if not isinstance(row, dict) or row.get('Company ID') != company:
        return 'unavailable'
    if (row.get('Company') != name or row.get('Official Careers URL') != configured_source
            or str(row.get('Company Status', '')).strip().casefold() != 'active'
            or source_revision(row) != revision):
        return 'source_changed'
    if any(row.get(key) for key in ('Claimed By', 'Claim Token', 'Claim Expires At')):
        return 'claimed'
    if str(row.get('Scan State', '')).strip().casefold() == 'blocked / manual review':
        return 'manual_hold'
    if row.get('Active Cycle ID') and row['Active Cycle ID'] not in cycles:
        return 'later_cycle'
    return None


def _company(rows, cid):
    return rows(cid) if callable(rows) else rows.get(cid)


def _symptom(item):
    # Save no raw text. Strip variable replay noise while keeping the failed
    # operation distinct (e.g. a missing listing total vs. a missing detail).
    text = str(item.get('reason') or '').casefold()
    text = re.sub(r'https?://[^\s]+', ' <url> ', text)
    text = re.sub(r'verified company source repair:\s*<url>\s*[.]?', '', text)
    text = re.sub(r'direct fetch returned (?:partial|unsupported|failed|blocked):\s*', '', text)
    text = re.sub(r'\bhttp\s+(\d{3})\b', lambda m: 'http_' + m[1], text)
    text = re.sub(r'\b[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\b|\b[0-9a-f]{16,}\b', '<id>', text)
    text = re.sub(r'\b\d+(?:[.,]\d+)*\b', '#', text)
    return ' '.join(text.split()).strip('. ')


def _case_identity(cid, item, native, failure):
    if native is not None:
        symptom = ['native', native['failure_fingerprint']]
    elif failure:
        symptom = [item.get('source_url'), failure['category'], failure['evidence_code']]
    else:
        symptom = [item.get('ats'), item.get('source_url'), _symptom(item)]
    return 'PWC-' + _digest([cid, item.get('company'), item.get('outcome_source_revision'), symptom])


def _disposition(frozen, ref, native, item, failure):
    if not frozen:
        return 'missing_source'
    if not ref or item.get('locally_processed') is not True:
        return 'missing_checkpoint'
    if native:
        return 'existing_request'
    if failure:
        if failure['category'] == 'access_denied':
            return 'access'
        if failure['category'] == 'temporary_transport':
            return 'transport'
        if failure['category'] in WRAPPER_CATEGORIES:
            return 'unconfirmed_request'
    # An explicit restriction or transport error is enough to hold work;
    # free-form text can never establish a coding request.
    message = str(item.get('reason') or '')
    if re.search(r'\b(?:http (?:401|403)|access (?:was )?denied|human verification|captcha)\b', message, re.I):
        return 'access'
    if re.search(r'\b(?:http 429|timed out|network/timeout failure|tls verification or connection failed)\b',
                 message, re.I):
        return 'transport'
    if item.get('browser_pending_urls'):
        return 'inspect_details'
    return 'inspect_listing' if item.get('browser_discovery_incomplete') else 'inspect_coverage'


def _status(reason):
    if reason in _HOLDS:
        return 'hold'
    return 'request' if reason in {'existing_request', 'verified_defect'} else 'investigation'


def _promote(db, case_id, evidence, cid, revision, ref):
    key = verified_defect(evidence, company_id=cid, source_revision=revision, checkpoint_ref=ref)
    if not key:
        return None
    request_id = 'PWR-' + key
    # Acquire the existing case first. A held, owned, or previously linked
    # investigation can never create another group or change its linkage.
    changed = db.execute("""UPDATE partial_wrapper_cases
        SET status='request', reason_code='verified_defect', request_id=?
        WHERE case_id=? AND status='investigation' AND request_id IS NULL""", (request_id, case_id))
    if changed.rowcount:
        db.execute("""INSERT INTO partial_wrapper_requests VALUES (?,?)
            ON CONFLICT(request_id) DO NOTHING""", (request_id, key))
    return request_id if changed.rowcount else None


def record_cycle(db, cycle, *, current_companies=None):
    """Record each terminal partial once in the transaction saving this native cycle."""
    if not is_ordinary_terminal(cycle):
        return 0
    count = 0
    for cid, item in cycle['companies'].items():
        if not isinstance(item, dict) or item.get('stage') != 'partial':
            continue
        previous = db.execute("""SELECT 1 FROM partial_wrapper_occurrences
            WHERE cycle_id=? AND company_id=?""", (cycle['id'], cid)).fetchone()
        if previous:
            continue
        try:
            frozen = _frozen_company(cid, item, {})
        except (TypeError, ValueError):
            frozen = None
        _, _, ref = project_saved_partial(cycle, cid, item)
        native = wrapper_request_facts(cycle, frozen) if frozen else None
        if native and not present(db, native, item.get('wrapper_observation_sha256')):
            native = None
        failure = validate_outcome_failure(item.get('outcome_failure'))
        case_id = _case_identity(cid, item, native, failure)
        reason = _disposition(frozen, ref, native, item, failure)
        revision = item.get('outcome_source_revision') or ''
        name = item.get('company') or ''
        source = item.get('requested_url') or ''
        control = 'unavailable' if current_companies is None else _controls(
            cid, name, revision, source, _company(current_companies, cid), {cycle['id']})
        # Preserve a hold actually observed at collection. A later active
        # cycle is a read-time freshness fact, not a permanent hold on a case.
        if control in {'claimed', 'manual_hold'} and reason not in _HOLDS and not native:
            reason = control
        native_id = None
        if native:
            native_id = 'NATIVE-' + _digest([cid, revision, native['failure_fingerprint']])
        native_json = json.dumps(native, sort_keys=True) if native else None
        db.execute("""INSERT INTO partial_wrapper_cases VALUES (?,?,?,?,?,?,?,?,?)
            ON CONFLICT(case_id) DO NOTHING""",
            (case_id, cid, name, revision, source, _status(reason), reason, native_id, native_json))
        evidence = bind_checkpoint_evidence(cycle, cid, item) if frozen and ref else None
        evidence_id = evidence['evidence_id'] if evidence else None
        if native:
            evidence_id = item['wrapper_observation_sha256']
        db.execute("""INSERT INTO partial_wrapper_occurrences VALUES (?,?,?,?,?,?,?,?,?)""",
                   (cycle['id'], cid, case_id, item.get('fetched_at') or cycle['completed_at'],
                    ref, evidence_id, json.dumps(evidence, sort_keys=True) if evidence else None, native_json, None))
        if reason in {'manual_hold', 'claimed'}:
            db.execute("""UPDATE partial_wrapper_cases SET status='hold',reason_code=?
                WHERE case_id=? AND status='investigation'""", (reason, case_id))
        if evidence and not control and reason not in _HOLDS:
            _promote(db, case_id, evidence, cid, revision, ref)
        count += 1
    return count


def supply_evidence(db, case_id, cycle_id, *, current_company, evidence_cycle_id=None):
    """Attach an authentic producer example to an existing investigation.

    A later saved observation may supply new evidence for the original
    occurrence. Preserve its independent origin and leave native cycles intact.
    """
    db.execute('SAVEPOINT supply_partial_wrapper_evidence')
    try:
        result = _supply_evidence(db, case_id, cycle_id, current_company, evidence_cycle_id or cycle_id)
    except BaseException:
        db.execute('ROLLBACK TO supply_partial_wrapper_evidence')
        raise
    finally:
        db.execute('RELEASE supply_partial_wrapper_evidence')
    return result


def _supply_evidence(db, case_id, cycle_id, current_company, evidence_cycle_id):
    """Promote using evidence sealed in this case's specified native occurrence.

    The caller supplies identifiers and current controls. We reread the
    actual saved cycle, verifying its checkpoint and the originating case.
    An arbitrary evidence dictionary or self-declared digest grants no authority.
    """
    row = db.execute("""SELECT c.company_id,c.company,c.source_revision,c.configured_source,
        c.status,c.request_id,o.checkpoint_ref,o.evidence_id,o.evidence_origin,s.data
        FROM partial_wrapper_cases c JOIN partial_wrapper_occurrences o USING(case_id)
        JOIN cycles s ON s.id=o.cycle_id WHERE c.case_id=? AND o.cycle_id=?""",
        (case_id, cycle_id)).fetchone()
    if not row:
        return None
    cid, name, revision, source, status, request_id, ref, evidence_id, origin_json, data = row
    if _controls(cid, name, revision, source, current_company, {evidence_cycle_id}):
        return None
    if status == 'request' and request_id and request_id.startswith('PWR-') and evidence_id:
        origin_cycle = json.loads(origin_json)['cycle_id'] if origin_json else cycle_id
        return request_id if evidence_cycle_id == origin_cycle else None
    if status != 'investigation' or request_id:
        return None
    cycle = json.loads(data)
    if cycle.get('id') != cycle_id or not is_ordinary_terminal(cycle):
        return None
    item = cycle['companies'].get(cid)
    if not item or item.get('stage') != 'partial':
        return None
    if evidence_cycle_id == cycle_id:
        evidence = bind_checkpoint_evidence(cycle, cid, item)
        if not evidence or evidence['evidence_id'] != evidence_id:
            return None
        return _promote(db, case_id, evidence, cid, revision, ref)

    saved = db.execute('SELECT data FROM cycles WHERE id=?', (evidence_cycle_id,)).fetchone()
    if saved is None or evidence_id is not None:
        return None
    donor = json.loads(saved[0])
    if not is_ordinary_terminal(donor) or donor.get('id') != evidence_cycle_id:
        return None
    observed = donor['companies'].get(cid)
    if (not isinstance(observed, dict) or observed.get('stage') != 'partial'
            or observed.get('locally_processed') is not True
            or _case_identity(cid, observed, None, validate_outcome_failure(observed.get('outcome_failure'))) != case_id):
        return None
    try:
        target_time = datetime.fromisoformat(item['fetched_at'].replace('Z', '+00:00'))
        donor_time = datetime.fromisoformat(observed['fetched_at'].replace('Z', '+00:00'))
        if target_time.tzinfo is None or donor_time.tzinfo is None or donor_time <= target_time:
            return None
    except (AttributeError, KeyError, TypeError, ValueError):
        return None
    original = bind_checkpoint_evidence(donor, cid, observed)
    if not original or original['source_revision'] != revision:
        return None
    evidence = bind_supplied_evidence(cycle, cid, item, original['sample'])
    if not evidence or evidence['checkpoint_ref'] != ref:
        return None
    linked = _promote(db, case_id, evidence, cid, revision, ref)
    if linked:
        origin = {'cycle_id': evidence_cycle_id, 'checkpoint_ref': original['checkpoint_ref'],
                  'evidence_id': original['evidence_id']}
        db.execute('''UPDATE partial_wrapper_occurrences SET evidence_id=?,producer_evidence=?,evidence_origin=?
            WHERE case_id=? AND cycle_id=?''',
            (evidence['evidence_id'], json.dumps(evidence, sort_keys=True), json.dumps(origin, sort_keys=True),
             case_id, cycle_id))
    return linked


def read_cases(db, *, cycle_id=None, company_id=None, request_id=None, current_companies=None):
    """Return selected cases with their complete occurrence and evidence history."""
    where, args = [], []
    if cycle_id is not None:
        where.append('c.case_id IN (SELECT case_id FROM partial_wrapper_occurrences WHERE cycle_id=?)')
        args.append(cycle_id)
    for column, value in (('company_id', company_id), ('request_id', request_id)):
        if value is not None:
            where.append('c.' + column + '=?')
            args.append(value)
    sql = """SELECT c.case_id,c.company_id,c.company,c.source_revision,c.configured_source,
        c.status,c.reason_code,c.request_id,c.request,
        o.cycle_id,o.observed_at,o.checkpoint_ref,o.evidence_id,o.producer_evidence,o.native_request,o.evidence_origin
        FROM partial_wrapper_cases c JOIN partial_wrapper_occurrences o USING(case_id)"""
    if where:
        sql += ' WHERE ' + ' AND '.join(where)
    cases = {}
    for (case_id, cid, name, revision, source, status, code, rid, request, cycle, stamp, ref,
         evidence_id, evidence, native, origin) in db.execute(sql + ' ORDER BY c.case_id,o.observed_at,o.cycle_id', args):
        if case_id not in cases:
            cases[case_id] = dict(case_id=case_id, company_id=cid, company=name, source_revision=revision,
                                  status=status, reason_code=code, reason=_REASONS[code], request_id=rid,
                                  request=json.loads(request) if request else None, configured_source=source,
                                  controls_checked=current_companies is not None, occurrences=[])
        cases[case_id]['occurrences'].append(dict(
            occurrence_id=f'{cycle}/{cid}', cycle_id=cycle, observed_at=stamp, checkpoint_ref=ref,
            evidence_id=evidence_id, evidence=json.loads(evidence) if evidence else None,
            evidence_origin=json.loads(origin) if origin else None,
            request=json.loads(native) if native else None))
    if current_companies is not None:
        for case in cases.values():
            code = _controls(case['company_id'], case['company'], case['source_revision'], case['configured_source'],
                             _company(current_companies, case['company_id']),
                             {o['cycle_id'] for o in case['occurrences']})
            if code and case['status'] != 'hold':
                case.update(status='hold', reason_code=code, reason=_REASONS[code])
    return list(cases.values())
