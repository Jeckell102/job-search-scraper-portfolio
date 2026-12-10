"""Read-only proof that an ordinary scan saved its complete local partial-result plan."""
import json
import re

from .company_events import canonical_company_fact, source_revision

from job_search_helper import publication_receipts
from job_search_helper.exact_cycle_planner import _digest
from job_search_helper.exact_cycle_receipt import derive_receipt
from job_search_helper.exact_legacy_migration import (
    _capture_full_snapshot, _legacy_shape, _reconcile_local_operations, _validate_operation_ownership,
)
from job_search_helper.exact_local_plan import _final_identity
from job_search_helper.wrapper_handoff import _matched_observation, wrapper_marker


def pending_marker_proof(repo, cycle, company, connection):
    return _pending_proof(repo, cycle, company, connection, complete=False)


def pending_complete_proof(repo, cycle, company, connection):
    return _pending_proof(repo, cycle, company, connection, complete=True)


def pending_untyped_partial_proof(repo, cycle, company, connection):
    return _pending_proof(repo, cycle, company, connection, complete=False, untyped_partial=True)


def pending_typed_unsupported_proof(repo, cycle, company, connection):
    return _pending_proof(repo, cycle, company, connection, complete=False, typed_unsupported=True)


def pending_typed_zero_partial_proof(repo, cycle, company, connection, *,
                                     state_connection, reservation_fingerprint):
    """Prove a reserved, typed partial with no collected jobs; never a zero inventory."""
    return _pending_proof(repo, cycle, company, connection, complete=False,
                          typed_zero_partial=True, state_connection=state_connection,
                          reservation_fingerprint=reservation_fingerprint)


def _pending_proof(repo, cycle, company, connection, *, complete, untyped_partial=False,
                   typed_unsupported=False, typed_zero_partial=False,
                   state_connection=None, reservation_fingerprint=None):
    cid = company['Company ID']
    cycle_id = cycle['id']
    item = cycle.get('companies', {}).get(cid, {})
    # A normal all-company scrape may still be processing its next company.
    # Every query, observation and receipt below is bound to this one item.
    if (cycle.get('status') != 'In Progress' or item.get('stage') != 'inventory'
            or item.get('locally_processed') is not True or item.get('durable_inventory') is not True
            or company.get('Active Cycle ID') != cycle_id
            or not (complete or untyped_partial) and company.get('Next Action') != wrapper_marker(cycle_id)):
        raise ValueError('No saved ordinary partial wrapper checkpoint.')
    inventory = connection.execute('SELECT payload,blocked FROM inventories WHERE cycle=? AND company=?',
                                   (cycle_id, cid)).fetchone()
    frozen = connection.execute('SELECT payload,cursor FROM sync_plans WHERE cycle=? AND company=?',
                                (cycle_id, cid)).fetchone()
    if not inventory or inventory[1] or not frozen:
        raise ValueError('A saved ordinary inventory and local publication plan are required.')
    payload, plan = json.loads(inventory[0]), json.loads(frozen[0])
    _legacy_shape(plan, payload, frozen[1])
    stage = 'complete' if complete else 'unsupported' if typed_unsupported else 'partial'
    if (payload.get('inventory_status') != stage or plan['final'].get('stage') != stage
            or frozen[1] != len(plan['operations'])):
        raise ValueError('Ordinary result has not finished local application.')
    if complete or untyped_partial:
        request_id = cycle.get('start_request_id') or ''
        fact = canonical_company_fact(company)
        revision = source_revision(company)
        if (not re.fullmatch(r'ordinary-scoped:[a-zA-Z0-9][a-zA-Z0-9._-]{0,80}',request_id)
                or cycle.get('all') is not False or list(cycle['companies']) != [cid] or cycle.get('supersedes')
                or any(cycle.get(k) is not None for k in ('operator_request','company_event','repair_retry',
                                                        'temporary_retry','recovery_pause','retained_work_exception'))
                or not fact['eligible'] or fact['company_status'] != 'active'
                or item.get('outcome_source_revision') != revision or item.get('outcome_source_fact') != fact
                or item.get('wrapper_observation_sha256') or str(company.get('Next Action','')).startswith('Needs wrapper [')
                or not isinstance(payload.get('jobs'),list)
                or item.get('inventory_status') != stage or plan['requested_url'] != payload.get('requested_url')
                or payload.get('requested_url') != company.get('Official Careers URL')
                or any(item.get(k) != payload.get(k) for k in ('source_url','ats','fetched_at','requested_url'))
                or plan['final'].get('outcome_source_revision') != revision):
            raise ValueError('Complete inventory is not bound to this ordinary single-company request.')
        if untyped_partial:
            from .ats import validate_outcome_failure
            if (not isinstance(cycle.get('request_fingerprint'), str)
                    or not re.fullmatch(r'[a-f0-9]{64}', cycle['request_fingerprint'])
                    or validate_outcome_failure(item.get('outcome_failure')) is not None):
                raise ValueError('Untyped partial must belong to the exact ordinary scoped reservation.')
        facts = dict(company_id=cid, source_revision=revision, inventory_status=stage,request_id=request_id)
        if untyped_partial:
            facts['untyped_scoped_partial'] = True
    else:
        facts = _matched_observation(cycle, company, item, payload)
        if (not facts or facts != _matched_observation(cycle, company, item, item)
                or (not (typed_unsupported or typed_zero_partial) and not payload.get('jobs'))):
            raise ValueError('Genuine saved ordinary wrapper observation required.')
        if typed_unsupported:
            # Only the exact reserved singleton typed unsupported result can
            # retain zero jobs. It is not an authoritative empty inventory.
            request_id = cycle.get('start_request_id') or ''
            if (payload.get('jobs') != [] or item.get('inventory_status') != 'unsupported'
                    or not re.fullmatch(r'ordinary-scoped:[a-zA-Z0-9][a-zA-Z0-9._-]{0,80}', request_id)
                    or cycle.get('all') is not False or list(cycle['companies']) != [cid]
                    or cycle.get('supersedes')
                    or not isinstance(cycle.get('request_fingerprint'), str)
                    or not re.fullmatch(r'[a-f0-9]{64}', cycle['request_fingerprint'])
                    or any(cycle.get(k) is not None for k in ('operator_request','company_event','repair_retry',
                                                            'temporary_retry','recovery_pause','retained_work_exception'))
                    or plan['final'].get('outcome_source_revision') != source_revision(company)
                    or any(op.get('tab') != 'Companies' for op in plan['operations'])):
                raise ValueError('Typed unsupported zero must be exact selected Company-only scope.')
            facts = {**facts, 'typed_scoped_unsupported': True}
        if typed_zero_partial:
            from .company_repair_checkpoint import ZERO_FIELD
            from .ordinary_wrapper_queue import present
            request_id = cycle.get('start_request_id') or ''
            fact = canonical_company_fact(company)
            revision = source_revision(company)
            if (payload.get('jobs') != [] or item.get('inventory_status') != 'partial'
                    or not re.fullmatch(r'ordinary-scoped:[a-zA-Z0-9][a-zA-Z0-9._-]{0,80}', request_id)
                    or cycle.get('all') is not False or list(cycle['companies']) != [cid]
                    or cycle.get('supersedes')
                    or not isinstance(reservation_fingerprint, str)
                    or not re.fullmatch(r'[a-f0-9]{64}', reservation_fingerprint)
                    or cycle.get('request_fingerprint') != reservation_fingerprint
                    or any(cycle.get(k) is not None for k in ('operator_request','company_event','repair_retry',
                       'temporary_retry','recovery_pause','retained_work_exception','selected_retry_reservation_sha256'))
                    or not fact['eligible'] or fact['company_status'] != 'active'
                    or item.get('outcome_source_fact') != fact
                    or facts['source_revision'] != revision
                    or plan['requested_url'] != payload.get('requested_url')
                    or any(item.get(k) != payload.get(k) for k in
                           ('source_url','ats','fetched_at','requested_url'))
                    or plan['final'].get('outcome_source_revision') != revision
                    or any(ZERO_FIELD in v or v.get('verified_zero') is not None
                           for v in (item, payload, plan['final']))
                    or len(plan['operations']) != 1
                    or plan['operations'][0].get('tab') != 'Companies'
                    or plan['operations'][0].get('identity') != {'Company ID':cid}
                    or state_connection is None
                    or not present(state_connection, facts, item['wrapper_observation_sha256'])):
                raise ValueError('Typed zero-job partial must be the exact indexed selected Company-only observation.')
            facts = {**facts, 'typed_scoped_zero_partial': True}
    if any(op['tab'] not in {'Companies','Job History','Job Evidence'} for op in plan['operations']):
        raise ValueError('Unexpected operation in retained ordinary partial plan.')
    rows, _ = _capture_full_snapshot(repo, plan['operations'])
    _validate_operation_ownership(cid, plan['operations'], rows)
    safe, conflicts = _reconcile_local_operations(plan['operations'], rows, repository=repo,
                                                  ordinary_scoped_complete=complete)
    for original, effective in zip(plan['operations'], safe):
        if original != effective:
            [(rid, row)] = repo.matches('Job History', _final_identity(original))
            pin = repo.db.execute("SELECT value FROM manual_choices WHERE tab='Job History' AND row_id=?", (rid,)).fetchone()
            if not pin or pin[0] != row.get('Added to Opportunities?'):
                raise ValueError('Differing review fields have no current manual-choice pin.')
    company_op, = [op for op in safe if op['tab'] == 'Companies']
    if company_op.get('values', {}).get('Next Action') != (company.get('Next Action') if complete or untyped_partial else wrapper_marker(cycle_id)):
        raise ValueError('Saved plan does not contain the producer repair marker.')
    details = derive_receipt(cycle, cid, payload, plan, cycle['started_at'], request_id=cycle.get('start_request_id') or cycle_id)
    receipt = publication_receipts.receipt(connection, details['binding'])
    expected_binding = {**details['binding'], 'source_revision_origin':'frozen_inventory'}
    if (not receipt or receipt['state'] != 'SYNC_PENDING' or receipt['acknowledgement_id']
            or expected_binding['source_revision'] != 'frozen-inventory:' + _digest(payload)
            or receipt['binding'] != expected_binding or receipt['schedule'] != details['schedule']
            or receipt['records'] != details['records']):
        raise ValueError('Saved ordinary publication receipt changed.')
    return facts, {'receipt_id': receipt['receipt_id'], 'plan_sha256': _digest(plan),
                   'inventory_sha256': _digest(payload), 'local_cursor': frozen[1],
                   'manual_protections': len(conflicts)}
