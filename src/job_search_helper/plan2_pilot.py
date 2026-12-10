"""One armed normal-run pilot, using the existing review claim and writer."""

from contextlib import closing, contextmanager
import json
import re
import sqlite3
import uuid

from .plan2_pilot_exchange import PilotExchange
from .plan2_pilot_selection import confirmed_candidates
from .review_controls import refresh_sheet_controls
from .review_publication import publish_reviews
from .review_queue import _complete_description
from .review_runtime import Runtime, assessment_signature, atomic_json
from .review_writeback import sync_pending


PILOT_FILE = 'plan2-one-job.json'
PILOT_LEASE = 24 * 60 * 60
ADVANCES = {1: 'RESCUE', 2: 'ESCALATE'}
TERMINAL = {'Published', 'Superseded', 'No eligible job', 'Handoff held'}


@contextmanager
def _pilot(directory):
    path = directory / PILOT_FILE
    if not path.is_file():
        yield None, None
        return
    from .cli import writer_lock
    with writer_lock(directory / 'plan2-one-job.lock', timeout=0):
        if path.is_symlink() or path.stat().st_mode & 0o077:
            raise ValueError('Pilot state must be a private regular file')
        value = json.loads(path.read_text(encoding='utf-8'))
        if (value.get('schema') != 1 or not isinstance(value.get('exchange_id'), str)
                or not re.fullmatch(r'[A-Za-z0-9_-]{10,}', value['exchange_id'])):
            raise ValueError('Pilot state does not match the one-job contract')
        yield path, value


def _exchange(remote, state):
    return PilotExchange(remote.service, state['exchange_id'], remote.spreadsheet_id)


def _batch(state):
    return f"PLAN2-{state['nonce']}-P{state['pass']}"


def _ready(exchange, state, path, runtime):
    item = state['claim']
    evidence = {
        field: item[field] for field in ('job_description', 'evidence_packet', 'location') if item.get(field)
    }
    evidence['delivery_status_for_result'] = f'Awaiting Collector host [{_batch(state)}]'
    if state['pass'] == 1:
        exchange.offer(_batch(state), state['nonce'], 1, item['job_title'], evidence)
    else:
        exchange.verify_handoff(_batch(state), state['nonce'], state['pass'])
        _release_upstream(runtime, state)
    state['phase'] = 'offered'
    atomic_json(path, state)


def _reserve(runtime, local, state, path, key, source):
    if 'run_id' not in state:
        state.update(run_id=runtime.start(state['pass'], pilot=True)['run_id'], job_key=key,
                     source_hash=source, phase='reserving')
        atomic_json(path, state)
    offered = runtime.next(state['pass'], state['run_id'], 1, repo=local,
                           pilot_identity=(key, source))['items']
    if not offered:
        return False
    item, = offered
    evidence = runtime.hydrate(key, source, repo=local)
    item['job_description'] = evidence.get('job_description', '')
    item['evidence_source'] = evidence.get('evidence_source')
    item['evidence_locator'] = evidence.get('evidence_locator')
    if state['pass'] in (1, 3):
        matches = local.matches('Job History', {'Job Key': key, 'Source Hash': source})
        if len(matches) == 1:
            item['location'] = matches[0][1].get('Location', '')
    state.update(claim=item, phase='reserved')
    atomic_json(path, state)
    return True


def bind_normal_cycle(directory, cycle_id):
    with _pilot(directory) as (path, state):
        if (state is not None and state['phase'] == 'armed'
                and 'scoped_request' not in state and 'cycle_id' not in state):
            state.update(cycle_id=cycle_id, nonce=uuid.uuid4().hex)
            state['pass'] = 1
            atomic_json(path, state)


def start_scoped(database, company, *, refresh_queue):
    """Start one explicitly named Company through native scoped admission."""
    from . import cli
    from .company_events import current_company_source_revision
    from .engine import State
    from .ordinary_scoped_reservation import read_reservation
    from .ordinary_wrapper_scan import run
    from .runner import _scraper_admission
    from .sheet_profile import profile_schemas

    directory = database.parent
    with _pilot(directory) as (path, state):
        if (state is None or state['phase'] not in {'armed', 'selecting', 'reserving', 'reserved'}
                or ('cycle_id' in state and 'scoped_request' not in state)):
            raise ValueError('An unstarted one-job pilot is required for scoped startup.')
        if state.get('scoped_company', company) != company:
            raise ValueError('The pilot is already pinned to a different Company.')
        if 'scoped_request' not in state:
            with closing(cli.get_repository(write=False, interactive=False)) as local:
                revision = current_company_source_revision(local, company)
            if not revision:
                raise ValueError('The selected Company has no current source revision.')
            nonce = uuid.uuid4().hex
            state.update(scoped_company=company, scoped_revision=revision,
                         scoped_request='plan2-' + nonce, nonce=nonce)
            atomic_json(path, state)
        request, revision = state['scoped_request'], state['scoped_revision']
    receipt = read_reservation(directory, request)
    if receipt is None or receipt['state'] != 'SETTLED':
        run(company, revision, request, preserve_pending_intake=True)
        receipt = read_reservation(directory, request)
    else:
        with _scraper_admission(database, require_inherited=True):
            receipt = read_reservation(directory, request)
    if (not receipt or receipt['state'] != 'SETTLED'
            or receipt['binding']['company_id'] != company):
        raise ValueError('The scoped scan has no exact settled reservation.')
    cycle_id = receipt['result']['cycle_id']
    with closing(State(database, readonly=True)) as history:
        cycle = history.cycle(cycle_id)
        if (not cycle or set(cycle['companies']) != {company}
                or cycle['status'] not in {'Complete', 'Complete with exceptions'}
                or cycle['start_request_id'] != 'ordinary-scoped:' + request
                or cycle['request_fingerprint'] != receipt['fingerprint']):
            raise ValueError('The saved cycle differs from the pilot’s settled Company.')
    with (cli.writer_lock(directory / 'scraper.lock'),
          closing(cli.get_repository(write=True, interactive=False)) as local):
        remote = cli.get_remote_repository(write=True, interactive=False,
            schemas=profile_schemas(local.get_meta('sheets_profile')), evidence_archives=False)
        refresh_queue(local, database)
        return _finish_scoped(directory, local, remote, request, company, cycle_id)


def _finish_scoped(directory, local, remote, request, company, cycle_id):
    from .exact_cycle_planner import _digest
    from .exact_local_plan import _final_identity
    from .ordinary_partial_publication import selected_rows
    from .publication_receipts import record_fingerprints

    inventory = directory / 'inventories.sqlite3'
    with closing(sqlite3.connect(inventory.as_uri() + '?mode=ro', uri=True)) as db:
        publication = db.execute(
            "SELECT successor,evidence,observed,plan FROM ordinary_partial_publications "
            "WHERE cycle=? AND company=? AND state='VERIFIED'", (cycle_id, company),
        ).fetchone()
    if not publication or not publication[2]:
        raise ValueError('The company does not yet have a verified publication.')
    evidence = json.loads(publication[1])
    if (_digest(evidence) != publication[0] or _digest(evidence['records']) != publication[2]
            or evidence['request_id'] != 'ordinary-scoped:' + request
            or evidence['destination'] != _digest(local.spreadsheet_id)):
        raise ValueError('The scoped workbook proof did not match this pilot.')
    ops = [op for op in evidence['projection'] if op['tab'] == 'Job History']
    local_sources = {
        tuple(sorted(_final_identity(op).items())): op['values'].get('Source Hash')
        for op in json.loads(publication[3])['operations'] if op['tab'] == 'Job History'
    }
    live = selected_rows(remote, ops) if ops else {}
    with _pilot(directory) as (path, state):
        if not state or state.get('scoped_request') != request:
            raise ValueError('The pilot scope changed after publication.')
        if state['phase'] in TERMINAL | {'offered'}:
            return {'phase': state['phase'], 'cycle_id': cycle_id}
        state.update(cycle_id=cycle_id, **{'pass': 1})
        if state['phase'] == 'armed':
            state['phase'] = 'selecting'
        atomic_json(path, state)
        with closing(Runtime(directory / 'review-queue', lease_seconds=PILOT_LEASE)) as runtime:
            refresh_sheet_controls(runtime, local=local, remote=remote)
            if state['phase'] == 'selecting':
                for op in ops:
                    identity = _final_identity(op)
                    matches = local.matches('Job History', identity)
                    current = live.get(('Job History', tuple(sorted(identity.items()))), {})
                    if len(matches) != 1:
                        continue
                    _, row = matches[0]
                    key, source = row.get('Job Key'), row.get('Source Hash')
                    if (not key or not source or source != local_sources.get(tuple(sorted(identity.items())))
                            or not current
                            or any(record.get('Added to Opportunities?') != 'Pending'
                                   or record.get('Review Status') != 'Needs Review'
                                   or record.get('Job Status') == 'Closed' for record in (row, current))):
                        continue
                    observed = record_fingerprints([op], {'Job History': [current]}, include_guard_only=True)
                    if any(evidence['records'].get(label) != value for label, value in observed.items()):
                        continue
                    if _reserve(runtime, local, state, path, key, source):
                        break
                    runtime.pause(1, state.pop('run_id'))
                    state['phase'] = 'selecting'
                    atomic_json(path, state)
            elif state['phase'] == 'reserving':
                if not _reserve(runtime, local, state, path, state['job_key'], state['source_hash']):
                    runtime.pause(1, state.pop('run_id'))
                    state['phase'] = 'selecting'
            if state['phase'] == 'reserved':
                _ready(_exchange(remote, state), state, path, runtime)
            else:
                state['phase'] = 'No eligible job'
                atomic_json(path, state)
        return {'phase': state['phase'], 'cycle_id': cycle_id}


def finish_normal_cycle(directory, cycle_id, local, remote_factory):
    """Offer one acknowledged Pending arrival after the native final sync."""
    with _pilot(directory) as (path, state):
        if state is None or state['phase'] in TERMINAL:
            return
        if state['phase'] in {'armed', 'selecting', 'reserving', 'reserved'}:
            if state.get('cycle_id') != cycle_id or state.get('pass') != 1:
                return
            from .pending_scan_receipts import covered
            if not covered(local.db, cycle_id) or not local.db.execute(
                "SELECT 1 FROM pending_scan_coverage WHERE cycle_id=? AND sealed_at IS NOT NULL",
                (cycle_id,),
            ).fetchone():
                return
            remote = remote_factory()
            remote = getattr(remote, 'main', remote)
            exchange = _exchange(remote, state)
            with closing(Runtime(directory / 'review-queue', lease_seconds=PILOT_LEASE)) as runtime:
                refresh_sheet_controls(runtime, local=local, remote=remote)
                if state['phase'] == 'armed':
                    state['phase'] = 'selecting'
                    atomic_json(path, state)
                if state['phase'] == 'reserving':
                    if not _reserve(runtime, local, state, path, state['job_key'], state['source_hash']):
                        state['phase'] = 'No eligible job'
                        atomic_json(path, state)
                        return
                elif state['phase'] == 'selecting':
                    for key, source in confirmed_candidates(local, cycle_id):
                        if _reserve(runtime, local, state, path, key, source):
                            break
                        runtime.pause(1, state.pop('run_id'))
                        state['phase'] = 'selecting'
                        atomic_json(path, state)
                    else:
                        state['phase'] = 'No eligible job'
                        atomic_json(path, state)
                        return
                _ready(exchange, state, path, runtime)


def _answer(state, row):
    stage = state['pass']
    item = state['claim']
    data = {key: item[key] for key in ('job_key', 'source_hash', 'claim_token', 'input_version')}
    decision, reason, evidence = row[3:6]
    if not isinstance(reason, str) or not reason.strip() or len(reason) > 3000:
        raise ValueError('Pilot result requires a specific bounded reason')
    data['reason'] = reason
    if stage == 1:
        data['decision'] = decision
    elif stage == 2:
        data.update(triage_decision=decision,
                    description_complete=_complete_description(item.get('job_description') or ''),
                    evidence_source=item.get('evidence_source') or 'Collector host saved job',
                    evidence_locator=item.get('evidence_locator') or item['job_key'])
        if decision == 'ESCALATE':
            data['evidence_packet'] = json.loads(evidence)
    elif decision.startswith('Accept (') and decision.endswith(' Fit)'):
        support = json.loads(evidence)
        location = support.get('location_check')
        if (not isinstance(location, dict) or location.get('status') != 'verified_us'
                or location.get('source_value') != item.get('location')
                or not location.get('evidence')):
            raise ValueError('Acceptance requires verified U.S. location evidence for the job')
        data.update(decision='Accept', fit_level=decision[8:-5], location_check=location,
                    policy_conflicts=support.get('policy_conflicts', []))
    else:
        data.update(decision=decision, fit_level=None)
    Runtime.validate_result(stage, data)
    return data


def reconcile(directory, local, remote):
    """Reconcile this exact pilot at ordinary sync checkpoints."""
    # A normal cycle may have been sealed before a transient offer failed.
    # Recover only the already-bound cycle, never take another cycle's job.
    with _pilot(directory) as (_, initial):
        retry_cycle = (initial.get('cycle_id') if initial and initial.get('pass') == 1
                       and 'scoped_request' not in initial
                       and initial['phase'] in {'armed', 'selecting', 'reserving'} else None)
    if retry_cycle:
        finish_normal_cycle(directory, retry_cycle, local, lambda: remote)
        return
    with _pilot(directory) as (path, state):
        if state is None or state['phase'] in TERMINAL | {'armed', 'selecting'}:
            return
        remote = getattr(remote, 'main', remote)
        exchange = _exchange(remote, state)
        with closing(Runtime(directory / 'review-queue', lease_seconds=PILOT_LEASE)) as runtime:
            refresh_sheet_controls(runtime, local=local, remote=remote)
            if state['phase'] in {'next pass', 'reserving'}:
                if state['phase'] == 'reserving' and state['pass'] == 1:
                    return
                if _reserve(runtime, local, state, path, state['job_key'], state['source_hash']):
                    _ready(exchange, state, path, runtime)
                else:
                    runtime.pause(state['pass'], state['run_id'])
                    _release_upstream(runtime, state)
                    state['phase'] = 'Handoff held'
                    atomic_json(path, state)
                return
            if state['phase'] == 'reserved':
                _ready(exchange, state, path, runtime)
                return
            batch, item, stage = _batch(state), state['nonce'], state['pass']
            found = exchange.result(batch, item, stage)
            if not found:
                return
            _, row = found
            if state['phase'] == 'offered':
                if len(row) != 7 or row[6] != f'Awaiting Collector host [{batch}]':
                    raise ValueError('Result is missing its exact pilot delivery token')
                answer = _answer(state, row)
                state.update(phase='committing', answer=answer)
                atomic_json(path, state)
            if state['phase'] != 'committing':
                raise ValueError('Unrecognized pilot phase')
            answer = state['answer']
            if _answer(state, row) != answer:
                raise ValueError('Pilot result changed after it was accepted for processing')
            stored = runtime.db.execute(
                'SELECT payload FROM decisions WHERE stage=? AND job_key=? AND source_hash=?',
                (stage, state['job_key'], state['source_hash']),
            ).fetchone()
            if stored:
                prior = json.loads(stored['payload'])
                same = (prior.get('run_id') == state['run_id']
                        and assessment_signature(prior) == assessment_signature(answer))
                saved = {'saved': 0, 'reused': int(same)}
            else:
                try:
                    saved = runtime.submit(stage, state['run_id'], [answer])
                except RuntimeError as exc:
                    known = ('Stale/unowned claim or changed input', 'Run not owned or lease expired')
                    if not any(reason in str(exc) for reason in known):
                        raise
                    saved = {'saved': 0, 'reused': 0}
            if not (saved['saved'] or saved['reused']):
                exchange.receipt(batch, item, stage, 'Superseded')
                state['phase'] = 'Superseded'
            elif stage in ADVANCES and row[3] == ADVANCES[stage]:
                exchange.receipt(batch, item, stage, 'Accepted')
                state['prior_run_id'] = state['run_id']
                state.update(phase='next pass')
                state['pass'] += 1
                for key in ('run_id', 'claim', 'answer'):
                    state.pop(key, None)
            else:
                if not _published(runtime, stage, state):
                    exact = {(state['job_key'], state['source_hash'])}
                    # Re-open only the pilot's own already-saved delivery,
                    # never use this to renew an expired claim for assessment.
                    runtime.start(stage, state['run_id'])
                    sync_pending(runtime, stage, state['run_id'], repo=local,
                                 lock_path=directory / 'review-writeback.lock', identities=exact)
                    publish_reviews(runtime, stage, state['run_id'], local=local, remote=remote,
                                    lock_path=directory / 'writer.lock', identities=exact)
                    if not _published(runtime, stage, state):
                        return
                exchange.receipt(batch, item, stage, 'Published')
                _close_owned(runtime, stage, state['run_id'])
                state['phase'] = 'Published'
            atomic_json(path, state)


def _close_owned(runtime, stage, run_id):
    info = runtime.run_status(stage, run_id)
    if info['state'] == 'active' and info['lease_until'] > runtime.clock():
        runtime.pause(stage, run_id)


def _release_upstream(runtime, state):
    prior = state.pop('prior_run_id', None)
    if prior:
        _close_owned(runtime, state['pass'] - 1, prior)


def _published(runtime, stage, state):
    receipt = runtime.db.execute(
        'SELECT state FROM review_publications WHERE stage=? AND job_key=? AND source_hash=?',
        (stage, state['job_key'], state['source_hash']),
    ).fetchone()
    return bool(receipt and receipt['state'] in {'Written', 'Acknowledged'})
