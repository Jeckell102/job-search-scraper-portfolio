"""Run regular web First Pass batches through the native review queue."""

from contextlib import closing
import json
import os
import re
import uuid

from .cli import writer_lock
from .plan2_pilot_exchange import PilotExchange
from .review_controls import refresh_sheet_controls
from .review_publication import publish_reviews
from .review_runtime import Runtime, atomic_json, live_refresh, reuse_first_pass_snapshot
from .review_writeback import sync_pending


EXCHANGE_ID = os.environ.get('JOB_SEARCH_REVIEW_EXCHANGE_ID', '')
BATCH_SIZE = 25
RUN_ID = re.compile(r'[0-9a-f]{32}\Z')
STATE_FILE = 'plan2-first-pass'


class WebExchange(PilotExchange):
    """Reuse bounded slots while leaving pilot and historical rows intact."""

    def _write(self, range_, values):
        self.sheet.values().update(
            spreadsheetId=self.id, range=range_, valueInputOption='RAW',
            body={'values': [[json.dumps(value)] if value is not None else [''] for value in values]},
        ).execute()

    def request(self):
        rows = self._values('Batches!H2')
        if not rows:
            return None
        request = json.loads(rows[0][0])
        if (not isinstance(request, dict) or set(request) != {'run'}
                or not isinstance(request['run'], str) or not RUN_ID.fullmatch(request['run'])):
            raise ValueError('First Pass start requires one web run ID.')
        return request['run']

    def show(self, status, items=()):
        values = [status, *items, *([None] * (BATCH_SIZE - len(items)))]
        self._write(f'Batches!H3:H{3 + BATCH_SIZE}', values)

    def answers(self, run, batch):
        rows = self._values(f'Results!H2:H{1 + BATCH_SIZE}')
        found = {}
        for row in rows:
            if not row:
                continue
            result = json.loads(row[0])
            if (result.get('run'), result.get('batch')) != (run, batch):
                continue
            item = result['item']
            if item in found:
                raise ValueError('Duplicate web First Pass result.')
            found[item] = (result['decision'], result['reason'])
        return found

    def receipt(self, status):
        self._write('Results!H1', [status])


def _native_status(runtime, state):
    return runtime.run_status(1, state['native_run'])


def _expired(runtime, state):
    current = _native_status(runtime, state)
    return current['state'] != 'active' or current['lease_until'] <= runtime.clock()


def _refresh_inputs(runtime, local, remote):
    controls = refresh_sheet_controls(runtime, local=local, remote=remote)
    if controls.get('reopened_jobs') or reuse_first_pass_snapshot(runtime.queue) is None:
        live_refresh(runtime.queue)


def _publish(runtime, directory, local, remote, state):
    identities = {(job['job_key'], job['source_hash']) for job in state['claims'].values()}
    owner = state['native_run']
    sync_pending(runtime, 1, owner, BATCH_SIZE, repo=local, identities=identities,
                 lock_path=directory / 'review-writeback.lock')
    publish_reviews(runtime, 1, owner, BATCH_SIZE, local=local, remote=remote,
                    lock_path=directory / 'writer.lock', identities=identities)
    statuses = {}
    for item, job in state['claims'].items():
        key = (job['job_key'], job['source_hash'])
        row = runtime.db.execute(
            "SELECT json_extract(payload,'$.decision'),json_extract(payload,'$.run_id'),"
            "json_extract(payload,'$.writeback_status') "
            "FROM decisions WHERE stage=1 AND job_key=? AND source_hash=?", key,
        ).fetchone()
        receipt = runtime.db.execute(
            'SELECT state FROM review_publications WHERE stage=1 AND job_key=? AND source_hash=?', key,
        ).fetchone()
        if not row or row[1] != owner:
            statuses[item] = 'Superseded'
        elif row[0] == 'RESCUE':
            statuses[item] = 'Accepted'
        elif receipt and receipt[0] in {'Written', 'Acknowledged'}:
            statuses[item] = 'Published'
        elif receipt and receipt[0] == 'Conflict':
            statuses[item] = 'Conflict'
        elif row[2] in {'Needs Staging', 'Superseded', 'Conflict'}:
            statuses[item] = row[2]
        else:
            statuses[item] = 'Pending'
    return statuses


def _submit(runtime, owner, assessments):
    try:
        runtime.submit(1, owner, assessments, verify_source=True)
    except RuntimeError as error:
        # Native submit is transactional. A lost claim can reject a batch
        # before any decision commits. Preserve the still-owned assessments.
        if 'Stale/unowned claim or changed input' not in str(error):
            raise
        for assessment in assessments:
            try:
                runtime.submit(1, owner, [assessment], verify_source=True)
            except RuntimeError as stale:
                if 'Stale/unowned claim or changed input' not in str(stale):
                    raise


def reconcile_first_pass(directory, local, remote):
    """Serve normal web starts at ordinary sync, with no pilot arming state."""
    storage = directory / STATE_FILE
    with writer_lock(directory / f'{STATE_FILE}.lock'):
        exchange = WebExchange(remote.service, EXCHANGE_ID, remote.spreadsheet_id)
        run = exchange.request()
        if run is None:
            return
        current = storage / 'active.json'
        path = storage / (run + '.json')
        active = json.loads(current.read_text()) if current.is_file() else None
        if active and active['run'] != run:
            previous = json.loads((storage / (active['run'] + '.json')).read_text())
            if previous['phase'] not in {'Finished', 'Expired'}:
                path = storage / (active['run'] + '.json')
                run = active['run']
        state = json.loads(path.read_text()) if path.is_file() else {'run': run, 'phase': 'Starting'}
        if state['phase'] in {'Finished', 'Expired'}:
            exchange.show({'run': run, 'state': state['phase']})
            return
        with closing(Runtime(directory / 'review-queue')) as runtime:
            if state['phase'] == 'Starting':
                _refresh_inputs(runtime, local, remote)
                state.update(native_run=runtime.start(1)['run_id'], phase='Next')
                atomic_json(path, state)
                atomic_json(current, {'run': run})
            if state['phase'] == 'Offered':
                answers = exchange.answers(run, state['batch'])
                if _expired(runtime, state):
                    state['phase'] = 'Expired'
                    atomic_json(path, state)
                    exchange.show({'run': run, 'state': 'Expired'})
                    return
                if set(answers) != set(state['claims']):
                    _show_batch(exchange, state)
                    return
                assessments = []
                for item, (decision, reason) in answers.items():
                    job = state['claims'][item]
                    if not isinstance(reason, str) or not 0 < len(reason.strip()) <= 3000:
                        raise ValueError('An exact First Pass reason is required for every job.')
                    record = {k: job[k] for k in ('job_key', 'source_hash', 'claim_token', 'input_version')}
                    record.update(decision=decision, reason=reason)
                    runtime.validate_result(1, record)
                    assessments.append(record)
                _refresh_inputs(runtime, local, remote)
                _submit(runtime, state['native_run'], assessments)
                state['phase'] = 'Publishing'
                atomic_json(path, state)
            if state['phase'] == 'Publishing':
                if _expired(runtime, state):
                    runtime.start(1, state['native_run'])
                statuses = _publish(runtime, directory, local, remote, state)
                exchange.receipt({'run': run, 'batch': state['batch'], 'items': statuses})
                if 'Pending' in statuses.values():
                    return
                state['phase'] = 'Next'
                atomic_json(path, state)
            if state['phase'] == 'Next':
                if _expired(runtime, state):
                    state['phase'] = 'Expired'
                else:
                    _refresh_inputs(runtime, local, remote)
                    runtime.heartbeat(1, state['native_run'])
                    jobs = runtime.next(1, state['native_run'], BATCH_SIZE, repo=local,
                                        verify_source=True)['items']
                    if jobs:
                        state.update(phase='Offered', batch=uuid.uuid4().hex,
                                     claims={uuid.uuid4().hex: job for job in jobs})
                    else:
                        runtime.pause(1, state['native_run'])
                        state['phase'] = 'Finished'
                atomic_json(path, state)
                if state['phase'] == 'Offered':
                    _show_batch(exchange, state)
                else:
                    exchange.show({'run': run, 'state': state['phase']})


def _show_batch(exchange, state):
    exchange.show({'run': state['run'], 'batch': state['batch'], 'state': 'Ready'}, [
        {'item': key, 'title': job['job_title'], 'band': job.get('band', ''),
         'reasons': job.get('reasons', [])}
        for key, job in state['claims'].items()
    ])
