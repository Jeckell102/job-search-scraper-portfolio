"""One ordinary company scan with explicit identity, bounded to its repair marker."""
import hashlib
import re
from contextlib import ExitStack, closing, nullcontext
from dataclasses import replace

from . import cli
from .browser_scraper import with_browser_fallback
from .ats import Inventory, fetch_inventory
from .company_events import source_revision
from .engine import Engine, State
from .inbox import InventoryInbox
from .ordinary_pending_marker import (pending_marker_proof, pending_untyped_partial_proof,
                                      pending_typed_unsupported_proof, pending_typed_zero_partial_proof)
from .ordinary_company_event_command import guard_generic_ordinary_event
from .retained_work_runner import assert_normal_lifecycle_not_held
from .scan_request import _unfinished_cycle_ids
from .sheet_profile import COMPACT_PROFILE, profile_schemas
from .sheets_sync import SheetsSynchronizer, COMPANY_CONTROLS
from .wrapper_handoff import wrapper_marker, wrapper_request_facts
from .retained_cycle_retirement_control import verified_retired_cycle_ids


def validate_arguments(company_id, revision, request_id):
    if not (re.fullmatch(r'COMP-[0-9]{4,}', company_id) and re.fullmatch(r'[a-f0-9]{64}', revision)
            and re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9._-]{0,80}', request_id)):
        raise ValueError('Provide one Company ID, its complete current source revision, and a stable request ID.')


def _current(repo, company_id, revision):
    rows = [r for r in repo.read('Companies') if r['Company ID'] == company_id]
    if len(rows) != 1:
        raise ValueError('Selected company identity is missing or ambiguous.')
    row = rows[0]
    if (source_revision(row) != revision or row['Company Status'].strip().casefold() != 'active'
            or not row.get('Official Careers URL') or not row.get('Company')
            or row.get('Claimed By') or row.get('Claim Token')):
        raise ValueError('Selected company source or eligibility changed.')
    return row


def _retired_prior_marker_is_reusable(state, company, remote_company):
    """Allow one fresh scan only when the old owner is cryptographically retired."""
    prior_cycle = str(company.get('Active Cycle ID') or '').strip()
    marker = wrapper_marker(prior_cycle) if prior_cycle else None
    return (bool(prior_cycle) and remote_company.get('Next Action') == company.get('Next Action') == marker
            and prior_cycle in verified_retired_cycle_ids(state))


def _require_fresh_selection(local, state, company, remote_company, baseline):
    prior_cycle = company.get('Active Cycle ID')
    if (prior_cycle and not state.cycle(prior_cycle)
            and not local.matches('Scan Cycles', {'Cycle ID': prior_cycle})):
        raise ValueError('Company names an unknown prior cycle.')
    retired_marker = _retired_prior_marker_is_reusable(state, company, remote_company)
    if (remote_company.get('Next Action') != company.get('Next Action')
            or remote_company.get('Next Action') != baseline.get('Next Action')
            or (str(company.get('Next Action', '')).startswith('Needs wrapper [') and not retired_marker)):
        raise ValueError('A prior request or unpublished action owns this Company.')


def scrape_and_publish_marker(engine, remote, company_id, revision, request_id, *, review_lock=nullcontext, reservation_fingerprint=None):
    """Run under pre-import admission. This command operates one ordinary scan request."""
    validate_arguments(company_id, revision, request_id)
    request = 'ordinary-scoped:' + request_id
    local, state = engine.repo, engine.state
    cycles = state.cycles_for_request(request)
    if len(cycles) > 1 or any(list(c['companies']) != [company_id] or
                              c['companies'][company_id].get('outcome_source_revision') != revision for c in cycles):
        raise ValueError('The request ID belongs to different work.')
    company = _current(local, company_id, revision)
    remote_company = _current(remote, company_id, revision)
    if company['Company'] != remote_company['Company']:
        raise ValueError('Selected local and remote company identities differ.')
    if _unfinished_cycle_ids(engine, state) - {c['id'] for c in cycles}:
        raise ValueError('Another cycle still owns the scraper.')
    rid, _ = local.matches('Companies', {'Company ID': company_id})[0]
    if local.db.execute("SELECT 1 FROM conflicts WHERE tab='Companies' AND row_id=?", (rid,)).fetchone():
        raise ValueError('Selected company has unresolved local company conflicts.')
    prior = local.baseline('Companies', rid)
    if not prior or source_revision(prior) != revision:
        raise ValueError('The synchronized company baseline differs.')
    if not cycles:
        _require_fresh_selection(local, state, company, remote_company, prior)
        cycle_id = engine.start_cycle([company_id], new_scan_request={
            'mode': 'company-only', 'request_id': request, 'request_fingerprint': reservation_fingerprint})
        cycle = state.cycle(cycle_id)
    else:
        cycle = cycles[0]
        cycle_id = cycle['id']
    if (cycle.get('all') is not False or list(cycle['companies']) != [company_id]
            or cycle.get('request_fingerprint') != reservation_fingerprint
            or cycle.get('supersedes') or cycle.get('runtime_binding') != engine.runtime_binding
            or any(cycle.get(k) is not None for k in ('operator_request','company_event','repair_retry',
                                                      'temporary_retry','recovery_pause','retained_work_exception'))
            or cycle['companies'][company_id].get('outcome_source_revision') != revision):
        raise ValueError('Saved ordinary scan has different scope or runtime.')
    if cycles and company.get('Active Cycle ID') != cycle_id:
        raise ValueError('Another cycle owns the selected company row.')
    engine.ordinary_partial_publication = True
    engine.ordinary_complete_publication = True
    engine.ordinary_scoped_reservation_fingerprint = reservation_fingerprint
    terminal = {'Complete', 'Complete with exceptions'}
    item = cycle['companies'][company_id]
    local_partial_saved = False
    typed_unsupported = (reservation_fingerprint is not None
                         and item.get('inventory_status') == 'unsupported'
                         and bool(item.get('wrapper_observation_sha256')))
    if (cycle['status'] not in terminal and item.get('stage') == 'inventory'
            and (item.get('inventory_status') == 'partial' or typed_unsupported)
            and (item.get('wrapper_observation_sha256') or reservation_fingerprint is not None)
            and item.get('locally_processed') is True and item.get('durable_inventory') is True):
        frozen = engine.inbox.plan(cycle_id, company_id)
        if (frozen and frozen[1] == len(frozen[0]['operations'])
                and frozen[0]['final'].get('stage') == ('unsupported' if typed_unsupported else 'partial')):
            # Only the fully applied, pending ordinary result can skip normal
            # resume. Short cursors must finish their existing local plan.
            saved_inventory = engine.inbox.get(cycle_id, company_id)
            typed_zero_partial = (reservation_fingerprint is not None
                                  and item.get('inventory_status') == 'partial'
                                  and item.get('wrapper_observation_sha256')
                                  and saved_inventory is not None and saved_inventory[0].get('jobs') == [])
            try:
                reader = (pending_typed_unsupported_proof if typed_unsupported else
                          pending_marker_proof if item.get('wrapper_observation_sha256')
                          else pending_untyped_partial_proof)
                if typed_zero_partial:
                    pending_typed_zero_partial_proof(
                        local, cycle, company, engine.inbox.connection, state_connection=state.connection,
                        reservation_fingerprint=reservation_fingerprint)
                else:
                    reader(local, cycle, company, engine.inbox.connection)
            except ValueError:
                # An already locally applied typed zero-job observation cannot
                # be replaced by a new fetch merely because its proof failed.
                if typed_zero_partial:
                    raise
            else:
                local_partial_saved = True
    complete_plan = engine.inbox.plan(cycle_id,company_id) if item.get('inventory_status') == 'complete' else None
    complete_saved = (complete_plan and item.get('locally_processed') is True and item.get('durable_inventory') is True
                      and complete_plan[0]['final'].get('stage') == 'complete'
                      and complete_plan[1] == len(complete_plan[0]['operations']))
    if cycle['status'] not in terminal and not local_partial_saved and not complete_saved:
        engine.resume_local(cycle_id, fetch_workers=1, assignment_window=1)
    cycle = state.cycle(cycle_id)
    [(row_id, company)] = local.matches('Companies', {'Company ID': company_id})
    if row_id != rid or company.get('Active Cycle ID') != cycle_id:
        raise ValueError('Selected company moved to another scan.')
    result = {'cycle_id': cycle_id, 'company_id': company_id, 'stage': cycle['companies'][company_id]['stage']}
    cleanup_due = (cycle['companies'][company_id].get('publication_successor')
                   and engine.inbox.plan(cycle_id, company_id))
    if cycle['status'] not in terminal or cleanup_due:
        from .ordinary_partial_publication import settle
        with review_lock():
            settlement = settle(engine, remote, cycle_id, company_id,
                                complete=cycle['companies'][company_id].get('inventory_status') == 'complete',
                                ordinary_scoped_fingerprint=reservation_fingerprint)
        if settlement['state'] != 'WORKBOOK_CONFIRMED':
            raise ValueError('Selected ordinary publication did not complete.')
        cycle = state.cycle(cycle_id)
        result['stage'] = cycle['companies'][company_id]['stage']
    facts = wrapper_request_facts(cycle, company)
    if not facts:
        return {**result, 'state': 'NO_QUALIFYING_WRAPPER_OBSERVATION'}
    _current(local, company_id, revision)
    marker = wrapper_marker(cycle_id)
    if company.get('Next Action') != marker:
        raise ValueError('Ordinary processing did not write the verified repair marker.')
    remote_company = _current(remote, company_id, revision)
    if remote_company['Company'] != company['Company']:
        raise ValueError('Remote company name changed during the scan.')
    if remote_company.get('Next Action') != marker:
        if (remote_company.get('Next Action') != prior.get('Next Action')
                or local.db.execute("SELECT 1 FROM delivery_attempts WHERE tab='Companies' AND row_id=?",
                                    (rid,)).fetchone()):
            raise ValueError('Remote Selected company action changed or a prior delivery remains unresolved.')
        guards = {k: remote_company.get(k, '') for k in (*COMPANY_CONTROLS, 'Company', 'Next Action')
                  if k in remote.schemas['Companies']}
        sync = SheetsSynchronizer(local, remote, ordinary_scoped_fingerprint=reservation_fingerprint)
        sync.publish_batch(row_scope={('Companies', rid): {'Next Action'}}, guards=[{
            'tab':'Companies', 'identity':{'Company ID':company_id}, 'values':{}, 'expected':guards}])
    confirmed = _current(remote, company_id, revision)
    if confirmed['Company'] != company['Company'] or confirmed.get('Next Action') != marker:
        raise ValueError('Selected company repair marker was not confirmed on the workbook.')
    return {**result, 'state':'ORDINARY_WRAPPER_MARKER_CONFIRMED', 'evidence_code':facts['evidence_code']}


def _publish_explicit_incomplete(fetcher):
    def fetch_result(method, *args, **kwargs):
        try:
            result = method(*args, **kwargs)
            if not isinstance(result, Inventory):
                raise ValueError('Invalid inventory')
        except Exception as exc:
            result = Inventory('failed', reason=f'Fetch worker failed: {type(exc).__name__}')
        if result.status == 'complete' and (result.jobs or result.verified_zero):
            return result
        # Publish an incomplete inventory using the existing partial proof.
        # Keep the provider's result in the reason and avoid creating a repair claim.
        if result.status == 'partial' and result.outcome_failure is None:
            return result
        return replace(result, status='partial', verified_zero=None, outcome_failure=None,
                       source_url=result.source_url or args[1], ats=result.ats or args[0],
                       reason=f'Provider result: {result.status}. {result.reason}'.strip(),
                       browser_discovery_incomplete=True)

    def fetch(*args, **kwargs):
        return fetch_result(fetcher, *args, **kwargs)

    progress = getattr(fetcher, 'fetch_with_progress', None)
    if progress is not None:
        def fetch_with_progress(*args, **kwargs):
            return fetch_result(progress, *args, **kwargs)

        fetch.fetch_with_progress = fetch_with_progress
    return fetch


def run(company_id, revision, request_id, *, preserve_held_queue=None, recover_terminal=False,
        preserve_pending_intake=False):
    validate_arguments(company_id, revision, request_id)
    if preserve_pending_intake and (preserve_held_queue is not None or recover_terminal):
        raise ValueError('Pending intake mode requires an empty queued request slot.')
    if recover_terminal and preserve_held_queue is None:
        raise ValueError('Exact terminal recovery requires the original held queue fingerprint.')
    from .runner import _load_environment, _scraper_admission
    _load_environment()
    database = cli.state_path()
    if (cli.storage_backend() != 'sqlite' or database != cli.PROJECT_ROOT / '.state/state.db'
            or cli.job_database_path() != database.with_name('jobs.sqlite3')):
        raise ValueError('Ordinary company scan requires the installed SQLite project.')
    with _scraper_admission(database, require_inherited=True) as runtime, ExitStack() as stack:
        stack.enter_context(cli.writer_lock(database.with_name('writer.lock')))
        if not preserve_pending_intake and preserve_held_queue is None and (database.parent/'next-scan.json').exists():
            # Automatically pin only a verified, unrelated manually held
            # Company event. The full reservation below revalidates it.
            from .company_events import read_verified_queued_event, company_has_manual_scan_hold
            with closing(cli.get_repository(write=False, interactive=False)) as reader:
                try:
                    raw, request = read_verified_queued_event(reader, database.parent)
                    held = request['company_event']['company_id']
                    if held == company_id or not company_has_manual_scan_hold(reader, held):
                        raise ValueError('Queue is not a separate held event.')
                except (ValueError, KeyError, OSError) as error:
                    raise ValueError('A queued scraper request owns the next scan.') from error
            preserve_held_queue = hashlib.sha256(raw).hexdigest()
        if preserve_pending_intake:
            from .scrape_first_pass import exclusive
            stack.enter_context(exclusive(database.parent/'scrape-first-pass'/'controller.lock'))
            stack.enter_context(cli.writer_lock(database.with_name('review-writeback.lock')))
            assert_normal_lifecycle_not_held(database.parent, cli.job_database_path(),
                                             ordinary_scoped_request_id=request_id)
            guard_generic_ordinary_event(database, fresh=True, preserve_pending_intake=True)
        elif preserve_held_queue is None:
            assert_normal_lifecycle_not_held(database.parent, cli.job_database_path())
            guard_generic_ordinary_event(database, fresh=True)
        else:
            from .scrape_first_pass import exclusive
            stack.enter_context(exclusive(database.parent/'scrape-first-pass'/'controller.lock'))
            stack.enter_context(cli.writer_lock(database.with_name('review-writeback.lock')))
            assert_normal_lifecycle_not_held(database.parent, cli.job_database_path(),
                                             ordinary_scoped_request_id=request_id)
            if not guard_generic_ordinary_event(database, fresh=True, skip_manual_holds=True):
                raise ValueError('No verified manual-held ordinary Company event is present.')
        local = stack.enter_context(closing(cli.get_repository(write=True)))
        if local.get_meta('sheets_profile') != COMPACT_PROFILE:
            raise ValueError('Ordinary company scan requires the configured working workbook.')
        state = stack.enter_context(closing(State(str(database))))
        inbox = stack.enter_context(closing(InventoryInbox(database.with_name('inventories.sqlite3'),local.spreadsheet_id)))
        if recover_terminal:
            from .ordinary_scoped_terminal_recovery import inspect, recover
            # Prove exact installed correction authority and local scope before
            # any remote construction; this branch never builds a fetcher.
            inspect(local,state,inbox,database.parent,company_id,revision,request_id,preserve_held_queue,runtime)
            remote = cli.get_remote_repository(write=True, interactive=False,
                        schemas=profile_schemas(COMPACT_PROFILE), evidence_archives=False)
            return recover(local,state,inbox,remote,database.parent,company_id,revision,request_id,
                           preserve_held_queue,runtime)
        remote = cli.get_remote_repository(write=True, interactive=False,
                    schemas=profile_schemas(COMPACT_PROFILE), evidence_archives=False)
        fetcher = with_browser_fallback(fetch_inventory)
        if preserve_pending_intake:
            fetcher = _publish_explicit_incomplete(fetcher)
        engine = Engine(local, state, inbox=inbox, runtime_binding=runtime,
                        fetcher=fetcher,
                        error_log_path=database.with_name('scraper-errors.jsonl'))
        if preserve_held_queue is None and not preserve_pending_intake:
            return scrape_and_publish_marker(
                engine, remote, company_id, revision, request_id,
                review_lock=lambda: cli.writer_lock(database.with_name('review-writeback.lock')))
        from .ordinary_scoped_reservation import reserve, settle
        # Avoid freezing an initial reservation when the ordinary selected
        # source/action checks or effective cycle boundary already fail.
        if not state.cycles_for_request('ordinary-scoped:' + request_id):
            selected = _current(local, company_id, revision)
            live = _current(remote, company_id, revision)
            if live.get('Company') != selected.get('Company') or _unfinished_cycle_ids(engine, state):
                raise ValueError('The initial selected workbook or effective cycle boundary changed.')
            [(rid, _)] = local.matches('Companies', {'Company ID': company_id})
            prior = local.baseline('Companies', rid)
            if not prior or source_revision(prior) != revision:
                raise ValueError('The synchronized company baseline differs.')
            _require_fresh_selection(local, state, selected, live, prior)
        reservation = reserve(local, state, inbox, database.parent, company_id, revision,
                              request_id, preserve_held_queue, runtime)
        if reservation['state'] == 'SETTLED':
            return reservation['result']
        result = scrape_and_publish_marker(
            engine, remote, company_id, revision, request_id,
            reservation_fingerprint=reservation['fingerprint'])
        settle(local, state, inbox, database.parent, reservation, result)
        return result
