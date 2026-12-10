"""Durable local planning with bounded, cross-company Sheets synchronization.

Inventories and frozen operations survive independently of cycle checkpoints.
Only this controller uses Sheets. Producers store payloads and queue IDs, so
slow uploads never bound the number of inventories safely held on disk.
"""
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import copy
import hashlib
import json
from queue import Empty, Full, Queue, SimpleQueue
from threading import Event
import time
from urllib.parse import urlsplit

from .ats import Inventory, validate_outcome_failure
from .browser_progress import BrowserProgress
from .batching import PlanningRepository, PendingState
from .cooperative_fetch import CooperativeFetchWork
from .company_events import source_revision as company_source_revision
from .dashboard import TerminalDashboard
from .engine import MAX_FETCH_WORKERS, STARTUP_REVIEW_INTAKE_PENDING, inventory_payload, now
from .repository import RepositoryError, ReviewFieldsChangedError, UncertainWriteError
from .publication_receipts import SYNC_CONFIRMED, record_fingerprints


def _stale_scoped_taleo_payload(company, payload):
    """Old Textron payloads used the shared Taleo board instead of its scoped page."""
    from .taleo_careers import supports_scoped_taleo_careers
    source_host = urlsplit(str(payload.get('source_url', ''))).hostname or ''
    return (supports_scoped_taleo_careers(
        str(company.get('ATS / Source', '')), str(company.get('Official Careers URL', ''))
    ) and source_host.endswith('.taleo.net'))


class LocalPipeline:
    def __init__(self, engine, cycle_id, sync_interval=60, *, sync_only=False, before_apply=None):
        if engine.inbox is None:
            raise ValueError("Local processing requires a durable inventory inbox")
        if not 1 <= sync_interval <= 3600:
            raise ValueError("Sync interval must be between 1 and 3600 seconds")
        self.engine = engine
        self.repo, self.state, self.inbox = engine.repo, engine.state, engine.inbox
        self.cycle = self.state.cycle(cycle_id) or engine._recover(cycle_id, sync_only=sync_only)
        self.engine.check_admitted_cycle(self.cycle, sync_only=sync_only)
        if self.cycle.get(STARTUP_REVIEW_INTAKE_PENDING) and before_apply is None:
            raise ValueError('Refresh Sheets review choices before applying retained startup inventories.')
        # A retry release can be superseded or rolled back while its durable
        # cycle remains paused.  Revalidate before this pipeline reads saved
        # inventories, alters a cursor, or starts a fetch worker.
        self.engine._assert_repair_retry_release(self.cycle)
        self.cid = cycle_id
        # Exact operator and retry routes retain their independently sealed
        # Company controls. Only an ordinary inventory writer can annotate ATS.
        self.ordinary_scraper = not any(self.cycle.get(field) is not None for field in (
            'company_event', 'operator_request', 'repair_retry', 'temporary_retry',
            'selected_retry_reservation_sha256', 'recovery_pause'))
        has_pending_scan = getattr(self.repo, 'has_pending_scan', None)
        self.pending_scan_id = (self.cid if self.ordinary_scraper and has_pending_scan is not None
                                and has_pending_scan(self.cid) else None)
        if self.pending_scan_id is not None:
            self.repo.open_pending_scan(self.pending_scan_id)
        self.interval = sync_interval
        self.before_apply = before_apply
        self.planner = None if before_apply else PlanningRepository(self.repo)
        company_source = self.repo if before_apply else self.planner
        self.companies = {r['Company ID']: r for r in company_source.read('Companies') if r.get('Company ID')}
        self.pending = deque()
        self.replans = set()
        self.replan_attempts = {}
        self.ignored = set()
        self.last_sync = time.monotonic()
        self.last_cycle_sync = self.last_sync
        self.synced_stages = None
        self.dashboard = None

    @staticmethod
    def _digest(value):
        return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                        separators=(',', ':')).encode('utf-8')).hexdigest()

    def _workday_progress(self, cid, revision, prior_id, prior_cycles):
        def progress(cycle):
            return BrowserProgress(self.inbox, cycle, cid, 'workday:' + revision)

        current = progress(self.cid)
        if not prior_id or prior_id == self.cid:
            return current, None
        if prior_id not in prior_cycles:
            prior_cycles[prior_id] = self.state.cycle(prior_id)
        prior = prior_cycles[prior_id]
        previous = (prior or {}).get('companies', {}).get(cid, {})
        if (not prior or prior.get('status') != 'Complete with exceptions'
                or previous.get('stage') not in {'blocked', 'partial'} or previous.get('ats') != 'Workday'
                or previous.get('outcome_source_revision') != revision
                or any(prior.get(key) is not None for key in (
                    'company_event', 'repair_retry', 'temporary_retry', 'operator_request',
                    'recovery_pause', 'retained_work_exception', 'selected_retry_reservation_sha256'))):
            return current, None
        saved = self.inbox.get(prior_id, cid)
        if saved:
            from .company_repair_checkpoint import FIELD, capture_checkpoint
            payload, _ = saved
            proof = capture_checkpoint(prior, cid, previous, payload)
            if proof and proof == previous.get(FIELD) and proof['positive_count']:
                return current, payload
        cached = progress(prior_id).retry_inventory()
        if cached and cached.get('source_url') == previous.get('source_url'):
            return current, cached
        return current, None

    def _receipt_details(self, cid, payload, plan):
        """Bind a publication receipt to the exact request, source and release."""
        records = record_fingerprints(plan['operations'])
        item = self.cycle.get('companies', {}).get(cid, {})
        request = self.cycle.get('request', {})
        candidates = (
            ('cycle', self.cycle.get('source_revision')),
            ('request', request.get('source_revision') if isinstance(request, dict) else None),
            ('company', item.get('source_revision')),
            ('inventory', payload.get('source_revision')),
        )
        origin, source_revision = next(
            ((name, str(value).strip()) for name, value in candidates if str(value or '').strip()),
            ('frozen_inventory', 'frozen-inventory:' + self._digest(payload)),
        )
        repair_retry = self.cycle.get('repair_retry')
        if isinstance(repair_retry, dict):
            from .company_events import source_revision as company_source_revision
            from .repair_retry import canonical_retry_binding, release_binding_sha256
            repair_retry = canonical_retry_binding(repair_retry)
            if repair_retry['company_id'] != str(cid):
                raise ValueError('Repair retry Company identity does not match the stored inventory.')
            source_revision = str(repair_retry['source_revision'])
            matches = [row for row in self.repo.read('Companies')
                       if str(row.get('Company ID') or '').strip() == str(cid)]
            if len(matches) != 1 or company_source_revision(matches[0]) != source_revision:
                raise ValueError('Repair retry source revision changed before storage; preserving the inventory for reconciliation.')
            origin = 'repair_retry'
            release_id = str(repair_retry['release']['release_id'])
            release_binding = release_binding_sha256(repair_retry['release'])
        else:
            release_id = self._digest({'records': records, 'final': plan.get('final', {})})
            release_binding = None
        binding = {
            'request_id': str(self.cycle.get('start_request_id') or self.cid),
            'company_id': str(cid),
            'source_revision': source_revision,
            'source_revision_origin': origin,
            'release_id': release_id,
        }
        if release_binding is not None:
            binding['release_binding_sha256'] = release_binding
        return {
            'binding': binding,
            'records': records,
            'schedule': {
                'boundary': 'idle',
                'enqueued_at': str(payload.get('fetched_at') or self.cycle.get('started_at') or now()),
            },
            'timestamp': now(),
        }

    def _receipt_for_plan(self, cid, plan):
        saved = self.inbox.get(self.cid, cid)
        if saved is None:
            raise ValueError('Durable inventory disappeared before receipt recovery')
        return self._receipt_details(cid, saved[0], plan)

    def _uses_local_delivery(self, cid, plan):
        # Exact company and typed partial publication retain their own proof.
        if (not getattr(self.repo, 'is_local', False) or self.cycle.get('all') is not True
                or not str(self.cycle.get('start_request_id') or '').startswith('start-')
                or any(key in self.cycle for key in ('company_event', 'operator_request', 'repair_retry',
                                                    'temporary_retry', 'selected_retry_reservation_sha256'))):
            return False
        if (getattr(self.engine, 'ordinary_partial_publication', False)
                and plan['final']['stage'] == 'partial'
                and self.cycle['companies'][cid].get('wrapper_observation_sha256')):
            saved = self.inbox.get(self.cid, cid)
            return not (saved and saved[0].get('jobs'))
        return True

    def _reconcile_receipt(self, cid, plan):
        """Confirm a receipt only from fresh exact remote rows, never an ACK."""
        details = self._receipt_for_plan(cid, plan)
        current = self.inbox.receipt(details)
        if current is None:
            self.inbox.ensure_receipt(details)
            current = self.inbox.receipt(details)
        scoped_fingerprint = getattr(self.engine, 'ordinary_scoped_reservation_fingerprint', None)
        scoped_partial = (scoped_fingerprint is not None and getattr(self.repo, 'is_local', False)
                          and self.cycle.get('request_fingerprint') == scoped_fingerprint
                          and str(self.cycle.get('start_request_id') or '').startswith('ordinary-scoped:')
                          and plan['final'].get('stage') == 'partial')
        scoped_typed_unsupported = (
            scoped_fingerprint is not None and getattr(self.repo, 'is_local', False)
            and self.cycle.get('request_fingerprint') == scoped_fingerprint
            and str(self.cycle.get('start_request_id') or '').startswith('ordinary-scoped:')
            and plan['final'].get('stage') == 'unsupported'
            and self.cycle['companies'][cid].get('inventory_status') == 'unsupported'
            and bool(self.cycle['companies'][cid].get('wrapper_observation_sha256')))
        scoped_selected = scoped_partial or scoped_typed_unsupported
        if current['state'] == SYNC_CONFIRMED:
            return not scoped_selected  # A prior local-only ACK cannot delete this scoped plan.
        if current['state'] == 'LOCAL_COMMITTED':
            self.inbox.mark_receipt_pending(details, timestamp=now())
        if (getattr(self.engine, 'ordinary_complete_publication', False)
                and getattr(self.repo, 'is_local', False) and plan['final'].get('stage') == 'complete'):
            return False  # The selected workbook publisher owns fresh readback.
        if scoped_selected:
            # Scoped partials and typed unsupported results require the selected publisher.
            # Preserve frozen operations/inventory; local SQLite readback is
            # never authoritative workbook confirmation.
            return False
        if (getattr(self.engine, 'ordinary_partial_publication', False) and plan['final'].get('stage') == 'partial'
                and getattr(self.repo, 'is_local', False)
                and self.cycle['companies'][cid].get('wrapper_observation_sha256')):
            saved = self.inbox.get(self.cid,cid)
            if saved and saved[0].get('jobs'):
                # The compact workbook has its own selected publication proof.
                # SQLite may deliberately have preserved a manual review.
                return False
        tabs = {operation['tab'] for operation in plan['operations']}
        try:
            observed = record_fingerprints(
                plan['operations'], {tab: self.repo.read(tab) for tab in tabs})
        except Exception:
            return False
        acknowledgement = 'readback:' + self._digest({
            'receipt': current['receipt_id'], 'records': observed,
        })
        return self.inbox.reconcile_receipt(
            details, observed, acknowledgement, timestamp=now())

    def refresh_company_controls(self):
        headers = [
            'Company ID', 'Company', 'Company Status', 'Claimed By', 'Claim Token',
            'Automatic Retry?', 'Scan State', 'Official Careers URL', 'ATS / Source',
        ]
        try:
            read_columns = getattr(self.repo, 'read_cached_columns', self.repo.read_columns)
            numbered = read_columns('Companies', headers)
            rows = [row for _, row in numbered if row.get('Company ID')]
        except AttributeError:
            rows = [row for row in self.repo.read('Companies') if row.get('Company ID')]
        refreshed = {}
        for row in rows:
            current = self.companies.get(row['Company ID'], {})
            updated = copy.deepcopy(current)
            updated.update(row)
            refreshed.setdefault(row['Company ID'], []).append(updated)
        self.companies = {
            cid: matches[0]
            for cid, matches in refreshed.items()
            if len(matches) == 1
        }
        return refreshed

    def refresh_queue_status(self):
        if self.dashboard is None:
            return
        summary = self.inbox.summary(self.cid)
        self.dashboard.local_queue(summary['ready'], summary['planned'])

    def fail(self, cid, exc, context):
        self.ignored.add(cid)
        self.inbox.block(self.cid, cid)
        self.refresh_queue_status()
        self.engine._log_company_error(self.cycle, self.companies.get(cid, {'Company': cid}),
                                       self.cycle['companies'][cid], exc, context)
        # Error recording must not stop unrelated company results. The local
        # log + retained plan remain authoritative if this status write fails.
        try:
            self.repo.commit([self.engine._company_op({'Company ID': cid}, {
                'Scan State': 'Partial', 'Blocked Reason': '',
                'Automatic Retry?': 'Yes', 'Coverage Status': 'Incomplete inventory',
                'Next Action': 'Fresh attempt on the next full scan; inspect saved error evidence if it repeats',
                'Record Updated': now()})])
        except Exception as status_error:
            self.engine._log_company_error(self.cycle, self.companies.get(cid, {'Company': cid}),
                                           self.cycle['companies'][cid], status_error, 'recording company error')

    def stage(self, cid):
        saved = self.inbox.get(self.cid, cid)
        if saved is None:
            raise ValueError('Durable inventory disappeared before planning')
        payload, blocked = saved
        if blocked or cid in self.ignored:
            return
        item = self.cycle['companies'][cid]
        plan = self.inbox.plan(self.cid, cid)
        if plan is not None:
            frozen, cursor = plan
            details = self._receipt_for_plan(cid, frozen)
            current = self.inbox.receipt(details)
            if current and current['state'] == SYNC_CONFIRMED:
                self.inbox.advance(self.cid, {cid: len(frozen['operations'])})
                self.finish(cid, frozen)
            elif (current and current['state'] == 'SYNC_PENDING' and not self._uses_local_delivery(cid, frozen)
                  and self._reconcile_receipt(cid, frozen)):
                self.inbox.advance(self.cid, {cid: len(frozen['operations'])})
                self.finish(cid, frozen)
            elif cursor == len(frozen['operations']):
                self.finish(cid, frozen)
            else:
                try:
                    self.planner.commit(frozen['operations'][cursor:])
                except RepositoryError as exc:
                    self.fail(cid, exc, 'restoring local plan')
                    return
                self.pending.append(cid)
            return
        # Older ADP MyJobs inventories assigned the board URL to every job.
        # Repair only unplanned payloads; frozen operations must replay exactly.
        from .adp_myjobs import repair_saved_urls
        payload = repair_saved_urls(payload)
        company = self.companies.get(cid)
        if company is None:
            self.fail(cid, ValueError('Company removed from workbook'), 'planning inventory')
            return
        started = time.monotonic()
        self.dashboard.writer_message('Processing locally', company['Company'])
        # Use a company transaction in the planning cache. Roll back a failed
        # plan, including newly inserted rows, without another Sheets download.
        lengths = {tab: len(rows) for tab, rows in self.planner.rows.items()}
        originals = {}
        from .wrapper_handoff import wrapper_next_action
        marker = wrapper_next_action(self.cycle, company, item, payload)
        commit = self.planner.commit
        can_update_ats = getattr(self.repo, 'scraper_can_update_ats', None) if self.ordinary_scraper else None
        def track(operations):
            for op in operations:
                if (marker and op['tab'] == 'Companies' and op['identity'] == {'Company ID': cid}
                        and 'Next Action' in op.get('values', {})):
                    op['values']['Next Action'] = marker
                    # Retain the exact source which authorized the review.
                    op['values'].pop('ATS / Source', None)
                if (can_update_ats is not None and op['tab'] == 'Companies' and 'ATS / Source' in op.get('values', {})
                        and not can_update_ats(cid, item.get('outcome_source_revision'))):
                    op['values'].pop('ATS / Source')
                for number, row in self.planner.indexes[op['tab']].matches(op['identity']):
                    originals.setdefault((op['tab'], number), copy.deepcopy(row))
            return commit(operations)
        self.planner.commit = track
        self.planner.begin()
        base_repo, base_state = self.engine.repo, self.engine.state
        local_cycle = copy.deepcopy(self.cycle)
        local_item = local_cycle['companies'][cid]
        local_item.update(payload, stage='inventory', staging_complete=True, next_job_index=0)
        self.engine.repo, self.engine.state = self.planner, PendingState(self.state)
        try:
            status = payload.get('inventory_status')
            if status in {'failed', 'blocked', 'unsupported'}:
                local_item['stage'] = status
                self.planner.commit([self.engine._company_op(company, {
                    'Scan State': 'Partial', 'Active Cycle ID': self.cid,
                    'Blocked Reason': '', 'Automatic Retry?': 'Yes',
                    'Coverage Status': 'Incomplete inventory', 'Last Scan Result': status,
                    'Next Action': 'Fresh attempt on the next full scan',
                    **self.engine._ats_update(company, payload.get('ats', '')), 'Record Updated': now()})])
            else:
                self.engine._verify_same_board({'Official Careers URL': payload.get('requested_url', '')}, company)
                for posting in payload.get('jobs', []):
                    self.engine._stage_posting(local_cycle, company, posting)
                if self.engine._coverage_complete(local_item):
                    self.engine._reconcile_absences(local_cycle, company, payload.get('jobs', []))
                self.engine._finish_company(local_cycle, company)
            # Preserve the user's manual opportunity decision while allowing the
            # writer to use narrow commit-time reads. Other fields come from the
            # local planning snapshot and may be refreshed on the next scan.
            for op in self.planner.operations:
                if op['tab'] == 'Job History':
                    expected = op.get('expected', {})
                    for number, row in self.planner.indexes['Job History'].matches(op['identity']):
                        prior = originals.get(('Job History', number), {})
                        if getattr(self.repo, 'is_local', False):
                            # Local reads cost no Google request. Keep review
                            # guards even for absence/source-only operations.
                            op['expected'] = {
                                **{h: prior.get(h, '') for h in ('Added to Opportunities?', 'Review Status',
                                                               'Review Started At', 'Source Hash', 'Review Notes')},
                                **expected,
                            }
                            continue
                        manual = expected.get('Added to Opportunities?', prior.get('Added to Opportunities?', ''))
                        op['expected'] = {'Added to Opportunities?': manual}
                        if str(manual).strip().casefold() == 'manual review':
                            for field in ('Review Status', 'Source Hash'):
                                op['expected'][field] = expected.get(field, prior.get(field, ''))
                        # Legacy Job Keys are migrated using the unique job URL.
                        # Retain this guard so a concurrent identity change is
                        # replanned instead of overwritten.
                        if 'Job Key' in expected:
                            op['expected']['Job Key'] = expected['Job Key']
            # M3 companion evidence belongs only to durable cycle state.  It
            # must never enter F6 plan/receipt canonical bytes.
            # Installed configuration is cycle-owned admission evidence only.
            # It must never enter the frozen F6 final/plan/receipt bytes.
            final = {k: v for k, v in local_item.items()
                     if k not in {'jobs', 'outcome_failure', 'case_evidence', 'fetch_diagnostics', 'wrapper_observation_sha256', 'installed_source_configuration',
                                  'source_configuration_mapping_fact',
                                  'source_configuration_defect',
                                  'source_configuration_qualification_evidence',
                                  'company_repair_checkpoint', 'company_repair_zero_witness',
                                  'company_repair_publication_proof'}}
            plan = {'operations': self.planner.operations, 'final': final,
                    'requested_url': payload.get('requested_url', '')}
            self.inbox.save_plan(self.cid, cid, plan,
                                 receipt=self._receipt_details(cid, payload, plan))
        except Exception as exc:
            for tab, length in lengths.items():
                del self.planner.rows[tab][length:]
            for (tab, number), row in originals.items():
                if number < lengths[tab]:
                    self.planner.rows[tab][number] = row
            self.planner._reindex()
            self.engine.repo, self.engine.state = base_repo, base_state
            self.fail(cid, exc, 'planning inventory')
            return
        finally:
            self.engine.repo, self.engine.state = base_repo, base_state
            self.planner.commit = commit
            self.engine.performance['staging_seconds'] += time.monotonic() - started
        item.update({k: v for k, v in payload.items() if k != 'jobs'}, stage='inventory',
                    durable_inventory=True, locally_processed=True)
        if self.ordinary_scraper:
            # Retain only bounded collection metadata before acknowledged inbox
            # cleanup, in the existing cycle save (never in the exact plan).
            from .company_repair_checkpoint import FIELD, capture_checkpoint
            evidence = capture_checkpoint(self.cycle, cid, item, payload)
            if evidence is not None:
                item[FIELD] = evidence
            else:
                item.pop(FIELD, None)
        self.state.save_cycle(self.cycle)
        self.dashboard.locally_processed(len(payload.get('jobs', [])))
        self.engine.performance['locally_processed_jobs'] = (
            self.engine.performance.get('locally_processed_jobs', 0) + len(payload.get('jobs', [])))
        if payload.get('inventory_status') == 'failed':
            # Log source failures, but let their prepared status synchronize.
            self.engine._log_company_error(self.cycle, company, item,
                RuntimeError(payload.get('reason') or 'Fetch failed'), 'fetching inventory')
            item['stage'] = 'inventory'
            self.state.save_cycle(self.cycle)
        self.pending.append(cid)
        self.refresh_queue_status()

    def finish(self, cid, plan):
        if self._uses_local_delivery(cid, plan):
            # SQLite commits the applied values and dirty cells together. The
            # Sheets writer delivers those values, including preserved reviews.
            self.inbox.handoff_full_scan_delivery(self.cid, cid, plan, self._receipt_for_plan(cid, plan),
                                                  timestamp=now())
        elif not self._reconcile_receipt(cid, plan):
            self.refresh_queue_status()
            return False
        self.cycle['companies'][cid].update(plan['final'])
        if self.ordinary_scraper:
            from .company_repair_checkpoint import FIELD, capture_checkpoint, project_checkpoint
            item = self.cycle['companies'][cid]
            if project_checkpoint(self.cycle, cid, item)[0] is None:
                # A restart can restore a frozen plan written just before the
                # compact observation was checkpointed. Re-read the retained
                # native inventory before its ordinary acknowledgement.
                saved = self.inbox.get(self.cid, cid)
                if saved is not None:
                    payload, blocked = saved
                    if not blocked and all(item.get(k) == payload.get(k) for k in (
                            'fetched_at', 'requested_url', 'source_url', 'inventory_status',
                            'browser_pending_urls', 'browser_discovery_incomplete')):
                        item['durable_inventory'] = True
                        evidence = capture_checkpoint(self.cycle, cid, item, payload)
                        if evidence is not None:
                            item[FIELD] = evidence
            from .company_repair_checkpoint import PUBLICATION_FIELD, capture_publication_evidence
            saved = self.inbox.get(self.cid, cid)
            frozen = self.inbox.plan(self.cid, cid)
            if saved is not None and not saved[1] and frozen is not None and frozen[0] == plan:
                details = self._receipt_details(cid, saved[0], plan)
                receipt = self.inbox.receipt(details)
                publication = capture_publication_evidence(
                    self.cycle, cid, item, payload=saved[0], plan=plan, details=details,
                    receipt=receipt, cursor=frozen[1])
                if publication is not None:
                    item[PUBLICATION_FIELD] = publication
        self.state.save_cycle(self.cycle)
        # Checkpoint first: a crash before deletion leaves a fully acknowledged
        # plan that finish() can safely replay without any Sheets writes.
        if plan['final']['stage'] in {'complete', 'partial'} or (
                plan['final'].get('browser_pending_urls') or plan['final'].get('browser_discovery_incomplete')):
            self.inbox.acknowledge(self.cid, cid)
        else:
            self.inbox.block(self.cid, cid)
        self.refresh_queue_status()
        return True

    def upload(self, entries):
        if not entries:
            return
        by_id = self.refresh_company_controls()
        valid = []
        for cid, cursor, ops in entries:
            if cid in self.ignored or cid in self.replans:
                continue
            plan = self.inbox.plan(self.cid, cid)[0]
            try:
                matches = by_id.get(cid, [])
                if len(matches) != 1:
                    raise ValueError('Company removed or identity ambiguous')
                company = matches[0]
                if str(company.get('Company Status', '')).strip().casefold() in {'pause', 'paused', 'remove'}:
                    raise ValueError('Company paused; saved results retained')
                if company.get('Claimed By') or company.get('Claim Token'):
                    raise ValueError('Company has an external claim; saved results retained')
                self.engine._verify_same_board({'Official Careers URL': plan['requested_url']}, company)
            except ValueError as exc:
                self.fail(cid, exc, 'checking company before sync')
                continue
            valid.append((cid, cursor, ops))
        entries = valid
        if not entries:
            return
        recoverable = []
        for cid, cursor, ops in entries:
            plan = self.inbox.plan(self.cid, cid)[0]
            details = self._receipt_for_plan(cid, plan)
            self.inbox.ensure_receipt(details)
            current = self.inbox.receipt(details)
            if current['state'] == SYNC_CONFIRMED:
                self.inbox.advance(self.cid, {cid: len(plan['operations'])})
                continue
            if (current['state'] == 'SYNC_PENDING' and not self._uses_local_delivery(cid, plan)
                    and self._reconcile_receipt(cid, plan)):
                self.inbox.advance(self.cid, {cid: len(plan['operations'])})
                continue
            # Persist the ambiguous-write recovery boundary before the normal
            # writer sends any part of this frozen plan.
            self.inbox.mark_receipt_pending(details, timestamp=now())
            recoverable.append((cid, cursor, ops))
        entries = recoverable
        if not entries:
            return
        operations = [op for _, _, ops in entries for op in ops]
        self.dashboard.writer_message('Syncing Sheets', f'{len(entries)} companies', f'{len(operations)} changes')
        try:
            commit_scrape = getattr(self.repo, 'commit_scraper_batch', None)
            if self.ordinary_scraper and commit_scrape is not None:
                receipt_scope = ({'pending_scan_id': self.pending_scan_id}
                                 if self.pending_scan_id is not None else {})
                result = commit_scrape(operations, {
                    cid: self.cycle['companies'][cid].get('outcome_source_revision')
                    for cid, _, _ in entries}, **receipt_scope)
            else:
                result = self.repo.commit(operations)
        except Exception as exc:
            if not isinstance(exc, RepositoryError) or isinstance(exc, UncertainWriteError) or exc.__cause__ is not None:
                # No automatic retry of an ambiguous write or exhausted API
                # backoff. Retain exact plans and continue other companies.
                for cid, _, _ in entries:
                    self.fail(cid, exc, 'syncing local changes')
                return
            if len(entries) > 1:
                # Validation failed before any write. Isolate the company;
                # unrelated companies can still synchronize.
                middle = len(entries) // 2
                self.upload(entries[:middle])
                self.upload(entries[middle:])
                return
            cid, cursor, ops = entries[0]
            if 'safety threshold' in str(exc) and len(ops) > 1:
                middle = len(ops) // 2
                self.upload([(cid, cursor, ops[:middle])])
                if cid not in self.ignored:
                    self.upload([(cid, cursor + middle, ops[middle:])])
                return
            if isinstance(exc, ReviewFieldsChangedError) and self.replan_attempts.get(cid, 0) < 2:
                # This typed rejection proves this batch was not submitted.
                # Rebuild from the retained inventory and fresh local rows,
                # including any earlier acknowledged batches for this company.
                if cursor != 0:
                    self.fail(
                        cid,
                        ValueError('Manual review changed after partial publication; saved results and receipt retained for reconciliation'),
                        'preserving partially published repair plan',
                    )
                    return
                plan = self.inbox.plan(self.cid, cid)[0]
                self.inbox.discard_preflight_rejected_receipt(
                    self._receipt_for_plan(cid, plan), cursor=cursor)
                self.inbox.discard_plan(self.cid, cid)
                self.replan_attempts[cid] = self.replan_attempts.get(cid, 0) + 1
                self.replans.add(cid)
                self.engine.performance['review_conflict_replans'] = (
                    self.engine.performance.get('review_conflict_replans', 0) + 1)
                self.dashboard.writer_message('Refreshing changed reviews', self.companies[cid]['Company'])
                return
            # A nonzero cursor is durable evidence that an earlier portion of
            # this exact frozen plan was accepted.  A later ordinary write
            # failure must not discard the remaining operations or replace
            # their retry/release receipt with a newly planned request.
            # Retain the plan for explicit reconciliation, just as the typed
            # manual-conflict branch above does.
            if cursor != 0:
                self.fail(
                    cid,
                    ValueError('Publication failed after partial publication; saved plan, cursor and receipt retained for reconciliation'),
                    'preserving partially published repair plan',
                )
                return
            self.inbox.discard_plan(self.cid, cid)
            self.fail(cid, exc, 'syncing local changes')
            return
        self.engine._report_new_jobs(result)
        # A lost response or Ctrl+C before this transaction replays the same
        # keyed operations with the original timestamp and expectations.
        self.inbox.advance(self.cid, {cid: cursor + len(ops) for cid, cursor, ops in entries})
        self.engine.performance['sync_batches'] = self.engine.performance.get('sync_batches', 0) + 1
        self.planner.accept_commit()
        self.engine._checkpoint()

    def flush(self, full_only=False):
        while True:
            self._flush_pending(full_only=full_only)
            if not self.replans:
                return
            retry = sorted(self.replans)
            self.replans.clear()
            for cid in retry:
                try:
                    self.planner.reload_company(self.companies[cid])
                except Exception as exc:
                    self.fail(cid, exc, 'refreshing changed reviews')
                    continue
                self.stage(cid)
            # A replacement plan must not wait for another company to arrive.
            full_only = False

    def _flush_pending(self, full_only=False):
        if not self.pending:
            return
        active = [(cid, *self.inbox.plan(self.cid, cid)) for cid in self.pending if cid not in self.ignored]
        self.pending.clear()
        entries, size, count = [], 0, 0
        for cid, plan, cursor in active:
            while cursor < len(plan['operations']) and cid not in self.ignored:
                op = plan['operations'][cursor]
                cost = len(json.dumps(op, ensure_ascii=True).encode())
                # This is a conservative planning budget; the repository also
                # enforces the actual 2.2 MB encoded API payload limit.
                if entries and (count >= self.engine.batch_size or size + cost > 500_000):
                    self.upload(entries)
                    entries, size, count = [], 0, 0
                if cid in self.ignored or cid in self.replans:
                    break
                if entries and entries[-1][0] == cid:
                    entries[-1][2].append(op)
                else:
                    entries.append((cid, cursor, [op]))
                cursor += 1
                count += 1
                size += cost
        # Carry an undersized tail into the next company's batch. The frozen
        # operations and acknowledged cursor remain in SQLite until drained.
        if not full_only or count >= self.engine.batch_size or size >= 500_000:
            self.upload(entries)
        for cid, plan, _ in active:
            if cid not in self.ignored and cid not in self.replans:
                saved = self.inbox.plan(self.cid, cid)
                if saved[1] == len(plan['operations']):
                    if not self.finish(cid, plan):
                        self.pending.append(cid)
                else:
                    self.pending.append(cid)
        # Frequent full batches must not keep postponing the partial-batch
        # deadline. Only a complete drain resets this timer.
        if not full_only:
            self.last_sync = time.monotonic()
        self.refresh_queue_status()

    def sync_cycle_progress(self, force=False):
        stages = tuple(item['stage'] for item in self.cycle['companies'].values())
        # The last loop iteration may already have written the final status.
        # Forcing completion bypasses the timer, not this no-change check.
        if stages == self.synced_stages:
            return
        if not force and time.monotonic() - self.last_cycle_sync < self.interval:
            return
        self.engine._sync_cycle(self.cycle)
        self.synced_stages = stages
        self.last_cycle_sync = time.monotonic()

    def run(self, fetch_workers=5, assignment_window=100, sync_only=False, defer_sync=False, retry_blocked=False,
            retry_partial=False, retry_company_ids=None):
        self.engine.check_admitted_cycle(self.cycle, sync_only=sync_only)
        if not 1 <= fetch_workers <= MAX_FETCH_WORKERS or not 1 <= assignment_window <= 100:
            raise ValueError(f'Fetch workers must be 1-{MAX_FETCH_WORKERS} and assignment window 1-100')
        if sync_only and defer_sync:
            raise ValueError('Deferred fetching and sync-only cannot be combined')
        self.retry_blocked = retry_blocked
        self.dashboard = TerminalDashboard(fetch_workers)
        self.engine._dashboard = self.dashboard
        self.dashboard.start()
        self.refresh_company_controls()
        self.refresh_queue_status()
        completed = SimpleQueue()
        handled = set()
        snapshots = []
        prior_cycles = {}
        saved_ids = set(self.inbox.pending(self.cid, include_blocked=True))
        for cid, item in self.cycle['companies'].items():
            if retry_company_ids is not None and cid not in retry_company_ids:
                continue
            company = self.companies.get(cid)
            sheet_queued = company is not None and str(company.get('Scan State', '')).strip().casefold() == 'queued'
            saved = self.inbox.get(self.cid, cid) if cid in saved_ids else None
            if saved:
                payload, blocked = saved
                stale_scoped_payload = company is not None and _stale_scoped_taleo_payload(company, payload)
                failed_fetch_payload = (not payload.get('jobs')
                                        and payload.get('inventory_status') in {'failed', 'blocked', 'unsupported'})
                retry_fetch_payload = failed_fetch_payload or stale_scoped_payload
                sheet_retry = sheet_queued and (item.get('stage') in {'blocked', 'failed', 'unsupported'} or retry_fetch_payload)
                if blocked and not (retry_blocked or sheet_retry):
                    continue
                if (retry_blocked or sheet_retry) and not sync_only and retry_fetch_payload:
                    self.inbox.acknowledge(self.cid, cid)
                    saved = None
                    item['stage'] = 'queued'
                else:
                    self.inbox.unblock(self.cid, cid)
                    item['stage'] = 'inventory'
                    durable_failure = self.inbox.get_outcome_failure(self.cid, cid)
                    if durable_failure is not None:
                        item['outcome_failure'] = durable_failure
                    else:
                        item.pop('outcome_failure', None)
                    completed.put(cid)
                    continue
            if sheet_queued and item.get('stage') in {'blocked', 'failed', 'unsupported'}:
                item['stage'] = 'queued'
            if item['stage'] == 'inventory':
                item['stage'] = 'queued'  # Legacy interruption without a saved inventory.
            if sync_only or item['stage'] == 'complete':
                continue
            if item['stage'] == 'partial':
                if not retry_partial:
                    continue
                item['stage'] = 'queued'
            if item['stage'] != 'queued' and not retry_blocked:
                continue
            company = self.companies.get(cid)
            if company is None:
                self.fail(cid, ValueError('Company removed from workbook'), 'assigning company')
                continue
            if str(company.get('Company Status', '')).strip().casefold() in {'pause', 'paused', 'remove'}:
                item.update(stage='paused', reason='User paused company')
                continue
            if company.get('Claimed By') or company.get('Claim Token'):
                self.fail(cid, ValueError('Company has external claim'), 'assigning company')
                continue
            item['stage'] = 'queued'
            item.pop('outcome_failure', None)
            item.pop('case_evidence', None)
            item.pop('fetch_diagnostics', None)
            from .company_repair_checkpoint import FIELD, ZERO_FIELD, PUBLICATION_FIELD
            for companion in (FIELD, ZERO_FIELD, PUBLICATION_FIELD):
                item.pop(companion, None)
            # This lives beside the cycle checkpoint rather than the F6 inbox
            # payload, whose canonical bytes feed publication receipts.
            revision = company_source_revision(company)
            item['outcome_source_revision'] = revision
            workday_progress = (self._workday_progress(cid, revision, item.get('workday_retry_cycle'), prior_cycles)
                                if self.ordinary_scraper else None)
            snapshots.append((copy.deepcopy(company), workday_progress))
        self.cycle.pop('completed_at', None)
        self.cycle['status'] = 'In Progress'
        if self.before_apply is not None:
            self.cycle[STARTUP_REVIEW_INTAKE_PENDING] = True
        self.state.save_cycle(self.cycle)
        assignments = Queue(maxsize=max(fetch_workers, assignment_window))
        stop = Event()
        detail_work = CooperativeFetchWork(len(snapshots), max_pending=2 * fetch_workers, scope_id=self.cid)
        def feed():
            for snapshot in snapshots:
                while not stop.is_set():
                    try:
                        assignments.put(snapshot, timeout=.1)
                        break
                    except Full:
                        continue
                if stop.is_set():
                    return
            for _ in range(fetch_workers):
                while not stop.is_set():
                    try:
                        assignments.put(None, timeout=.1)
                        break
                    except Full:
                        continue
        def fetch_company(snapshot, slot):
            from .workday import bind_retry_progress

            company, workday_progress = snapshot
            cid = company['Company ID']
            self.dashboard.worker_fetching(slot, company['Company'])
            with detail_work.bind_worker(company['Company']), bind_retry_progress(workday_progress):
                try:
                    fetch = getattr(self.engine.fetcher, 'fetch_with_progress', None)
                    args = (str(company.get('ATS / Source', '')), company['Official Careers URL'], cid, company['Company'])
                    if fetch is not None:
                        result = fetch(*args, progress_factory=lambda source: BrowserProgress(
                            self.inbox, self.cid, cid, source))
                    else:
                        result = self.engine.fetcher(*args)
                    if not isinstance(result, Inventory):
                        raise ValueError('Invalid inventory')
                except Exception as exc:
                    result = Inventory('failed', reason=f'Fetch worker failed: {type(exc).__name__}')
            # The owning worker alone publishes the assembled inventory. A
            # durability failure must propagate rather than replace its result.
            failure = validate_outcome_failure(result.outcome_failure)
            case_evidence = self.inbox.save(self.cid, cid, inventory_payload(result, company),
                                            outcome_failure=failure, case_evidence=result.case_evidence, fetched=True)
            self.refresh_queue_status()
            # The envelope is durably stored beside, but not inside, the F6
            # inbox payload. The queue item remains only a live handoff.
            completed.put((cid, failure, result.verified_zero, case_evidence))
            self.dashboard.worker_handoff(
                slot, company['Company'], len(result.jobs), status=result.status,
                pending_urls=len(result.browser_pending_urls),
                discovery_incomplete=result.browser_discovery_incomplete)

        def worker(slot):
            try:
                while not stop.is_set():
                    try:
                        company = assignments.get(timeout=.1)
                    except Empty:
                        continue
                    if company is None:
                        # Sentinels follow every company assignment: helpers
                        # cannot take detail work while new companies wait.
                        try:
                            detail_work.help_until_finished(
                                stop, on_help=lambda name: self.dashboard.worker_assisting(slot, name))
                        finally:
                            self.dashboard.worker_assisting(slot, '')
                        return
                    try:
                        fetch_company(company, slot)
                    finally:
                        detail_work.company_done()
            except BaseException:
                # Wake helper/feeder exit paths even if unclaimed assignments
                # remain after a worker's durable inventory save fails.
                stop.set()
                raise
        pool = ThreadPoolExecutor(max_workers=fetch_workers + 1)
        try:
            producer = pool.submit(feed)
            workers = [pool.submit(worker, slot) for slot in range(1, fetch_workers + 1)]
            if self.before_apply is not None:
                # Fetch workers can save inventories while fresh review fields
                # are merging. Build the writer's view only after that merge.
                self.before_apply()
                self.cycle.pop(STARTUP_REVIEW_INTAKE_PENDING)
                self.state.save_cycle(self.cycle)
                self.planner = PlanningRepository(self.repo)
                self.companies = {row['Company ID']: row for row in self.planner.read('Companies')
                                  if row.get('Company ID')}
                self.refresh_company_controls()
            while True:
                try:
                    completed_item = completed.get(timeout=.1)
                    if isinstance(completed_item, tuple):
                        cid, failure, verified_zero, case_evidence = completed_item
                        fresh_handoff = True
                    else:
                        cid, failure = completed_item, None
                        case_evidence = self.inbox.get_case_evidence(self.cid, cid)
                        fresh_handoff = False
                except Empty:
                    if all(f.done() for f in workers):
                        # Surface durability failures; do not silently lose a
                        # successful fetch whose SQLite save failed.
                        for future in workers:
                            future.result()
                        producer.result()
                        break
                else:
                    handled.add(cid)
                    item = self.cycle['companies'][cid]
                    diagnostics = self.inbox.get_fetch_diagnostics(self.cid, cid)
                    if diagnostics:
                        item['fetch_diagnostics'] = diagnostics
                    else:
                        item.pop('fetch_diagnostics', None)
                    if case_evidence is not None:
                        item['case_evidence'] = case_evidence
                    else:
                        item.pop('case_evidence', None)
                    if fresh_handoff:
                        if failure is not None:
                            item['outcome_failure'] = failure
                        else:
                            item.pop('outcome_failure', None)
                        if self.ordinary_scraper:
                            from .company_repair_checkpoint import ZERO_FIELD, capture_zero_witness
                            if verified_zero is not None:
                                payload = self.inbox.get(self.cid, cid)[0]
                                witness = capture_zero_witness(item, payload, verified_zero)
                                if witness is not None:
                                    item[ZERO_FIELD] = witness
                            else:
                                item.pop(ZERO_FIELD, None)
                        from .wrapper_handoff import WRAPPER_CATEGORIES, capture_wrapper_observation
                        prior = item.get('wrapper_observation_sha256')
                        request = None
                        if failure and failure['category'] in WRAPPER_CATEGORIES and cid in self.companies:
                            payload = self.inbox.get(self.cid, cid)[0]
                            request = capture_wrapper_observation(self.cycle, self.companies[cid], item, payload)
                        else:
                            item.pop('wrapper_observation_sha256', None)
                        if item.get('wrapper_observation_sha256') != prior:
                            self.state.save_cycle(self.cycle, wrapper_request=request)
                    if defer_sync:
                        payload = self.inbox.get(self.cid, cid)[0]
                        item.update(
                            {k: v for k, v in payload.items() if k != 'jobs'}, stage='inventory', durable_inventory=True)
                        if self.ordinary_scraper:
                            from .company_repair_checkpoint import FIELD, capture_checkpoint
                            evidence = capture_checkpoint(self.cycle, cid, item, payload)
                            if evidence is not None:
                                item[FIELD] = evidence
                            else:
                                item.pop(FIELD, None)
                        self.state.save_cycle(self.cycle)
                        self.refresh_queue_status()
                    else:
                        self.stage(cid)
                if not defer_sync and self.pending:
                    count = sum(len(self.inbox.plan(self.cid, cid)[0]['operations']) - self.inbox.plan(self.cid, cid)[1]
                                for cid in self.pending)
                    if time.monotonic() - self.last_sync >= self.interval:
                        self.flush()
                    elif count >= self.engine.batch_size:
                        self.flush(full_only=True)
                if not defer_sync:
                    self.sync_cycle_progress()
            if not defer_sync:
                self.flush()
            self.sync_cycle_progress(force=True)
            self.dashboard.writer_message('Saved locally' if defer_sync else self.cycle['status'])
        finally:
            stop.set()
            pool.shutdown(wait=True, cancel_futures=True)
        result = self.engine.status(self.cid)
        attempted = handled | self.ignored
        result['attempted_company_ids'] = sorted(attempted)
        stages = [self.cycle['companies'][cid]['stage'] for cid in attempted]
        result['run_counts'] = {
            'new_jobs': self.dashboard.new_job_count,
            'successful': stages.count('complete'),
            'partial': stages.count('partial'),
            'skipped': len(set(self.cycle['companies']) - attempted),
            'failed': sum(stage in {'blocked', 'failed', 'unsupported'} for stage in stages),
            'pending': sum(stage in {'queued', 'inventory'} for stage in stages),
        }
        return result
