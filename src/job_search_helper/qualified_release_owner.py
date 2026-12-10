"""Use the independently approved release from a fresh admitted scraper."""

import json
import fcntl
import os
from pathlib import Path
import subprocess
import threading
from contextlib import closing, nullcontext

from .release_controller import release_and_schedule_qualified
from .release_qualification import open_release_qualification_owner


_WORKER_REPORT = 'Qualified repair retry: '
_SCHEDULE_STATES = {
    'REQUEST_WRITTEN', 'REQUEST_ALREADY_DURABLE', 'REQUEST_ALREADY_ADMITTED',
    'WAITING_SAFE_REQUEST_BOUNDARY',
}
_WORKER_STATES = {
    'COMPLETE', 'WAITING_FOR_EXACT_RETRY', 'RETRY_INVENTORY_HELD', 'RETRY_PUBLICATION_HELD',
}


class UnfinishedScrapeWork(ValueError):
    """Saved work still owns the shared runtime."""


def release_and_continue_qualified(project_root, candidate_root, database, record_root, manifest,
                                   *, approval_path, approval_fd, owner_identity, approval_sha256,
                                   current_source_revision, dependency_digest, verify, source_only=False, action_guard=nullcontext, background=False):
    """Install the approved release, then follow its retry in the measured launcher."""
    _launcher(project_root)  # Refuse an unavailable launcher before installing.
    with open_release_qualification_owner(
        approval_path, approval_fd, expected_owner_identity=owner_identity,
        approved_receipt_sha256=approval_sha256,
    ) as qualification_owner:
        with action_guard():
            release = release_and_schedule_qualified(
                project_root, candidate_root, database, record_root, manifest,
                qualification_owner=qualification_owner, current_source_revision=current_source_revision,
                dependency_digest=dependency_digest, verify=verify,
                source_only=source_only, preinstall_guard=lambda exact: _require_idle_installation(Path(database), exact),
            )
    return continue_scheduled_qualified(project_root, release, approval_path, approval_fd, owner_identity,
                                       approval_sha256, database=database, action_guard=action_guard, background=background)


def _launcher(project_root):
    launcher = Path(project_root).resolve() / 'job-search-scraper'
    if launcher.is_symlink() or not launcher.is_file() or not os.access(launcher, os.X_OK):
        raise ValueError('Qualified retry requires the installed scraper launcher')
    return launcher


def read_active_retry_binding(database, manifest, *, approval_path, approval_fd, owner_identity, approval_sha256):
    """Recover the exact retry identity from a completed installation before scheduling."""
    from .integration_release import (
        _completed_receipt, _read_json, assert_active_release_binding, canonical_manifest, digest, release_binding,
    )
    from .release_controller import _retry_binding

    manifest = canonical_manifest(manifest)
    with open_release_qualification_owner(
        approval_path, approval_fd, expected_owner_identity=owner_identity,
        approved_receipt_sha256=approval_sha256,
    ) as owner:
        owner.require(manifest)
        journal = assert_active_release_binding(Path(database).parent, release_binding(manifest))
        record = Path(journal['record'])
        if (_read_json(record/'manifest.json') != manifest or journal.get('manifest_sha256') != digest(manifest)):
            raise ValueError('Active release differs from the selected manifest.')
        return _retry_binding(_completed_receipt(record/'receipt.json', journal, manifest, require_digest=True))


def continue_scheduled_qualified(project_root, release, approval_path, approval_fd, owner_identity, approval_sha256,
                                 *, database=None, action_guard=nullcontext, background=False):
    """Continue the exact durable intent in a fresh worker, without reinstalling or rereading a marker."""
    from .cli import state_path
    from .release_controller import _read_qualified_retry_intent, _require_qualified_retry

    if release['state'] not in _SCHEDULE_STATES:
        return {'release': release, 'retry': None}
    database = Path(database) if database is not None else state_path()
    launcher = _launcher(project_root)
    with open_release_qualification_owner(
        approval_path, approval_fd, expected_owner_identity=owner_identity,
        approved_receipt_sha256=approval_sha256,
    ) as owner:
        binding = _read_qualified_retry_intent(database, release['attempt_id'])
        if (binding['release']['release_id'] != release['release_id']
                or any(binding[k] != release[k] for k in ('failed_request_id', 'company_id', 'source_revision'))):
            raise ValueError('The selected retry does not match the installed release.')
        _require_qualified_retry(database, binding, owner)
        argv = [str(launcher), 'continue-qualified-repair',
                '--attempt-id', release['attempt_id'],
                '--qualification-owner-path', str(approval_path),
                '--qualification-owner-fd', str(approval_fd),
                '--qualification-owner-device', str(owner_identity[0]),
                '--qualification-owner-inode', str(owner_identity[1]),
                '--qualification-receipt-sha256', approval_sha256]
        if background:
            directory = database.parent / 'repair-retry' / 'workers'
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            attempt = binding['attempt_id']
            guard = directory / (attempt + '.lock')
            fd = os.open(guard, os.O_NOFOLLOW | os.O_CREAT | os.O_WRONLY, 0o600)
            with os.fdopen(fd, 'w') as lease:
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return {'release': release, 'retry': {'state': 'WAITING_FOR_EXACT_RETRY'}}
                with action_guard(), (directory / (attempt + '.log')).open('ab') as log:
                    process = subprocess.Popen(argv, cwd=project_root, pass_fds=(approval_fd, fd),
                                               start_new_session=True, stdin=subprocess.DEVNULL,
                                               stdout=log, stderr=subprocess.STDOUT)
                # Foreground CLI invocations keep their old result contract.
                # Supervised work is confirmed later by the saved exact-company
                # inventory and delivery receipts, independently of this process.
                threading.Thread(target=process.wait, daemon=True).start()
            return {'release': release, 'retry': {'state': 'WAITING_FOR_EXACT_RETRY'}}
        execution = subprocess.run(argv, cwd=project_root, pass_fds=(approval_fd,), text=True,
                                   capture_output=True, check=True)
    reports = [line.removeprefix(_WORKER_REPORT) for line in execution.stdout.splitlines()
               if line.startswith(_WORKER_REPORT)]
    if len(reports) != 1:
        raise RuntimeError('Qualified retry worker did not return one scoped report')
    retry = json.loads(reports[0])
    if not isinstance(retry, dict) or retry.get('state') not in _WORKER_STATES:
        raise RuntimeError('Qualified retry worker returned an invalid state')
    if retry['state'] == 'COMPLETE':
        outcome = retry.get('outcome', {})
        identity = outcome.get('identity', {})
        if outcome.get('outcome') != 'COMPLETE' or any(
                identity.get(key) != release[source] for key, source in (
                    ('attempt_id', 'attempt_id'), ('release_version', 'release_id'),
                    ('failed_request_id', 'failed_request_id'), ('company_id', 'company_id'),
                    ('source_revision', 'source_revision'))):
            raise RuntimeError('Qualified retry worker completed a different release or attempt')
    return {'release': release, 'retry': retry}


def _require_idle_installation(database, manifest):
    """Install when the scraper is idle; stale checkpoints do not own it."""
    from .cli import job_database_path, state_path, writer_lock
    from .engine import State
    from .inbox import InventoryInbox
    from .integration_release import assert_release_settled
    from .retained_work_runner import assert_normal_lifecycle_not_held
    from .scan_request import _cycle_views, _unfinished_from_views
    from .sqlite_repository import SQLiteRepository

    database = database.resolve(strict=True)
    root = database.parent
    jobs = job_database_path() if database == state_path().resolve() else root / 'jobs.sqlite3'
    with writer_lock(root / 'writer.lock'):
        assert_normal_lifecycle_not_held(root, jobs)
        active = assert_release_settled(root)
        if active and active['state'] == 'COMPLETE' and active['release_id'] == manifest['release_id']:
            # An idempotent activation replay replaces no files.
            return
        destination = InventoryInbox.destination_id(root / 'inventories.sqlite3')
        with (closing(State(database, readonly=True)) as state,
              closing(SQLiteRepository(jobs, destination, readonly=True)) as repository):
            failed_request_id = str(manifest.get('failed_request_id', ''))
            stale_wrapper_checkpoint = failed_request_id.startswith('ordinary-wrapper:')
            if _unfinished_from_views(*_cycle_views(repository, state)) and not stale_wrapper_checkpoint:
                raise UnfinishedScrapeWork('Unfinished scrape work keeps the current runtime on hold')
