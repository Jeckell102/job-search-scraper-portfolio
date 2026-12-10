"""Allow the one saved full scan named by a sealed maintenance release to resume."""

from pathlib import Path

from .integration_release import _read_json, digest


def verified_resume(state_path, cycle, runtime):
    if (not runtime or runtime.get('state') != 'COMPLETE' or cycle.get('all') is not True
            or cycle.get('status') != 'In Progress'
            or not str(cycle.get('start_request_id') or '').startswith('start-')
            or any(key in cycle for key in ('company_event', 'repair_retry', 'operator_request',
                                            'temporary_retry', 'selected_retry_reservation_sha256'))):
        return False
    root = Path(state_path).resolve(strict=True).parent
    journal = _read_json(root / 'integration-release-journal.json')
    release_id = runtime['release_id']
    record = root / 'native-runtime-releases' / release_id
    if (journal.get('state') != 'COMPLETE' or journal.get('kind') != 'native-source-maintenance'
            or journal.get('release_id') != release_id or journal.get('record') != str(record)
            or not record.is_dir() or record.resolve() != record):
        return False
    manifest = _read_json(record / 'manifest.json')
    if manifest.get('purpose') != 'local-sheet-resume':
        return False
    receipt = _read_json(record / 'receipt.json')
    if (digest(manifest) != journal['manifest_sha256'] or digest(receipt) != journal['receipt_sha256']
            or receipt.get('manifest_sha256') != journal['manifest_sha256']
            or receipt.get('release') != journal.get('release')):
        raise ValueError('The sealed resume approval changed after maintenance.')
    approval = manifest.get('paused_cycle_resume') or {}
    expected = {
        'cycle_id': cycle['id'], 'request_id': cycle['start_request_id'],
        'checkpoint_sha256': digest(cycle), 'previous_runtime': cycle.get('runtime_binding'),
    }
    if any(approval.get(key) != value for key, value in expected.items()):
        return False
    prior = expected['previous_runtime']
    if (not prior or prior.get('release_id') != manifest.get('predecessor_release_id')
            or prior.get('config_sha256') != runtime.get('config_sha256')
            or prior.get('dependency_manifest_sha256') != runtime.get('dependency_manifest_sha256')):
        return False
    workflows = root / 'scrape-first-pass'
    pointer = _read_json(workflows / 'latest.json')
    workflow_id = approval.get('workflow_id')
    saved = workflows / str(workflow_id) / 'workflow.json'
    if saved.parent.parent != workflows or saved.resolve() != saved or pointer.get('workflow') != str(saved):
        return False
    workflow = _read_json(saved)
    return (workflow.get('workflow_id') == workflow_id and workflow.get('cycle_id') == cycle['id']
            and workflow.get('stage') == 'SCRAPING' and not workflow.get('review_run_id'))
