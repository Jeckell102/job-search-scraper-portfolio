"""Read-only live validation of the currently installed scraper wrapper."""
from __future__ import annotations

import json
import os
import inspect
import ast
import re
import sys
from difflib import SequenceMatcher
from datetime import datetime, timezone
from hashlib import sha256
from contextlib import closing
from pathlib import Path

from . import cli
from .ats import fetch_inventory, validate_outcome_failure
from .browser_scraper import with_browser_fallback
from .company_events import source_revision
from .integration_release import (assert_release_settled, source_tree_digest,
                                  config_tree_digest, dependency_manifest_digest, digest, _write_json, _read_json)



# Stable result schema for coordinator feedback.
# Stable result schema for coordinator feedback.
LIVE_VALIDATION_SCHEMA = 'ordinary-wrapper-live-validation-v1'
ATS_CLASSIFIER = 'src/job_search_helper/ats_job_path.py'
ATS_BOARD = 'https://jobs.atsautomation.com/'


def _utc():
    return datetime.now(timezone.utc).isoformat()


def candidate_execution_witness(project, candidate):
    """Find actual changed wrapper call targets, not mere dispatch-file loading.

    For a dispatcher-only route, the modified return must call a real
    provider function, imported from the same package. For changed provider
    modules, bind the actual changed function. A missing callable is a
    candidate defect rather than permission to claim fallback as validation.
    """
    project = Path(project)
    prefix = 'src/job_search_helper/'
    calls = set()
    sources = candidate['source_bytes']
    for name, source in sources.items():
        before = (project / name).read_bytes() if (project / name).exists() else b''
        old, new = before.decode().splitlines(), source.decode().splitlines()
        changed = {line for tag, _, _, lo, hi in SequenceMatcher(None, old, new, autojunk=False).get_opcodes()
                   if tag != 'equal' for line in range(lo+1, hi+1)}
        tree = ast.parse(source)
        if name == ATS_CLASSIFIER:
            request = candidate.get('request') or {}
            functions = [node for node in tree.body if isinstance(node, ast.FunctionDef)
                         and node.name == 'classify_job_path']
            if (set(sources) != {ATS_CLASSIFIER} or request.get('company_id') != 'COMP-65182'
                    or request.get('category') != 'pagination_regression'
                    or request.get('evidence_code') != 'successfactors_ats_listing_range_missing'
                    or len(functions) != 1 or functions[0].decorator_list or not changed):
                raise ValueError('ATS classifier differs from the admitted parser assignment.')
            calls.add((name, 'classify_job_path'))
        elif name == prefix+'ats.py':
            imports = {}
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.level == 1 and node.module and node.module.isidentifier():
                    for alias in node.names:
                        imports.setdefault(alias.asname or alias.name, set()).add(
                            (prefix+node.module+'.py', alias.name))
            for node in ast.walk(tree):
                if (isinstance(node, ast.Return) and node.lineno in changed
                        and isinstance(node.value, ast.Call) and isinstance(node.value.func, ast.Name)):
                    options = imports.get(node.value.func.id, set())
                    if len(options) == 1 and next(iter(options))[1].startswith('fetch_'):
                        calls.update(options)
        else:
            # A changed provider module must reach a concrete fetch entry,
            # not a generic helper that happens to run in browser fallback.
            if changed:
                for node in tree.body:
                    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith('fetch_'):
                        calls.add((name, node.name))
    expected = []
    for name, function in sorted(calls):
        path = project/name
        data = sources.get(name)
        if data is None:
            if not path.is_file() or path.is_symlink():
                raise ValueError('Tested wrapper references a missing provider module: '+name)
            data = path.read_bytes()
        if not any(isinstance(node,(ast.FunctionDef,ast.AsyncFunctionDef)) and node.name==function
                   for node in ast.walk(ast.parse(data))):
            raise ValueError('Tested wrapper references a missing provider callable: '+function)
        expected.append({'path':name,'function':function,'sha256':sha256(data).hexdigest()})
    if not expected:
        raise ValueError('No executable changed wrapper callable can be bound to the live scan.')
    return expected


def _handoff_binding(handoff, company_id, revision, release_id, journal):
    if (not isinstance(handoff, dict) or handoff.get('schema') != 'ordinary-wrapper-handoff-v1'
            or handoff.get('company_id') != company_id
            or handoff.get('source_revision') != revision
            or handoff.get('release_id') != release_id
            or handoff.get('release_manifest_sha256') != journal.get('manifest_sha256')
            or handoff.get('source_manifest_sha256') != journal['release']['source_manifest_sha256']):
        raise ValueError('Installed wrapper handoff identity changed')
    changed = handoff.get('changed_files')
    if not isinstance(changed, dict) or not changed:
        raise ValueError('No exact tested wrapper files in handoff')
    root = cli.PROJECT_ROOT.resolve()
    # Authenticate the dispatcher file in the fresh interpreter, not a module
    # already cached in the wrapper host before installation.
    loaded = Path(inspect.getsourcefile(fetch_inventory)).resolve()
    if loaded != root / 'src/job_search_helper/ats.py':
        raise ValueError('Scraper imported a different dispatcher')
    actual = {}
    for name, expected in changed.items():
        path = root / name
        if (path.parent != root / 'src/job_search_helper' or path.suffix != '.py'
                or not path.is_file() or path.is_symlink()):
            raise ValueError('Wrapper source file missing or outside its package')
        actual[name] = sha256(path.read_bytes()).hexdigest()
        if actual[name] != expected:
            raise ValueError('Loaded release differs from exact tested wrapper')
    expected_calls = handoff.get('expected_calls')
    if not isinstance(expected_calls,list) or not expected_calls:
        raise ValueError('Missing exact wrapper execution witness')
    if ATS_CLASSIFIER in changed or any(c['path'] == ATS_CLASSIFIER for c in expected_calls):
        exact = {'path': ATS_CLASSIFIER, 'function': 'classify_job_path', 'sha256': actual.get(ATS_CLASSIFIER)}
        if (company_id != 'COMP-65182' or set(changed) != {ATS_CLASSIFIER} or expected_calls != [exact]):
            raise ValueError('Installed ATS classifier witness differs from the admitted edit.')
    for call in expected_calls:
        path = root / call['path']
        if (path.parent != root/'src/job_search_helper' or path.is_symlink()
                or not path.is_file() or sha256(path.read_bytes()).hexdigest()!=call['sha256']):
            raise ValueError('Expected wrapper executable changed')
    version = handoff.get('candidate_version')
    candidate_files = handoff.get('candidate_files', changed)
    if version is not None and (not isinstance(candidate_files,dict) or version != digest(candidate_files)):
        raise ValueError('Installed wrapper candidate version does not bind tested bytes')
    if version is not None:
        for name, expected in candidate_files.items():
            path = root / name
            if (path.parent != root / 'src/job_search_helper' or path.is_symlink()
                    or not path.is_file() or sha256(path.read_bytes()).hexdigest()!=expected):
                raise ValueError('Installed corrected candidate differs from complete tested version')
    return {**({'candidate_version':version,'candidate_files':candidate_files} if version is not None else {}),
            'handoff_sha256': digest(handoff), 'operation_id': handoff['operation_id'],
            'task_id': handoff['task_id'], 'cycle_id': handoff['cycle_id'],
            'wrapper_version': handoff['wrapper_version'], 'changed_files': actual,
            'dispatcher_sha256': sha256(loaded.read_bytes()).hexdigest(),
            'source_manifest_sha256': journal['release']['source_manifest_sha256'],
            'scraper_pid': os.getpid()}


def run(company_id, revision, output, release_id, *, handoff_path=None):
    cli.load_environment(cli.PROJECT_ROOT / '.env')
    database = cli.state_path().resolve(strict=True)
    if cli.storage_backend() != 'sqlite':
        raise ValueError('Installed wrapper validation requires the SQLite runtime')
    output = Path(output).resolve()
    root = database.parent
    handoff = _read_json(Path(handoff_path)) if handoff_path else None
    proof = None
    with cli.writer_lock(root / cli.scraper_lock_name()):
        journal = assert_release_settled(root)
        if not journal or journal.get('state') != 'COMPLETE' or journal.get('release_id') != release_id:
            raise ValueError('The selected wrapper release is not installed')
        binding = journal['release']
        for key, measure in (('source_manifest_sha256', source_tree_digest),
                             ('config_sha256', config_tree_digest),
                             ('dependency_manifest_sha256', dependency_manifest_digest)):
            if measure(cli.PROJECT_ROOT) != binding[key]:
                raise ValueError('Installed wrapper release changed: ' + key)
        with closing(cli.get_repository(write=False, interactive=False)) as repository:
            matches = repository.matches('Companies', {'Company ID': company_id})
            if len(matches) != 1:
                raise ValueError('Installed wrapper validation company is missing or ambiguous')
            company = dict(matches[0][1])
            if source_revision(company) != revision:
                raise ValueError('Installed wrapper validation source revision changed')
            if handoff is not None:
                proof = _handoff_binding(handoff, company_id, revision, release_id, journal)
                proof.update(started_at=_utc())
                start = {**proof, 'company_id': company_id, 'source_revision': revision,
                         'release_id': release_id, 'state': 'STARTED'}
                _write_json(output.with_suffix('.started.json'), start)
            classifier_code = membership_code = None
            if proof is not None and ATS_CLASSIFIER in proof['changed_files']:
                from .ats_job_path import classify_job_path
                from .successfactors_sitemap import read_sitemap_membership
                if (company.get('Company') != 'ATS Corporation' or company.get('ATS / Source') != 'SuccessFactors'
                        or company.get('Official Careers URL') != ATS_BOARD):
                    raise ValueError('Installed ATS classifier requires its official board.')
                classifier_code = classify_job_path.__code__
                membership_code = read_sitemap_membership.__code__
            calls = []
            direct_outcomes = []
            def direct(*args, **kwargs):
                if proof is None:
                    return fetch_inventory(*args, **kwargs)
                profile = sys.getprofile()
                root_dir = cli.PROJECT_ROOT.resolve()
                targets = {(str(root_dir/c['path']),c['function']):c for c in handoff['expected_calls']}
                def observe_wrapper_call(frame,event,_arg):
                    if event == 'call':
                        call = targets.get((frame.f_code.co_filename,frame.f_code.co_name))
                        if call is not None and call['path'] == ATS_CLASSIFIER:
                            if (frame.f_code is not classifier_code or frame.f_back is None
                                    or frame.f_back.f_code is not membership_code):
                                return
                        if call is not None and call not in calls:
                            calls.append(call)
                sys.setprofile(observe_wrapper_call)
                try:
                    result = fetch_inventory(*args, **kwargs)
                finally:
                    sys.setprofile(profile)
                # Only authority-owned, structured statuses inform automatic
                # correction. Access/transport failures remain operational holds.
                typed = validate_outcome_failure(result.outcome_failure)
                category = typed.get('category') if typed else None
                operational = (result.status in {'blocked', 'error'}
                               or category in {'access_denied','temporary_transport'}
                               or bool(re.search(r'(?i)captcha|human.verification|challenge|access.denied|'
                                                 r'forbidden|authentication|login|unauthori[sz]ed|timeout|'
                                                 r'network|connection|transport|temporar|rate.limit|HTTP [45]|'
                                                 r'non.success response|source.denied access|out.of.scope URL',
                                                 result.reason or '')))
                contract_defect = result.reason in {
                    'Independent wrapper returned an invalid inventory.',
                    'Independent wrapper did not prove a nonempty inventory.',
                    'Independent wrapper returned duplicate or mismatched posting identity.',
                }
                direct_outcomes.append({'status':result.status,
                                        'count':len(result.jobs) if isinstance(result.jobs,list) else 0,
                                        'verified_zero':bool(result.verified_zero),
                                        'failure_category':category, 'operational_hold':operational,
                                        'contract_defect':contract_defect})
                return result
            inventory = with_browser_fallback(direct if proof is not None else fetch_inventory)(
                company.get('ATS / Source', ''), company.get('Official Careers URL', ''),
                company_id, company.get('Company', ''),
            )
            if proof is not None:
                if (_handoff_binding(handoff, company_id, revision, release_id,
                                      assert_release_settled(root)) !=
                        {k: v for k, v in proof.items() if k != 'started_at'}):
                    raise ValueError('Wrapper binding changed during the scan')
                proof['completed_at'] = _utc()
                proof['wrapper_invocations'] = calls
                proof['direct_outcomes'] = direct_outcomes
    jobs = inventory.jobs if isinstance(inventory.jobs, list) else []
    passed = inventory.status == 'complete' and (bool(jobs) or bool(inventory.verified_zero))
    result = {
        'schema': LIVE_VALIDATION_SCHEMA,
        'result': 'PASS' if passed else 'FAIL',
        'company_id': company_id,
        'release_id': release_id,
        'source_revision': revision,
        'status': inventory.status,
        'count': len(jobs),
        'verified_zero': inventory.verified_zero,
        'reason': inventory.reason,
        'source_url': inventory.source_url,
        'ats': inventory.ats,
    }
    if proof is not None:
        result.update(proof, state='COMPLETED')
        if not proof['wrapper_invocations']:
            result.update(result='FAIL', reason='Exact admitted wrapper was not invoked; fallback is not a validation proof.')
        elif not proof['direct_outcomes'] or not all(
                d['status']=='complete' and (d['count'] or d['verified_zero'])
                for d in proof['direct_outcomes']):
            result.update(result='FAIL', reason='Admitted wrapper ran but its direct inventory was incomplete; fallback cannot promote it.')
            # A clean complete fallback demonstrates the source is reachable
            # while the invoked wrapper fails to return it. Alternatively a
            # native typed engineering witness may identify an actual defect.
            # Ambiguous access/transport failures never authorize correction.
            engineering = {'adapter_regression','pagination_regression','full_description_regression'}
            direct = proof['direct_outcomes']
            result['measured_candidate_defect'] = bool(direct
                and not any(d['operational_hold'] for d in direct)
                and any((d['failure_category'] in engineering or d['contract_defect'] or
                         passed and d['status'] in {'partial','unsupported'})
                        and not (d['status']=='complete' and (d['count'] or d['verified_zero']))
                        for d in direct))
    _write_json(output, result)
    print(json.dumps(result, sort_keys=True))
    return result
