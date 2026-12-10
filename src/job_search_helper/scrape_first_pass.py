#!/usr/bin/env python3
"""Scrape, verify publication, and run title review with Codex Luna Medium.

Only existing managed commands change job data. This controller owns its own
workflow journal and model input/output files, never the scraper's databases.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
import uuid

MODEL = 'gpt-5.6-luna'
EFFORT = 'medium'
PROMPT_ID = os.environ.get('JOB_SEARCH_AI_PROMPT_ID', '')
FINISHED = {'Complete', 'Complete with exceptions'}
DRAINED = {'DRAINED', 'DRAINED_WITH_EXCEPTIONS'}
REPAIR_POLL_SECONDS = 5
HERE = Path(__file__).resolve().parent
# The Linux desktop package includes the same executable used by its tasks,
# but ordinary login shells do not inherit the app's augmented PATH.
DESKTOP_CODEX_PATHS = (Path('/usr/lib/chatgpt/resources/codex'),)


class Blocked(RuntimeError):
    pass


def resolve_codex(requested=None):
    """Honor explicit configuration, then PATH, then an installed desktop CLI.

    Never silently substitute another binary for a broken explicit override.
    Return None for automatic discovery failure so read-only status still works.
    """
    override = requested or os.environ.get('JOB_SEARCH_CODEX')
    if override:
        found = shutil.which(str(Path(override).expanduser()))
        if found:
            return str(Path(found).absolute())
        raise Blocked(f'Configured Codex executable is missing or not executable: {override}. '
                      'Correct --codex or JOB_SEARCH_CODEX.')
    found = shutil.which('codex')
    if found:
        return str(Path(found).absolute())
    for candidate in DESKTOP_CODEX_PATHS:
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    return None


def now():
    return datetime.now(timezone.utc).isoformat()


def atomic(path, value):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(path.name + '.' + uuid.uuid4().hex + '.tmp')
    with temporary.open('x', encoding='utf-8') as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2)
        handle.write('\n')
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


@contextmanager
def exclusive(path, *, retry_after=0, busy_message='Another pipeline controller is active. Use status; do not remove locks.'):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with path.open('a') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            if not retry_after:
                raise Blocked(busy_message) from exc
            time.sleep(retry_after)
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as retry:
                raise Blocked(busy_message) from retry
        try:
            yield handle
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def parse_json_file(path):
    # Managed commands sometimes print progress before their final JSON object.
    raw = path.read_text(encoding='utf-8')
    decoder = json.JSONDecoder()
    for index, char in enumerate(raw):
        if char != '{' or (index and raw[index - 1] != '\n'):
            continue
        try:
            value, end = decoder.raw_decode(raw[index:])
            if isinstance(value, dict) and not raw[index + end:].strip():
                return value
        except ValueError:
            pass
    raise Blocked(f'No complete JSON receipt in {path}')


def company_intake_handoff(root):
    """Read a dispatcher handoff before creating any scrape workflow."""
    path = Path(root) / 'company-intake-handoff.json'
    if not path.exists():
        return None
    try:
        value = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        raise Blocked('Company intake handoff is unreadable; no scrape was started.') from exc
    if (not isinstance(value, dict) or set(value) != {'request_id', 'request_digest'}
            or not all(isinstance(value[key], str) and value[key] for key in value)):
        raise Blocked('Company intake handoff is invalid; no scrape was started.')
    try:
        from job_search_helper.scan_request import _read_request
        from job_search_helper.company_events import _json_digest
        from job_search_helper.company_intake_dispatcher import is_event_bound_company_request
        request, company_ids = _read_request(Path(root).parent / 'next-scan.json')
    except (OSError, ValueError) as exc:
        raise Blocked('Company intake request is unreadable; no scrape was started.') from exc
    if (not is_event_bound_company_request(request) or len(company_ids) != 1
            or request.get('request_id') != value['request_id']
            or _json_digest(request) != value['request_digest']):
        raise Blocked('Company intake handoff does not match the durable request.')
    return value


def extract_prompt(events):
    """Use actual successful connector bytes, never a model's summary of policy."""
    documents = []

    def collect_text(node):
        if isinstance(node, dict):
            if isinstance(node.get('textRun'), dict):
                return node['textRun'].get('content', '')
            if isinstance(node.get('text'), str) and ('startIndex' in node or 'endIndex' in node):
                return node['text'] + '\n'
            return ''.join(collect_text(v) for v in node.values())
        if isinstance(node, list):
            return ''.join(collect_text(v) for v in node)
        return ''

    for event in events:
        item = event.get('item', {})
        if event.get('type') != 'item.completed' or item.get('type') != 'mcp_tool_call':
            continue
        if item.get('status') != 'completed' or item.get('error'):
            continue
        if not any(name in item.get('tool', '') for name in ('get_document', 'fetch')):
            continue
        result = item.get('result') or {}
        if result.get('isError'):
            continue
        data = result.get('structured_content') or result.get('structuredContent') or {}
        found_id = data.get('documentId') or data.get('document_id')
        url = data.get('document_url', '')
        if found_id != PROMPT_ID and f'/document/d/{PROMPT_ID}' not in url:
            continue
        # Prefer body/paragraphs over duplicate tab representations.
        content = data.get('paragraphs') or data.get('body') or data.get('tabs') or data
        value = collect_text(content)
        if len(value) > 1000 and 'FIRST PASS' in value and 'RESCUE' in value and 'PASS' in value:
            documents.append(value)
    if not documents:
        raise Blocked('Live AI Prompt was not returned by Google Drive. No review may start.')
    return documents[-1]


def read_events(path):
    events = []
    if path.exists():
        for line in path.read_text(encoding='utf-8').splitlines():
            try:
                events.append(json.loads(line))
            except ValueError:
                pass  # A killed process may leave a partial final line.
    return events


def session_id(events):
    ids = {e.get('thread_id') for e in events if e.get('type') == 'thread.started'}
    ids.discard(None)
    if len(ids) != 1:
        raise Blocked('No unique Codex session receipt; inspect the log before restarting.')
    return ids.pop()


def verify_completion(result, ownership, proof, workflow_id, started_at):
    if result.get('state') not in DRAINED:
        raise Blocked('The AI task reports incomplete work: ' + result.get('summary', 'see task logs'))
    run_id = result.get('run_id')
    if not run_id or ownership != {'workflow_id': workflow_id, 'run_id': run_id}:
        raise Blocked("The AI result does not match this workflow's saved run ownership.")
    run = proof.get('run', {})
    checkpoint = proof.get('checkpoint', {})
    counts = checkpoint.get('passes', {}).get('1', {})
    if (run.get('run_id') != run_id or run.get('stage') != 1 or run.get('state') != 'drained'
            or proof.get('started_at', 0) < started_at
            or checkpoint.get('run_id') != run_id
            or checkpoint.get('run', {}).get('state') != 'drained'):
        raise Blocked("Managed runtime does not verify completion of this AI task's run.")
    if any(counts.get(k) != 0 for k in ('ready', 'claimed', 'pending_writeback', 'pending_publication')):
        raise Blocked('The managed finish checkpoint still has unfinished review or delivery work.')
    if counts.get('upstream_active') != []:
        raise Blocked('The managed finish checkpoint has unverified upstream work.')
    exceptions = counts.get('conflicts', 0) or counts.get('deferred', 0) or counts.get('publication', {}).get('Conflict', 0)
    if exceptions and result['state'] != 'DRAINED_WITH_EXCEPTIONS':
        raise Blocked('The AI result omitted exceptions recorded by the managed reviewer.')
    return result['state']


def pending_publication_counts(status):
    fields = ('ordinary_pending_cells', 'ordinary_pending_rows')
    if any(field in status for field in fields):
        return tuple(status.get(field) for field in fields)
    return status.get('pending_cells'), status.get('pending_rows')


def publication_ready(status):
    counts = pending_publication_counts(status)
    return (status.get('configured_backend') == 'sqlite' and status.get('ready') is True
            and all(type(count) is int and count == 0 for count in counts)
            and not status.get('last_error'))


def queued_scoped_repair(state_directory, target, *, ordinary=False):
    """Pin the exact already queued scoped origin, when selected by the operator."""
    path = Path(state_directory) / 'next-scan.json'
    if path.is_symlink():
        raise Blocked('Pending scan request may not be a symlink.')
    if not path.exists():
        return {}
    from job_search_helper.scan_request import _read_request, request_fingerprint

    request, ids = _read_request(path)
    request_id = request['request_id']
    if not request_id.startswith('ordinary-wrapper:'):
        return {}
    from job_search_helper.wrapper_handoff import SCOPED_WRAPPER_REQUEST_ID

    if (not SCOPED_WRAPPER_REQUEST_ID.fullmatch(request_id)
            or not (ordinary or target and ids == [target['company_id']]
                    and request.get('source_revision') == target['source_revision'])
            or not ids or len(ids) != 1
            or not isinstance(request.get('operator_request'), dict)):
        raise Blocked('The scoped wrapper scan request requires a fresh workflow with its exact Company and source revision.')
    return {'repair_origin_request_id': request_id,
            'repair_origin_request_fingerprint': request_fingerprint(request, ids)}


def repair_snapshot(value, cycle_id):
    """Read the exact status contract without deriving ownership from row text."""
    if (not isinstance(value, dict) or value.get('origin_cycle_id') != cycle_id
            or type(value.get('admission_closed')) is not bool or type(value.get('busy')) is not bool
            or not isinstance(value.get('repairs'), list)):
        raise Blocked('Repair status does not identify this workflow’s original scrape.')
    companies = set()
    children = set()
    rows = []
    for row in value['repairs']:
        if not isinstance(row, dict):
            raise Blocked('Repair status contains an invalid attempt.')
        request = row.get('request_id')
        company = row.get('company_id')
        state = row.get('state')
        detail = row.get('detail')
        retry = row.get('retry_cycle_id')
        if (not isinstance(request, str) or not request
                or not isinstance(company, str) or not company or company in companies
                or state not in ('pending', 'confirmed', 'exception') or not isinstance(detail, str)
                or state == 'confirmed' and retry is None
                or retry is not None and (not isinstance(retry, str) or not retry
                                          or retry == cycle_id or retry in children)):
            raise Blocked('Repair status contains an invalid or ambiguous attempt.')
        companies.add(company)
        current = {'request_id': request, 'company_id': company, 'state': state, 'detail': detail}
        if retry is not None:
            children.add(retry)
            current['retry_cycle_id'] = retry
        rows.append(current)
    return {'origin_cycle_id': cycle_id, 'admission_closed': value['admission_closed'],
            'busy': value['busy'], 'repairs': sorted(rows, key=lambda row: (row['request_id'], row['company_id']))}


class Controller:
    def __init__(self, args):
        self.args = args
        self.project = Path(args.project).expanduser().resolve()
        self.python = self.project / '.venv/bin/python'
        if not self.python.is_file() or not os.access(self.python, os.X_OK):
            raise Blocked(f'Scraper Python is missing or not executable: {self.python}. '
                          'Restore this project\'s virtual environment before running.')
        # AI installation, configuration, and quota must never gate collection.
        # Resolve only for status or when the workflow reaches AI review.
        self.codex = None
        self.journal = 'workflow.json'
        self.env = {**os.environ, 'PYTHONPATH': os.pathsep.join((str(self.project / 'src'), str(self.project))),
                    'PYTHONUNBUFFERED': '1', 'PYTHONNOUSERSITE': '1'}
        self.state = None
        self.work = None
        self.sequence = 0
        self.controller_lock = None
        self.scraper_admission_fd = None
        descriptor = os.environ.get('JSH_SCRAPER_ADMISSION_FD')
        if descriptor:
            try:
                self.scraper_admission_fd = int(descriptor)
                os.fstat(self.scraper_admission_fd)
            except (OSError, TypeError, ValueError) as exc:
                raise Blocked('Inherited scraper admission descriptor is invalid.') from exc
        self.heartbeat_at = time.monotonic()

    def owns_scraper_admission(self):
        if self.scraper_admission_fd is None:
            return False
        try:
            os.fstat(self.scraper_admission_fd)
        except OSError:
            return False
        return True

    def scraper_busy(self, info):
        return bool(info.get('scraper_busy')) and not self.owns_scraper_admission()

    def release_scraper_admission(self):
        """Release the controller duplicate only after its scan child exits."""
        descriptor, self.scraper_admission_fd = self.scraper_admission_fd, None
        if descriptor is not None:
            try:
                os.close(descriptor)
            except OSError:
                pass
        for name in ('JSH_SCRAPER_ADMISSION_FD', 'JSH_SCRAPER_ADMISSION_PATH',
                     'JSH_SCRAPER_RUNTIME_BINDING'):
            os.environ.pop(name, None)
            self.env.pop(name, None)

    def announce(self, text):
        print(f'[{now()}] {text}', flush=True)

    def save(self, **changes):
        self.state.update(changes, updated_at=now())
        atomic(self.work / getattr(self, 'journal', 'workflow.json'), self.state)

    def command(self, argv, name, *, input_text=None, timeout=1800, heartbeat=False,
                check=True, fixed_output=None, inherit_scraper_admission=False):
        self.sequence += 1
        stamp = f'{time.time_ns()}-{self.sequence}-{name}'
        out = fixed_output or self.work / (stamp + '.stdout')
        err = self.work / (stamp + '.stderr')
        self.announce(f'{name}; log: {out.name}')
        started = time.monotonic()
        next_progress = started + 60
        stdin_file = None
        if input_text is not None:
            input_path = self.work / (stamp + '.input.txt')
            input_path.write_text(input_text, encoding='utf-8')
            stdin_file = input_path.open('r', encoding='utf-8')
        try:
            with out.open('w', encoding='utf-8') as stdout, err.open('w', encoding='utf-8') as stderr:
                inherited = (() if self.controller_lock is None
                             else (self.controller_lock.fileno(),))
                if inherit_scraper_admission:
                    if not self.owns_scraper_admission():
                        raise Blocked('Scrape worker requires the controller admission descriptor.')
                    inherited = (*inherited, self.scraper_admission_fd)
                process = subprocess.Popen(argv, cwd=self.project, env=self.env,
                    stdin=stdin_file or subprocess.DEVNULL,
                    stdout=None if name == 'scrape' else stdout, stderr=stderr,
                    start_new_session=True,
                    pass_fds=inherited)
                try:
                    while process.poll() is None:
                        elapsed = time.monotonic() - started
                        if elapsed > timeout:
                            raise Blocked(f'{name} exceeded its timeout. See {out} and {err}.')
                        if time.monotonic() >= next_progress:
                            self.announce(f'{name} still running ({int(elapsed)} seconds); logs are updating.')
                            next_progress = time.monotonic() + 60
                        if heartbeat and time.monotonic() - self.heartbeat_at > 240:
                            self.review_command('heartbeat')
                            self.heartbeat_at = time.monotonic()
                        time.sleep(0.5)
                except BaseException:
                    os.killpg(process.pid, signal.SIGINT)
                    try:
                        process.wait(timeout=30)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGTERM)
                        try:
                            process.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            os.killpg(process.pid, signal.SIGKILL)
                            process.wait()
                    raise
        finally:
            if stdin_file:
                stdin_file.close()
        if check and process.returncode:
            raise Blocked(f'{name} exited {process.returncode}. See {out} and {err}.')
        return process.returncode, out

    def probe(self):
        # Read-only compact output: avoid dumping all historical company records.
        result = subprocess.run([str(self.python), str(HERE / 'pipeline_probe.py')], cwd=self.project,
                                env=self.env, text=True, capture_output=True, timeout=60)
        if result.returncode:
            raise Blocked('Cannot inspect installed scraper state: ' + result.stderr[-1000:])
        return json.loads(result.stdout)

    def probe_repairs(self, *, close=False):
        cycle_id = self.state['cycle_id']
        argv = [str(self.python), str(HERE / 'pipeline_probe.py'), 'repair-status',
                self.state['workflow_id'], cycle_id]
        if close:
            argv.append('--close')
        result = subprocess.run(argv, cwd=self.project, env=self.env, text=True,
                                capture_output=True, timeout=30)
        if result.returncode:
            raise Blocked('Cannot verify repair status: ' + result.stderr[-1000:])
        return repair_snapshot(json.loads(result.stdout), cycle_id)

    def helper(self, *args, timeout=1800):
        _, path = self.command([str(self.project / 'job-search-scraper'), *args],
                               '-'.join(args[:2]), timeout=timeout)
        return parse_json_file(path)

    def review_command(self, action, *args, fixed_output=None):
        argv = [str(self.project / 'job-search-reviewer'), action, '--pass', '1']
        if self.state.get('review_run_id'):
            argv += ['--run-id', self.state['review_run_id']]
        elif action != 'start':
            raise Blocked('Missing this controller\'s managed review run ID.')
        try:
            _, path = self.command([*argv, *args], 'review-' + action, fixed_output=fixed_output)
        except Blocked as heartbeat_error:
            # A paused AI task can outlive the review lease.  Heartbeat is
            # deliberately strict and cannot reactivate an expired run, but
            # the exact saved run ID is still the only safe owner to resume.
            # Reactivate that same run, then retry the heartbeat once.  If the
            # admission failure is unrelated to lease expiry, the resume
            # command will fail and the original heartbeat error is retained.
            if action != 'heartbeat' or not self.state.get('review_run_id'):
                raise
            try:
                self.command([
                    str(self.project / 'job-search-reviewer'), 'start', '--pass', '1',
                    '--run-id', self.state['review_run_id'],
                ], 'review-resume')
                _, path = self.command([*argv, *args], 'review-heartbeat-retry')
            except Blocked:
                raise heartbeat_error
        result = parse_json_file(path)
        if action == 'status':
            if result.get('run', {}).get('run_id') != self.state.get('review_run_id'):
                raise Blocked('Status receipt does not identify this managed run.')
            return result
        if result.get('pass') != 1 or not result.get('run_id'):
            raise Blocked('Managed reviewer returned no FIRST PASS identity receipt.')
        if self.state.get('review_run_id') and result['run_id'] != self.state['review_run_id']:
            raise Blocked('Managed reviewer returned a different run ID; preserve its receipt.')
        return result

    def codex_command(self, prompt, name, *, schema=None, connectors=False, heartbeat=False):
        argv = [self.codex, 'exec', '--sandbox', 'read-only', '--skip-git-repo-check',
                '--ephemeral', '-m', MODEL, '-c', f'model_reasoning_effort="{EFFORT}"', '--json']
        if not connectors:
            argv += ['--ignore-user-config']
        response = self.work / (uuid.uuid4().hex + '-model-response.json')
        argv += ['-o', str(response)]
        if schema is not None:
            schema_path = self.work / (uuid.uuid4().hex + '-schema.json')
            atomic(schema_path, schema)
            argv += ['--output-schema', str(schema_path)]
        _, log = self.command([*argv, '-'], name, input_text=prompt, timeout=1200, heartbeat=heartbeat)
        events = []
        for line in log.read_text(encoding='utf-8').splitlines():
            try:
                events.append(json.loads(line))
            except ValueError:
                continue
        if not any(e.get('type') == 'turn.completed' for e in events):
            raise Blocked(f'Codex did not complete normally; inspect {log}.')
        return response, events

    def fetch_prompt(self):
        _, events = self.codex_command(
            'Read-only policy fetch. Use the connected Google Drive get_document or get_document_text '
            f'tool to read the entire native Google Doc {PROMPT_ID}, titled AI Prompt. '
            'Do not start reviews, inspect jobs, or change anything. Do not use shell or browser. '
            'If the connector is unavailable, report BLOCKED. After a successful read say PROMPT_READ_OK.',
            'read-live-ai-prompt', connectors=True)
        text = extract_prompt(events)
        digest = hashlib.sha256(text.encode()).hexdigest()
        (self.work / f'ai-prompt-{digest}.txt').write_text(text, encoding='utf-8')
        return text, digest

    def preflight(self):
        """Check collection and publication prerequisites without contacting AI."""
        info = self.probe()
        if info['backend'] != 'sqlite':
            raise Blocked('This controller requires the existing SQLite storage backend.')
        self.helper('preflight')
        self.command([str(self.python), str(HERE / 'pipeline_probe.py'), 'remote-preflight'],
                     'google-sheets-preflight', timeout=180)
        storage = self.helper('storage', 'status')
        result = {'model': MODEL, 'reasoning_effort': EFFORT,
                  'scraper_busy': self.scraper_busy(info),
                  'pending_cells': storage['pending_cells'], 'conflicts': storage['conflicts'],
                  'handoff_ready_now': publication_ready(storage)}
        atomic(self.work / 'preflight.json', result)
        self.announce(json.dumps(result))
        return info

    def ai_preflight(self):
        """Check AI access only after scraping and publication (or explicit check)."""
        if self.state and (self.state.get('model') != MODEL or self.state.get('reasoning_effort') != EFFORT):
            raise Blocked('Saved workflow model differs from GPT-5.6 Luna Medium.')
        self.codex = resolve_codex(self.args.codex)
        if not self.codex:
            raise Blocked('Codex CLI was not found on PATH or in the installed desktop app. '
                          'Install Codex CLI or set JOB_SEARCH_CODEX to its executable path.')
        self.command([self.codex, 'login', 'status'], 'codex-login', timeout=60)
        self.fetch_prompt()
        response, _ = self.codex_command('Do not use tools or read files. Reply exactly MODEL_CHECK_OK.', 'model-check')
        if response.read_text(encoding='utf-8').strip() != 'MODEL_CHECK_OK':
            raise Blocked('The requested model did not acknowledge the availability check.')

    def scoped_origin_matches(self, cycle):
        request_id = self.state.get('repair_origin_request_id')
        fingerprint = self.state.get('repair_origin_request_fingerprint')
        return (cycle.get('kind') == 'scoped_wrapper_origin' and bool(request_id and fingerprint)
                and (cycle.get('request_id'), cycle.get('request_fingerprint')) == (request_id, fingerprint))

    def new_scrape_candidates(self, info):
        before = set(self.state['before_cycles'])
        new = [cycle for cycle in info['cycles'] if cycle['id'] not in before]
        if self.state.get('cycle_id'):
            return new
        candidates = []
        for cycle in new:
            kind = cycle.get('kind')
            if kind == 'unverified_repair_retry':
                raise Blocked('A newer company repair retry has unverified ownership. Reconcile it before resuming.')
            if kind == 'unverified_scoped_wrapper_origin':
                raise Blocked('A newer scoped wrapper scrape has unverified ownership. Reconcile it before resuming.')
            if kind == 'scoped_wrapper_origin' and not self.scoped_origin_matches(cycle):
                if self.state.get('repair_origin_request_id') or cycle.get('status') not in FINISHED:
                    raise Blocked('A different scoped wrapper scrape owns this work.')
                continue  # A settled separately admitted origin does not belong to this older workflow.
            if kind == 'repair_retry':
                if cycle.get('status') not in FINISHED:
                    raise Blocked('A newer company repair retry is unfinished. Settle it before resuming.')
                continue  # A finished, separately admitted retry cannot be this workflow's origin.
            candidates.append(cycle)
        return candidates

    def select_cycle(self, info, *, repair_outcomes=None):
        expected = self.state.get('cycle_id')
        if expected:
            matches = [c for c in info['cycles'] if c['id'] == expected]
        else:
            matches = self.new_scrape_candidates(info)
        if len(matches) != 1:
            raise Blocked('Cannot identify exactly one controller-owned scrape cycle; no review started.')
        origin = matches[0]
        if (self.state.get('repair_origin_request_id')
                or origin.get('kind') in ('scoped_wrapper_origin', 'unverified_scoped_wrapper_origin')):
            if not self.scoped_origin_matches(origin):
                raise Blocked('The saved cycle does not match this workflow’s exact scoped scan request.')
        newer_cycles = info['cycles'][info['cycles'].index(origin) + 1:]
        related = {row['retry_cycle_id'] for row in (repair_outcomes or {}).get('repairs', ())
                   if 'retry_cycle_id' in row}
        if len(newer_cycles) != len(related) or {cycle['id'] for cycle in newer_cycles} != related:
            raise Blocked('A newer scrape exists. Preserve this workflow and reconcile before resuming.')
        if self.state.get('repair_mode') == 'ordinary' and any(
            cycle.get('kind') != 'repair_retry' or cycle['status'] not in FINISHED for cycle in newer_cycles
        ):
            raise Blocked('A newer repair retry has not settled with verified ownership.')
        return origin

    def scrape(self):
        info = self.probe()
        if self.scraper_busy(info):
            raise Blocked('A scraper is already running. No duplicate scraper was launched.')
        pinned_request = {field: self.state[field] for field in (
            'repair_origin_request_id', 'repair_origin_request_fingerprint') if field in self.state}
        queued = (queued_scoped_repair(info['state_dir'], self.state.get('repair_target'),
                                       ordinary=self.state.get('repair_mode') == 'ordinary')
                  if 'state_dir' in info else {})
        if queued and queued != pinned_request:
            raise Blocked('The queued scoped wrapper request changed before the scraper started.')
        resume = self.state['stage'] == 'SCRAPING'
        if not resume and any(c['id'] not in self.state['before_cycles'] for c in info.get('cycles', [])):
            raise Blocked('Another scrape was created after preflight. No additional scan was started.')
        if resume:
            new = self.new_scrape_candidates(info)
            if new:
                current = self.select_cycle(info)
                self.save(cycle_id=current['id'])
                if current['status'] in FINISHED and not queued:
                    self.save(stage='PUBLISHING', scrape_status=current['status'])
                    self.release_scraper_admission()
                    return
            else:
                resume = False  # Earlier attempt failed before creating any cycle.
        if pinned_request and not resume and not queued:
            raise Blocked('The queued scoped wrapper request changed before the scraper started.')
        if queued:
            # A crash may leave the request queued after saving its exact cycle.
            # Normal start safely reuses the saved request ID in that case.
            resume = False
        self.save(stage='SCRAPING')
        options = self.state.get('scraper_args', ['--fetch-workers', str(self.args.fetch_workers)])
        inherited = self.owns_scraper_admission()
        if inherited:
            argv = [str(self.python), '-P', '-B', '-X', 'pycache_prefix=/dev/null',
                    '-m', 'job_search_helper.scrape_worker']
        else:
            argv = [str(self.python), '-I', '-S',
                    str(self.project / 'release_admission_bootstrap.py'), '--scan-worker']
        argv.extend(['start', *options])
        if resume and '--resume' not in argv:
            argv.append('--resume')
        try:
            rc, log = self.command(
                argv, 'scrape', timeout=self.args.scrape_timeout, check=False,
                inherit_scraper_admission=inherited)
        finally:
            self.release_scraper_admission()
        info = self.probe()
        if rc and not self.state.get('cycle_id') and set(self.state['before_cycles']) == {
                cycle['id'] for cycle in info['cycles']}:
            error_log = log.with_suffix('.stderr')
            error = error_log.read_text() if error_log.exists() else ''
            # Only surface known, static admission messages. Other worker
            # diagnostics may contain private workbook or provider details.
            from job_search_helper.ordinary_company_event_command import _HELP
            known = ('An ordinary Company-event request is waiting in the queue. ' + _HELP,
                     'An ordinary Company event is waiting for a bridged request. ' + _HELP,
                     'An unsettled ordinary Company event requires its exact cycle. ' + _HELP)
            reason = next((message for message in known if 'ERROR: ' + message in error.splitlines()),
                          f'Inspect {error_log.name} for the worker diagnostic.')
            self.save(scrape_exit_code=rc, scrape_failure_before_cycle=True)
            raise Blocked(f'Scraper exited {rc} before creating a cycle. {reason} No review started.')
        current = self.select_cycle(info)
        self.save(cycle_id=current['id'], scrape_exit_code=rc, scrape_status=current['status'],
                  scrape_failure_before_cycle=False)
        if current['status'] not in FINISHED or self.scraper_busy(info):
            raise Blocked('Scrape did not finish successfully. Resume this workflow; FIRST PASS was not started.')
        if rc:
            error_log = log.with_suffix('.stderr')
            error = error_log.read_text() if error_log.exists() else ''
            if rc != 1 or 'ERROR: Final Sheets sync incomplete; pending changes remain saved locally:' not in error:
                raise Blocked('Scraper returned an unexplained failure; FIRST PASS was not started. Inspect the scrape logs.')
            self.announce('Scan cycle completed with an error; checking saved publication before FIRST PASS.')
        self.save(stage='PUBLISHING')

    def publish_gate(self):
        repairs = self.state.get('repair_outcomes')
        if self.state.get('repair_window') is not None:
            if repairs is None or self.probe_repairs() != repairs:
                raise Blocked('Closed repair outcomes changed or are unavailable. FIRST PASS has not started.')
        info = self.probe()
        current = self.select_cycle(info, repair_outcomes=repairs)
        if self.scraper_busy(info) or current['status'] not in FINISHED:
            raise Blocked('Scrape completion gate failed.')
        wait = self.state.get('repair_wait_seconds', 0)
        open_window = wait and repairs is None and current['status'] == 'Complete with exceptions'
        repair_transition = open_window or repairs is not None
        for attempt in range(3):
            status = self.helper('storage', 'status')
            if publication_ready(status):
                admission = (exclusive(Path(info['state_dir']) / 'scraper.lock',
                                       busy_message='Scraper admission is busy. Resume this workflow to continue.')
                             if repair_transition else nullcontext())
                with admission:
                    if repair_transition:
                        fresh = self.probe()
                        if fresh['state_dir'] != info['state_dir'] or self.select_cycle(
                                fresh, repair_outcomes=repairs)['status'] not in FINISHED:
                            raise Blocked('Scrape ownership changed during publication verification.')
                        status = self.helper('storage', 'status', timeout=30)
                    if publication_ready(status):
                        if open_window:
                            self.save(stage='REPAIRING', scrape_publication=status,
                                      repair_window={'deadline': time.time() + wait})
                        else:
                            self.save(stage='REVIEWING', scrape_publication=status)
                        return
            pending, _ = pending_publication_counts(status)
            self.announce(f'Publication pending: {pending} ordinary cells, {status.get("conflicts")} conflicts.')
            if attempt == 2:
                break
            self.helper('storage', 'once', '--max-batches', '100', '--interval', '60')
            time.sleep(10)
        raise Blocked('Scrape uploads are pending or unhealthy. Conflicts were preserved; review has not started.')

    def repair_gate(self):
        """Wait for this run's exact receipts, or close admission at its saved deadline."""
        deadline = self.state['repair_window']['deadline']
        while True:
            status = self.probe_repairs()
            expired = time.time() >= deadline
            pending = any(row['state'] == 'pending' for row in status['repairs'])
            if not status['admission_closed'] and (expired or not (status['busy'] or pending)):
                status = self.probe_repairs(close=True)
            if status.get('admission_closed'):
                if status['busy'] or any(row['state'] == 'pending' for row in status['repairs']):
                    raise Blocked('Repair admission is closed but a retry outcome is unverified.')
                info = self.probe()
                current = self.select_cycle(info, repair_outcomes=status)
                if self.scraper_busy(info) or current['status'] not in FINISHED:
                    raise Blocked('Repair closeout is waiting for the scraper to settle.')
                self.save(stage='PUBLISHING', repair_outcomes=status, repair_progress=status)
                counts = {state: sum(row['state'] == state for row in status['repairs'])
                          for state in ('confirmed', 'exception')}
                self.announce(f"Repair phase closed with {counts['confirmed']} confirmed and "
                              f"{counts['exception']} exceptions.")
                return
            if status != self.state.get('repair_progress'):
                self.save(repair_progress=status)
            remaining = deadline - time.time()
            if remaining <= 0:
                raise Blocked('The repair deadline has passed and closeout is still unverified. '
                              'Resume this workflow after the retry settles.')
            time.sleep(min(REPAIR_POLL_SECONDS, remaining))

    def handoff_prompt(self):
        ownership = self.work / 'review-owner.json'
        return (
            'Read "AI Prompt" in my Google Drive and do a FIRST PASS, following its current instructions. '
            f'The document is https://docs.google.com/document/d/{PROMPT_ID}/edit. '
            'Use the connected Google Drive get_document or get_document_text tool to read the full '
            'current document immediately before starting or resuming review. '
            'Use GPT-5.6 Luna with medium reasoning. FIRST PASS only. '
            f'The scraper has completed and its publication gate passed. Work in {self.project}. '
            'You manage the review yourself using the installed managed reviewer and the live AI Prompt. '
            'Python does not supply batches or make decisions. Do not modify source code, settings, '
            'the AI Prompt, other passes, or the title blacklist. Do not use other agents. '
            f'Your workflow ID is {self.state["workflow_id"]}. '
            f'Persist your managed run ownership in {ownership} as exactly '
            '{"workflow_id": "' + self.state['workflow_id'] + '", "run_id": "YOUR_ACTUAL_MANAGED_RUN_ID"}. '
            'If that file exists, validate its workflow ID and resume that same managed run. '
            'When resuming an existing run, use start --pass 1 --run-id with that exact ID '
            'before heartbeat or next; heartbeat alone cannot reactivate an expired lease. '
            'If it does not exist, recover any run you already started in this Codex conversation; '
            'only when none exists start a new FIRST PASS run and save its actual ID immediately '
            "before claiming work. Never borrow another task's run or create a replacement for uncertain work. "
            'Keep assessments and receipts in this workflow directory. Follow the live document for '
            'claims, assessment, submission, heartbeat, delivery, and completion. '
            'Continue through the entire eligible first-pass queue. If blocked, pause your own managed run '
            'when safe and report the blocker. Return your actual run_id (empty if never started), state '
            '(DRAINED, DRAINED_WITH_EXCEPTIONS, PAUSED_NOT_COMPLETE, or BLOCKED_NOT_COMPLETE), '
            'and a concise summary with outcomes, delivery and exceptions. '
            'Claim completion only after the managed live finish returns a drained state.'
        )

    def agent_argv(self, response, schema, session=None):
        argv = [self.codex, 'exec']
        if session:
            argv += ['resume']
        # Resume has its own configuration arguments. Apply the same settings
        # after the subcommand so they reach both fresh and resumed tasks.
        argv += ['-c', 'sandbox_mode="workspace-write"',
                 '-c', 'sandbox_workspace_write.network_access=true',
                 '-c', 'approval_policy="never"',
                 '-m', MODEL, '-c', f'model_reasoning_effort="{EFFORT}"',
                 '--skip-git-repo-check', '--json', '--output-schema', str(schema),
                 '-o', str(response)]
        if session:
            argv += [session]
        return [*argv, '-']

    def recover_agent(self):
        if self.state.get('agent_log'):
            events = read_events(Path(self.state['agent_log']))
            self.save(codex_session_id=session_id(events))
        ownership_path = self.work / 'review-owner.json'
        if ownership_path.exists():
            owner = json.loads(ownership_path.read_text())
            if owner.get('workflow_id') != self.state['workflow_id'] or not owner.get('run_id'):
                raise Blocked('Invalid review ownership receipt; preserve it for inspection.')
            self.save(review_run_id=owner['run_id'])

    def review(self):
        if self.state.get('agent_log'):
            self.recover_agent()
        response = self.work / (uuid.uuid4().hex + '-ai-result.json')
        log = self.work / (uuid.uuid4().hex + '-ai-task.jsonl')
        schema = self.work / 'ai-result-schema.json'
        atomic(schema, {'type': 'object', 'additionalProperties': False,
                        'properties': {'run_id': {'type': 'string'},
                                       'state': {'type': 'string', 'enum': sorted(DRAINED | {'PAUSED_NOT_COMPLETE', 'BLOCKED_NOT_COMPLETE'})},
                                       'summary': {'type': 'string'}},
                        'required': ['run_id', 'state', 'summary']})
        self.save(agent_started_at=self.state.get('agent_started_at', time.time()),
                  agent_log=str(log), agent_result=str(response), handoff_version=2)
        self.announce('Launching AI task: Read AI Prompt in Google Drive and do FIRST PASS.')
        argv = self.agent_argv(response, schema, self.state.get('codex_session_id'))
        try:
            self.command(argv, 'codex-first-pass', input_text=self.handoff_prompt(),
                         timeout=self.args.review_timeout, fixed_output=log)
        finally:
            # The durable session and ownership receipt allow the same task to resume.
            self.recover_agent()
        events = read_events(log)
        if not any(e.get('type') == 'turn.completed' for e in events):
            raise Blocked('The Codex task did not complete normally; resume its saved session.')
        extract_prompt(events)  # Require a real live Doc read in this start/resume.
        result = json.loads(response.read_text())
        self.save(ai_summary=result.get('summary'), ai_result=result)
        if result.get('state') not in DRAINED:
            raise Blocked('AI task remains incomplete: ' + result.get('summary', 'see logs'))
        owner = json.loads((self.work / 'review-owner.json').read_text())
        _, proof_path = self.command([str(self.python), str(HERE / 'pipeline_probe.py'),
                                     'review-proof', owner['run_id']], 'verify-ai-finish')
        proof = parse_json_file(proof_path)
        status = verify_completion(result, owner, proof, self.state['workflow_id'], self.state['agent_started_at'])
        self.save(status=status, stage='COMPLETE', completed_at=now(), last_finish=proof,
                  ai_summary=result['summary'])
        self.announce(f'FIRST PASS {status}: {result["summary"]}')

    def prepare_handoff(self):
        """Commit the review checkpoint before acknowledging a published scrape."""
        path = self.work / 'review-handoff.json'
        if not path.exists():
            atomic(path, dict(self.state, stage='REVIEWING', status='QUEUED', error=None))
        self.save(stage='COMPLETE', status='SCRAPE_COMPLETE', completed_at=now(), error=None)

    def launch_review_worker(self):
        """Start an independent process. Only the worker can update review results."""
        checkpoint = self.work / 'review-handoff.json'
        if json.loads(checkpoint.read_text())['stage'] == 'COMPLETE':
            self.announce('FIRST PASS already completed.')
            return
        argv = [str(self.python), '-m', 'job_search_helper.scrape_first_pass', 'worker',
                '--project', str(self.project), '--workflow-id', self.state['workflow_id'],
                '--review-timeout', str(self.args.review_timeout)]
        if self.args.codex:
            argv.extend(['--codex', self.args.codex])
        try:
            with (self.work / 'review-worker.log').open('a') as log:
                subprocess.Popen(argv, cwd=self.project, env=self.env, stdin=subprocess.DEVNULL,
                                 stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
                                 close_fds=True)
        except OSError as exc:
            self.announce(f'Scrape complete. FIRST PASS remains queued: {exc}. '
                          f'Retry ./job-search-helper review-resume --workflow-id {self.work.name}.')
            return
        self.announce(f'Scrape complete. FIRST PASS handoff: {checkpoint}')

    def run_review_worker(self, folder):
        """Own just this handoff, including any Codex subprocess surviving our exit."""
        self.work = Path(folder)
        self.journal = 'review-handoff.json'
        with exclusive(self.work / 'review-worker.lock', retry_after=0.1,
                       busy_message='FIRST PASS already has a worker for this workflow.') as lock:
            self.controller_lock = lock
            parent = json.loads((self.work / 'workflow.json').read_text())
            self.state = json.loads((self.work / self.journal).read_text())
            if (parent.get('status') != 'SCRAPE_COMPLETE' or
                    self.state.get('workflow_id') != self.work.name or
                    parent.get('workflow_id') != self.work.name):
                raise Blocked('Review handoff does not match a completed scrape.')
            if self.state['stage'] == 'COMPLETE':
                return 0
            try:
                self.save(status='RUNNING', error=None)
                self.ai_preflight()
                self.review()
            except BaseException as exc:
                self.save(status='PAUSED_NOT_COMPLETE', error=f'{type(exc).__name__}: {exc}')
                if self.state.get('review_run_id'):
                    try:
                        self.review_command('pause')
                    except Exception as pause_error:
                        self.save(pause_error=str(pause_error))
                raise
            finally:
                self.controller_lock = None
        return 0

    def closeout_company_events(self):
        """Release deferred intake without changing a verified FIRST PASS result."""
        if self.state['stage'] != 'COMPLETE' or not self.state.get('repair_wait_seconds'):
            return 0
        if (self.state.get('company_event_closeout') or {}).get('state') == 'BRIDGE_TICK_COMPLETE':
            return 0
        self.release_scraper_admission()
        self.save(company_event_closeout={'state': 'PENDING_NOT_COMPLETE'})
        try:
            result = self.helper('closeout-workflow-company-events', self.state['workflow_id'], timeout=60)
            if result.get('state') != 'BRIDGE_TICK_COMPLETE' or not isinstance(result.get('bridge'), list):
                raise Blocked('Company event closeout returned no verified receipt.')
        except KeyboardInterrupt:
            self.announce('Workflow is complete. Company event closeout was interrupted and remains pending.')
            return 130
        except (Blocked, OSError, ValueError, subprocess.SubprocessError) as exc:
            self.save(company_event_closeout={'state': 'PENDING_NOT_COMPLETE', 'error': str(exc)})
            self.announce(f'Workflow is complete. Company event closeout remains pending: {exc}')
            return 1
        self.save(company_event_closeout=result)
        return 0

    def run(self):
        result = self.dispatch()
        if (self.args.command in {'run', 'review'} and
                self.state.get('status') == 'SCRAPE_COMPLETE'):
            # Collection and admission locks are released before the independent handoff.
            self.launch_review_worker()
        return result

    def dispatch(self):
        from .runner import parse_start_options

        scraper_args = getattr(self.args, 'scraper_args', None)
        start_options = None
        if self.args.command == 'run':
            start_options = parse_start_options(scraper_args or [], resume=self.args.resume)
        info = self.probe()
        root = Path(info['state_dir']) / 'scrape-first-pass'
        latest = root / 'latest.json'
        workflow_id = getattr(self.args, 'workflow_id', None)
        folder = None
        if workflow_id:
            if (not workflow_id.startswith('run-') or len(workflow_id) != 36 or
                    any(c not in '0123456789abcdef' for c in workflow_id[4:])):
                raise Blocked('Use the exact run- workflow ID.')
            folder = root / workflow_id
            if not (folder / 'workflow.json').is_file():
                raise Blocked('Unknown workflow ID.')
        if self.args.command == 'worker':
            return self.run_review_worker(folder)
        if self.args.command == 'status':
            state = None
            review = None
            review_worker_active = False
            if folder or latest.exists():
                workflow = folder / 'workflow.json' if folder else Path(json.loads(latest.read_text())['workflow'])
                state = json.loads(workflow.read_text())
                handoff = workflow.with_name('review-handoff.json')
                if handoff.exists():
                    review = json.loads(handoff.read_text())
                    worker_lock = workflow.with_name('review-worker.lock')
                    if worker_lock.exists():
                        with worker_lock.open('r') as lock:
                            try:
                                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            except BlockingIOError:
                                review_worker_active = True
            codex_error = None
            try:
                self.codex = resolve_codex(self.args.codex)
            except Blocked as exc:
                codex_error = str(exc)
            print(json.dumps({'workflow': state, 'review': review, 'review_worker_active': review_worker_active,
                              'scraper_busy': info['scraper_busy'],
                              'runtime': {'python': str(self.python), 'codex': self.codex, 'codex_error': codex_error},
                              'latest_cycle': info['cycles'][-1] if info['cycles'] else None}, indent=2))
            return 0
        with exclusive(root / 'controller.lock') as lock:
            from job_search_helper.ordinary_scoped_reservation import assert_no_active
            assert_no_active(root.parent)
            self.controller_lock = lock
            if self.args.command == 'check':
                self.work = root / ('check-' + uuid.uuid4().hex)
                self.work.mkdir(mode=0o700)
                self.preflight()
                self.ai_preflight()
                return 0
            previous = None
            if latest.exists():
                previous_path = Path(json.loads(latest.read_text())['workflow'])
                previous = json.loads(previous_path.read_text())
            resume_requested = start_options.resume if start_options is not None else self.args.resume
            requested_cycle = getattr(self.args, 'cycle', None)
            if self.args.command == 'review':
                if not requested_cycle:
                    raise Blocked('Review recovery requires --cycle with the exact completed cycle ID.')
                if not info['cycles'] or info['cycles'][-1]['id'] != requested_cycle or info['cycles'][-1]['status'] not in FINISHED:
                    raise Blocked('Review recovery requires the latest completed scrape cycle.')
                if previous and previous.get('cycle_id') == requested_cycle:
                    resume_requested = True
            if resume_requested and previous:
                if previous['stage'] in {'PREFLIGHT', 'SCRAPE_PENDING', 'SCRAPING'}:
                    # Validate the saved arguments too. An old malformed workflow
                    # must remain intact rather than failing after a worker starts.
                    parse_start_options(previous.get('scraper_args', []))
                if previous['stage'] == 'COMPLETE':
                    self.state, self.work = previous, previous_path.parent
                    self.release_scraper_admission()
                    closeout = self.closeout_company_events()
                    if previous.get('status') != 'SCRAPE_COMPLETE':
                        self.announce('This workflow already completed.')
                    return closeout
                self.state, self.work = previous, previous_path.parent
            else:
                if self.args.resume:
                    raise Blocked('No pipeline workflow exists to resume.')
                if previous and previous['stage'] == 'REPAIRING':
                    raise Blocked('A saved repair phase still owns this workflow. '
                                  'Use ./job-search-helper resume to close it before starting a new scrape.')
                if previous and previous['stage'] != 'COMPLETE' and self.args.command != 'run':
                    raise Blocked('A different unfinished workflow exists. Use '
                                  './job-search-helper resume to continue it, or '
                                  './job-search-helper start for a new scrape and FIRST PASS.')
                if self.scraper_busy(info):
                    raise Blocked('A scraper is already active; no duplicate run was started.')
                handoff = company_intake_handoff(root)
                repair_config = {}
                if handoff is None and self.args.command == 'run' and not resume_requested:
                    from job_search_helper.workflow_repair import configured_repair_options

                    repair_config = configured_repair_options(root)
                repair_config.update(queued_scoped_repair(info['state_dir'], repair_config.get('repair_target'),
                                                          ordinary=repair_config.get('repair_mode') == 'ordinary'))
                self.work = root / ('run-' + uuid.uuid4().hex)
                self.work.mkdir(mode=0o700)
                self.state = {'workflow_id': self.work.name, 'created_at': now(), 'stage': 'PREFLIGHT',
                              'status': 'RUNNING', 'project': str(self.project),
                              'model': MODEL, 'reasoning_effort': EFFORT,
                              'before_cycles': [c['id'] for c in info['cycles']], **repair_config}
                if previous:
                    self.state['previous_workflow'] = str(previous_path)
                    self.announce(f'Starting a new scrape and FIRST PASS; previous workflow preserved at {previous_path}.')
                if handoff is not None:
                    self.state['company_intake'] = handoff
                if scraper_args is not None:
                    self.state['scraper_args'] = scraper_args
                if requested_cycle:
                    self.state['cycle_id'] = requested_cycle
                    self.state['review_only'] = True
                elif resume_requested:
                    if not info['cycles'] or info['cycles'][-1]['status'] in FINISHED:
                        raise Blocked('No unfinished scrape exists to resume; use review --cycle for a completed scrape.')
                    self.state['cycle_id'] = info['cycles'][-1]['id']
                    self.state['before_cycles'] = [c['id'] for c in info['cycles'][:-1]]
                self.save()
                atomic(latest, {'workflow': str(self.work / 'workflow.json')})
                if self.state.get('company_intake'):
                    # The immutable copy is now sealed in workflow.json;
                    # later manual starts must not inherit a consumed request.
                    (root / 'company-intake-handoff.json').unlink(missing_ok=True)
            recheck_review = self.state['stage'] == 'REVIEWING' and 'repair_window' in self.state
            try:
                self.save(status='RUNNING', error=None)
                if self.state['stage'] == 'PREFLIGHT':
                    self.preflight()
                    self.save(stage='PUBLISHING' if self.state.get('review_only') else
                              ('SCRAPING' if self.state.get('cycle_id') else 'SCRAPE_PENDING'))
                if self.state['stage'] in {'SCRAPE_PENDING', 'SCRAPING'}:
                    self.scrape()
                else:
                    # Review/publication recovery has no scan child to inherit
                    # this startup's admission descriptor.
                    self.release_scraper_admission()
                if self.state['stage'] == 'PUBLISHING' or recheck_review:
                    self.publish_gate()
                if self.state['stage'] == 'REPAIRING':
                    self.repair_gate()
                    self.publish_gate()
                if self.state['stage'] == 'REVIEWING':
                    self.prepare_handoff()
            except BaseException as exc:
                self.save(status='PAUSED_NOT_COMPLETE', error=f'{type(exc).__name__}: {exc}')
                raise
            finally:
                self.release_scraper_admission()
            return self.closeout_company_events()


def main(argv=None):
    os.umask(0o077)
    arguments = list(sys.argv[1:] if argv is None else argv)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('check', 'run', 'status', 'review', 'worker'))
    parser.add_argument('--project', default=str(HERE.parents[1]))
    parser.add_argument('--codex', help='Codex executable; otherwise use JOB_SEARCH_CODEX, '
                        'PATH, or the installed desktop app, in that order.')
    parser.add_argument('--resume', action='store_true')
    parser.add_argument('--workflow-id', help='Exact saved workflow for status or independent FIRST PASS recovery.')
    parser.add_argument('--cycle', help='Exact completed scrape cycle for review-only recovery.')
    parser.add_argument('--scraper-args', nargs=argparse.REMAINDER,
                        help='Original scraper options forwarded by job-search-helper start.')
    parser.add_argument('--fetch-workers', type=int, choices=range(1, 51), default=5)
    parser.add_argument('--review-timeout', type=int, default=172800)
    parser.add_argument('--scrape-timeout', type=int, default=172800)
    args = parser.parse_args(arguments)
    if args.command == 'worker' and not args.workflow_id:
        parser.error('worker requires --workflow-id')
    if args.workflow_id and args.command not in {'worker', 'status'}:
        parser.error('--workflow-id applies only to worker or status')
    if args.resume and args.command != 'run':
        parser.error('--resume applies only to run')
    if args.cycle and args.command != 'review':
        parser.error('--cycle applies only to review')
    if args.scraper_args is not None and args.command != 'run':
        parser.error('--scraper-args applies only to run')
    if args.review_timeout < 1 or args.scrape_timeout < 1:
        parser.error('timeouts and wait counts must be positive')
    if args.command == 'run':
        from .runner import parse_start_options
        try:
            parse_start_options(args.scraper_args or [], resume=args.resume)
        except SystemExit as exc:
            return exc.code
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    controller = None
    try:
        if args.command == 'run' and not os.environ.get('JSH_SCRAPER_ADMISSION_FD'):
            project = Path(args.project).expanduser().resolve()
            python = str(project / '.venv/bin/python')
            bootstrap = str(project / 'release_admission_bootstrap.py')
            os.execv(python, [python, '-I', '-S', bootstrap, '--pipeline', *arguments])
        controller = Controller(args)
        return controller.run()
    except SystemExit as exc:
        return exc.code
    except KeyboardInterrupt:
        retry = (f'./job-search-helper review-resume --workflow-id {args.workflow_id}'
                 if args.command == 'worker' else './job-search-helper resume')
        print(f'PAUSED_NOT_COMPLETE: interrupted; use {retry} to continue.', file=sys.stderr)
        return 130
    except (Blocked, OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f'BLOCKED_NOT_COMPLETE: {exc}', file=sys.stderr)
        return 1
    finally:
        if controller is not None:
            controller.release_scraper_admission()


if __name__ == '__main__':
    raise SystemExit(main())
