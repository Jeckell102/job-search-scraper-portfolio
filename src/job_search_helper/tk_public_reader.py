"""Bounded public listing and detail transport for the exact TK Elevator board."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
import json
import re
import threading
import time
from typing import Callable
from urllib.parse import urlencode

from .ats import FetchError, HTTPResponse, _challenge
from .discovery import CareersTransport
from .wrapper_api import WrapperContext, WrapperFetchError

SOURCE = 'https://jobs.tkelevator.com/en'
ORIGIN = 'https://jobs.tkelevator.com'
MAX_PAGES = 32
PAGE_SIZE = 20
MAX_POSTINGS = MAX_PAGES * PAGE_SIZE
MAX_READS = 2 * MAX_PAGES + MAX_POSTINGS
MAX_BATCH = 12
WORKERS = 6
MIN_START_INTERVAL = 0.4
READER_SECONDS = 385
_IDENTIFIER = re.compile(r'[0-9]{1,20}')


@dataclass(frozen=True)
class TKElevatorContext(WrapperContext):
    _listing: Callable = field(repr=False)
    _details: Callable = field(repr=False)

    def list_page(self, page: int) -> dict:
        """Read a zero-based page from the exact unfiltered public board."""
        return self._listing(page)

    def get_details(self, ids: list[str]) -> dict[str, str]:
        """Fetch up to twelve distinct public details already seen in a listing."""
        return self._details(ids)

    def detail_url(self, identifier: str) -> str:
        """Return the same-host ID route verified against a published posting."""
        if not isinstance(identifier, str) or not _IDENTIFIER.fullmatch(identifier):
            raise WrapperFetchError('unsupported', 'Invalid TK Elevator posting identity.')
        return f'{ORIGIN}/en/job/position?id={identifier}'


def build_context(company_id, company, source, ats, transport):
    if ((company_id, company, source) != ('COMP-73690', 'TK Elevator', SOURCE)
            or not isinstance(ats, str) or ats.strip().casefold() != 'official careers'):
        raise WrapperFetchError('unsupported', 'TK Elevator reader requires its exact approved company and source.')

    lock = threading.Lock()
    deadline = time.monotonic() + READER_SECONDS
    reads = 0
    next_start = 0.0
    observed_ids = set()
    stopped = threading.Event()

    def request(url, *, is_json):
        nonlocal reads, next_start
        with lock:
            delay = max(0.0, next_start - time.monotonic())
            if stopped.is_set():
                raise WrapperFetchError('blocked', 'TK Elevator public reader stopped after access denial.')
            if reads >= MAX_READS or time.monotonic() + delay >= deadline:
                raise WrapperFetchError('partial', 'TK Elevator reader reached its request or time limit.')
            if transport is None and delay:
                time.sleep(delay)
            next_start = time.monotonic() + MIN_START_INTERVAL
            reads += 1
        if stopped.is_set():
            raise WrapperFetchError('blocked', 'TK Elevator public reader stopped after access denial.')

        accept = 'application/json' if is_json else 'text/html,application/xhtml+xml'
        client = transport if transport is not None else CareersTransport(
            timeout=5, interval=0, accept=accept, deny_before_body=True)
        try:
            response = client.get(url)
        except FetchError as exc:
            if exc.status == 'blocked':
                stopped.set()
            raise WrapperFetchError(exc.status, exc.reason) from None
        if not isinstance(response, HTTPResponse) or not isinstance(response.body, bytes):
            raise WrapperFetchError('partial', 'Invalid TK Elevator public response.')
        if response.status in (401, 403, 429, 451, 503) or _challenge(response, expect_html=not is_json):
            stopped.set()
            raise WrapperFetchError('blocked', 'TK Elevator public source requires access review.')
        if response.status != 200:
            raise WrapperFetchError('partial', 'TK Elevator public source returned a non-success response.')
        content_type = next((str(value).split(';', 1)[0].strip().lower()
                             for key, value in response.headers.items() if key.lower() == 'content-type'), '')
        allowed = {'application/json'} if is_json else {'text/html', 'application/xhtml+xml'}
        if content_type not in allowed or len(response.body) > 2 * 1024 * 1024:
            raise WrapperFetchError('partial', 'Unexpected TK Elevator response media or size.')
        return response.body.decode('utf-8', 'replace')

    def listing(page):
        if type(page) is not int or not 0 <= page < MAX_PAGES:
            raise WrapperFetchError('unsupported', 'TK Elevator page is outside its approved range.')
        query = urlencode({'indexName': 'tke_en', 'page': page, 'q': '', 'filter': '%7B%7D'})
        raw = request(f'{ORIGIN}/api/filter/query?{query}', is_json=True)
        try:
            data = json.loads(raw)
            jobs = data['jobs']
            total = data['totalHits']
            if (type(data['page']) is not int or data['page'] != page or data['jobsPerPage'] != PAGE_SIZE
                    or type(total) is not int or not 0 < total <= MAX_POSTINGS
                    or not isinstance(jobs, list) or len(jobs) != min(PAGE_SIZE, total - page * PAGE_SIZE)
                    or (data['nextPage'] is not None and type(data['nextPage']) is not int)
                    or data['nextPage'] != (page + 1 if (page + 1) * PAGE_SIZE < total else None)):
                raise ValueError
            rows = []
            ids = set()
            for item in jobs:
                job = item['data']
                identifier = job['idClient']
                if (not isinstance(identifier, str) or not _IDENTIFIER.fullmatch(identifier)
                        or identifier in ids or job.get('source') not in {'tke_external_sf', 'talentlink'}
                        or any(not isinstance(job.get(k), str) or not job[k].strip() for k in ('company', 'title'))):
                    raise ValueError
                ids.add(identifier)
                rows.append({k: job.get(k) for k in ('idClient', 'source', 'company', 'title', 'cityState', 'country')})
        except (KeyError, ValueError, TypeError, AttributeError):
            raise WrapperFetchError('partial', 'TK Elevator listing identity, count, or pagination is inconsistent.') from None
        with lock:
            if len(observed_ids | ids) > MAX_POSTINGS:
                raise WrapperFetchError('partial', 'TK Elevator listing exceeded its identity bound.')
            observed_ids.update(ids)
        return {'page': page, 'nextPage': data['nextPage'], 'totalHits': total, 'jobs': rows}

    def details(ids):
        if (not isinstance(ids, list) or not 0 < len(ids) <= MAX_BATCH
                or any(not isinstance(i, str) or not _IDENTIFIER.fullmatch(i) for i in ids)
                or len(set(ids)) != len(ids)):
            raise WrapperFetchError('unsupported', 'TK Elevator detail batch is invalid.')
        with lock:
            if not set(ids) <= observed_ids:
                raise WrapperFetchError('unsupported', 'TK Elevator detail was absent from the verified public listing.')
        def fetch(identifier):
            return request(f'{ORIGIN}/en/job/position?id={identifier}', is_json=False)

        if transport is not None:
            return {identifier: fetch(identifier) for identifier in ids}
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            return dict(zip(ids, pool.map(fetch, ids)))

    def scoped_html(url):
        if url != SOURCE:
            raise WrapperFetchError('unsupported', 'Use the approved TK Elevator listing and detail readers.')
        return request(url, is_json=False)

    return TKElevatorContext(company_id, company, source, ats, scoped_html, listing, details)
