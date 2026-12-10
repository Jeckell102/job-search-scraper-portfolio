"""Exact Renesas public Attrax board; stable listing identity and scoped details."""
from concurrent.futures import ThreadPoolExecutor
from html.parser import HTMLParser
import json
import re
import time
from urllib.parse import urljoin, urlsplit

from .ats import FetchError, Inventory, _base, _challenge, text
from .attrax import _Links
from .discovery import CareersTransport

SOURCE = 'https://jobs.renesas.com/jobs'
HOST = 'jobs.renesas.com'
ATS = 'SmartRecruiters Attrax'
PAGE_SIZE = 48
MAX_PAGES = 100


def _identity(value):
    if not isinstance(value, str):
        return None
    url = urljoin(SOURCE, value)
    p = urlsplit(url)
    match = re.fullmatch(r'/job/[^/]+-jid-([0-9]+)', p.path)
    if p.scheme != 'https' or p.netloc != HOST or p.query or p.fragment or not match:
        return None
    return match[1], url


def _get(client, url):
    response = client.get(url)
    if response.status in (401, 403, 429) or _challenge(response, expect_html=True):
        raise FetchError('blocked', 'Renesas public source requires manual access review.')
    if response.status != 200:
        raise FetchError('partial', 'Renesas public source was unavailable.')
    return response.body.decode('utf-8', 'replace')


def _listing(client, deadline):
    seen = {}
    expected = None
    for page in range(1, MAX_PAGES + 1):
        if time.monotonic() >= deadline:
            raise FetchError("partial", "Renesas bounded inventory time limit reached.")
        page_url = f'{SOURCE}?page={page}&size={PAGE_SIZE}'
        body = _get(client, page_url)
        markup = _Markup()
        markup.feed(body)
        if (markup.canonical not in ({SOURCE}, {page_url})
                or not re.search(r'<title[^>]*>[^<]*renesas',body,re.I)
                or not re.search(r'\battrax\b',body,re.I)):
            raise FetchError('partial','Renesas listing source identity could not be verified.')
        counts = {int(v) for v in re.findall(r'\b([0-9]{1,5})\s+result\(s\)', body, re.I)}
        if len(counts) != 1:
            raise FetchError('partial', 'Renesas listing count is missing or inconsistent.')
        total = next(iter(counts))
        if not 0 < total <= PAGE_SIZE * MAX_PAGES:
            raise FetchError('partial','Renesas published count is not a verified positive inventory.')
        if expected is None:
            expected = total
        if total != expected:
            raise FetchError('partial', 'Renesas listing count changed.')
        parser = _Links()
        parser.feed(body)
        current = {}
        for href, _ in parser.links:
            identity = _identity(href)
            if not identity:
                continue
            key, url = identity
            if key in current and current[key] != url:
                raise FetchError('partial', 'Renesas listing has conflicting posting URLs.')
            current[key] = url
        remaining = expected - len(seen)
        if len(current) != min(PAGE_SIZE, remaining) or set(current) & set(seen):
            raise FetchError('partial', 'Renesas page membership does not match the published total.')
        seen.update(current)
        if len(seen) == expected:
            return seen
    raise FetchError('partial', 'Renesas listing exceeds the bounded traversal.')


class _Markup(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = None
        self.documents = []
        self.canonical = set()

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == 'script' and attrs.get('type') == 'application/ld+json':
            self.parts = []
        if tag == 'link' and 'canonical' in (attrs.get('rel') or '').lower().split():
            self.canonical.add(attrs.get('href'))

    def handle_data(self, data):
        if self.parts is not None:
            self.parts.append(data)

    def handle_endtag(self, tag):
        if tag == 'script' and self.parts is not None:
            try:
                self.documents.append(json.loads(''.join(self.parts)))
            except ValueError:
                pass
            self.parts = None


def _detail(client, identity, url, company_id, company):
    markup = _Markup()
    markup.feed(_get(client, url))
    records = [d for d in markup.documents if isinstance(d, dict) and d.get('@type') == 'JobPosting']
    if len(records) != 1 or markup.canonical != {url}:
        raise ValueError('Ambiguous posting or canonical source.')
    item = records[0]
    employer = item.get('hiringOrganization')
    if (not isinstance(employer, dict) or employer.get('name') not in ('Renesas', 'Renesas Electronics')
            or _identity(item.get('url')) != (identity, url)):
        raise ValueError('Renesas posting identity or employer does not match.')
    title, description = item.get('title'), item.get('description')
    if not isinstance(title, str) or not isinstance(description, str) or not text(title) or len(text(description)) < 80:
        raise ValueError('Posting title or full description is absent.')
    location = item.get('jobLocation')
    locations = location if isinstance(location, list) else [location]
    places = []
    for loc in locations:
        address = loc.get('address', {}) if isinstance(loc, dict) else {}
        if isinstance(address, dict):
            places.append(', '.join(str(address[k]) for k in ('addressLocality','addressRegion','addressCountry') if isinstance(address.get(k),str) and address[k]))
    row = _base({'id': identity}, ATS, company_id, company)
    row.update(title=text(title), description=text(description), url=url, location='; '.join(x for x in places if x))
    return row


def fetch_renesas(url, company_id, company, transport=None):
    if (url, company_id, company) != (SOURCE,'COMP-76826','Renesas Electronics'):
        return Inventory('unsupported',reason='Renesas requires its exact reviewed company/source.',source_url=url,ats=ATS)
    client = transport or CareersTransport(timeout=8,deny_before_body=True)
    jobs = []
    deadline = time.monotonic() + 230
    try:
        links = _listing(client, deadline)
        items = sorted(links.items())
        def read(pair):
            worker = CareersTransport(timeout=8,deny_before_body=True) if isinstance(client,CareersTransport) else client
            return _detail(worker,*pair,company_id,company)
        workers = 15 if isinstance(client,CareersTransport) else 1
        with ThreadPoolExecutor(max_workers=workers) as pool:
            # Only one bounded batch in flight; stop scheduling on any denial or inconsistent detail.
            for offset in range(0,len(items),workers):
                if time.monotonic() >= deadline:
                    raise FetchError("partial", "Renesas bounded detail time limit reached.")
                for row in pool.map(read,items[offset:offset+workers]):
                    jobs.append(row)
        if _listing(client, deadline) != links:
            raise FetchError('partial','Renesas inventory changed during final recheck.')
        return Inventory('complete',jobs,f'Renesas Attrax: {len(jobs)} full postings and stable public inventory.',SOURCE,ATS)
    except FetchError as error:
        return Inventory(error.status,jobs,error.reason,SOURCE,ATS)
    except (ValueError,TypeError,AttributeError,UnicodeError):
        return Inventory('partial',jobs,'Renesas public detail identity or schema could not be verified.',SOURCE,ATS)
