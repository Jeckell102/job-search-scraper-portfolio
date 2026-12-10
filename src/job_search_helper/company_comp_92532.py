"""MVTec's independent, employer-bound public careers wrapper.

The employer links its own public rexx-style board; only the exact English
unfiltered board qualifies. The listing's advertised total, visible posting
cards, inactive continuation control and stable reread establish membership.
Details must match the listed canonical posting and employer, and contain
the full public role sections.
"""
from html.parser import HTMLParser
import json
import re
from urllib.parse import urljoin, urlsplit

from .wrapper_api import WrapperFetchError, WrapperResult


WRAPPER = {
    'schema': 'company-wrapper-v1',
    'company_id': 'COMP-92532',
    'company': 'MVTec Software',
    'source': 'https://www.mvtec.com/career',
    'ats': 'Official careers',
    'public_hosts': ['www.mvtec.com', 'jobs.mvtec.com'],
}
BOARD = 'https://jobs.mvtec.com/eng'
MAX_POSTINGS = 20
_DETAIL = re.compile(r'/[A-Za-z0-9_-]+-j([0-9]{2,20})\.html')
_VOID = frozenset('area base br col embed hr img input link meta param source track wbr'.split())
_SKIP = frozenset(('script', 'style', 'noscript', 'template', 'svg'))


class _Invalid(ValueError):
    """A changed or ambiguous public page cannot establish full inventory."""


class _Node:
    def __init__(self, tag, attrs, parent=None):
        self.tag = tag
        self.attrs = dict(attrs)
        self.parent = parent
        self.children = []

    @property
    def classes(self):
        return set((self.attrs.get('class') or '').split())

    def hidden(self):
        node = self
        while node is not None:
            a = node.attrs
            if ('hidden' in a or 'hidden' in node.classes
                    or (a.get('aria-hidden') or '').casefold() == 'true'
                    or re.search(r'display\s*:\s*none|visibility\s*:\s*hidden',
                                 a.get('style') or '', re.I)):
                return True
            node = node.parent
        return False

    def descendants(self):
        # Iterative traversal keeps malformed deep markup off the Python stack.
        pending = list(reversed(self.children))
        while pending:
            n = pending.pop()
            if isinstance(n, _Node):
                yield n
                pending.extend(reversed(n.children))

    def text(self):
        parts = []
        pending = list(reversed(self.children))
        while pending:
            n = pending.pop()
            if isinstance(n, str):
                parts.append(n)
            elif n.tag not in _SKIP and not n.hidden():
                pending.extend(reversed(n.children))
        return ' '.join(' '.join(parts).split())


class _Document(HTMLParser):
    def __init__(self, html):
        super().__init__(convert_charrefs=True)
        self.root = _Node('document', [])
        self.current = self.root
        self.feed(html)
        self.close()

    def handle_starttag(self, tag, attrs):
        n = _Node(tag, attrs, self.current)
        self.current.children.append(n)
        if tag not in _VOID:
            self.current = n

    def handle_startendtag(self, tag, attrs):
        self.current.children.append(_Node(tag, attrs, self.current))

    def handle_endtag(self, tag):
        n = self.current
        while n is not self.root:
            if n.tag == tag:
                self.current = n.parent
                break
            n = n.parent

    def handle_data(self, data):
        self.current.children.append(data)

    def matches(self, predicate):
        return [n for n in self.root.descendants() if predicate(n)]


def _one(nodes, what):
    if len(nodes) != 1:
        raise _Invalid(f'MVTec page has no single {what}.')
    return nodes[0]


def _by_id(html, id_):
    return _one(html.matches(lambda n: n.attrs.get('id') == id_), id_)


def _title(html):
    return _one(html.matches(lambda n: n.tag == 'title'), 'document title').text()


def _base(html, url):
    bases = html.matches(lambda n: n.tag == 'base')
    if bases and (len(bases) != 1 or bases[0].attrs.get('href') != url):
        raise _Invalid('MVTec page changes the expected document base.')


def _canonical(html, url):
    _base(html, url)
    rows = html.matches(lambda n: n.tag == 'link' and
                         'canonical' in (n.attrs.get('rel') or '').casefold().split())
    if len(rows) != 1 or rows[0].attrs.get('href') != url:
        raise _Invalid('MVTec page canonical identity does not match the requested public URL.')


def _posting_id(url):
    p = urlsplit(url)
    if (p.scheme != 'https' or p.netloc != 'jobs.mvtec.com'
            or p.query or p.fragment):
        raise _Invalid('MVTec posting URL exceeded the exact public board scope.')
    m = _DETAIL.fullmatch(p.path)
    if not m:
        raise _Invalid('MVTec posting URL no longer identifies a reviewed numeric requisition.')
    return m.group(1)


def _check_official_source(context):
    source = WRAPPER['source']
    page = _Document(context.get(source))
    _base(page, source)
    if 'mvtec' not in _title(page).casefold():
        raise _Invalid('Official careers page employer identity unavailable.')
    links = page.matches(lambda n: n.tag == 'a' and n.attrs.get('href')
                         and not n.hidden() and n.text())
    if not any(urljoin(source, n.attrs['href']) == BOARD for n in links):
        raise _Invalid('Official employer careers page no longer links the exact MVTec board.')


def _listing(context):
    page = _Document(context.get(BOARD))
    _canonical(page, BOARD)
    if _title(page) != 'MVTec Software GmbH':
        raise _Invalid('MVTec board employer title changed.')
    heading = _one(page.matches(lambda n: n.tag == 'h1' and not n.hidden()), 'listing heading')
    if heading.text() != 'Current Vacant Positions':
        raise _Invalid('MVTec unfiltered English board heading changed.')
    table = _by_id(page, 'joboffer_table_container')
    if table.hidden() or table.attrs.get('data-current-language') != 'eng':
        raise _Invalid('MVTec listing scope is unavailable.')
    count = table.attrs.get('data-count') or ''
    total = table.attrs.get('data-all-count') or ''
    if (not re.fullmatch(r'[0-9]{1,4}', count)
            or not re.fullmatch(r'[0-9]{1,4}', total)
            or not 0 < int(count) == int(total) <= MAX_POSTINGS):
        raise _Invalid('MVTec board does not establish bounded complete positive membership.')
    offers = _by_id(page, 'joboffers')
    if offers not in list(table.descendants()) or offers.hidden():
        raise _Invalid('MVTec posting cards moved outside the advertised listing.')
    cards = [n for n in offers.descendants() if
             n.tag == 'article' and 'joboffer_container' in n.classes]
    all_cards = page.matches(lambda n: n.tag == 'article' and 'joboffer_container' in n.classes)
    if all_cards != cards or len(cards) != int(total) or any(c.hidden() for c in cards):
        raise _Invalid('MVTec visible posting-card count differs from advertised inventory.')
    continuation = _by_id(page, 'jobs_load_more_container')
    controls = [n for n in continuation.descendants() if
                'load_more' in n.classes or 'more_loads_link' in n.classes
                or n.tag in ('a', 'button', 'input')]
    if any(not n.hidden() and 'disabled' not in n.attrs
           and (n.attrs.get('aria-disabled') or '').casefold() != 'true'
           for n in controls):
        raise _Invalid('MVTec board still has an active continuation control.')
    if any(not n.hidden() and 'next' in (n.attrs.get('rel') or '').casefold().split()
           for n in page.matches(lambda n: n.tag in ('a', 'link'))):
        raise _Invalid('MVTec board exposes a continuation link.')

    jobs = {}
    for card in cards:
        title_box = _one([n for n in card.descendants() if
                          'joboffer_title_text' in n.classes and not n.hidden()], 'card title')
        anchor = _one([n for n in title_box.descendants() if n.tag == 'a'
                       and n.attrs.get('href') and not n.hidden() and n.text()], 'posting link')
        posting = urljoin(BOARD, anchor.attrs['href'])
        key = _posting_id(posting)
        location = _one([n for n in card.descendants() if 'job_location' in n.classes
                         and not n.hidden()], 'posting location').text()
        # All five observed public cards have an empty location placeholder.
        # Detail JobPosting metadata is the authoritative location source.
        if key in jobs:
            raise _Invalid('MVTec board contains duplicate IDs.')
        jobs[key] = (posting, anchor.text(), location)
    return jobs


def _detail_location(detail, title):
    records = []
    for n in detail.matches(lambda n: n.tag == 'script' and
                            n.attrs.get('type') == 'application/ld+json'):
        raw = ''.join(c for c in n.children if isinstance(c, str))
        data = json.loads(raw)
        if isinstance(data, dict) and data.get('@type') == 'JobPosting':
            records.append(data)
    posting = _one(records, 'structured job posting')
    organization = posting.get('hiringOrganization')
    if (posting.get('title') != title or not isinstance(organization, dict)
            or organization.get('name') not in ('MVTec Software', 'MVTec Software GmbH')):
        raise _Invalid('MVTec structured posting employer or title disagrees with the public detail.')
    places = posting.get('jobLocation')
    if isinstance(places, dict):
        places = [places]
    if not isinstance(places, list) or not places:
        raise _Invalid('MVTec structured posting has no authoritative location.')
    locations = []
    for place in places:
        address = place.get('address') if isinstance(place, dict) else None
        if not isinstance(address, dict):
            raise _Invalid('MVTec structured posting location address is unavailable.')
        parts = [address.get(k) for k in ('addressLocality', 'addressRegion', 'addressCountry')]
        if not any(isinstance(v, str) and v.strip() for v in parts):
            raise _Invalid('MVTec structured posting location address is empty.')
        if any(v is not None and not isinstance(v, str) for v in parts):
            raise _Invalid('MVTec structured posting location address has changed format.')
        location = ', '.join(v.strip() for v in parts if isinstance(v, str) and v.strip())
        if location not in locations:
            locations.append(location)
    return '; '.join(locations)


def _detail(context, key, row):
    url, title, location = row
    if _posting_id(url) != key:
        raise _Invalid('MVTec detail identity changed.')
    detail = _Document(context.get(url))
    _canonical(detail, url)
    if 'mvtec software' not in _title(detail).casefold():
        raise _Invalid('MVTec detail employer title unavailable.')
    container = _by_id(detail, 'jobTplContainer')
    if container.hidden():
        raise _Invalid('MVTec public posting content is not visible.')
    # The Taiwan template repeats the same role heading in its introduction.
    # Require one canonical title block and reject conflicting visible headings.
    title_block = _one([n for n in container.descendants() if
                       'scheme-title' in n.classes and not n.hidden()], 'posting title block')
    heading = _one([n for n in title_block.descendants() if
                    n.tag == 'h1' and not n.hidden()], 'posting heading')
    if heading.text() != title or any(
            n.text() != title for n in container.descendants()
            if n.tag == 'h1' and not n.hidden()):
        raise _Invalid('MVTec posting heading disagrees with the listing.')
    location = _detail_location(detail, title)
    body = []
    # The observed public job template contains separate complete task,
    # qualification, introduction, benefits and contact blocks. The role
    # and qualifications are mandatory; do not fall back to a teaser.
    for section in ('scheme-task', 'scheme-profile'):
        n = _one([n for n in container.descendants() if
                  section in n.classes and not n.hidden()], section)
        content = _one([c for c in n.descendants() if 'content_text' in c.classes
                        and not c.hidden()], f'{section} public content')
        if len(content.text().split()) < 3:
            raise _Invalid('MVTec task or profile text is missing or incomplete.')
    for section in container.descendants():
        if 'scheme-content' in section.classes and not section.hidden():
            if section.text():
                body.append(section.text())
    description = '\n\n'.join(body)
    if not description:
        raise _Invalid('MVTec public job description missing.')
    return {
        'company_id': context.company_id, 'company': context.company,
        'ats': context.ats, 'posting_id': key, 'req_id': key, 'url': url,
        'title': title, 'location': location, 'description': description,
        'department': '', 'created_at': '', 'updated_at': '', 'compensation': '',
        'work_arrangement': '', 'is_listed': True,
    }


def fetch_wrapper(context):
    """Collect the exact current employer inventory or retain a closed hold."""
    if ((context.company_id, context.company, context.source) != (
            WRAPPER['company_id'], WRAPPER['company'], WRAPPER['source'])
            or not isinstance(context.ats, str)
            or context.ats.strip().casefold() != WRAPPER['ats'].casefold()):
        return WrapperResult(status='unsupported', reason='MVTec wrapper identity changed.')
    jobs = []
    try:
        _check_official_source(context)
        initial = _listing(context)
        for key, row in initial.items():
            jobs.append(_detail(context, key, row))
        if _listing(context) != initial:
            raise _Invalid('MVTec listing membership changed during collection.')
        return WrapperResult(status='complete', jobs=jobs,
                             reason='MVTec employer-bound visible inventory and full details match the stable listing.')
    except WrapperFetchError as exc:
        return WrapperResult(status='partial' if jobs else exc.status, jobs=jobs,
                             reason=exc.reason)
    except _Invalid as exc:
        return WrapperResult(status='partial', jobs=jobs, reason=str(exc))
    except (ValueError, TypeError, AttributeError):
        # Unexpected malformed public markup is not an authoritative empty inventory.
        return WrapperResult(status='partial', jobs=jobs,
                             reason='MVTec public listing or detail identity/completeness could not be verified.')
