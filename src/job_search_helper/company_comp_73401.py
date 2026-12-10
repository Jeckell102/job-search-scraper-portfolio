"""Employer-bound Epiq Solutions public career accordion and Paylocity details."""
from html.parser import HTMLParser
import json
import re
from urllib.parse import urlsplit

from .wrapper_api import WrapperFetchError, WrapperResult

WRAPPER = {
    'schema': 'company-wrapper-v1',
    'company_id': 'COMP-73401',
    'company': 'Epiq Solutions',
    'source': 'https://epiqsolutions.com/careers',
    'ats': 'Official careers',
    'public_hosts': ['epiqsolutions.com', 'recruiting.paylocity.com'],
}
MAX_POSTINGS = 60
_DETAIL = re.compile(r'/recruiting/jobs/details/([0-9]{1,20})(?:/Epiq-Design-Solutions-LLC/[^/]+)?', re.I)
_APPLY = re.compile(r'/recruiting/jobs/apply/([0-9]{1,20})', re.I)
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
        raise _Invalid(f'Epiq page has no single {what}.')
    return nodes[0]


def _title(page):
    return _one(page.matches(lambda n: n.tag == 'title'), 'document title').text()


def _base(page, url):
    bases = page.matches(lambda n: n.tag == 'base')
    if bases and (len(bases) != 1 or bases[0].attrs.get('href') != url):
        raise _Invalid('Epiq page changes its expected document base.')


def _posting_id(url):
    p = urlsplit(url)
    m = _DETAIL.fullmatch(p.path)
    if (p.scheme != 'https' or p.netloc != 'recruiting.paylocity.com'
            or p.query or p.fragment or not m):
        raise _Invalid('Epiq detail URL is not an exact public Paylocity posting.')
    return m.group(1)


def _norm(value):
    # Allow ordinary punctuation and the site's HR vs Human Resources spelling.
    tokens = re.findall(r'\w+', value.casefold())
    return tuple(word for token in tokens
                 for word in (('human', 'resources') if token == 'hr' else (token,)))


def _without_location(value, locality, region):
    words = _norm(value)
    place = _norm(locality)
    state = _norm(region)
    for suffix in (place + state, place):
        if suffix and len(words) > len(suffix) and words[-len(suffix):] == suffix:
            return words[:-len(suffix)]
    return words


def _listing(context):
    source = WRAPPER['source']
    page = _Document(context.get(source))
    _base(page, source)
    if not _title(page).casefold().startswith('careers at epiq solutions:'):
        raise _Invalid('Epiq official careers source employer title changed.')
    section = _one(page.matches(lambda n: 'career_accordion' in n.classes
                               and not n.hidden()), 'career accordion')
    heading = _one([n for n in section.descendants() if n.tag == 'h3'
                    and n.text().casefold() == 'open positions' and not n.hidden()],
                   'open positions heading')
    filter_box = _one([n for n in section.descendants() if 'jobs-filter' in n.classes
                       and not n.hidden()], 'unfiltered jobs control')
    if not re.search(r'\ball jobs\b', filter_box.text(), re.I):
        raise _Invalid('Epiq unfiltered listing is unavailable.')
    cards = [n for n in section.descendants() if 'accordion-item' in n.classes]
    if not 0 < len(cards) <= MAX_POSTINGS or any(c.hidden() for c in cards):
        raise _Invalid('Epiq listing has no verifiable bounded positive inventory.')
    # Every posting link must belong to exactly one listing card.
    all_links = page.matches(lambda n: n.tag == 'a'
                             and isinstance(n.attrs.get('href'), str)
                             and urlsplit(n.attrs['href']).hostname == 'recruiting.paylocity.com')
    if any(n.hidden() for n in all_links):
        raise _Invalid('Epiq listing has a hidden Paylocity link.')
    if any(not n.hidden() and (
                'next' in (n.attrs.get('rel') or '').casefold().split()
                or (n.tag in ('a', 'button') and
                    re.fullmatch(r'(?:load|show) more(?: jobs| positions)?|next(?: page)?',
                                 n.text().casefold())))
           for n in page.matches(lambda n: n.tag in ('link', 'a', 'button'))):
        raise _Invalid('Epiq listing exposes a continuation control.')
    jobs = {}
    seen_links = []
    for card in cards:
        title = _one([n for n in card.descendants() if 'accordion-title' in n.classes
                      and not n.hidden()], 'listing card title').text()
        anchor = _one([n for n in card.descendants() if n in all_links],
                      'card Paylocity link')
        if not title or anchor.text().casefold() != 'apply':
            raise _Invalid('Epiq listing card lacks a public title or apply link.')
        url = anchor.attrs['href']
        key = _posting_id(url)
        if key in jobs:
            raise _Invalid('Epiq listing contains duplicate posting identities.')
        jobs[key] = (url, title)
        seen_links.append(anchor)
    if len(seen_links) != len(all_links) or set(seen_links) != set(all_links):
        raise _Invalid('Epiq Paylocity links extend outside the unfiltered listing.')
    return jobs


def _meta(page, property_):
    n = _one(page.matches(lambda n: n.tag == 'meta'
                         and n.attrs.get('property') == property_), property_)
    value = n.attrs.get('content')
    if not value:
        raise _Invalid('Epiq Paylocity detail metadata missing.')
    return value


def _structured_detail(page):
    matches = []
    for n in page.matches(lambda n: n.tag == 'script'
                          and n.attrs.get('type') == 'application/ld+json'):
        record = json.loads(''.join(c for c in n.children if isinstance(c, str)))
        if isinstance(record, dict) and record.get('@type') == 'JobPosting':
            matches.append(record)
    return _one(matches, 'structured JobPosting')


def _detail(context, key, row):
    url, listed_title = row
    if _posting_id(url) != key:
        raise _Invalid('Epiq detail identity changed.')
    page = _Document(context.get(url))
    _base(page, url)
    # The provider exposes the requested publication URL (long and short forms)
    # and application controls carrying the same requisition ID.
    if _meta(page, 'og:url') != url:
        raise _Invalid('Epiq Paylocity public detail URL disagrees with the listing.')
    links = page.matches(lambda n: n.tag == 'a' and 'apply-link-marker' in n.classes)
    if not links or any(not isinstance(n.attrs.get('href'), str)
                        or not _APPLY.fullmatch(n.attrs['href'])
                        or _APPLY.fullmatch(n.attrs['href']).group(1) != key
                        for n in links):
        raise _Invalid('Epiq detail apply controls identify another posting.')
    record = _structured_detail(page)
    employer = record.get('hiringOrganization')
    title = record.get('title')
    if (not isinstance(employer, dict)
            or not isinstance(employer.get('name'), str)
            or _norm(employer['name']) != ('epiq', 'design', 'solutions', 'llc')
            or not isinstance(title, str) or not title.strip()
            or _title(page) != 'Epiq Design Solutions LLC - ' + ' '.join(title.split())
            or ' '.join(_meta(page, 'og:title').split()) != _title(page)):
        raise _Invalid('Epiq detail employer or title could not be verified.')
    # Paylocity repeats the exact title in metadata and document text but
    # may emit double spaces in metadata which HTML text collapses.
    title = ' '.join(title.split())
    place = record.get('jobLocation')
    if not isinstance(place, dict) or not isinstance(place.get('address'), dict):
        raise _Invalid('Epiq Paylocity detail lacks a structured location.')
    addr = place['address']
    locality, region, country = (addr.get(x) for x in
                                 ('addressLocality', 'addressRegion', 'addressCountry'))
    if (any(not isinstance(x, str) or not x.strip() for x in (locality, region, country))
            or _without_location(listed_title, locality, region) !=
            _without_location(title, locality, region)):
        raise _Invalid('Epiq listing and detail title/location do not agree.')
    # Paylocity embeds the complete public job content as JobPosting.description,
    # not the careers-page teaser or abbreviated og:description.
    raw = record.get('description')
    if not isinstance(raw, str):
        raise _Invalid('Epiq Paylocity detail lacks a full structured description.')
    description = _Document(raw).root.text()
    if len(description) < 100 or len(description.split()) < 20:
        raise _Invalid('Epiq Paylocity detail description is incomplete.')
    return {
        'company_id': context.company_id, 'company': context.company,
        'ats': context.ats, 'posting_id': key, 'req_id': key, 'url': url,
        'title': title, 'location': ', '.join(x.strip() for x in (locality, region, country)),
        'description': description, 'department': '',
        'created_at': record.get('datePosted') if isinstance(record.get('datePosted'), str) else '',
        'updated_at': '', 'compensation': '', 'work_arrangement': '', 'is_listed': True,
    }


def fetch_wrapper(context):
    """Collect the exact employer's current listing or retain a closed hold."""
    if ((context.company_id, context.company, context.source) !=
            (WRAPPER['company_id'], WRAPPER['company'], WRAPPER['source'])
            or not isinstance(context.ats, str)
            or context.ats.strip().casefold() != WRAPPER['ats'].casefold()):
        return WrapperResult(status='unsupported', reason='Epiq wrapper identity changed.')
    jobs = []
    try:
        first = _listing(context)
        for key, row in first.items():
            jobs.append(_detail(context, key, row))
        if _listing(context) != first:
            raise _Invalid('Epiq listing membership changed during collection.')
        return WrapperResult(status='complete', jobs=jobs,
                             reason='Epiq official unfiltered listing and full employer-bound details agree on stable membership.')
    except WrapperFetchError as exc:
        return WrapperResult(status='partial' if jobs else exc.status, jobs=jobs, reason=exc.reason)
    except _Invalid as exc:
        return WrapperResult(status='partial', jobs=jobs, reason=str(exc))
    except (ValueError, TypeError, AttributeError):
        return WrapperResult(status='partial', jobs=jobs,
                             reason='Epiq public listing or detail identity/completeness could not be verified.')
