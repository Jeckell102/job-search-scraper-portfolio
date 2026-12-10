"""Bounded public SAP SuccessFactors (Jobs2Web) careers boards."""
from __future__ import annotations

import re
import json
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from hashlib import sha256
from html.parser import HTMLParser
import xml.etree.ElementTree as ET
from urllib.parse import unquote, urljoin, urlsplit, urlunsplit

from .ats import (
    ATS_CORPORATION_SOURCE, ATS_LISTING_RANGE_CODE, CROWN_LISTING_RANGE_CODE, SUCCESSFACTORS_TILE_LISTING_CODE,
    FetchError, Inventory, _base, outcome_failure, text,
)
from .discovery import CareersTransport, public_careers_url
from .partial_wrapper_evidence import SHARED_OPERATION, page_example
from .ats import JOBS2WEB_SHORT_RANGE_CODE

ABACO_SOURCE = "https://jobs.ametek.com/go/Abaco/8908500/?q=&sortColumn=referencedate&sortDirection=desc"
KOMATSU_SOURCE = "https://komatsu.jobs/viewalljobs/"
QORVO_SOURCE = "https://careers.qorvo.com/search/?q=&sortColumn=referencedate&sortDirection=desc"
DANFOSS_SOURCE = "https://jobs.danfoss.com/search/?q=&sortColumn=referencedate&sortDirection=desc"
FESTO_SOURCE = "https://jobs.festo.com/search/?q=&sortColumn=referencedate&sortDirection=desc"
CROWN_SOURCE = "https://us-careers.crown.com/search/?createNewAlert=false&q=&locationsearch="
MIR_SOURCE = "https://jobs.teradyne.com/MiR/search/"
SITES = {
    MIR_SOURCE: "jobs.teradyne.com",
    ABACO_SOURCE: "jobs.ametek.com",
    QORVO_SOURCE: "careers.qorvo.com",
    DANFOSS_SOURCE: "jobs.danfoss.com",
    FESTO_SOURCE: "jobs.festo.com",
    CROWN_SOURCE: "us-careers.crown.com",
    "https://careers.ses.com/search/?createNewAlert=false&q=&locationsearch=&optionsFacetsDD_customfield3=&optionsFacetsDD_customfield5=": "careers.ses.com",
    "https://careers.belden.com/search/?q=": "careers.belden.com",
    "https://jobs.hii-tsd.com/search/?q=&sortColumn=referencedate&sortDirection=desc": "jobs.hii-tsd.com",
    "https://careers.leonardodrs.com/go/All-Jobs/8131200/": "careers.leonardodrs.com",
    "https://careers.thalesdsi.com/search/?q=": "careers.thalesdsi.com",
    "https://jobs.deere.com/successfactors/search/?q=&locationsearch=": "jobs.deere.com",
    "https://jobs.deere.com/search/?q=&sortColumn=referencedate&sortDirection=desc": "jobs.deere.com",
    "https://jobs.teradyne.com/Universal-Robots/search/?q=&sortColumn=referencedate&sortDirection=desc": "jobs.teradyne.com",
    KOMATSU_SOURCE: "komatsu.jobs",
    "https://jobs.sick.com/usa?locale=en_US": "jobs.sick.com",
    ATS_CORPORATION_SOURCE: "jobs.atsautomation.com",
}
PAGE_SIZE, MAX_PAGES = 25, 100
ADAPTIVE_WIDTHS = frozenset({25, 30, 50})
ADAPTIVE_MAX_JOBS = 300
MODERN_MAX_JOBS = 50
MODERN_OFFSET = 25
_TILE_QUERY = 'q=&sortColumn=referencedate&sortDirection=desc'
_TILE_RANGE = re.compile(r'<span\s+id="tile-search-results-label"\s*>\s*Showing\s+(\d+)\s+to\s+(\d+)\s+of\s+(\d+)\s+Jobs\s*</span>')
_TILE_INIT = re.compile(r'j2w\.SearchResults\.init\(\s*\{(.{1,2400}?)\}\s*\);', re.S)
_TILE_CLOSED = re.compile(r'\b(?:this (?:position|job) has been filled|this job (?:posting )?is no longer available)\b', re.I)
KOMATSU_PAGE_SIZE = 50
VOID_TAGS = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}


class _Page(HTMLParser):
    def __init__(self, body):
        super().__init__(); self.links=[]; self.current=None; self.description=[]; self.depth=0; self.title=[]; self.title_depth=0
        self.display=[]; self.display_depth=0; self.business_unit=[]; self.unit_depth=0; self.canonicals=[]; self.description_count=0
        self.feed(body)
    def handle_starttag(self, tag, attrs):
        a=dict(attrs); classes=set(a.get("class", "").split())
        if tag == 'link' and a.get('rel') == 'canonical': self.canonicals.append(a.get('href', ''))
        if tag == "a" and "jobTitle-link" in classes: self.current=[a.get("href", ""), []]
        if self.display_depth:
            self.display.append(self.get_starttag_text())
            if tag not in VOID_TAGS: self.display_depth += 1
        elif "jobDisplayShell" in classes: self.display_depth=1
        if a.get("data-careersite-propertyid") == "businessunit": self.unit_depth=1
        elif self.unit_depth and tag not in VOID_TAGS: self.unit_depth += 1
        if a.get("itemprop") == "description": self.depth=1; self.description_count += 1
        elif self.depth:
            self.description.append(self.get_starttag_text())
            if tag not in VOID_TAGS: self.depth += 1
        if a.get("itemprop") == "title": self.title_depth=1; self.title.append("")
        elif self.title_depth and tag not in VOID_TAGS: self.title_depth += 1
    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in VOID_TAGS: self.handle_endtag(tag)
    def handle_data(self, data):
        if self.current is not None: self.current[1].append(data)
        if self.depth: self.description.append(data)
        if self.title_depth: self.title[-1] += data
        if self.display_depth: self.display.append(data)
        if self.unit_depth: self.business_unit.append(data)
    def handle_endtag(self, tag):
        if tag == "a" and self.current is not None:
            self.links.append((self.current[0], text("".join(self.current[1])))); self.current=None
        if tag in VOID_TAGS: return
        if self.depth:
            self.depth -= 1
            if self.depth: self.description.append('</' + tag + '>')
        if self.title_depth: self.title_depth -= 1
        if self.unit_depth: self.unit_depth -= 1
        if self.display_depth:
            self.display_depth -= 1
            if self.display_depth: self.display.append('</' + tag + '>')


def _get(client, url):
    # A board can require hundreds of public pages. Retry a temporary read
    # failure locally rather than discarding its complete inventory at once.
    for attempt in range(3):
        try:
            r = client.get(url)
        except FetchError as exc:
            if exc.status != "failed" or attempt == 2:
                raise
        else:
            if r.status == 200:
                return r.body.decode("utf-8", "replace")
            if r.status not in {408, 500, 502, 503, 504} or attempt == 2:
                raise FetchError("blocked" if r.status in (401,403,429) else "partial", "SuccessFactors public page was unavailable.")
        time.sleep(0.5 * (attempt + 1))


def _modern_source(source):
    parsed = urlsplit(public_careers_url(source))
    base = f'https://{parsed.netloc}'
    if (parsed.hostname in SITES.values() or parsed.netloc != parsed.hostname
            or source not in {base + '/', base + '/search/'}):
        raise FetchError('unsupported', 'Expected an unregistered employer HTTPS root or /search/ URL.')
    return base + '/search/', base + f'/tile-search-results/?{_TILE_QUERY}&startrow={MODERN_OFFSET}'


def _tile_postings(page, board, expected):
    entries = {}
    for href, title in page.links:
        url = urljoin(board, href)
        parsed = urlsplit(url)
        job = re.fullmatch(r'/job/([^/]+)/(\d{4,24})/', parsed.path)
        if (parsed.scheme != 'https' or parsed.netloc != urlsplit(board).netloc or parsed.query or parsed.fragment
                or not job or not title or unquote(job[1]) in {'.', '..'}
                or any(c in '/\\%?#' or ord(c) < 32 for c in unquote(job[1]))
                or entries.setdefault(job[2], (job[2], title, url)) != (job[2], title, url)):
            raise FetchError('partial', 'Modern SuccessFactors contains conflicting or invalid posting identities.')
    if len(entries) != expected:
        raise FetchError('partial', 'Modern SuccessFactors tile count differs from its advertised inventory.')
    return list(entries.values())


def _modern_first(body, board):
    page = _Page(body)
    ranges = _TILE_RANGE.findall(body)
    initializers = _TILE_INIT.findall(body)
    if len(ranges) != 1 or len(initializers) != 1 or page.canonicals != [board]:
        raise FetchError('partial', 'Modern SuccessFactors search lacks one canonical advertised tile range.')
    first, last, total = map(int, ranges[0])
    config = initializers[0]
    if ((first, last) != (1, MODERN_OFFSET) or not MODERN_OFFSET < total <= MODERN_MAX_JOBS
            or re.findall(r'\bapiEndpoint:\s*"([^"\r\n]*)"', config) != ['tile-search-results']
            or re.findall(r'\bsearchQuery:\s*"([^"\r\n]*)"', config) != ['?' + _TILE_QUERY]
            or re.findall(r'\bjobRecordsPerPage:\s*parseInt\("(\d+)"\)', config) != [str(MODERN_OFFSET)]
            or re.findall(r'\bjobRecordsFound:\s*parseInt\("(\d+)"\)', config) != [str(total)]):
        raise FetchError('partial', 'Modern SuccessFactors listing does not advertise the verified continuation protocol.')
    return total, _tile_postings(page, board, MODERN_OFFSET), MODERN_OFFSET


def _modern_continuation(client, continuation, board, total):
    fragment = _Page(_get(client, continuation))
    if fragment.canonicals:
        raise FetchError('partial', 'Modern SuccessFactors continuation is not an HTML tile fragment.')
    return total, _tile_postings(fragment, board, total - MODERN_OFFSET), total


def observe_successfactors_tiles(client, source, *, first_body=None):
    """Prove an unsupported official tile protocol without producing job inventory."""
    try:
        board, continuation = _modern_source(source)
        front_body = _get(client, board) if first_body is None else first_body.decode('utf-8')
        total, first, _ = _modern_first(front_body, board)
        _, second, _ = _modern_continuation(client, continuation, board, total)
        if {job[0] for job in first}.intersection(job[0] for job in second):
            return None
        first_hash, second_hash = [sha256(json.dumps(sorted(page), ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()
                                   for page in (first, second)]
        return outcome_failure('adapter_regression', SUCCESSFACTORS_TILE_LISTING_CODE, evidence={
            'source': source, 'board': board, 'continuation': continuation, 'advertised_total': total,
            'first_page_count': len(first), 'continuation_count': len(second),
            'first_page_sha256': first_hash, 'continuation_sha256': second_hash,
        })
    except (FetchError, UnicodeError, ValueError):
        return None


def _listing_range_failure(page, source):
    if source == ATS_CORPORATION_SOURCE:
        host, company_id, code = 'jobs.atsautomation.com', 'COMP-65182', ATS_LISTING_RANGE_CODE
        path_pattern = r'/(?:(?:PA|Comecer)/)?job/[^/]+/([0-9]{4,24})/'
    elif source == CROWN_SOURCE:
        host, company_id, code = 'us-careers.crown.com', 'COMP-74869', CROWN_LISTING_RANGE_CODE
        path_pattern = r'/(?:(?:TheGoods|17West)/)?job/[^/]+/(\d{4,24})/'
    else:
        return None
    jobs = {}
    for href, title in page.links:
        if source == ATS_CORPORATION_SOURCE:
            if not isinstance(href, str) or not href.startswith(('/', 'https://')):
                return None
            raw_path = urlsplit(href).path
            if (not re.fullmatch(path_pattern, raw_path)
                    or any(c.isspace() or c in '?#\\' or ord(c) < 32 for c in href)
                    or href.startswith('//') or re.search(r'%(?![0-9a-fA-F]{2})', href)):
                return None
            slug = unquote(raw_path.split('/')[-3])
            if slug in ('.', '..') or any(c in '/\\%?#' or ord(c) < 32 for c in slug):
                return None
        url = urljoin(source, href)
        parsed = urlsplit(url)
        match = re.fullmatch(path_pattern, parsed.path)
        if (parsed.scheme != 'https' or parsed.netloc != host
                or parsed.query or parsed.fragment or not match or not title):
            return None
        posting_id = match.group(1)
        if jobs.setdefault(posting_id, (url, title)) != (url, title):
            return None
    if not 1 <= len(jobs) <= 2500:
        return None
    identity = '\n'.join(sorted(url for url, _ in jobs.values()))
    return outcome_failure('pagination_regression', code, evidence={
        'company_id': company_id,
        'board': source,
        'listing_count': len(jobs),
        'listing_sha256': sha256(identity.encode()).hexdigest(),
    })


def _listing(client, source, start, *, qualify_range=False, strict=False, page_size=PAGE_SIZE, adaptive=False,
             company_id=None):
    # Jobs2Web boards are not uniform.  Leonardo DRS publishes its offset as
    # a path segment (``.../8131200/25/``), not as a ``startrow`` query
    # parameter.  Sending that parameter is silently ignored and would make
    # every page after the first repeat page one.
    if source == ABACO_SOURCE:
        parsed=urlsplit(source)
        url=urlunsplit((parsed.scheme, parsed.netloc, parsed.path + (str(start) + '/' if start else ''), parsed.query, ''))
    elif source == KOMATSU_SOURCE:
        parsed = urlsplit(source)
        url = urlunsplit((parsed.scheme, parsed.netloc, parsed.path + (str(start) + '/' if start else ''), '', ''))
    elif source == "https://careers.leonardodrs.com/go/All-Jobs/8131200/":
        url = source + ("" if start == 0 else str(start) + "/") + "?q=&sortColumn=referencedate&sortDirection=desc"
    elif source == "https://careers.thalesdsi.com/search/?q=":
        url = source + "&sortColumn=referencedate&sortDirection=desc" + ("&startrow=" + str(start) if start else "")
    elif source in {QORVO_SOURCE, FESTO_SOURCE}:
        url = source + ("&startrow=" + str(start) if start else "")
    elif source == "https://jobs.teradyne.com/Universal-Robots/search/?q=&sortColumn=referencedate&sortDirection=desc":
        url = source + ("&startrow=" + str(start) if start else "")
    else:
        sep="&" if "?" in source else "?"; url=source + ("" if start == 0 else sep + "q=&sortColumn=referencedate&sortDirection=desc&startrow=" + str(start))
    body=_get(client,url); page=_Page(body)
    ranges=re.findall(r"Results\s*<b>\s*(\d+)\s*[–-]\s*(\d+)\s*</b>\s*of\s*<b>\s*(\d+)\s*</b>",body,re.I)
    if not ranges or len(set(ranges)) != 1:
        failure = None
        if qualify_range and not ranges:
            # A present but malformed ATS range is a different defect.
            if source != ATS_CORPORATION_SOURCE or not re.search(r'Results\s*[0-9]', text(body), re.I):
                failure = _listing_range_failure(page, source)
        raise FetchError("partial", "SuccessFactors listing did not expose one consistent published result range.",
                         outcome_failure=failure)
    first,last,total=map(int,ranges[0])
    if first != start + 1 or first > last or last > total: raise FetchError("partial", "SuccessFactors listing published an invalid result range.")
    if adaptive:
        if page.canonicals != [source] or not 0 < total <= ADAPTIVE_MAX_JOBS:
            raise FetchError('partial', 'Adaptive classic board canonical or published total is unqualified.')
        if page_size is None:
            if start != 0 or last > max(ADAPTIVE_WIDTHS) or (last < total and last not in ADAPTIVE_WIDTHS):
                raise FetchError('partial', 'Adaptive classic board published an unqualified first-page width.')
            page_size = last
    entries=[]; seen=set()
    exact_entries = {}
    for href,title in page.links:
        url=urljoin(source,href); p=urlsplit(url); ident=re.search(r"/(\d{4,})/?$",p.path)
        if p.scheme != "https" or p.hostname != urlsplit(source).hostname or not ident or not title: raise FetchError("partial", "SuccessFactors listing had an invalid posting link.")
        if source == MIR_SOURCE and (p.netloc != 'jobs.teradyne.com' or p.query or p.fragment
                or not re.fullmatch(r'/MiR/job/[^/]+/\d{4,24}/', p.path)):
            raise FetchError('partial', 'MiR listing contains a posting outside the reviewed subsidiary scope.')
        if strict:
            job = re.fullmatch(r'/job/([^/]+)/(\d{4,24})/', p.path)
            if (not job or p.netloc != urlsplit(source).netloc or p.query or p.fragment
                    or unquote(job[1]) in {'.', '..'} or any(c in '/\\%?#' or ord(c) < 32 for c in unquote(job[1]))
                    or exact_entries.setdefault(job[2], (url,title)) != (url,title)):
                raise FetchError("partial", "Classic board contains conflicting or invalid posting identity.")
        if ident.group(1) not in seen:
            seen.add(ident.group(1)); entries.append((ident.group(1),title,url))
    expected_count=last-first+1
    if len(entries) != expected_count: raise FetchError("partial", "SuccessFactors listing range disagrees with posting links.")
    if source not in {"https://careers.thalesdsi.com/search/?q=", ABACO_SOURCE, KOMATSU_SOURCE} and len(entries) != min(page_size, max(0, total-start)):
        error = FetchError("partial", "SuccessFactors listing page size disagrees with published total.")
        if page_size == PAGE_SIZE and not adaptive:
            error.case_evidence = page_example(company_id=company_id, board=source, offset=start,
                                               first=first, last=last, total=total, distinct_ids=seen,
                                               operation=SHARED_OPERATION)
        raise error
    if source == KOMATSU_SOURCE and len(entries) != min(KOMATSU_PAGE_SIZE, max(0, total-start)):
        raise FetchError("partial", "Komatsu listing page size disagrees with published total.")
    return total,entries,last


def _leonardo_sitemap(client, source, expected_total):
    """Read Leonardo's explicit, company-hosted sitemap as stable membership."""
    parsed = urlsplit(source)
    sitemap_url = f"{parsed.scheme}://{parsed.netloc}/sitemap.xml"
    body = _get(client, sitemap_url)
    if "<!doctype" in body.casefold() or "<!entity" in body.casefold():
        raise FetchError("partial", "Leonardo DRS sitemap contained unsafe XML declarations.")
    try:
        root = ET.fromstring(body)
    except ET.ParseError:
        raise FetchError("partial", "Leonardo DRS sitemap was malformed XML.") from None
    local = lambda tag: tag.rsplit("}", 1)[-1]
    if local(root.tag) != "urlset":
        raise FetchError("partial", "Leonardo DRS sitemap did not contain a URL set.")
    locs = []
    for child in list(root):
        if local(child.tag) != "url":
            raise FetchError("partial", "Leonardo DRS sitemap contained a non-URL entry.")
        loc_children = [node for node in list(child) if local(node.tag) == "loc"]
        if len(loc_children) != 1 or loc_children[0].text is None or list(loc_children[0]):
            raise FetchError("partial", "Leonardo DRS sitemap contained an invalid URL entry.")
        locs.append(loc_children[0].text)
    if not locs or len(locs) > 2500:
        raise FetchError("partial", "Leonardo DRS sitemap contained an invalid number of jobs.")
    by_id = {}
    for raw in locs:
        # ElementTree has already decoded XML entities in text nodes.
        candidate = raw.strip()
        p = urlsplit(candidate)
        match = re.fullmatch(r"/job/[^/]+/(\d{4,24})/", p.path)
        if (p.scheme != "https" or p.hostname != parsed.hostname or p.port not in (None, 443)
                or p.username or p.password or p.query or p.fragment or not match):
            raise FetchError("partial", "Leonardo DRS sitemap contained an invalid or foreign job URL.")
        ident = match.group(1)
        if ident in by_id or candidate in by_id.values():
            raise FetchError("partial", "Leonardo DRS sitemap contained duplicate job identities.")
        by_id[ident] = candidate
    if expected_total is not None and len(by_id) != expected_total:
        raise FetchError("partial", "Leonardo DRS sitemap count disagrees with the published inventory.")
    return by_id


@dataclass(frozen=True)
class ClassicBoard:
    """Literal employer and configured careers URL from a reviewed company binding."""
    company_id: str
    company: str
    careers_url: str
    adaptive: bool = False


def fetch_classic(board, careers_url, company_id, company, transport=None):
    """Read an exact employer's classic same-origin search listing."""
    if (not isinstance(board, ClassicBoard)
            or (company_id, company, careers_url) != (board.company_id, board.company, board.careers_url)
            or type(board.adaptive) is not bool):
        return Inventory('unsupported', reason='Classic board differs from its employer binding.',
                         source_url=careers_url, ats='SuccessFactors')
    try:
        parsed = urlsplit(public_careers_url(careers_url))
        if (not isinstance(company_id,str) or not re.fullmatch(r'COMP-[0-9]{4,}', company_id)
                or not isinstance(company,str) or not company.strip()
                or careers_url != parsed.geturl() or parsed.netloc != parsed.hostname
                or parsed.query or parsed.path not in ('/', '/search/') or parsed.hostname in SITES.values()):
            raise FetchError('unsupported', 'Expected an unregistered employer HTTPS origin or /search/ URL.')
    except (FetchError, ValueError, TypeError):
        return Inventory('unsupported', reason='Invalid or already registered classic board binding.',
                         source_url=careers_url, ats='SuccessFactors')
    listing = urlunsplit(('https', parsed.netloc, '/search/', '', ''))
    return _fetch_board(listing, company_id, company, transport, strict=True, adaptive=board.adaptive)


VICOR_SOURCE = 'https://careers.vicorpower.com/?locale=en_US'
VICOR_SEARCH = 'https://careers.vicorpower.com/search/'
VICOR_PAGE_SIZE = 30


def fetch_vicor(careers_url, company_id, company, transport=None):
    """Read Vicor's public 30-row search board for its exact employer binding."""
    if (careers_url, company_id, company) != (VICOR_SOURCE, 'COMP-75431', 'Vicor'):
        return Inventory('unsupported', reason='Vicor board differs from its employer binding.',
                         source_url=careers_url, ats='SuccessFactors')
    return _fetch_board(VICOR_SEARCH, company_id, company, transport, strict=True, page_size=VICOR_PAGE_SIZE)


def fetch_modern(careers_url, company_id, company, transport=None):
    """Read a verified modern same-origin job tile listing and all advertised details."""
    try:
        listing, continuation = _modern_source(careers_url)
    except (FetchError, ValueError, TypeError):
        return Inventory('unsupported', reason='Unqualified modern SuccessFactors board.',
                         source_url=careers_url, ats='SuccessFactors')
    return _fetch_board(listing, company_id, company, transport, strict=True, continuation=continuation)


def fetch_successfactors(url, company_id, company, transport=None):
    if url == FESTO_SOURCE and (
        company_id != "COMP-63590"
        or not isinstance(company, str)
        or company.strip().casefold() != "festo"
    ):
        return Inventory(
            "unsupported", reason="Festo's careers board belongs to the Festo company record.",
            source_url=url, ats="SuccessFactors",
        )
    if url == MIR_SOURCE and (company_id != "COMP-75134" or company != "Mobile Industrial Robots (MiR)"):
        return Inventory("unsupported", reason="MiR subsidiary board requires exact employer identity.", source_url=url, ats="SuccessFactors")
    host=SITES.get(url)
    if not host: return Inventory("unsupported",reason="SuccessFactors adapter requires a verified employer board.",source_url=url,ats="SuccessFactors")
    return _fetch_board(url,company_id,company,transport,strict=False)


def _fetch_board(url, company_id, company, transport, *, strict, page_size=PAGE_SIZE, adaptive=False, continuation=None):
    client=transport or CareersTransport(); jobs=[]; seen=set(); entries_all=[]
    if (url, company_id, company) == (CROWN_SOURCE, 'COMP-74869', 'Crown Equipment'):
        from .successfactors_sitemap import fetch_from_sitemap, read_sitemap_membership
        def classify_job_path(path: str) -> str:
            match = re.fullmatch('(?:/job/|/TheGoods/job/|/17West/job/)[^/]+/([0-9]{4,24})/', path)
            if match is None:
                raise ValueError('Unrecognized Crown Equipment job path.')
            return match.group(1)
        def parse_sitemap(xml: str) -> dict[str, str]:
            return read_sitemap_membership(xml, urlsplit(url).netloc, classify_job_path)
        return fetch_from_sitemap(
            url, company_id, company, client, job_prefixes=('/job/', '/TheGoods/job/', '/17West/job/'),
            parse=parse_sitemap,
        )
    if (url, company_id, company) == (ATS_CORPORATION_SOURCE, 'COMP-65182', 'ATS Corporation'):
        from . import ats_sitemap_parser

        if ats_sitemap_parser.PARSER_READY is True:
            from .successfactors_sitemap import fetch_from_sitemap

            return fetch_from_sitemap(
                url, company_id, company, client, job_prefixes=('/job/', '/PA/job/', '/Comecer/job/'),
                parse=ats_sitemap_parser.parse_job_sitemap,
            )
    try:
        qualify_range = (url, company_id, company) in (
            (CROWN_SOURCE, 'COMP-74869', 'Crown Equipment'),
            (ATS_CORPORATION_SOURCE, 'COMP-65182', 'ATS Corporation'),
        )
        if adaptive:
            page_size = None

        def page_at(offset):
            if continuation is not None:
                if offset == 0:
                    return _modern_first(_get(client, url), url)
                if offset != MODERN_OFFSET:
                    raise FetchError('partial', 'Modern SuccessFactors continuation offset is outside the reviewed protocol.')
                return _modern_continuation(client, continuation, url, total)
            return _listing(client, url, offset, qualify_range=qualify_range and offset == 0,
                            strict=strict, page_size=page_size, adaptive=adaptive, company_id=company_id)
        total,first,_next=page_at(0)
        if adaptive:
            page_size = len(first)
        if strict and not 0 < total <= (ADAPTIVE_MAX_JOBS if adaptive else 100):
            raise FetchError('partial', 'Classic board exceeds the reviewed positive inventory range.')
        if url == "https://careers.leonardodrs.com/go/All-Jobs/8131200/":
            # A temporarily stale published total must not suppress hundreds
            # of individually verifiable job pages. Keep membership partial.
            sitemap = _leonardo_sitemap(client, url, None)
            first_map = {ident: (title, detail_url) for ident, title, detail_url in first}
            if not set(first_map) <= set(sitemap) or any(sitemap[ident] != detail_url for ident, (_, detail_url) in first_map.items()):
                raise FetchError("partial", "Leonardo DRS first listing page is outside the verified sitemap.")
            entries_all = [(ident, "", detail_url) for ident, detail_url in sitemap.items()]
        else:
            sitemap = None
        page_snapshots={0: (total, first, _next)}
        if sitemap is None:
            start=0; pages=0
            while start < total:
                current_total,entries,next_start=(total,first,_next) if start == 0 else page_at(start)
                page_snapshots[start]=(current_total, entries, next_start)
                if current_total != total: raise FetchError("partial","SuccessFactors inventory changed during pagination.")
                for ident,title,detail_url in entries:
                    if ident in seen: raise FetchError("partial","SuccessFactors listing repeated a posting ID.")
                    seen.add(ident); entries_all.append((ident,title,detail_url))
                if next_start <= start: raise FetchError("partial", "SuccessFactors pagination did not advance.")
                start=next_start; pages += 1
                if pages > MAX_PAGES: raise FetchError("partial", "SuccessFactors page limit reached; inventory incomplete.")
        def detail_row(entry):
            ident,title,detail_url=entry; body=_get(client,detail_url); detail=_Page(body)
            if continuation is not None and _TILE_CLOSED.search(text(body)):
                raise FetchError('partial', f'Modern SuccessFactors posting {ident} is no longer open.')
            detail_title = text("".join(detail.title))
            if (not detail_title or (url != "https://careers.leonardodrs.com/go/All-Jobs/8131200/" and detail_title != title)
                    or not text("".join(detail.description))): raise FetchError("partial",f"SuccessFactors posting {ident} lacks a matching title or full description.")
            if (strict or url == MIR_SOURCE) and (detail.canonicals != [detail_url] or len(detail.title) != 1 or detail.title_depth
                           or detail.description_count != 1 or detail.depth):
                raise FetchError('partial', f'Classic board posting {ident} lacks one canonical full job body.')
            description=text("".join(detail.description))
            requisition = ''
            if url == 'https://careers.leonardodrs.com/go/All-Jobs/8131200/':
                if (detail.canonicals != [detail_url] or detail.depth or detail.title_depth or detail.display_depth
                        or detail.description_count != 1 or len(detail.title) != 1):
                    raise FetchError("partial", f"Leonardo DRS posting {ident} lacks a matching canonical identity or complete job body.")
                requisitions = re.findall(r'^Job ID:[ \t]*(\d{4,24})\b', description, re.M)
                requisition = requisitions[0] if len(set(requisitions)) == 1 else ''
            if url == ABACO_SOURCE:
                if (detail.canonicals != [detail_url] or text(''.join(detail.business_unit)) != 'Abaco Business Unit'
                        or not detail.display or detail.depth or detail.display_depth or detail.unit_depth or detail.title_depth):
                    raise FetchError("partial", "Abaco detail does not expose a complete, company-scoped job body.")
                description=text(''.join(detail.display))
            row=_base({"id":ident},"SuccessFactors",company_id,company); row.update(title=detail_title if not title else title,url=detail_url,description=description,req_id=requisition); return row
        def available_detail(entry):
            try:
                return detail_row(entry), None
            except FetchError as error:
                return None, f'Posting {entry[0]}: {error.reason}'
            except Exception as error:
                return None, f'Posting {entry[0]}: {type(error).__name__}'
        # A missing or malformed detail must not discard every other verified
        # body returned by the pool. Save successes, but never infer closures
        # from an inventory with even one unresolved detail.
        with ThreadPoolExecutor(max_workers=12) as pool:
            results=list(pool.map(available_detail,entries_all))
        jobs=[job for job, error in results if job is not None]
        gaps=[error for job, error in results if error is not None]
        if gaps:
            raise FetchError('partial', f'SuccessFactors saved {len(jobs)} of {total} postings; '
                             f'{len(gaps)} detail gaps remain. ' + '; '.join(gaps[:3]))
        if sitemap is not None and len(sitemap) != total:
            raise FetchError('partial', f'Leonardo DRS sitemap count disagrees with the published inventory; '
                             f'saved {len(jobs)} verified postings for retry.')
        if len(jobs) != total: raise FetchError("partial","SuccessFactors records do not match published total.")
        if sitemap is not None:
            job_titles = {job["posting_id"]: job["title"] for job in jobs}
            if any(job_titles.get(ident) != title for ident, (title, _) in first_map.items()):
                raise FetchError("partial", "Leonardo DRS first listing titles did not match verified details.")
        if sitemap is not None:
            checked_sitemap = _leonardo_sitemap(client, url, total)
            if checked_sitemap != sitemap:
                raise FetchError("partial", "Leonardo DRS sitemap changed during the scan.")
            check_total, check_first, _ = _listing(client, url, 0)
            job_titles = {job["posting_id"]: job["title"] for job in jobs}
            if check_total != total or any(ident not in checked_sitemap or checked_sitemap[ident] != detail_url
                                           or job_titles.get(ident) != title
                                           for ident, title, detail_url in check_first):
                raise FetchError("partial", "Leonardo DRS first listing page changed during the scan.")
        elif strict or url in {"https://careers.thalesdsi.com/search/?q=", ABACO_SOURCE, KOMATSU_SOURCE, QORVO_SOURCE, FESTO_SOURCE, MIR_SOURCE}:
            for page_start, (saved_total, saved_entries, saved_next) in page_snapshots.items():
                check_total, check_entries, check_next = page_at(page_start)
                if (check_total, check_entries, check_next) != (saved_total, saved_entries, saved_next):
                    raise FetchError("partial", "SuccessFactors inventory changed during scan.")
        else:
            check_total,check,_check_next=_listing(client,url,0,company_id=company_id)
            if check_total != total or check != first: raise FetchError("partial","SuccessFactors inventory changed during scan.")
        return Inventory("complete",jobs,f"SuccessFactors: retrieved {len(jobs)} complete postings and rechecked the public inventory.",url,"SuccessFactors")
    except FetchError as e:
        return Inventory(e.status if not jobs else "partial", jobs, e.reason, url, "SuccessFactors",
                         outcome_failure=e.outcome_failure or (outcome_failure("pagination_regression", JOBS2WEB_SHORT_RANGE_CODE, evidence=e.case_evidence)
                             if getattr(e, "case_evidence", None) else None), case_evidence=getattr(e, "case_evidence", None))
    except (ValueError,TypeError,AttributeError): return Inventory("partial",jobs,"SuccessFactors public schema validation failed.",url,"SuccessFactors")
