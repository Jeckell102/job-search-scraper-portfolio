"""Find a supported ATS board linked from the configured public careers page."""
from __future__ import annotations

from html.parser import HTMLParser
from http.client import HTTPException, HTTPSConnection
from hashlib import sha256
import ipaddress
import json
import re
import socket
import ssl
import time
from urllib.parse import parse_qs, urldefrag, urljoin, urlsplit

from .ats import FetchError, HTTPResponse, _challenge, outcome_failure, resolve_board, ATTRAX_LISTING_GAP_CODE


MAX_HTML_BYTES = 2 * 1024 * 1024
MAX_REDIRECTS = 4
MAX_DISCOVERY_PAGES = 5
DEFAULT_USER_AGENT = "JobSearchHelper/1.0 (public careers-board discovery; read-only)"
CTA_TERMS = (
    "apply",
    "job",
    "jobs",
    "career",
    "careers",
    "opening",
    "openings",
    "position",
    "positions",
    "opportunit",
    "search",
)


def public_careers_url(url: str) -> str:
    try:
        if not isinstance(url, str) or len(url) > 4096:
            raise ValueError
        url = url.strip()
        if not url or any(ord(c) <= 32 or ord(c) == 127 for c in url) or "\\" in url:
            raise ValueError
        parsed = urlsplit(url)
        host = (parsed.hostname or "").lower().rstrip(".")
        if (parsed.scheme != "https" or not host or parsed.username is not None
                or parsed.password is not None or parsed.port not in (None, 443)
                or "." not in host or host.endswith((".localhost", ".local", ".internal"))):
            raise ValueError
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            address = None
        if address is not None and not address.is_global:
            raise ValueError
        return urldefrag(url)[0]
    except (ValueError, TypeError):
        raise FetchError("unsupported", "Careers discovery requires a public HTTPS URL without credentials or a custom port.") from None


def _public_addresses(host):
    addresses = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
    if not addresses or any(not ipaddress.ip_address(item[4][0]).is_global for item in addresses):
        raise FetchError("unsupported", "Careers hostname does not resolve exclusively to public addresses.")
    return addresses


class CareersTransport:
    """Fetch public HTML without cookies, proxies, automatic redirects or credentials."""

    def __init__(self, timeout=15, interval=0.4, sleep=time.sleep, accept=None,
                 max_bytes=MAX_HTML_BYTES, user_agent=DEFAULT_USER_AGENT,
                 deny_before_body=False):
        self.timeout = timeout
        self.interval = interval
        self.sleep = sleep
        self.accept = accept or "text/html,application/xhtml+xml"
        self.max_bytes = max_bytes
        self.user_agent = user_agent
        # The repair evidence collector must preserve an affirmative denial
        # even when the response body would be oversized or time out. Legacy
        # ordinary discovery retains its existing default behavior.
        self.deny_before_body = deny_before_body is True
        self.last_request = 0.0
        self.context = ssl.create_default_context()

    def get(self, url, *, accept=None):
        parsed = urlsplit(public_careers_url(url))
        try:
            addresses = _public_addresses(parsed.hostname)
            self.sleep(max(0.0, self.interval - (time.monotonic() - self.last_request)))
            self.last_request = time.monotonic()
            # Connect to a validated address while retaining the hostname for
            # Host/SNI/certificate verification; do not resolve DNS a second time.
            for family, kind, protocol, _, address in addresses[:4]:
                connection = HTTPSConnection(parsed.hostname, timeout=self.timeout)
                raw = socket.socket(family, kind, protocol)
                try:
                    raw.settimeout(self.timeout)
                    raw.connect(address)
                    connection.sock = self.context.wrap_socket(raw, server_hostname=parsed.hostname)
                    target = parsed.path or "/"
                    if parsed.query:
                        target += "?" + parsed.query
                    connection.request("GET", target, headers={
                        "User-Agent": self.user_agent,
                        "Accept": accept or self.accept, "Accept-Encoding": "identity",
                    })
                    response = connection.getresponse()
                    if self.deny_before_body and response.status in (401, 403, 429):
                        # Status/header parsing already completed. No body
                        # read or connection-address failover on known denial.
                        try:
                            headers = dict(response.getheaders())
                        except (OSError, HTTPException):
                            headers = {}
                        return HTTPResponse(response.status, b"", headers)
                    body = response.read(self.max_bytes + 1)
                    if len(body) > self.max_bytes:
                        raise FetchError("unsupported", "Careers page exceeds the discovery size limit; provide its ATS board URL.")
                    return HTTPResponse(response.status, body, dict(response.getheaders()))
                except ssl.SSLError:
                    raise FetchError("failed", "Careers page TLS verification or connection failed.") from None
                except (OSError, HTTPException):
                    continue
                finally:
                    connection.close()
                    raw.close()
        except (OSError, HTTPException):
            pass
        raise FetchError("failed", "Careers page network/timeout failure; board discovery did not complete.")


class _BoardLinks(HTMLParser):
    def __init__(self, page_url):
        super().__init__(convert_charrefs=True)
        self.page_url = page_url
        self.base_url = page_url
        self.base_seen = False
        self.links = []
        self.cta_links = []
        self.search_forms = []
        self._active_anchor = None

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "base" and attrs.get("href") and not self.base_seen:
            self.base_url = urljoin(self.page_url, attrs["href"])
            self.base_seen = True
        field = {"a": "href", "iframe": "src", "script": "src"}.get(tag)
        if field and attrs.get(field):
            self.links.append(attrs[field])
        if (tag == 'form' and attrs.get('name') == 'keywordsearch' and (attrs.get('method') or '').casefold() == 'get'
                and attrs.get('action')):
            self.search_forms.append(attrs['action'])
        if tag == "a" and attrs.get("href"):
            hint = " ".join(str(attrs.get(key, "")) for key in ("aria-label", "title", "id", "class"))
            self._active_anchor = {"href": attrs["href"], "hint": hint, "text": []}

    def handle_data(self, data):
        if self._active_anchor is not None:
            self._active_anchor["text"].append(data)

    def handle_endtag(self, tag):
        if tag == "a" and self._active_anchor is not None:
            self.cta_links.append(self._active_anchor)
            self._active_anchor = None


def _board_candidates(links, base_url):
    boards = set()
    for link in links:
        try:
            url = urljoin(base_url, link)
            boards.add(resolve_board("", url))
        except (ValueError, TypeError):
            continue
    return boards


def _unsupported_ats_candidates(links, base_url):
    found = set()
    for link in links:
        try:
            url = public_careers_url(urljoin(base_url, link))
        except FetchError:
            continue
        host = urlsplit(url).hostname
        if host == "jobs.dayforcehcm.com" or host.endswith(".dayforcehcm.com"):
            found.add("Dayforce")
    return found


def _has_successfactors_requisitions(links, base_url):
    """An employer listing can link one tenant's jobs by query ID instead of path."""
    tenants = {}
    for link in links:
        try:
            target = urlsplit(public_careers_url(urljoin(base_url, link)))
        except (ValueError, FetchError):
            continue
        if target.hostname != 'career2.successfactors.eu' or target.path != '/sfcareer/jobreqcareer':
            continue
        query = parse_qs(target.query, keep_blank_values=True)
        company = query.get('company', [])
        job = query.get('jobId', [])
        if (len(company) == 1 and re.fullmatch(r'[A-Za-z0-9_-]{1,80}', company[0])
                and len(job) == 1 and re.fullmatch(r'[0-9]{1,20}', job[0])):
            tenants.setdefault(company[0], set()).add(job[0])
    return len(tenants) == 1 and len(next(iter(tenants.values()))) >= 2


# Two official listing/detail path shapes observed on the configured
# employer sources. These only identify a discovery gap, never accept an
# inventory, navigate an extra page or qualify an adapter.
_SLUG_POSTING_ORIGINS = {
    'https://erp.gideon.ai/jobs': '/jobs/',
    'https://www.kapsch.net/en/career/global/working': '/en/career/job/posting-',
}


def _public_posting_paths(links, base_url, origin):
    """Recognize employer-hosted details with reviewed numeric requisition paths."""
    paths = set()
    slug_prefix = _SLUG_POSTING_ORIGINS.get(origin)
    for link in links:
        try:
            url = public_careers_url(urljoin(base_url, link))
        except FetchError:
            continue
        parsed = urlsplit(url)
        path = parsed.path
        if (re.search(r'(?:^|/)jobs?/(?:[^/]+/)*[0-9]{2,}/?$', path, re.I)
                and _same_public_host(origin, url)):
            paths.add(path.rstrip('/'))
        elif (slug_prefix and not parsed.query
                and parsed.hostname == urlsplit(origin).hostname):
            match = re.fullmatch(re.escape(slug_prefix) +
                                 r'[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*-([0-9]{2,20})/?', path)
            if match:
                # Count distinct requisitions, not multiple title slugs
                # pointing to the same posting. Keep the original numeric
                # path form compatible with the established evidence set.
                paths.add(slug_prefix.rsplit('/', 1)[0] + '/' + match[1])
    return paths


def _same_public_host(left, right):
    try:
        left_host = urlsplit(public_careers_url(left)).hostname.removeprefix("www.")
        right_host = urlsplit(public_careers_url(right)).hostname.removeprefix("www.")
    except FetchError:
        return False
    return left_host == right_host



def _careers_subdomain(origin_url, target_url):
    """Follow explicit jobs links to a dedicated subdomain of this employer."""
    try:
        origin = urlsplit(public_careers_url(origin_url)).hostname.removeprefix("www.")
        target = urlsplit(public_careers_url(target_url)).hostname
    except FetchError:
        return False
    return target in {prefix + "." + origin for prefix in ("careers", "jobs", "talent", "searchcareers")}


def _cta_candidates(parser, origin_url):
    candidates = []
    seen = set()
    for link in parser.cta_links:
        try:
            url = public_careers_url(urljoin(parser.base_url, link["href"]))
        except FetchError:
            continue
        if url in seen or url == parser.page_url or not (_same_public_host(origin_url, url) or _careers_subdomain(origin_url, url)):
            continue
        parsed = urlsplit(url)
        haystack = " ".join((
            parsed.path.replace("-", " ").replace("_", " "),
            parsed.query.replace("-", " ").replace("_", " "),
            link.get("hint", ""),
            " ".join(link.get("text", [])),
        )).casefold()
        if any(term in haystack for term in CTA_TERMS):
            candidates.append(url)
            seen.add(url)
    return candidates


def _select_board(ats, boards):
    if len(boards) > 1:
        raise FetchError("unsupported", "Multiple ATS boards linked by careers page; select the company's board explicitly.")
    if not boards:
        raise FetchError("unsupported", "No supported ATS link found on careers page; it may use another ATS or require JavaScript. Provide a direct Greenhouse, Lever, Ashby, Workday, iCIMS, ADP Workforce Now, Paylocity, Taleo, or BambooHR board URL.")
    name, board, root = next(iter(boards))
    if name in {"Jibe", "TalentBrew"}:
        return name, board, root
    try:
        resolve_board(ats, root + board)
    except (ValueError, TypeError):
        raise FetchError("unsupported", "Discovered board disagrees with ATS / Source; verify the company configuration.") from None
    return name, board, root


class _AttraxListing(HTMLParser):
    """Extract only canonical source identity and distinct source-bound listing links."""
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.canonicals = set()
        self.links = set()
        self.in_title = False
        self.title = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == 'title':
            self.in_title = True
        if tag == 'link' and 'canonical' in (attrs.get('rel') or '').lower().split():
            self.canonicals.add(attrs.get('href', ''))
        if tag == 'a' and 'hidden' not in attrs and attrs.get('aria-hidden') != 'true':
            href = attrs.get('href') or ''
            url = urlsplit(urljoin('https://jobs.renesas.com/jobs', href))
            match = re.fullmatch(r'/job/[^/]+-jid-([0-9]{1,20})', url.path)
            if match and url.scheme == 'https' and url.netloc == 'jobs.renesas.com' and not url.query and not url.fragment:
                self.links.add(match[1])

    def handle_endtag(self, tag):
        if tag == 'title':
            self.in_title = False

    def handle_data(self, data):
        if self.in_title:
            self.title.append(data)


def _attrax_listing_gap(source, html):
    # Exact reviewed employer listing. A title, provider name or URL alone
    # never qualifies. Count mismatch proves incomplete coverage, not a
    # complete inventory or correctness of a future wrapper.
    if source != 'https://jobs.renesas.com/jobs' or not re.search(r'\battrax\b', html, re.I):
        return None
    parser = _AttraxListing()
    try:
        parser.feed(html)
        parser.close()
    except ValueError:
        return None
    counts = {int(x) for x in re.findall(r'\b([0-9]{1,5})\s+result\(s\)', html, re.I)}
    if (parser.canonicals != {source} or 'renesas' not in ''.join(parser.title).casefold()
            or len(counts) != 1 or not 2 <= len(parser.links) < next(iter(counts)) <= 10000):
        return None
    return outcome_failure('adapter_regression', ATTRAX_LISTING_GAP_CODE, evidence={
        'company_id': 'COMP-76826', 'source': source, 'board': source, 'advertised_total': next(iter(counts)),
        'first_page_count': len(parser.links),
        'posting_identity_sha256': sha256(','.join(sorted(parser.links)).encode()).hexdigest()})


class _MvtecListing(HTMLParser):
    """Only visible text-bearing anchors establish public posting identity."""
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.title=[]
        self.in_title=False
        self.anchor=None
        self.links=[]

    def handle_starttag(self,tag,attrs):
        attrs=dict(attrs)
        if tag=='title': self.in_title=True
        if tag=='a':
            self.anchor=None
            if (attrs.get('href') and 'hidden' not in attrs
                    and attrs.get('aria-hidden','').casefold()!='true'
                    and not re.search(r'display\s*:\s*none|visibility\s*:\s*hidden',attrs.get('style',''),re.I)):
                self.anchor=(attrs['href'],[])

    def handle_data(self,data):
        if self.in_title:self.title.append(data)
        if self.anchor is not None:self.anchor[1].append(data)

    def handle_endtag(self,tag):
        if tag=='title':self.in_title=False
        if tag=='a':
            if self.anchor and ''.join(self.anchor[1]).strip():self.links.append(self.anchor[0])
            self.anchor=None


def _mvtec_posting_ids(links, base_url, origin):
    """Recognize only the reviewed first-party board's distinct requisitions."""
    if (origin,base_url)!=('https://www.mvtec.com/career','https://jobs.mvtec.com/eng'):
        return set()
    ids=set()
    for link in links:
        try: url=public_careers_url(urljoin(base_url,link))
        except FetchError: continue
        parsed=urlsplit(url)
        match=re.fullmatch(r'/[A-Za-z0-9_-]+-j([0-9]{2,20})\.html',parsed.path)
        if (match and parsed.netloc=='jobs.mvtec.com' and not parsed.query and not parsed.fragment):
            ids.add('/posting/'+match[1])
    return ids


class _EpiqPostingLinks(HTMLParser):
    """Read visible, text-bearing employer-scoped links from the exact careers page."""
    _void = frozenset({"area","base","br","col","embed","hr","img","input","link","meta","param","source","track","wbr"})
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.title = []
        self.anchor = None
        self.ids = set()

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        hidden = (any(v for _,v in self.stack) or tag in {"script","style","template","noscript","iframe"}
                  or "hidden" in a or a.get("aria-hidden","").casefold()=="true"
                  or bool(re.search(r"display\s*:\s*none|visibility\s*:\s*hidden",a.get("style",""),re.I)))
        if tag not in self._void:
            self.stack.append((tag, hidden))
        if tag == "a":
            self.anchor = None
            if not hidden:
                try:
                    url = urlsplit(a.get("href",""))
                except ValueError:
                    return
                match = re.fullmatch(r"/recruiting/jobs/details/([1-9][0-9]{0,15})/Epiq-Design-Solutions-LLC/[^/]+",url.path,re.I)
                if (match and url.scheme=="https" and url.netloc=="recruiting.paylocity.com"
                        and not url.query and not url.fragment):
                    self.anchor = (match[1],[])

    def handle_data(self, data):
        if self.stack and not self.stack[-1][1]:
            if self.stack[-1][0]=="title":
                self.title.append(data)
            if self.anchor is not None:
                self.anchor[1].append(data)

    def handle_endtag(self, tag):
        if tag=="a":
            if self.anchor and "".join(self.anchor[1]).strip():
                self.ids.add(self.anchor[0])
            self.anchor = None
        for i in range(len(self.stack)-1,-1,-1):
            if self.stack[i][0]==tag:
                del self.stack[i:]
                break

    def handle_startendtag(self,tag,attrs):
        self.handle_starttag(tag,attrs)
        if tag not in self._void:
            self.handle_endtag(tag)


def _epiq_posting_ids(source, base, html):
    # Exact employer origin and provider organization slug, not arbitrary
    # Paylocity links, embedded markup or links lacking visible text.
    if (source,base)!=("https://epiqsolutions.com/careers","https://epiqsolutions.com/careers"):
        return set()
    parser=_EpiqPostingLinks()
    parser.feed(html)
    parser.close()
    if not "".join(parser.title).strip().casefold().startswith("careers at epiq solutions:"):
        return set()
    return {"/posting/"+ident for ident in parser.ids}


class _ElsightPostingRows(HTMLParser):
    """Exact visible employer-hosted career rows, not generic navigation or hidden links."""
    _void = _EpiqPostingLinks._void

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.title = []
        self.rows = []

    def handle_starttag(self,tag,attrs):
        a=dict(attrs)
        parent=self.stack[-1] if self.stack else {}
        hidden=(parent.get('hidden',False) or tag in {'script','style','template','noscript','iframe'}
                or 'hidden' in a or (a.get('aria-hidden') or '').casefold()=='true'
                or bool(re.search(r'display\s*:\s*none|visibility\s*:\s*hidden',a.get('style') or '',re.I)))
        board=parent.get('board',False) or (tag=='div' and a.get('id')=='career-posts-wrap' and not hidden)
        row=parent.get('row')
        if tag=='div' and 'career-row' in (a.get('class') or '').split() and board and not hidden:
            row={'titles':[],'links':[]};self.rows.append(row)
        target=None
        if not hidden and row is not None and tag=='h4':
            target=[];row['titles'].append(target)
        if not hidden and row is not None and tag=='a' and 'btn-blue' in (a.get('class') or '').split():
            target=[];row['links'].append((a.get('href') or '',target,a.get('aria-label') or ''))
        node={'tag':tag,'hidden':hidden,'board':board,'row':row,'target':target}
        if tag not in self._void:self.stack.append(node)

    def handle_data(self,data):
        if self.stack and not self.stack[-1]['hidden']:
            if any(node['tag']=='title' for node in self.stack):
                self.title.append(data)
            for node in self.stack:
                if node['target'] is not None:node['target'].append(data)

    def handle_endtag(self,tag):
        for i in range(len(self.stack)-1,-1,-1):
            if self.stack[i]['tag']==tag:
                del self.stack[i:];break

    def handle_startendtag(self,tag,attrs):
        self.handle_starttag(tag,attrs)
        if tag not in self._void:self.handle_endtag(tag)


def _elsight_posting_ids(source,base,html):
    if (source,base)!=('https://www.elsight.com/careers/','https://www.elsight.com/careers/'):
        return set()
    parser=_ElsightPostingRows();parser.feed(html);parser.close()
    if ''.join(parser.title).strip().casefold()!='careers - elsight':
        return set()
    ids=set()
    for row in parser.rows:
        if (len(row['titles'])!=1 or not ''.join(row['titles'][0]).strip()
                or len(row['links'])!=1):
            return set()
        label=row['links'][0][2].strip()
        title=''.join(row['titles'][0]).strip()
        if (label and label!=title) or (not label and not ''.join(row['links'][0][1]).strip()):
            return set()
        try:
            url=public_careers_url(urljoin(base,row['links'][0][0]));parsed=urlsplit(url)
        except (FetchError,ValueError):
            return set()
        match=re.fullmatch(r'/careers/co/[a-z0-9-]+/([0-9A-F]{2}\.[0-9A-F]{3})/[a-z0-9-]+/all/?',parsed.path)
        if (not match or parsed.scheme!='https' or parsed.netloc!='www.elsight.com'
                or parsed.query or parsed.fragment or match[1] in ids):
            return set()
        ids.add(match[1])
    return {'/posting/'+ident for ident in ids}


class _EmbeddedJobBoard(HTMLParser):
    """Read bounded, visible data attributes without executing site scripts."""
    _void = _EpiqPostingLinks._void

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.values = []
        self.title = []
        self.invalid = False

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        hidden = ((self.stack and self.stack[-1][1]) or tag in {'script','style','template','noscript','iframe'}
                  or 'hidden' in a or (a.get('aria-hidden') or '').casefold() == 'true'
                  or bool(re.search(r'display\s*:\s*none|visibility\s*:\s*hidden', a.get('style') or '', re.I)))
        if 'data-job-advertisement-app' in a:
            if tag != 'div' or hidden or len([k for k, _ in attrs if k == 'data-job-advertisement-app']) != 1:
                self.invalid = True
            else:
                self.values.append(a['data-job-advertisement-app'])
        if tag not in self._void:
            self.stack.append((tag, hidden))

    def handle_data(self, data):
        if self.stack and not self.stack[-1][1] and any(tag == 'title' for tag, _ in self.stack):
            self.title.append(data)

    def handle_endtag(self, tag):
        for i in range(len(self.stack)-1, -1, -1):
            if self.stack[i][0] == tag:
                del self.stack[i:]
                break

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in self._void:
            self.handle_endtag(tag)


def _allied_vision_posting_ids(source, base, html):
    """Recognize the exact employer's positive public embedded job inventory."""
    source_url = 'https://www.alliedvision.com/en/company/career'
    # The actual employer page declares a same-origin root <base> URL.
    # The structured detail route is absolute and must remain exact.
    if source != source_url or base not in (source_url, 'https://www.alliedvision.com/'):
        return set()
    parser = _EmbeddedJobBoard()
    parser.feed(html)
    parser.close()
    if parser.invalid or len(parser.values) != 1 or ''.join(parser.title).strip() != 'Career - Allied Vision':
        return set()
    payload = parser.values[0]
    if not isinstance(payload, str) or not (0 < len(payload) <= 256*1024):
        return set()
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError('Duplicate JSON key')
            result[key] = value
        return result
    try:
        data = json.loads(payload, object_pairs_hook=unique)
    except (ValueError, RecursionError):
        return set()
    if (not isinstance(data, dict) or set(data) != {'jobs','locations','careers','detailBaseUrl','labels'}
            or data['detailBaseUrl'] != '/en/company/career/' or not isinstance(data['jobs'], list)
            or not 2 <= len(data['jobs']) <= 126):
        return set()
    ids = set()
    for row in data['jobs']:
        if (not isinstance(row, dict) or set(row) != {'id','title','locations','careers','locationsText'}
                or type(row['id']) is not int or not 0 < row['id'] <= 10**12 or row['id'] in ids
                or not isinstance(row['title'], str) or not row['title'].strip()
                or not isinstance(row['locations'], list) or not row['locations']
                or not isinstance(row['locationsText'], str) or not row['locationsText'].strip()):
            return set()
        ids.add(row['id'])
    return {'/en/company/career/view/'+str(ident) for ident in ids}


_HEATCONTROL_ROOT = 'https://www.heatandcontrol.com/'
_HEATCONTROL_CAREERS = _HEATCONTROL_ROOT + 'careers'
_HEATCONTROL_ALL = _HEATCONTROL_CAREERS + '?term_node_tid_depth=All'

class _HeatControlBoard(HTMLParser):
    """Positive, bounded board witness from the employer's published HTML form."""
    _void = _EpiqPostingLinks._void
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack=[];self.forms=[];self.selects=[];self.options=[];self.links=[];self.pager=False
    def handle_starttag(self,tag,attrs):
        a=dict(attrs);parent=self.stack[-1] if self.stack else {}
        hidden=(parent.get('hidden',False) or tag in {'script','style','template','noscript','iframe'} or 'hidden' in a or (a.get('aria-hidden') or '').casefold()=='true' or bool(re.search(r'display\s*:\s*none|visibility\s*:\s*hidden',a.get('style') or '',re.I)))
        form=parent.get('form',False);select=parent.get('select',False)
        if tag=='form' and a.get('id')=='views-exposed-form-career-block-1' and not hidden:
            self.forms.append((a.get('action'),(a.get('method') or '').lower()));form=True
        if tag=='select' and form and a.get('name')=='term_node_tid_depth' and not hidden:
            self.selects.append(a.get('name'));select=True
        if tag=='option' and select and not hidden:self.options.append((a.get('value'),'selected' in a))
        classes=(a.get('class') or '').split()
        if not hidden and (any('pager' in cls for cls in classes) or (tag=='a' and 'page=' in (a.get('href') or ''))):self.pager=True
        if tag=='a' and not hidden and 'btn-default' in classes and (a.get('href') or '').startswith('/jobs/'):
            self.links.append(a['href'])
        node={'tag':tag,'hidden':hidden,'form':form,'select':select}
        if tag not in self._void:self.stack.append(node)
    def handle_endtag(self,tag):
        for i in range(len(self.stack)-1,-1,-1):
            if self.stack[i]['tag']==tag:del self.stack[i:];break
    def handle_startendtag(self,tag,attrs):
        self.handle_starttag(tag,attrs)
        if tag not in self._void:self.handle_endtag(tag)

def _heatcontrol_rows(html, *, all_selected):
    p=_HeatControlBoard();p.feed(html);p.close()
    if (p.forms!=[('/careers','get')] or p.selects!=['term_node_tid_depth'] or p.pager
            or sum(value=='All' for value,_ in p.options)!=1
            or (all_selected and [value for value,selected in p.options if selected]!=['All'])
            or not 2<=len(p.links)<=126 or len(set(p.links))!=len(p.links)
            or any(not re.fullmatch(r'/jobs/[a-z0-9-]+-[0-9]{2,}', x) for x in p.links)):
        return set()
    return set(p.links)

def _heatcontrol_positive_board(origin,parser,transport):
    """Inspect the explicitly linked public careers page and published All GET filter."""
    if origin!=_HEATCONTROL_ROOT or _HEATCONTROL_CAREERS not in {urljoin(parser.base_url,x) for x in parser.links}:
        return False
    def fetch(url):
        r=transport.get(url)
        if not isinstance(r,HTTPResponse):raise FetchError('failed','Careers transport must return HTTPResponse.')
        if _challenge(r,expect_html=True) or r.status in (401,403,429):
            raise FetchError('blocked',f'Careers page HTTP {r.status}: access denied or human verification; manual review required.')
        if r.status!=200:return None
        headers={k.lower():v for k,v in r.headers.items()};ct=headers.get('content-type','').split(';',1)[0].strip().lower()
        if ct and ct not in ('text/html','application/xhtml+xml'):return None
        return r.body.decode('utf-8','replace')
    default=fetch(_HEATCONTROL_CAREERS)
    if default is None:return False
    first=_heatcontrol_rows(default,all_selected=False)
    if not first:return False
    complete=fetch(_HEATCONTROL_ALL)
    if complete is None:return False
    rows=_heatcontrol_rows(complete,all_selected=True)
    return bool(rows and first<=rows)


def discover_board(ats, careers_url, transport=None):
    if any(marker in ats.casefold() for marker in ("shared", "parent")):
        raise FetchError("unsupported", "Shared/parent board requires an explicit company scope; automatic discovery cannot assign all parent-company jobs.")
    transport = transport or CareersTransport()
    origin_url = public_careers_url(careers_url)
    queue = [(origin_url, 0, frozenset())]
    visited = set()
    boards = {}
    unsupported = set()
    posting_paths = set()
    candidate_portal = False
    verified_origin = False
    attrax_gap = None
    mvtec_board_linked = False
    while queue and len(visited) < MAX_DISCOVERY_PAGES:
        url, redirects, redirect_chain = queue.pop(0)
        if url in visited:
            continue
        visited.add(url)
        response = transport.get(url)
        if not isinstance(response, HTTPResponse):
            raise FetchError("failed", "Careers transport must return HTTPResponse.")
        if _challenge(response, expect_html=True) or response.status in (401, 403):
            raise FetchError("blocked", f"Careers page HTTP {response.status}: access denied or human verification; manual review required.")
        headers = {key.lower(): value for key, value in response.headers.items()}
        if response.status in (301, 302, 303, 307, 308):
            location = headers.get("location", "")
            if not location:
                raise FetchError("failed", "Careers redirect has no destination.")
            target = public_careers_url(urljoin(url, location))
            candidates = _board_candidates([target], url)
            if candidates:
                board = _select_board(ats, candidates)
                return board, url
            if target in redirect_chain or target == url:
                raise FetchError("failed", "Careers redirect loop; verify Official Careers URL.")
            if target in visited:
                # A separate navigation link can converge on an already-read
                # canonical page. Skip that branch, not the rest of discovery.
                continue
            if not _same_public_host(url, target):
                raise FetchError("unsupported", "Careers page redirects to another host without a supported board URL; verify and record its destination.")
            if redirects >= MAX_REDIRECTS:
                raise FetchError("failed", "Careers redirect limit reached; verify Official Careers URL.")
            queue.insert(0, (target, redirects + 1, redirect_chain | {url}))
            continue
        if not 200 <= response.status < 300:
            raise FetchError("failed", f"Careers page HTTP {response.status}; board discovery did not complete.")
        if len(response.body) > MAX_HTML_BYTES:
            raise FetchError("unsupported", "Careers page exceeds the discovery size limit; provide its ATS board URL.")
        content_type = headers.get("content-type", "").split(";", 1)[0].strip().lower()
        if content_type and content_type not in ("text/html", "application/xhtml+xml"):
            raise FetchError("unsupported", "Careers discovery expected an HTML page; provide the ATS board URL.")
        if url == origin_url:
            verified_origin = True
            if response.status == 200:
                attrax_gap = _attrax_listing_gap(origin_url, response.body.decode("utf-8", "replace"))
        parser = _BoardLinks(url)
        parser.feed(response.body.decode("utf-8", "replace"))
        parser.close()
        allied_vision_postings = set()
        if origin_url=='https://www.mvtec.com/career' and url==origin_url:
            mvtec_board_linked='https://jobs.mvtec.com/eng' in _cta_candidates(parser,origin_url)
        if mvtec_board_linked and url=='https://jobs.mvtec.com/eng':
            listing_parser=_MvtecListing()
            listing_parser.feed(response.body.decode('utf-8','replace'))
            listing_parser.close()
            if (parser.base_url==url and ''.join(listing_parser.title).strip()=='MVTec Software GmbH'):
                posting_paths.update(_mvtec_posting_ids(listing_parser.links,parser.base_url,origin_url))
        if url==origin_url and response.status==200:
            posting_paths.update(_epiq_posting_ids(origin_url,parser.base_url,response.body.decode("utf-8","replace")))
            posting_paths.update(_elsight_posting_ids(origin_url,parser.base_url,response.body.decode("utf-8","replace")))
            allied_vision_postings = _allied_vision_posting_ids(origin_url,parser.base_url,response.body.decode("utf-8","replace"))
            posting_paths.update(allied_vision_postings)
        from .shared_boards import embedded_boards
        embedded = embedded_boards(response.body.decode("utf-8", "replace"), url)
        if embedded:
            selected = _select_board(ats, {(b.name, b.path, b.root) for b in embedded})
            return selected, url
        provider_names = _unsupported_ats_candidates(parser.links, parser.base_url)
        unsupported.update(provider_names)
        if url == origin_url and _has_successfactors_requisitions(parser.links, parser.base_url):
            candidate_portal = True
        if provider_names and not candidate_portal:
            for link in parser.links:
                target = urlsplit(urljoin(parser.base_url, link))
                if (target.scheme == 'https' and (target.hostname or '').endswith('.dayforcehcm.com')
                        and re.match(r'/CandidatePortal/[^/]+/[^/?#]+', target.path, re.I)):
                    candidate_portal = True
                    break
        if len(posting_paths) < 2:
            posting_paths.update(_public_posting_paths(parser.links, parser.base_url, origin_url))
        for board in _board_candidates(parser.links, parser.base_url):
            boards[board] = url
        if len(boards) > 1:
            _select_board(ats, set(boards))
        if boards:
            board = _select_board(ats, set(boards))
            return board, boards[board]
        if url == origin_url and not candidate_portal and not unsupported and _heatcontrol_positive_board(origin_url,parser,transport):
            raise FetchError('partial', 'Official careers site publishes a positive public inventory through its All filter that needs an inventory wrapper.',
                             outcome_failure=outcome_failure('adapter_regression', 'unhandled_public_job_links'))
        if len(allied_vision_postings) >= 2 and not candidate_portal and not unsupported:
            # The exact source publishes an explicit positive embedded board.
            # Language navigation and proactive application forms are not a
            # separate posting board and do not justify further discovery.
            raise FetchError('partial', 'Official careers page publishes an embedded public job inventory that needs an inventory wrapper.',
                             outcome_failure=outcome_failure('adapter_regression', 'unhandled_public_job_links'))
        if url == origin_url and ats == 'SuccessFactors' and parser.search_forms:
            from .successfactors import observe_successfactors_tiles

            expected = f'https://{urlsplit(origin_url).netloc}/search/'
            if {urljoin(url, action) for action in parser.search_forms} == {expected}:
                failure = observe_successfactors_tiles(transport, origin_url, first_body=response.body if url == expected else None)
                if failure is not None:
                    raise FetchError('partial', 'SuccessFactors publishes a modern job tile listing that needs an inventory wrapper.',
                                     outcome_failure=failure)
        candidates = _cta_candidates(parser, origin_url)
        if mvtec_board_linked and url == origin_url:
            # Follow the explicit employer jobs board before navigation links
            # consume the fixed discovery budget.
            candidates.sort(key=lambda candidate: candidate != 'https://jobs.mvtec.com/eng')
        for candidate in candidates:
            if candidate not in visited and all(candidate != item[0] for item in queue):
                queue.append((candidate, 0, frozenset()))
    gap = attrax_gap
    if candidate_portal:
        gap = outcome_failure('adapter_regression', 'unsupported_public_ats_link')
    elif gap is None and len(posting_paths) >= 2:
        gap = outcome_failure('adapter_regression', 'unhandled_public_job_links')
    if queue:
        raise FetchError("partial", "No supported ATS link found within the bounded careers-page discovery limit; the careers page is reachable but inventory completeness is unknown.", outcome_failure=gap, verified_discovery_gap=verified_origin and gap is None)
    if unsupported:
        names = ", ".join(sorted(unsupported))
        raise FetchError("unsupported", f"Found {names} careers links, but that ATS is not supported yet; leave blocked or add an adapter before automatic scraping.", outcome_failure=gap)
    raise FetchError("partial", "No supported ATS link found on careers page or obvious same-site job links; the careers page is reachable but may use another ATS or require JavaScript, so inventory completeness is unknown.", outcome_failure=gap, verified_discovery_gap=verified_origin and gap is None)
