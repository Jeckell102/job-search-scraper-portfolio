"""Optional browser fallback for careers pages that block direct HTTP reads."""
from __future__ import annotations

import hashlib
import json
import math
import re
import time
from urllib.parse import parse_qsl, unquote, urljoin, urlsplit

from .ats import (Inventory, has_lever_scope, outcome_failure,
    BROWSER_PUBLIC_ROUTE_CODE, BROWSER_LOAD_MORE_GAP_CODE,
    BROWSER_TWO_PAGE_GAP_CODE, GENERIC_DETAIL_GAP_CODE,
    GENERIC_TIMEOUT_TAIL_CODE)
from .core import canonicalize_url, plain_text
from .browser_progress import BrowserProgress

MAX_BROWSER_JOBS = 1000
MAX_BROWSER_PAGES = 500
FIRST_DETAIL_TIMEOUT_MS = 15000
MAX_BROWSER_SECONDS = 300
MAX_CONSECUTIVE_DETAIL_FAILURES = 5
JOB_HINT = re.compile(r"\b(job|career|position|opening|role|requisition|req)\b", re.I)
DETAIL_HINT = re.compile(r"\b(responsibilities|requirements|qualifications|salary|compensation|about the role|what you.ll do)\b", re.I)
NO_OPENINGS = re.compile(r"\b(no open positions|no current openings|no jobs were found|check back soon)\b", re.I)
GENERIC_LINK_TITLES = {"career", "careers", "job", "jobs", "open positions", "current openings", "join our team", "career growth"}
NON_JOB_LINK_TITLES = {
    "eeo", "e-verify", "e verify", "contact us", "contact", "accessibility", "equal employment opportunity",
    "facebook", "instagram", "linkedin", "twitter", "x", "youtube", "share",
    "share this job", "report this job", "save job", "sign in", "log in", "apply now",
    "all jobs", "view job", "job search", "career search", "career paths", "career areas",
    "career events", "career opportunities", "job openings", "job alert", "job application form",
}
NON_JOB_TITLE_HINT = re.compile(
    r"\b(see who .+ hired|report this job|share this job|sign[ -]?in|log[ -]?in|forgot password|"
    r"cookie settings|talent community|job alerts?|job categories|early career|internships?)\b", re.I
)
NON_JOB_PATH_HINT = re.compile(
    r"/(?:login|signin|sign-in|uas/login|auth|account|privacy|terms|benefits)(?:/|$)|"
    r"/(?:data/)?navigation-links/(?:footer|header)/|/data/field-sources/|/(?:eeo|e-verify|contact-us)(?:/|$)|/(?:footer|header)/(?:facebook|instagram|linkedin|twitter|x|youtube)(?:/|$)",
    re.I,
)
JOB_PATH_SEGMENTS = {"job", "jobs", "jobdetail", "jobdetails", "position", "positions",
                     "job-detail", "job-details", "position", "positions", "opening", "openings",
                     "requisition", "requisitions", "vacancy", "vacancies"}
LISTING_PATH_SEGMENTS = {
    "job", "jobs", "search", "search-jobs", "career-search", "career-paths", "career-areas",
    "categories", "job-categories", "events", "alerts", "job-alerts", "talent-community",
    "join-talent-community", "intern-page", "early-career", "early-careers", "career-growth", "cookiesettings",
    "jobalertregister", "applicationmethods",
}
JOB_QUERY_KEYS = {"gh_jid", "lv_jid", "jobid", "job_id", "postingid", "posting_id", "requisitionid", "reqid"}
# Exact navigation segments observed in saved browser retry queues. Do not
# match substrings in real titles such as employee-relations-manager.
NON_JOB_PAGE_SEGMENTS = {
    '_wp_link_placeholder', 'employee-testimonials', 'testimonials', 'our-facility',
    'candidate-resources', 'application-faqs', 'employment-scams', 'our-teams',
    'programs-and-partnerships', 'internship-program', 'internships-and-early-careers',
    'military-talent', 'roles-and-missions', 'professional-development',
    'a-rewarding-workplace', 'perks', 'preparing-for-an-interview',
    'why-employee-owned-matters', 'about-boston-metro-north', 'why-psi',
    'by-capability', 'product', 'products', 'settings',
}
CAREER_LISTING_PAGES = {
    'open-positions', 'open-roles', 'current-openings', 'job-openings',
    'job-opportunities', 'jobs', 'positions', 'vacancies',
}
CAREER_NAVIGATION_PAGES = {'saab-life', 'students', 'students-and-graduates', 'graduates'}
TITLE_KEYS = ("title", "jobTitle", "name", "positionTitle", "postingTitle")
URL_KEYS = ("url", "jobUrl", "applyUrl", "postingUrl", "externalUrl", "jobDetailUrl")
ID_KEYS = ("id", "jobId", "postingId", "reqId", "requisitionId", "referenceNumber")
DESCRIPTION_KEYS = ("description", "jobDescription", "descriptionHtml", "descriptionPlain", "summary")
LOCATION_KEYS = ("location", "jobLocation", "locations", "city", "state")


class DetailUnavailable(ValueError):
    """A locally generated detail failure safe to persist in checkpoints."""


class ListingUnavailable(ValueError):
    """A public, locally generated reason that is safe to include in status."""


def _same_site(base: str, candidate: str) -> bool:
    base_host = urlsplit(base).hostname or ""
    candidate_host = urlsplit(candidate).hostname or ""
    return candidate_host == base_host or candidate_host.endswith("." + base_host)


def _posting_id(url: str) -> str:
    try:
        return "browser-" + hashlib.sha256(canonicalize_url(url).encode()).hexdigest()[:24]
    except ValueError:
        return ""


def _career_listing_url(source: str, candidate: str) -> bool:
    """Recognize an unfiltered job-list landing page, never a posting detail."""
    base, parsed = urlsplit(source), urlsplit(candidate)
    return ((parsed.scheme, parsed.hostname, parsed.port) == (base.scheme, base.hostname, base.port)
            and not base.query and not parsed.query and not parsed.fragment
            and unquote(parsed.path.rstrip('/').rsplit('/', 1)[-1]).casefold().removesuffix('.html') in CAREER_LISTING_PAGES)


def _non_job_link(title: str, url: str) -> bool:
    text = plain_text(title).strip().casefold()
    parsed = urlsplit(url)
    try:
        query_keys = {key.casefold() for key, value in parse_qsl(parsed.query, max_num_fields=80) if value}
    except ValueError:
        return True
    # Confirmed listing/filter routes from the persisted detail queue. Keep
    # explicit job-ID query links and actual detail paths eligible. Pagination
    # discovery is separate and can still visit these board pages.
    known_listing = (
        parsed.hostname in {'www.axon.com', 'axon.com'}
        and parsed.path.rstrip('/') == '/careers/all'
    ) or (
        parsed.hostname == 'www.rohde-schwarz.com'
        and re.fullmatch(r'/(?:[a-z]{2,3}(?:-[a-z]{2})?/)?career/jobs/career-jobboard_[0-9]+\.html', parsed.path, re.I)
    )
    if known_listing and not query_keys & JOB_QUERY_KEYS:
        return True
    if parsed.hostname == "careers.mantech.com" and not _mantech_title_from_url(url):
        return True
    if parsed.hostname in {"www.northropgrumman.com", "northropgrumman.com"}:
        return True  # Corporate CMS records cannot establish job identity.
    segments = [unquote(part).casefold().removesuffix('.html')
                for part in parsed.path.split('/') if part]
    navigation = (any(part in NON_JOB_PAGE_SEGMENTS or part.startswith('life-at-')
                      for part in segments)
                  or bool(segments and segments[-1] in CAREER_LISTING_PAGES and not query_keys & JOB_QUERY_KEYS)
                  or bool(segments and segments[-1] in CAREER_NAVIGATION_PAGES
                          and any(part in {'career', 'careers'} for part in segments[:-1])))
    return (text in NON_JOB_LINK_TITLES or bool(NON_JOB_TITLE_HINT.search(text))
            or bool(NON_JOB_PATH_HINT.search(parsed.path)) or navigation)


def _mantech_title_from_url(url: str) -> str:
    """Recover a title only from ManTech's confirmed, numbered detail route."""
    parsed = urlsplit(url)
    if parsed.scheme != 'https' or parsed.hostname != 'careers.mantech.com':
        return ''
    match = re.fullmatch(r'/en_US/careers/JobDetail/([^/]+)/[0-9]+/?', parsed.path)
    return plain_text(unquote(match[1]).replace('-', ' ')) if match else ''


def _repair_mantech_progress(progress: BrowserProgress):
    # Old checkpoints include search pages and the visually hidden brand h1.
    # Keep checkpoint evidence on disk, but exclude non-jobs from this scrape.
    for url, entry in list(progress.entries().items()):
        if urlsplit(url).hostname != 'careers.mantech.com':
            continue
        title = _mantech_title_from_url(url)
        if not title:
            del progress.entries()[url]
        elif entry['job'] is not None and entry['job'].get('title', '').strip().casefold() == 'mantech':
            progress.save_job(url, dict(entry['job'], title=title))


def _exclude_saved_navigation(progress: BrowserProgress, careers_url: str):
    # Apply current exclusions to resumed work as well as new links. Retain
    # the original checkpoint on disk for audit; never delete job history.
    listing = progress.listing(careers_url)
    changed = False
    for url, entry in list(progress.entries().items()):
        if _career_listing_url(careers_url, url) and url not in listing['visited'] and url not in listing['queue']:
            listing['queue'].append(url)
            changed = True
        if _non_job_link(entry['link'].get('title', ''), url):
            del progress.entries()[url]
    if changed:
        listing['complete'] = False
        progress.save_listing(listing)


def _looks_like_posting_url(url: str) -> bool:
    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or _non_job_link("", url):
        return False
    segments = [part.casefold() for part in parsed.path.split("/") if part]
    try:
        query_keys = {key.casefold() for key, _ in parse_qsl(parsed.query, keep_blank_values=True, max_num_fields=30)}
    except ValueError:
        return False
    if any(part in {"jobalertregister", "applicationmethods"} for part in segments):
        return False
    if query_keys & JOB_QUERY_KEYS:
        return True
    for index, part in enumerate(segments):
        if part in JOB_PATH_SEGMENTS and index < len(segments) - 1:
            return segments[index + 1] not in LISTING_PATH_SEGMENTS
    # Some company sites use /career/<job-slug> rather than /jobs/<id>.
    return any(part in {"career", "careers"} and index < len(segments) - 1
               and segments[index + 1] not in LISTING_PATH_SEGMENTS
               for index, part in enumerate(segments))


def _first_text(record: dict, keys: tuple[str, ...]) -> str:
    for key in keys:
        value = record.get(key)
        if isinstance(value, str) and value.strip():
            return plain_text(value)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return str(value)
        if isinstance(value, dict):
            nested = _first_text(value, ("name", "title", "label", "value"))
            if nested:
                return nested
        if isinstance(value, list):
            parts = []
            for item in value:
                if isinstance(item, str):
                    parts.append(plain_text(item))
                elif isinstance(item, dict):
                    part = _first_text(item, ("name", "title", "label", "city", "state", "country"))
                    if part:
                        parts.append(part)
            if parts:
                return "; ".join(dict.fromkeys(parts))
    return ""


def _walk_json(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _walk_json(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk_json(child)


def jobs_from_json_payload(payload, base_url: str, company_id: str, company: str, ats: str) -> list[dict]:
    jobs = []
    seen = set()
    for record in _walk_json(payload):
        title = _first_text(record, TITLE_KEYS)
        raw_url = _first_text(record, URL_KEYS)
        if not title or not raw_url or len(title) > 180:
            continue
        url = urljoin(base_url, raw_url)
        structured_title = any(record.get(key) for key in ("jobTitle", "positionTitle", "postingTitle"))
        structured_id = any(record.get(key) for key in ("jobId", "postingId", "reqId", "requisitionId", "referenceNumber"))
        if (not url.startswith("http") or not _same_site(base_url, url) or _non_job_link(title, url)
                or not (_looks_like_posting_url(url) or (structured_title and structured_id))):
            continue
        posting_id = _first_text(record, ID_KEYS) or _posting_id(url)
        key = posting_id or url
        if key in seen:
            continue
        seen.add(key)
        jobs.append({
            "company_id": company_id,
            "company": company,
            "ats": ats or "Browser",
            "posting_id": posting_id,
            "req_id": _first_text(record, ("reqId", "requisitionId", "referenceNumber")),
            "url": url,
            "title": title,
            "location": _first_text(record, LOCATION_KEYS),
            "work_arrangement": _first_text(record, ("workplaceType", "workArrangement", "remoteType")),
            "compensation": _first_text(record, ("compensation", "salary", "pay", "payRange")),
            "description": _first_text(record, DESCRIPTION_KEYS),
            "department": _first_text(record, ("department", "team", "category")),
            "created_at": _first_text(record, ("createdAt", "postedAt", "datePosted")),
            "updated_at": _first_text(record, ("updatedAt", "lastModified")),
            "is_listed": True,
        })
        if len(jobs) >= MAX_BROWSER_JOBS:
            break
    return jobs


def _title_from_link(text: str, url: str) -> str:
    value = plain_text(text)
    if value and len(value) <= 140 and JOB_HINT.search(value):
        return value
    parts = [part for part in urlsplit(url).path.split("/") if part]
    if not parts:
        return value[:140]
    # Avature's detail URLs end in a numeric internal ID.  The title is the
    # preceding slug, even when the visible title does not contain "job".
    if len(parts) >= 3 and parts[-3].casefold() == "jobdetail":
        if value and len(value) <= 140 and value.casefold() not in GENERIC_LINK_TITLES:
            return value
        return plain_text(unquote(parts[-2]).replace('-', ' '))[:140]
    slug = re.sub(r"[-_]+", " ", parts[-1])
    slug = re.sub(r"\b[0-9a-f]{8,}\b", "", slug, flags=re.I)
    return " ".join(slug.split()).title()[:140]


def _looks_like_job(text: str, href: str) -> bool:
    combined = f"{text} {href}"
    # A provider-specific route such as Avature's ``/JobDetail/`` is a
    # stronger signal than title text; "JobDetail" has no word boundary
    # between "job" and "detail", so JOB_HINT alone would reject it.
    if not _looks_like_posting_url(href) or _non_job_link(text, href):
        return False
    if plain_text(text).casefold() in GENERIC_LINK_TITLES:
        return False
    lowered = combined.casefold()
    return not any(skip in lowered for skip in ("privacy", "terms", "benefits", "linkedin.com/company"))


def _extract_links(page, base_url: str) -> list[dict]:
    anchors = page.locator("a").evaluate_all(
        """nodes => nodes.map(a => ({
            text: (a.innerText || a.textContent || '').trim(),
            href: a.href || a.getAttribute('href') || ''
        }))"""
    )
    seen = set()
    links = []
    try:
        base_key = canonicalize_url(base_url)
    except ValueError:
        base_key = base_url
    for anchor in anchors:
        href = urljoin(base_url, str(anchor.get("href") or ""))
        text = str(anchor.get("text") or "")
        if not href.startswith("http") or not _same_site(base_url, href) or not _looks_like_job(text, href):
            continue
        try:
            key = canonicalize_url(href)
        except ValueError:
            continue
        if key == base_key:
            continue
        if key in seen:
            continue
        seen.add(key)
        links.append({"url": href, "title": _title_from_link(text, href)})
        if len(links) >= MAX_BROWSER_JOBS:
            break
    return links


def _listing_pages(page, careers_url: str) -> list[str]:
    """Return same-site job-list landing pages and same-board pagination.

    A generic browser scrape may collect these pages but never treats the
    result as complete: unlike named ATS adapters, page controls alone do not
    prove a stable total.  The tight URL and label checks prevent navigation,
    category, and footer links from becoming crawl targets.
    """
    anchors = page.locator("a").evaluate_all(
        """nodes => nodes.map(a => ({href: a.href || a.getAttribute('href') || '',
                                      text: (a.innerText || a.textContent || '').trim(),
                                      rel: a.getAttribute('rel') || '',
                                      aria: a.getAttribute('aria-label') || ''}))"""
    )
    base = urlsplit(careers_url)
    pages = []
    for anchor in anchors:
        url = urljoin(careers_url, str(anchor.get("href") or ""))
        parsed = urlsplit(url)
        if _career_listing_url(careers_url, url) and parsed.path.rstrip('/') != base.path.rstrip('/'):
            pages.append(canonicalize_url(url))
            continue
        same_origin = (parsed.scheme, parsed.hostname) == (base.scheme, base.hostname)
        same_listing = parsed.path.rstrip("/") == base.path.rstrip("/")
        avature_search = (parsed.path.rstrip("/") == base.path.rstrip("/") + "/SearchJobs")
        if not same_origin or not (same_listing or avature_search):
            continue
        label = plain_text(" ".join(str(anchor.get(k) or "") for k in ("text", "rel", "aria"))).casefold()
        try:
            query = dict(parse_qsl(parsed.query, keep_blank_values=True, max_num_fields=20))
        except ValueError:
            continue
        numbered = any(key.casefold() in {"page", "p", "pr", "pagenumber", "pageindex"}
                       and value.isdigit() and 0 <= int(value) < MAX_BROWSER_PAGES
                       for key, value in query.items())
        offset_pagination = any(key.casefold() in {"joboffset", "offset", "start"}
                                and value.isdigit() and 0 <= int(value) < MAX_BROWSER_PAGES * 100
                                for key, value in query.items())
        if numbered or offset_pagination or (same_listing and (label in {"next", "next page"} or "next page" in label)):
            try:
                pages.append(canonicalize_url(url))
            except ValueError:
                continue
    return list(dict.fromkeys(pages))


def _page_text(page) -> str:
    try:
        return plain_text(page.locator("body").inner_text(timeout=5000))
    except Exception:
        return ""


def _description(page, fallback: str) -> str:
    text = _page_text(page)
    if DETAIL_HINT.search(text):
        return text[:50000]
    return fallback[:50000]


# Read the job content itself. Background analytics need not become idle.
# Briefly require stable text to avoid saving the first fragment of a render.
DETAIL_CONTENT = r"""({fallbackTitle, settle}) => {
    const clean = value => (value || '').replace(/\s+/g, ' ').trim();
    const addressText = value => {
        if (!value) return '';
        if (typeof value === 'string') return clean(value);
        if (Array.isArray(value)) return [...new Set(value.map(addressText).filter(Boolean))].join('; ');
        if (typeof value !== 'object') return '';
        if (typeof value.address === 'string') return clean(value.address);
        const address = value.address && typeof value.address === 'object' ? value.address : value;
        const country = typeof address.addressCountry === 'object'
            ? address.addressCountry.name || address.addressCountry.value || ''
            : address.addressCountry || '';
        return [...new Set([
            address.addressLocality, address.addressRegion, country, address.name
        ].map(clean).filter(Boolean))].join(', ');
    };
    const body = clean(document.body?.innerText);
    if (/verify you are human|checking your browser|access denied|just a moment/i.test(body.slice(0, 1500))) return false;
    const mantechDetail = location.hostname === 'careers.mantech.com' &&
        /^\/en_US\/careers\/JobDetail\/[^/]+\/[0-9]+\/?$/.test(location.pathname);
    let title = mantechDetail
        ? clean(document.querySelector('h2.banner__text__title')?.innerText) || fallbackTitle
        : clean(document.querySelector('h1')?.innerText) || fallbackTitle;
    let description = '';
    let jobLocation = '';
    const publicProofs = [];
    const walk = value => {
        if (!value || typeof value !== 'object') return;
        const types = [].concat(value['@type'] || []);
        if (types.includes('JobPosting') && value.description && value.title) {
            title = clean(value.title);
            const doc = new DOMParser().parseFromString(value.description, 'text/html');
            description = clean(doc.body.textContent);
            jobLocation = addressText(value.jobLocation) || addressText(value.applicantLocationRequirements) || jobLocation;
            const identifier = typeof value.identifier === 'object' ? value.identifier?.value : value.identifier;
            const canonical = typeof value.url === 'string' ? value.url :
                (typeof value.mainEntityOfPage === 'string' ? value.mainEntityOfPage : value.mainEntityOfPage?.['@id']);
            publicProofs.push({employer: typeof value.hiringOrganization?.name === 'string' ? value.hiringOrganization.name : '',
                identifier: (typeof identifier === 'string' || typeof identifier === 'number') ? String(identifier) : '',
                url: typeof canonical === 'string' ? canonical : '', visited:location.href,
                title, full:description.length>=120});
        }
        for (const child of Object.values(value)) {
            if (Array.isArray(child)) child.forEach(walk);
            else if (child && typeof child === 'object') walk(child);
        }
    };
    for (const node of document.querySelectorAll('script[type="application/ld+json"]')) {
        try { walk(JSON.parse(node.textContent)); } catch (_) {}
    }
    if (!description) {
        const selectors = '[itemprop="description"], [data-automation-id="jobPostingDescription"], .job-description, #job-description, .jobDescription, .job-detail-description';
        description = [...document.querySelectorAll(selectors)].map(n => clean(n.innerText)).filter(Boolean).join('\n');
    }
    if (!description) {
        const text = clean(document.querySelector('main, [role="main"], article')?.innerText) || body;
        if (/\b(responsibilities|requirements|qualifications|about the role|what you.ll do)\b/i.test(text)) description = text;
    }
    if (!jobLocation) {
        const root = document.querySelector('main, [role="main"], article') || document;
        const selectors = [
            '[itemprop="jobLocation"]', '[data-automation-id="locations"]',
            '[data-automation-id="location"]', '[data-testid*="location"]',
            '.job-location', '.job__location', '.jobLocation', '[class~="location"]'
        ].join(', ');
        jobLocation = [...root.querySelectorAll(selectors)]
            .map(node => clean(node.innerText || node.textContent))
            .find(value => value && value.length <= 180 && value.toLowerCase() !== 'location') || '';
    }
    if (!title || description.length < 120) return false;
    const value = {title, location: jobLocation, description};
    if (publicProofs.length === 1) value.publicPosting = publicProofs[0];
    if (!settle) return value;
    const signature = title + '\n' + jobLocation + '\n' + description + '\n' + JSON.stringify(value.publicPosting || null);
    const previous = window.__jshDetailContent;
    if (!previous || previous.signature !== signature) {
        window.__jshDetailContent = {signature, at: performance.now()};
        return false;
    }
    return performance.now() - previous.at >= 500 ? value : false;
}"""


def _detail_location(title: str, description: str) -> str:
    """Recover a visible header location when a generic page has no location markup."""
    text = plain_text(description)
    prefix = re.compile(
        rf"^(?:Back to all jobs\s+)?{re.escape(plain_text(title))}\s+(.{{2,180}}?)\s+"
        r"(?:Company Overview|Position Summary|About (?:the |this )?(?:Company|Role|Job)|What You(?:'|’)ll Do)\b",
        re.I,
    )
    match = prefix.search(text)
    if not match:
        return ""
    candidate = plain_text(match.group(1)).strip(" ,-|")
    looks_like_location = bool(
        re.search(r"[,;]|\b(?:Remote|Hybrid|On[- ]site|United States|USA|U\.S\.|Worldwide)\b", candidate, re.I)
    )
    return candidate if looks_like_location else ""


def _generic_partial_diagnostic(entries, source, company_id, *, stable_listing, stop_reason):
    """Retain bounded generic evidence without asserting a repairable defect."""
    if not stable_listing or not isinstance(source, str) or not source:
        return None
    pending = [(url, entry) for url, entry in entries.items()
               if entry.get('job') is None and int(entry.get('attempts', 0)) > 0]
    if not pending:
        return None
    identity_digest = hashlib.sha256(json.dumps(sorted(url for url, _ in pending), separators=(',', ':')).encode()).hexdigest()
    retry_count = max(int(e.get('attempts', 0)) for _, e in pending)
    return {'schema': 'partial_intake_diagnostic_v1', 'company_id': company_id,
            'source': source, 'board': source, 'affected_count': len(pending),
            'affected_identity_sha256': identity_digest,
            'attempted_count': len(pending), 'max_attempts': retry_count,
            'stop_operation': stop_reason or 'detail_or_listing_failure',
            'observations': sorted({str(e.get('error') or '')[:240] for _, e in pending})[:20]}


def _provider_link_diagnostic(company_id, source, final_url, destinations,
                              public_job_link_count, stop_operation,
                              employer_scope_verified=False):
    """Describe public-link discovery without claiming a repairable defect."""
    if not isinstance(company_id, str) or not isinstance(source, str) or not source:
        return None
    dests = []
    for value in destinations or ():
        if isinstance(value, str) and value and value not in dests:
            dests.append(value[:512])
        if len(dests) >= 20:
            break
    if type(public_job_link_count) is not int or public_job_link_count < 0:
        return None
    return {
        'schema': 'provider_link_diagnostic_v1', 'company_id': company_id,
        'configured_source': source[:512], 'final_url': (final_url or source)[:512],
        'discovered_destinations': dests,
        'public_job_link_count': public_job_link_count,
        'board_host': (urlsplit(final_url or source).hostname or '').casefold(),
        'employer_scope_verified': bool(employer_scope_verified),
        'stop_operation': str(stop_operation or 'listing_discovery')[:80],
    }


def _fetch_detail(browser, link, timeout_ms):
    from playwright.sync_api import TimeoutError as BrowserTimeout
    detail = browser.new_page()
    started = time.monotonic()
    try:
        try:
            response = detail.goto(link['url'], wait_until='commit', timeout=timeout_ms)
            if response is not None and response.status >= 400:
                raise DetailUnavailable(f'Job detail HTTP {response.status}')
            remaining = max(1, timeout_ms - int((time.monotonic() - started) * 1000))
            handle = detail.wait_for_function(DETAIL_CONTENT,
                arg={'fallbackTitle': link['title'], 'settle': True}, timeout=remaining, polling=100)
            try:
                content = handle.json_value()
            finally:
                handle.dispose()
        except BrowserTimeout:
            # Navigation can time out after useful HTML has already arrived.
            content = detail.evaluate(DETAIL_CONTENT, {'fallbackTitle': link['title'], 'settle': False})
            if isinstance(content,dict):
                content.pop('publicPosting', None) # timeout fallback is not a fresh settled witness
        if not content or not content.get('description'):
            raise DetailUnavailable('Job description not available yet')
        return content
    finally:
        # Also run after timeouts, extraction errors, and interruption.
        try:
            detail.close()
        except Exception:
            pass


def _scoped_taleo_cards(page, company_id: str, company: str, ats: str) -> list[dict]:
    """Read server-rendered, company-scoped Taleo cards when present."""
    records = page.locator(".career-reference-wrapper").evaluate_all(
        """nodes => nodes.map(node => {
            const value = selector => (node.querySelector(selector)?.innerText || '').trim();
            const link = node.querySelector('a[href*="/jobdetail.ftl?job="]');
            return {
                url: link?.href || '', title: (link?.innerText || '').trim(),
                city: value('.career-reference__city'), state: value('.career-reference__state'),
                country: value('.career-reference__country'), date: value('.career-reference__date'),
                reference: value('.career-reference__reference-number'),
                description: value('.accordion__content__inner')
            };
        })"""
    )
    jobs = []
    seen = set()
    for record in records:
        url = str(record.get("url") or "")
        parsed = urlsplit(url)
        try:
            values = dict(parse_qsl(parsed.query, keep_blank_values=True, max_num_fields=20))
        except ValueError:
            continue
        posting_id = values.get("job", "")
        from .taleo import BOARD, is_taleo_host
        if (not is_taleo_host(parsed.hostname) or not BOARD.fullmatch(parsed.path)
                or not parsed.path.casefold().endswith("/jobdetail.ftl")
                or not re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", posting_id)
                or posting_id in seen):
            continue
        title = plain_text(str(record.get("title") or ""))
        description = plain_text(str(record.get("description") or ""))
        if not title or not description:
            continue
        seen.add(posting_id)
        location = ", ".join(part.rstrip(" ,") for part in (
            plain_text(str(record.get("city") or "")),
            plain_text(str(record.get("state") or "")),
            plain_text(str(record.get("country") or "")),
        ) if part.rstrip(" ,"))
        jobs.append({
            "company_id": company_id,
            "company": company,
            "ats": ats or "Taleo",
            "posting_id": posting_id,
            "req_id": posting_id,
            "url": parsed._replace(query=f"job={posting_id}", fragment="").geturl(),
            "title": title,
            "location": location,
            "work_arrangement": "Remote" if "remote" in f"{location} {description}".casefold() else "",
            "compensation": "",
            "description": description[:50000],
            "department": "",
            "created_at": re.sub(r"^Posted Date:\s*", "", plain_text(str(record.get("date") or "")), flags=re.I),
            "updated_at": "",
            "is_listed": True,
        })
    return jobs


def _scoped_page_links(page, careers_url: str) -> list[str]:
    links = page.locator('a[href*="page="]').evaluate_all("nodes => nodes.map(node => node.href || '')")
    origin = urlsplit(careers_url)
    results = []
    for link in links:
        parsed = urlsplit(str(link))
        if (parsed.scheme, parsed.hostname, parsed.path.rstrip("/")) != (
                origin.scheme, origin.hostname, origin.path.rstrip("/")):
            continue
        try:
            values = dict(parse_qsl(parsed.query, keep_blank_values=True, max_num_fields=10))
        except ValueError:
            continue
        if set(values) == {"page"} and values["page"].isdigit() and int(values["page"]) < 100:
            results.append(careers_url if int(values["page"]) == 0 else parsed._replace(fragment="").geturl())
    return results


def _scoped_browser_inventory(page, careers_url: str, company_id: str, company: str,
                              ats: str, timeout_ms: int, *, deadline: float | None = None) -> Inventory | None:
    jobs, seen = [], set()
    queue, visited = [careers_url], set()
    expected_total = None
    maximum_total = None
    counts_changed = False
    first_ids = None
    while queue and len(visited) < 100 and len(jobs) < MAX_BROWSER_JOBS:
        if deadline is not None and time.monotonic() >= deadline:
            return Inventory('partial', jobs, 'Browser time limit reached; scoped inventory remains incomplete.', careers_url, ats or 'Taleo')
        url = queue.pop(0)
        if url in visited:
            continue
        visited.add(url)
        remaining_ms = timeout_ms if deadline is None else max(1, int((deadline - time.monotonic()) * 1000))
        page.goto(url, wait_until="domcontentloaded", timeout=min(timeout_ms, remaining_ms))
        text_value = _page_text(page)
        cards = _scoped_taleo_cards(page, company_id, company, ats)
        if not cards and len(visited) == 1:
            return None
        match = re.search(r"\b([0-9][0-9,]*)\s+job\(s\)\s+match your search criteria\b", text_value, re.I)
        total = int(match.group(1).replace(",", "")) if match else None
        if expected_total is None:
            expected_total = total
        elif total is not None and total != expected_total:
            counts_changed = True
        if total is not None:
            maximum_total = max(maximum_total or 0, total)
        page_ids = []
        for job in cards:
            page_ids.append(job["posting_id"])
            if job["posting_id"] not in seen:
                seen.add(job["posting_id"])
                jobs.append(job)
        if first_ids is None:
            first_ids = page_ids
        for link in _scoped_page_links(page, careers_url):
            if link not in visited and link not in queue:
                queue.append(link)
        if maximum_total is not None and cards:
            page_count = min(100, math.ceil(maximum_total / len(cards)))
            parsed_source = urlsplit(careers_url)
            for number in range(page_count):
                link = careers_url if number == 0 else parsed_source._replace(query=f"page={number}", fragment="").geturl()
                if link not in visited and link not in queue:
                    queue.append(link)
    if counts_changed or expected_total is None or len(jobs) != maximum_total:
        reason = (f"Browser fallback retrieved {len(jobs)} scoped postings"
                  + (f" out of maximum reported total {maximum_total}." if maximum_total is not None else ", but no trustworthy total was shown."))
        if counts_changed:
            reason = "Browser-scoped careers count changed during pagination. " + reason
        return Inventory("partial", jobs, reason, careers_url, ats or "Taleo")
    if deadline is not None and time.monotonic() >= deadline:
        return Inventory('partial', jobs, 'Browser time limit reached before the scoped inventory recheck.', careers_url, ats or 'Taleo')
    remaining_ms = timeout_ms if deadline is None else max(1, int((deadline - time.monotonic()) * 1000))
    page.goto(careers_url, wait_until="domcontentloaded", timeout=min(timeout_ms, remaining_ms))
    check = _scoped_taleo_cards(page, company_id, company, ats)
    if [job["posting_id"] for job in check] != first_ids:
        return Inventory("partial", jobs, "Browser-scoped careers page changed during the scan.", careers_url, ats or "Taleo")
    return Inventory("complete", jobs, f"Browser fallback scraped all {len(jobs)} scoped Taleo postings.", careers_url, ats or "Taleo")


def _visible_origin_posting_urls(page, listing_url, source, links):
    """Evidence only: exact configured initial page and its visible anchors."""
    try:
        if (not isinstance(page.url,str) or canonicalize_url(page.url)!=canonicalize_url(source)
                or canonicalize_url(listing_url)!=canonicalize_url(source)):
            return set()
        hrefs=page.locator('a[href]').evaluate_all("""els=>els.filter(e=>{
          const s=getComputedStyle(e);return e.getClientRects().length>0 &&
            s.visibility==='visible' && s.display!=='none';
        }).map(e=>e.href)""")
        if not isinstance(hrefs,list) or len(hrefs)>MAX_BROWSER_JOBS*10:
            return set()
        visible={canonicalize_url(url) for url in hrefs if isinstance(url,str) and url.startswith('https://')}
        return visible & {canonicalize_url(link['url']) for link in links}
    except Exception:
        # Optional evidence capture must never interfere with normal scraping.
        return set()


def _verified_browser_posting(content, link, source, company):
    """Transient exact employer-owned public JSON-LD witness, never guessed from title/URL."""
    proof=content.get('publicPosting') if isinstance(content,dict) else None
    if (not isinstance(proof,dict) or set(proof)!={'employer','identifier','url','visited','title','full'}
            or not all(isinstance(proof[k],str) for k in ('employer','identifier','url','visited','title'))
            or proof['full'] is not True or not isinstance(content.get('description'),str) or len(content['description'])<120
            or proof['title']!=content.get('title')
            or not 0<len(proof['identifier'].strip())<=160):
        return None
    from .talentbrew import employer_key
    if not employer_key(company) or employer_key(proof['employer'])!=employer_key(company):
        return None
    try:
        requested=canonicalize_url(link['url'])
        urls=[canonicalize_url(proof['url']),canonicalize_url(proof['visited']),requested]
        origin=urlsplit(source)
        if (not requested or len(set(urls))!=1 or not _looks_like_posting_url(requested)
                or (urlsplit(requested).scheme,urlsplit(requested).netloc)!=(origin.scheme,origin.netloc)
                or origin.scheme!='https'):
            return None
    except (ValueError,KeyError,TypeError):
        return None
    return requested, proof['identifier'].strip()


def _public_browser_evidence(witnesses, source, company_id):
    if len(witnesses)<2 or len(witnesses)>MAX_BROWSER_JOBS:
        return None
    if len({url for url,_ in witnesses})!=len(witnesses) or len({ident for _,ident in witnesses})!=len(witnesses):
        return None
    sha=hashlib.sha256(json.dumps(sorted(witnesses), separators=(',',':')).encode()).hexdigest()
    return {'company_id':company_id,'source':source,'board':source,
            'verified_count':len(witnesses),'posting_identity_sha256':sha}


_LOAD_MORE_LABEL = re.compile(r'Load more \(([0-9]{1,5}) of ([0-9]{1,5})\)', re.I)


def _load_more_gap(page, source, company_id, timeout_ms):
    """Prove one missed public continuation after its label and links agree."""
    origin = urlsplit(source)
    if origin.scheme != 'https' or origin.query or origin.fragment or page.url != source or timeout_ms <= 0:
        return None
    button = page.get_by_role('button', name=re.compile(r'^Load more\b', re.I))
    deadline = time.monotonic() + timeout_ms / 1000
    denied = []

    def observe(response):
        target = urlsplit(response.url)
        if ((target.scheme, target.netloc) == (origin.scheme, origin.netloc)
                and response.status in (401, 403, 429, 451, 503)):
            denied.append(response.status)

    def remaining_ms():
        return max(0, int((deadline - time.monotonic()) * 1000))

    def checkpoint(sample_deadline, previous=None, expected_total=None):
        while time.monotonic() < sample_deadline and not denied and page.url == source:
            count = button.count()
            if count > 1:
                return None
            if count == 1 and button.is_visible() and button.is_enabled():
                label = button.inner_text(timeout=max(1, remaining_ms())).strip()
                match = _LOAD_MORE_LABEL.fullmatch(label)
                if match:
                    shown, total = map(int, match.groups())
                    if expected_total is not None and total != expected_total:
                        return None
                    links = _extract_links(page, source)
                    visible = _visible_origin_posting_urls(page, source, source, links)
                    current = {url for url in visible if (urlsplit(url).scheme, urlsplit(url).netloc)
                               == (origin.scheme, origin.netloc)}
                    if (not denied and len(current) == shown and 2 <= shown <= total <= 10000
                            and (previous < current if previous is not None else shown < total)):
                        return shown, total, current
            if remaining_ms():
                page.wait_for_timeout(min(100, remaining_ms()))
        return None

    try:
        page.on('response', observe)
        try:
            first = checkpoint(min(deadline, time.monotonic() + 0.85))
            if first is None or denied or _listing_pages(page, source) or not remaining_ms():
                return None
            initial_count, total, initial = first
            button.click(timeout=max(1, remaining_ms()))
            second = checkpoint(deadline, initial, total)
            if second is None or denied:
                return None
            shown, _, expanded = second
        finally:
            page.remove_listener('response', observe)
    except Exception:
        # Optional browser evidence must never discard the ordinary fallback.
        return None
    return {'company_id': company_id, 'source': source, 'board': source,
            'initial_count': initial_count, 'expanded_count': shown, 'advertised_total': total,
            'initial_urls_sha256': hashlib.sha256(json.dumps(sorted(initial), separators=(',', ':')).encode()).hexdigest(),
            'expanded_urls_sha256': hashlib.sha256(json.dumps(sorted(expanded), separators=(',', ':')).encode()).hexdigest()}


def fetch_browser_inventory(ats: str, careers_url: str, company_id: str, company: str,
                            *, headless: bool = True, timeout_ms: int = 30000,
                            progress: BrowserProgress | None = None,
                            verify_public_pagination: bool = False) -> Inventory:
    """Open a browser and scrape visible job links/details from a public careers page.

    This is intentionally generic and explicit. It is a fallback for blocked
    public pages, not proof of closure when it fails or finds no jobs.
    """
    if not careers_url or urlsplit(careers_url).scheme != "https":
        return Inventory("unsupported", reason="Browser fallback requires an HTTPS careers URL.", source_url=careers_url, ats=ats or "Browser")
    if has_lever_scope(careers_url):
        return Inventory("unsupported", reason="Lever filter scope cannot be verified by browser fallback.", source_url=careers_url, ats="Lever")
    from .northrop import supports_northrop, fetch_northrop
    if supports_northrop(careers_url):
        return fetch_northrop(careers_url, company_id, company, headless=headless, timeout_ms=timeout_ms)
    from .mtsi import supports_mtsi, fetch_mtsi
    if supports_mtsi(careers_url):
        return fetch_mtsi(careers_url, company_id, company)
    if (company_id == "COMP-90498" and company.casefold() == "lockheed martin"
            and careers_url.rstrip("/") == "https://lockheedmartin.eightfold.ai/careers"):
        from .lockheed import fetch_lockheed
        return fetch_lockheed(careers_url, company_id, company, headless=headless)
    if (company_id == 'COMP-80871' and company.casefold() == 'caci international'
            and careers_url.rstrip('/') == 'https://searchcareers.caci.com/careers'):
        from .caci import fetch_caci
        return fetch_caci(careers_url, company_id, company)
    if ats.casefold() == "eightfold" or urlsplit(careers_url).hostname.endswith(".eightfold.ai"):
        from .eightfold import fetch_eightfold
        return fetch_eightfold(careers_url, company_id, company, ats)
    try:
        from playwright.sync_api import Error as PlaywrightError
        from playwright.sync_api import sync_playwright
    except ImportError:
        return Inventory(
            "unsupported",
            reason="Browser fallback requires the optional Playwright dependency. Install with: pip install '.[browser]' && python -m playwright install chromium",
            source_url=careers_url,
            ats=ats or "Browser",
        )
    progress = progress or BrowserProgress()
    _repair_mantech_progress(progress)
    _exclude_saved_navigation(progress, careers_url)
    listing = progress.listing(careers_url)
    verified_postings = set()
    pagination_evidence = None
    two_page_evidence = None
    listing_diagnostic = {}
    fresh_listing_links = set()
    fresh_listing = not listing['visited'] and not progress.entries()
    last_listing_url = careers_url
    last_final_url = careers_url
    last_response_status = None
    last_link_count = 0
    discovered_destinations = []
    error = ''
    deadline = time.monotonic() + MAX_BROWSER_SECONDS
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=headless)
            try:
                page = browser.new_page()
                def capture_response(response):
                    try:
                        headers = {str(k).casefold(): str(v) for k, v in response.headers.items()}
                        url = response.url
                        if "json" not in headers.get("content-type", "") or not _same_site(careers_url, url):
                            return
                        payload = json.loads(response.text())
                    except Exception:
                        return
                    # Persist discovered identities, even when the response only
                    # contains a teaser. Detail pages must supply the description.
                    progress.discover([{'url': job['url'], 'title': job['title'], 'template': job}
                        for job in jobs_from_json_payload(payload, url, company_id, company, ats)])

                page.on("response", capture_response)
                if not listing['visited'] and not progress.entries():
                    scoped = _scoped_browser_inventory(page, careers_url, company_id, company, ats, timeout_ms, deadline=deadline)
                    if scoped is not None:
                        return scoped
                visited = set(listing['visited'])
                pages_this_run = 0
                while listing['queue'] and pages_this_run < MAX_BROWSER_PAGES:
                    if time.monotonic() >= deadline:
                        error = f'Browser time limit reached ({MAX_BROWSER_SECONDS} seconds); saved progress retained.'
                        break
                    listing_url = listing['queue'][0]
                    last_listing_url = listing_url
                    try:
                        remaining_ms = max(1, int((deadline - time.monotonic()) * 1000))
                        response = page.goto(listing_url, wait_until='domcontentloaded', timeout=min(timeout_ms, remaining_ms))
                        last_response_status = response.status if response is not None else None
                        last_final_url = page.url or listing_url
                        if response is not None and response.status >= 400:
                            raise ListingUnavailable(f'Listing HTTP {response.status}')
                        page.wait_for_timeout(500)
                        links = _extract_links(page, careers_url)
                        last_link_count = len(links)
                        if fresh_listing and response is not None and 200<=response.status<300:
                            fresh_listing_links.update(_visible_origin_posting_urls(page,listing_url,careers_url,links))
                        candidates = _listing_pages(page, page.url or listing_url)
                        for candidate in candidates:
                            if candidate not in discovered_destinations:
                                discovered_destinations.append(candidate)
                        text = _page_text(page)
                        if (verify_public_pagination and fresh_listing and not pages_this_run
                                and not candidates and response is not None and response.status == 200
                                and listing_url == careers_url):
                            from .partial_pagination import observe_two_page
                            two_page_evidence = observe_two_page(page, careers_url, company_id,
                                min(12000, max(0, int((deadline - time.monotonic()) * 1000))),
                                diagnostic=listing_diagnostic)
                            if two_page_evidence is None:
                                pagination_evidence = _load_more_gap(
                                    page, careers_url, company_id,
                                    min(3500, max(0, int((deadline - time.monotonic()) * 1000))))
                        if not links and not candidates and not progress.entries() and not NO_OPENINGS.search(text):
                            raise ListingUnavailable('Listing has no verifiable job links yet')
                    except Exception as exc:
                        detail = f': {exc}' if isinstance(exc, ListingUnavailable) else ''
                        error = f'Listing discovery needs retry ({type(exc).__name__}{detail}).'
                        break
                    progress.discover(links)
                    visited.add(listing_url)
                    listing['queue'].pop(0)
                    for candidate in candidates:
                        if candidate not in visited and candidate not in listing['queue']:
                            listing['queue'].append(candidate)
                    listing.update(visited=sorted(visited), complete=not listing['queue'])
                    progress.save_listing(listing)
                    pages_this_run += 1
                # Finish the first pass before retrying slow/failed URLs once.
                # Try details quickly first; keep the full configured timeout
                # for the retry and never exceed a caller's shorter timeout.
                # Any remaining failures stay durable for the next resume.
                budget_exhausted = False
                for _pass in range(2):
                    consecutive_failures = 0
                    detail_timeout_ms = min(timeout_ms, FIRST_DETAIL_TIMEOUT_MS) if _pass == 0 else timeout_ms
                    for url, entry in list(progress.entries().items()):
                        if entry['job'] is not None:
                            continue
                        remaining_ms = int((deadline - time.monotonic()) * 1000)
                        if remaining_ms <= 0:
                            error = f'Browser time limit reached ({MAX_BROWSER_SECONDS} seconds); saved progress retained.'
                            budget_exhausted = True
                            break
                        link = entry['link']
                        try:
                            content = _fetch_detail(browser, link, min(detail_timeout_ms, remaining_ms))
                        except Exception as exc:
                            detail = f': {exc}' if isinstance(exc, DetailUnavailable) else ''
                            progress.failed(url, type(exc).__name__ + detail)
                            consecutive_failures += 1
                            if consecutive_failures >= MAX_CONSECUTIVE_DETAIL_FAILURES:
                                error = (f'Stopped this detail pass after {consecutive_failures} consecutive failures; '
                                         'unresolved URLs and saved descriptions retained.')
                                break
                            continue
                        consecutive_failures = 0
                        template = link.get('template', {})
                        location = plain_text(content.get("location") or template.get("location") or "")
                        if not location:
                            location = _detail_location(content['title'], content['description'])
                        work_arrangement = plain_text(template.get("work_arrangement") or "")
                        if not work_arrangement and "remote" in f"{location} {content['description']}".casefold():
                            work_arrangement = "Remote"
                        job = {"company_id": company_id, "company": company, "ats": ats or "Browser",
                            "posting_id": _posting_id(url), "req_id": "", "url": url,
                            "location": "", "work_arrangement": "", "compensation": "",
                            "department": "", "created_at": "", "updated_at": "", "is_listed": True,
                            **template, "url": url, "title": content['title'], "location": location,
                            "work_arrangement": work_arrangement, "description": content['description']}
                        # Commit each success before requesting the next page.
                        progress.save_job(url, job)
                        witness=_verified_browser_posting(content,link,careers_url,company)
                        if witness and witness[0] in fresh_listing_links:
                            verified_postings.add(witness)
                    if budget_exhausted:
                        break
                page.close()
            finally:
                browser.close()
    except PlaywrightError as exc:
        error = f"Browser fallback needs retry ({type(exc).__name__})."
    except Exception as exc:
        error = f"Browser fallback needs retry ({type(exc).__name__})."
    entries = progress.entries()
    jobs = [entry['job'] for entry in entries.values() if entry['job'] is not None]
    pending = [url for url, entry in entries.items() if entry['job'] is None]
    discovery_incomplete = not progress.listing(careers_url)['complete']
    reason = (f"Browser fallback saved {len(jobs)} job descriptions; {len(pending)} job URLs await retry. "
              "Inventory completeness unknown; no closure inference. " + error).strip()
    stop_reason = None
    if 'consecutive failures' in error:
        stop_reason = 'detail_retry_exhausted'
    elif 'Browser time limit reached' in error:
        stop_reason = 'browser_time_limit'
    elif 'timed out' in error.casefold() or 'timeout' in error.casefold():
        stop_reason = 'public_request_timeout'
    generic_diagnostic = _generic_partial_diagnostic(
        entries, careers_url, company_id,
        stable_listing=bool(fresh_listing and fresh_listing_links),
        stop_reason=stop_reason)
    provider_diagnostic = _provider_link_diagnostic(
        company_id, careers_url, last_final_url,
        [last_listing_url, *discovered_destinations], len(fresh_listing_links),
        stop_reason or ('listing_discovery_incomplete' if discovery_incomplete else 'detail_collection'),
        employer_scope_verified=False)
    combined_evidence = listing_diagnostic or None
    if generic_diagnostic:
        combined_evidence = dict(combined_evidence or {}, generic_partial=generic_diagnostic)
    if provider_diagnostic:
        combined_evidence = dict(combined_evidence or {}, provider_link=provider_diagnostic)
    return Inventory("partial", jobs, reason, careers_url, ats or "Browser",
                     case_evidence=combined_evidence,
                     browser_pending_urls=pending, browser_discovery_incomplete=discovery_incomplete,
                     browser_public_evidence=(_public_browser_evidence(verified_postings,careers_url,company_id)
                         if fresh_listing and not error and not pending and not discovery_incomplete else None),
                     browser_pagination_evidence=(two_page_evidence or (pagination_evidence if not error and not pending
                                                  and not discovery_incomplete else None)))


def _merge_fallback_jobs(direct_jobs, browser_jobs):
    """Prefer a native identity over the proven URL-derived browser identity.

    A shared URL alone does not prove two provider IDs are the same vacancy.
    Keep conflicting real IDs and unrelated hashes for the history owner's
    explicit disambiguation, and preserve records whose identity is missing.
    """
    entries = []
    native_urls = set()
    for job in (*direct_jobs, *browser_jobs):
        ident = str(job.get("posting_id") or "").strip()
        try:
            url = canonicalize_url(job.get("url") or "")
        except ValueError:
            url = ""
        synthetic = bool(url and ident == _posting_id(url))
        entries.append((job, ident, url, synthetic))
        if url and ident and not ident.startswith("browser-"):
            native_urls.add(url)
    merged, seen = [], set()
    for job, ident, url, synthetic in entries:
        if synthetic and url in native_urls:
            continue
        key = str(job.get("posting_id") or job.get("url") or "")
        if key and key in seen:
            continue
        if key:
            seen.add(key)
        merged.append(job)
    return merged


def with_browser_fallback(fetcher):
    def fetch_resolved(ats: str, careers_url: str, company_id: str, company: str, progress_factory=None):
        progress_fetcher = getattr(fetcher, 'fetch_with_progress', None)
        if progress_factory is not None and progress_fetcher is not None:
            result = progress_fetcher(ats, careers_url, company_id, company, progress_factory=progress_factory)
        else:
            result = fetcher(ats, careers_url, company_id, company)
        # A source adapter can explicitly deny fallback when employer scope is
        # unverified. More visible links cannot establish the missing boundary.
        if not result.browser_fallback_allowed:
            return result
        # The generic browser cannot establish that a Lever UI filter was applied.
        if has_lever_scope(careers_url):
            return result
        from .dayforce import SOURCE as ESA_DAYFORCE_SOURCE
        if result.ats == "Dayforce" and careers_url == ESA_DAYFORCE_SOURCE:
            # This public board has a complete numeric-ID adapter. The shared
            # browser route uses a different URL contract and cannot fill a
            # structured-feed gap or establish its full description sections.
            return result
        if (company_id == 'COMP-80871' and company.casefold() == 'caci international'
                and careers_url.rstrip('/') == 'https://searchcareers.caci.com/careers'
                and result.ats == 'Eightfold'):
            # CACI already used its verified browser adapter. A second browser
            # scan here would repeat the same expensive full-detail requests.
            # Incomplete results get the bounded end-of-pass retry instead.
            return result
        # Generic visible links cannot verify these adapters' inventory or
        # employer scopes and use different posting identifiers.
        from .shared_boards import FAMILIES, fetch_shared_browser
        if result.ats == "SAIC TalentBrew":
            if result.status in {"blocked", "partial"}:
                from .saic import fetch_saic_browser
                browser_result = fetch_saic_browser(
                    careers_url, company_id, company,
                    progress=progress_factory(careers_url) if progress_factory is not None else None)
                return browser_result if len(browser_result.jobs) >= len(result.jobs) else result
            return result
        if result.ats in FAMILIES:
            if result.status in {"blocked", "partial"}:
                browser_result = fetch_shared_browser(ats, careers_url, company_id, company, **({'progress_factory': progress_factory} if progress_factory is not None else {}))
                return browser_result if len(browser_result.jobs) >= len(result.jobs) else result
            return result
        if result.ats == "Workday" and result.jobs:
            # Generic links use different IDs and cannot fill a structured feed gap.
            return result
        from .successfactors import SITES as SUCCESSFACTORS_SITES
        if result.ats == "SuccessFactors" and careers_url in SUCCESSFACTORS_SITES:
            # The verified adapter owns employer scope and numeric posting
            # identities. Generic browser links cannot prove completeness and
            # introduce incompatible URL-hash IDs for the same saved jobs.
            return result
        if result.ats in {"Phenom", "BambooHR", "Paycom", "UKG", "Gem", "ApplicantStack", "Teamtailor", "AcquireTM", "KBR"}:
            return result
        if result.ats == "PAR Government (official browser)":
            # The official route currently hands off to Booz Allen's shared
            # parent board. A generic browser scrape would misattribute those
            # postings, so preserve the adapter's fail-closed scope result.
            return result
        if result.status not in {"blocked", "failed", "unsupported", "partial"}:
            return result
        if (ats.casefold() in {"", "browser", "unknown"} and
                ("No supported ATS link" in result.reason or "not supported yet" in result.reason)):
            shared_result = fetch_shared_browser(ats, careers_url, company_id, company, **({'progress_factory': progress_factory} if progress_factory is not None else {}))
            if shared_result.ats in FAMILIES:
                return shared_result
        options = {'progress': progress_factory(careers_url)} if progress_factory is not None else {}
        if (result.verified_discovery_gap or (result.status == 'unsupported' and
                'exceeds the discovery size limit' in result.reason)) and result.outcome_failure is None:
            options['verify_public_pagination'] = True
        browser_result = fetch_browser_inventory(ats, careers_url, company_id, company, **options)
        if browser_result.status == "complete":
            browser_result.reason = f"Direct fetch returned {result.status}: {result.reason}. {browser_result.reason}"
            return browser_result
        if result.jobs and browser_result.jobs:
            result.jobs = _merge_fallback_jobs(result.jobs, browser_result.jobs)
            # Use the reconciled list even when repeated browser deliveries
            # made the original browser list appear longer.
            chosen = result
        else:
            chosen = browser_result if len(browser_result.jobs) > len(result.jobs) else result
        if (chosen is not result and chosen.outcome_failure is None and result.outcome_failure is not None
                and result.outcome_failure.get('category') == 'adapter_regression'):
            chosen.outcome_failure = result.outcome_failure
        if (options.get('verify_public_pagination') and result.outcome_failure is None
                and chosen is browser_result and chosen.status == 'partial'
                and chosen.outcome_failure is None and chosen.browser_pagination_evidence):
            try:
                chosen.outcome_failure = outcome_failure(
                    'pagination_regression', (BROWSER_TWO_PAGE_GAP_CODE if 'first' in chosen.browser_pagination_evidence else BROWSER_LOAD_MORE_GAP_CODE),
                    evidence=chosen.browser_pagination_evidence)
            except ValueError:
                pass
        if (result.verified_discovery_gap and result.outcome_failure is None
                and chosen is browser_result and chosen.status=='partial'
                and chosen.outcome_failure is None and chosen.browser_public_evidence):
            try:
                chosen.outcome_failure=outcome_failure('adapter_regression',BROWSER_PUBLIC_ROUTE_CODE,
                                                       evidence=chosen.browser_public_evidence)
            except ValueError:
                # An unpromotable witness must not discard useful partial jobs.
                pass
        if chosen.case_evidence is None and browser_result.case_evidence is not None and chosen.source_url == browser_result.source_url:
            chosen.case_evidence = browser_result.case_evidence
        chosen.browser_pending_urls = browser_result.browser_pending_urls
        chosen.browser_discovery_incomplete = browser_result.browser_discovery_incomplete
        if chosen.browser_pending_urls or chosen.browser_discovery_incomplete:
            chosen.status = 'partial'
        chosen.reason = (f"Direct fetch returned {result.status}: {result.reason}. "
                         f"Browser fallback returned {browser_result.status}: {browser_result.reason}")
        return chosen
    def wrapped(ats: str, careers_url: str, company_id: str, company: str, *, progress_factory=None):
        from .company_sources import repair_source
        ats, careers_url, note = repair_source(ats, careers_url, company_id, company)
        result = fetch_resolved(ats, careers_url, company_id, company, progress_factory)
        if note:
            result.reason = note + result.reason
        return result
    wrapped.fetch_with_progress = wrapped
    return wrapped
