"""Iteris's direct, employer-bound public Dayforce browser route.

The official careers source published two links to the same tenant. Only
these exact portals are eligible. The existing browser collector does not
establish complete Dayforce listing membership, so retain confirmed partial
positives only; never infer closure from this route.
"""
from urllib.parse import urljoin, urlsplit

from .ats import FetchError, HTTPResponse, Inventory, _challenge
from .discovery import CareersTransport, MAX_HTML_BYTES, _BoardLinks, public_careers_url
from .browser_scraper import fetch_browser_inventory

SOURCE = 'https://www.iteris.com/careers'
PRIMARY = 'https://usr58.dayforcehcm.com/CandidatePortal/en-US/iteris'
SECONDARY = 'https://us241.dayforcehcm.com/CandidatePortal/en-US/iteris'
PORTALS = (PRIMARY, SECONDARY)
ATS = 'Dayforce'


def _hold(reason, status='partial'):
    return Inventory(status, reason=reason, source_url=SOURCE, ats=ATS,
                     browser_fallback_allowed=False, browser_discovery_incomplete=True)


def _tenant_detail(url, portal):
    try:
        parsed = urlsplit(public_careers_url(url))
        return (
            parsed.hostname == urlsplit(portal).hostname
            and parsed.path.casefold().startswith(urlsplit(portal).path.casefold() + '/')
            and not parsed.fragment
        )
    except (FetchError, ValueError, TypeError):
        return False


def fetch_iteris(careers_url, company_id, company, transport=None):
    """Confirm an official tenant link, then collect within one portal."""
    if (careers_url, company_id, company) != (SOURCE, 'COMP-92950', 'Iteris'):
        return _hold('Iteris source or employer identity changed.', 'unsupported')
    try:
        client = transport or CareersTransport(deny_before_body=True)
        response = client.get(SOURCE)
        if not isinstance(response, HTTPResponse):
            return _hold('Invalid public careers response.', 'failed')
        if _challenge(response, expect_html=True) or response.status in (401, 403, 429):
            return _hold('Official careers page denied access; no alternate route attempted.', 'blocked')
        if response.status != 200 or len(response.body) > MAX_HTML_BYTES:
            return _hold('Official careers page unavailable or exceeded its bounded read.')
        headers = {k.lower(): v for k, v in response.headers.items()}
        if headers.get('content-type', '').split(';', 1)[0].lower().strip() not in ('text/html', 'application/xhtml+xml'):
            return _hold('Official careers page did not return HTML.')
        parser = _BoardLinks(SOURCE)
        parser.feed(response.body.decode('utf-8', 'replace'))
        parser.close()
        allowed = set()
        for anchor in parser.cta_links:
            target = urljoin(parser.base_url, anchor['href'])
            parsed = urlsplit(target)
            if not (parsed.hostname or '').casefold().endswith('.dayforcehcm.com'):
                continue
            if target.rstrip('/') not in PORTALS:
                return _hold('Official careers page contains an unrecognized Dayforce tenant link.')
            allowed.add(target.rstrip('/'))
        if not allowed:
            return _hold('No retained Iteris Dayforce portal is currently linked.')
        # Main-body Open Roles link is preferred over the navigation link;
        # both were published by the same employer and bind the same tenant.
        portal = next(p for p in PORTALS if p in allowed)
        result = fetch_browser_inventory(ATS, portal, company_id, company, timeout_ms=15000)
        if result.source_url.rstrip('/') != portal or any(
            job.get('company_id') != company_id or job.get('company') != company
            or not _tenant_detail(job.get('url'), portal)
            for job in result.jobs
        ) or any(not _tenant_detail(url, portal) for url in result.browser_pending_urls):
            return _hold('Browser result exceeded the official Iteris tenant boundary.')
        # The generic browser collector cannot prove whole-tenant membership.
        # A positive result retains descriptions, but never implies closure.
        status = result.status if result.status in ('blocked', 'failed', 'unsupported') and not result.jobs else 'partial'
        return Inventory(status, jobs=result.jobs, reason=result.reason, source_url=portal, ats=ATS,
                         browser_pending_urls=result.browser_pending_urls, browser_discovery_incomplete=True,
                         browser_fallback_allowed=False)
    except FetchError as exc:
        return _hold(exc.reason, exc.status)
    except (OSError, ValueError, TypeError):
        return _hold('Iteris public portal could not be validated; no alternate route attempted.')
