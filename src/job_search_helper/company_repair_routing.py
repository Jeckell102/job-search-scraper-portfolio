"""Offline company-repair routing investigation; no dispatch, writes or inference.

Trusted input boundary: a coordinator supplies immutable canonical source facts,
an independently established employer website binding and frozen board identity
evidence. The injected page reader is responsible for honoring its timeout and
returning captured, public HTTPS responses (no authentication/auto redirects).
The investigator never opens a socket itself.

A route proposal is NOT a qualification, installation or completeness receipt.
It describes an exact reversible mapping for an isolated release candidate.
"""
from __future__ import annotations

from collections import deque
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from hashlib import sha256
import base64
from html.parser import HTMLParser
import ipaddress
import json
import math
from pathlib import Path
import subprocess
import sys
import re
import time
from typing import Callable, Iterable, Mapping
from urllib.parse import unquote, urljoin, urlsplit

from .ats import FetchError, HTTPResponse, _challenge, is_icims_host, resolve_board
from .discovery import CareersTransport, public_careers_url
from .shared_boards import board_link

MIR_URL = "https://jobs.teradyne.com/MiR/search/"
MIR_COMPANY = ("COMP-75134", "Mobile Industrial Robots (MiR)")
_SHA256 = re.compile(r"[a-f0-9]{64}")
_CTA = re.compile(r"\b(?:apply|jobs?|careers?|openings?|positions?|opportunities)\b", re.I)
_REDIRECTS = {301, 302, 303, 307, 308}
_FULL_PARTITION = "full-employer"
_ALL_GEOGRAPHY = "all"


def _nonempty(value: str, name: str, limit: int = 512) -> None:
    if (type(value) is not str or not value.strip() or value != value.strip()
            or len(value) > limit or any(ord(c) < 32 or ord(c) == 127 for c in value)):
        raise ValueError(f"Invalid {name}.")


def _public_url(value: str) -> str:
    # The existing discovery validator strips fragments; do not do so here
    # because possible scope selectors must be retained, not normalized away.
    # IPv4/IPv6 literals are not accepted as employer website authority.
    try:
        url = public_careers_url(value)
        if url != value or "#" in value:
            raise ValueError
        host = urlsplit(url).hostname
        try:
            ipaddress.ip_address(host)
        except ValueError:
            return url
    except (FetchError, ValueError, TypeError):
        pass
    raise ValueError("Exact public employer HTTPS URL required.")


@dataclass(frozen=True)
class RouteSource:
    """Original canonical source facts; source revision supplied by intake."""
    company_id: str
    company: str
    configured_ats: str
    configured_source: str
    source_revision: str
    employer_scope: str
    partition: str = _FULL_PARTITION
    geography: str = _ALL_GEOGRAPHY

    def __post_init__(self) -> None:
        for name in ("company_id", "company", "employer_scope", "partition", "geography"):
            _nonempty(getattr(self, name), name)
        if type(self.source_revision) is not str or not _SHA256.fullmatch(self.source_revision):
            raise ValueError("Native canonical source revision required.")
        if type(self.configured_ats) is not str or len(self.configured_ats) > 512:
            raise ValueError("Invalid configured ATS.")
        if self.configured_ats:
            _nonempty(self.configured_ats, "configured ATS")
        if type(self.configured_source) is not str:
            raise ValueError("Invalid configured source.")
        if self.configured_source:
            _public_url(self.configured_source)


@dataclass(frozen=True)
class OfficialSource:
    """Externally verified employer ownership of the initial official URL.

    A configured URL, same-looking domain, guessed slug or search result alone
    is insufficient. Only the verified employer binding should be supplied.
    The evidence reference is an internal pointer to the frozen source proof.
    """
    source: RouteSource
    official_start: str
    evidence_ref: str

    def __post_init__(self) -> None:
        if type(self.source) is not RouteSource:
            raise ValueError("Immutable original source required.")
        _public_url(self.official_start)
        _nonempty(self.evidence_ref, "official source evidence reference")


@dataclass(frozen=True)
class BoardIdentity:
    """Independent frozen board observation, not inferred from URL/slug.

    observed_company/tenant/partition/geography come from employer/provider
    evidence. The intended source binding alone does not prove observed scope.
    listing_state is routing-stage evidence; only independent qualification
    later may establish complete or verified-zero coverage.
    """
    source: RouteSource
    route_url: str
    provider: str
    tenant: str
    observed_company: str
    observed_partition: str
    observed_geography: str
    evidence_ref: str
    listing_state: str
    listing_evidence_ref: str

    def __post_init__(self) -> None:
        if type(self.source) is not RouteSource:
            raise ValueError("Immutable original source required.")
        _public_url(self.route_url)
        for name in ("provider", "tenant", "observed_company", "observed_partition",
                     "observed_geography", "evidence_ref", "listing_evidence_ref"):
            _nonempty(getattr(self, name), name)
        if self.listing_state not in {
            "positive", "verified_zero", "unproved_zero", "unknown", "blocked",
            "adapter_defect", "unsupported",
        }:
            raise ValueError("Unknown board listing state.")


@dataclass(frozen=True)
class InvestigationLimits:
    max_pages: int = 5
    max_seconds: float = 20.0
    max_bytes: int = 2 * 1024 * 1024
    max_redirects: int = 4

    def __post_init__(self) -> None:
        if (type(self.max_pages) is not int or not 1 <= self.max_pages <= 20
                or type(self.max_seconds) not in (float, int)
                or not math.isfinite(self.max_seconds) or not 0 < self.max_seconds <= 120
                or type(self.max_bytes) is not int or not 1 <= self.max_bytes <= 2 * 1024 * 1024
                or type(self.max_redirects) is not int or not 0 <= self.max_redirects <= 4):
            raise ValueError("Invalid bounded discovery limits.")


@dataclass(frozen=True)
class ObservationDigest:
    page_url: str
    response_sha256: str


@dataclass(frozen=True)
class NavigationHop:
    page_url: str
    response_sha256: str
    target_url: str


@dataclass(frozen=True)
class LinkEvidence:
    page_url: str
    response_sha256: str
    route_url: str
    navigation: tuple[NavigationHop, ...] = ()


def _link_belongs_to(official: OfficialSource, link: LinkEvidence) -> bool:
    if type(link) is not LinkEvidence or type(link.navigation) is not tuple or len(link.navigation) > 20:
        return False
    expected = official.official_start
    try:
        for hop in link.navigation:
            if (type(hop) is not NavigationHop or hop.page_url != expected
                    or not _SHA256.fullmatch(hop.response_sha256)
                    or not _official_host(official.official_start, _public_url(hop.target_url))):
                return False
            expected = hop.target_url
        return (link.page_url == expected
                and bool(_SHA256.fullmatch(link.response_sha256)))
    except (TypeError, ValueError):
        return False


@dataclass(frozen=True)
class RouteProposal:
    source: RouteSource
    official: OfficialSource
    board: BoardIdentity
    link: LinkEvidence

    @property
    def candidate_hash(self) -> str:
        return sha256(json.dumps(asdict(self), sort_keys=True, separators=(",", ":"),
                                 ensure_ascii=False).encode()).hexdigest()

    def registry_entry(self, current: RouteSource) -> dict[str, str]:
        """Export a proposed company_sources.REPAIRS entry for isolated QA.

        The exact original source revision must be checked against current
        canonical facts at this boundary and again at release admission. A
        registry entry alone does not carry source revision fencing; native
        release/claim controls remain necessary.
        """
        if type(current) is not RouteSource or current != self.source:
            raise ValueError("Original company/source/revision/scope was superseded.")
        if (self.official.source != self.source or self.board.source != self.source
                or self.link.route_url != self.board.route_url
                or not _link_belongs_to(self.official, self.link)
                or supported_route_identity(self.board.route_url) != (self.board.provider, self.board.tenant)
                or not _scope_matches(self.source, self.board)
                or self.board.listing_state not in {"positive", "verified_zero"}):
            raise ValueError("Inconsistent route proposal.")
        return {
            "company": self.source.company,
            "ats": self.board.provider,
            "expected_url": self.source.configured_source,
            "expected_ats": self.source.configured_ats,
            "url": self.board.route_url,
            "evidence": f"Company repair route proposal {self.candidate_hash}; qualification required.",
        }


@dataclass(frozen=True)
class InvestigationResult:
    disposition: str
    reason: str
    pages_read: int
    proposal: RouteProposal | None = None
    observations: tuple[ObservationDigest, ...] = ()


def supported_route_identity(url: str) -> tuple[str, str] | None:
    """Recognize only scope-safe literal routes supported by ordinary dispatch.

    General resolve_board() also recognizes single-posting URLs and some
    normalized links. Restrict them here to explicit full-board links; never
    strip origin scope or silently expand a single posting to a full board.
    """
    try:
        _public_url(url)
        p = urlsplit(url)
        if url == MIR_URL:
            return "SuccessFactors", "jobs.teradyne.com/MiR"
        host, path = p.hostname, p.path
        # iCIMS ss=1 is the adapter's display-only public search parameter.
        # Scope-selecting search filters and detail URLs stay unsupported.
        if is_icims_host(host) and path == "/jobs/search" and p.query in {"", "ss=1"}:
            provider, token, root = resolve_board("", url)
            return provider, root + token
        if (host == "boards-api.greenhouse.io"
                and re.fullmatch(r"/v1/boards/[A-Za-z0-9][A-Za-z0-9_.-]{0,127}/jobs", path)
                and p.query == "content=true"):
            provider, token, root = resolve_board("", url)
            return provider, root + token
        if p.query or p.fragment:
            return None
        simple = r"/[A-Za-z0-9][A-Za-z0-9_.-]{0,127}/?"
        slug = r"[A-Za-z0-9][A-Za-z0-9_-]{0,99}"
        if host in {"job-boards.greenhouse.io", "boards.greenhouse.io",
                    "jobs.ashbyhq.com", "jobs.lever.co", "jobs.eu.lever.co"}:
            if host == "jobs.ashbyhq.com":
                # Only exact encoded ASCII spaces; never decode separators,
                # control characters, double-encoding or other URL escapes.
                decoded = unquote(path)
                if (path.replace("%20", " ") != decoded
                        or not re.fullmatch(r"/[A-Za-z0-9][A-Za-z0-9 _.\-]{0,127}/?", decoded)):
                    return None
            elif not re.fullmatch(simple, path):
                return None
            provider, token, root = resolve_board("", url)
            # Root is significant (e.g. Lever US vs EU).
            return provider, root + token
        if re.fullmatch(r"[a-z0-9-]+\.breezy\.hr", host or "") and path in {"", "/"}:
            board = board_link(url)
            return (board.name, board.root) if not board.ident else None
        if host in {"ats.rippling.com", "ats.us1.rippling.com"}:
            if not re.fullmatch(r"/" + slug + r"/jobs/?", path):
                return None
        elif host in {"jobs.smartrecruiters.com", "careers.smartrecruiters.com", "apply.workable.com"}:
            if not re.fullmatch(r"/" + slug + r"/?", path):
                return None
        else:
            # Other normal-dispatch adapters require their own scope proof
            # before automatic proposals; absence is an evidence gap, not
            # proof of an unsupported provider or justification for escalation.
            return None
        board = board_link(url)
        if board.ident:
            return None
        return board.name, board.root + "/" + board.slug
    except (ValueError, FetchError, TypeError):
        return None


def _scope_matches(source: RouteSource, board: BoardIdentity) -> bool:
    if (board.observed_company != source.company
            or board.observed_partition != source.partition
            or board.observed_geography != source.geography
            or source.geography != _ALL_GEOGRAPHY):
        return False
    if board.route_url == MIR_URL:
        return ((source.company_id, source.company) == MIR_COMPANY
                and source.partition == "MiR")
    return source.partition == _FULL_PARTITION


class _CareerLinks(HTMLParser):
    """Extract explicit anchors/board iframe references; no scripts or base rewriting."""
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.links: list[tuple[str, str]] = []
        self.has_base = False
        self.ambiguous = False
        self._anchor: tuple[str, list[str]] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = dict(attrs)
        if tag == "base" and values.get("href"):
            self.has_base = True
        if tag in {"a", "iframe", "base"} and len(attrs) != len(values):
            self.ambiguous = True
        if tag == "a" and values.get("href"):
            hint = [values.get("aria-label") or "", values.get("title") or ""]
            self._anchor = (values["href"], hint)
        elif tag == "iframe" and values.get("src"):
            self.links.append((values["src"], values.get("title") or ""))

    def handle_data(self, data: str) -> None:
        if self._anchor is not None:
            self._anchor[1].append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "a" and self._anchor is not None:
            self.links.append((self._anchor[0], " ".join(self._anchor[1])))
            self._anchor = None


def _official_host(start: str, target: str) -> bool:
    origin = (urlsplit(start).hostname or "").removeprefix("www.")
    target_host = urlsplit(target).hostname or ""
    return target_host in {origin, "www." + origin, "careers." + origin,
                           "jobs." + origin, "talent." + origin}


@dataclass(frozen=True)
class IdentityResult:
    disposition: str
    reason: str
    identity: BoardIdentity | None = None


def _response_fingerprint(url: str, response: HTTPResponse) -> str:
    headers = {str(k).lower(): str(v) for k, v in response.headers.items()}
    # Bind the request identity, relevant public response metadata, and exact
    # bytes. Cookies and unrelated response headers are not retained.
    digest = sha256()
    digest.update(json.dumps([url, response.status, headers.get("content-type", ""),
                              headers.get("location", ""), headers.get("x-amzn-waf-action", "")],
                             separators=(",", ":")).encode())
    digest.update(b"\0")
    digest.update(response.body)
    return digest.hexdigest()


def investigate_route(
    source: RouteSource,
    official: OfficialSource,
    read: Callable[[str, float], HTTPResponse],
    identities: Iterable[BoardIdentity],
    *,
    limits: InvestigationLimits = InvestigationLimits(),
    clock: Callable[[], float] = time.monotonic,
    identity_resolver: Callable[[RouteSource, str, float], IdentityResult] | None = None,
) -> InvestigationResult:
    """Discover candidate links without guessing tenant or contacting board hosts.

    This function only follows explicit official career navigation/redirects
    in the injected reader. Board observations are separate frozen inputs.
    Unknown branches, ambiguous boards, denials, superseded evidence and
    unproved empty inventories stay diagnostic; no wrapper assignment occurs.
    """
    count = 0
    observations: list[ObservationDigest] = []

    def result(disposition: str, reason: str, proposal: RouteProposal | None = None) -> InvestigationResult:
        return InvestigationResult(disposition, reason, count, proposal, tuple(observations))

    if official.source != source:
        return result("SUPERSEDED", "Official source evidence belongs to a different original revision.")
    if source.configured_source and urlsplit(source.configured_source).query:
        return result("EVIDENCE_GAP", "Configured source has explicit query parameters; scope cannot be expanded automatically.")

    # Bound iterable consumption as well as fetched pages. Board identity
    # bundles are supplied by the coordinator, not returned from page HTML.
    evidence: dict[str, list[BoardIdentity]] = {}
    for i, item in enumerate(identities):
        if i >= 50:
            return result("EVIDENCE_GAP", "Board evidence exceeds the bounded investigation input.")
        if type(item) is not BoardIdentity:
            return result("EVIDENCE_GAP", "Invalid board evidence input.")
        evidence.setdefault(item.route_url, []).append(item)

    deadline = clock() + limits.max_seconds
    queue = deque([(official.official_start, 0, ())])
    queued = {official.official_start}
    visited: set[str] = set()
    candidates: dict[str, LinkEvidence] = {}
    incomplete = False
    while queue:
        if count >= limits.max_pages or clock() >= deadline:
            return result("BUDGET_EXHAUSTED", "Official discovery budget exhausted before all eligible observations.")
        page, redirects, navigation = queue.popleft()
        visited.add(page)
        remaining = deadline - clock()
        if remaining <= 0:
            return result("BUDGET_EXHAUSTED", "Official discovery deadline expired.")
        count += 1
        try:
            response = read(page, remaining)
        except FetchError as exc:
            if exc.status == "blocked":
                return result("HOLD_ACCESS", "Official careers access denied or human verification required.")
            return result("EVIDENCE_GAP", "Official careers observation could not be read.")
        except (OSError, TimeoutError):
            return result("EVIDENCE_GAP", "Official careers observation could not be read.")
        expired = clock() >= deadline
        if (not isinstance(response, HTTPResponse) or type(response.body) is not bytes
                or type(response.status) is not int or not 100 <= response.status <= 599
                or not isinstance(response.headers, Mapping)):
            return result("EVIDENCE_GAP", "Invalid official careers observation.")
        denied = response.status in {401, 403, 429} or _challenge(response, expect_html=True)
        if denied:
            if not expired and len(response.body) <= limits.max_bytes:
                observations.append(ObservationDigest(page, _response_fingerprint(page, response)))
            return result("HOLD_ACCESS", "Official careers access denied, rate-limited or human verification required.")
        if expired:
            return result("BUDGET_EXHAUSTED", "Official discovery deadline expired during read.")
        if len(response.body) > limits.max_bytes:
            return result("BUDGET_EXHAUSTED", "Official careers page exceeded byte limit.")
        fingerprint = _response_fingerprint(page, response)
        observations.append(ObservationDigest(page, fingerprint))
        headers = {str(k).lower(): str(v) for k, v in response.headers.items()}
        if response.status in _REDIRECTS:
            location = headers.get("location")
            if not location:
                return result("EVIDENCE_GAP", "Official redirect has no explicit destination.")
            links = [(location, "careers redirect")]
            next_redirects = redirects + 1
            if next_redirects > limits.max_redirects:
                return result("BUDGET_EXHAUSTED", "Official careers redirect budget exhausted.")
        elif 200 <= response.status < 300:
            content_type = headers.get("content-type", "").split(";", 1)[0].strip().lower()
            if content_type and content_type not in {"text/html", "application/xhtml+xml"}:
                return result("EVIDENCE_GAP", "Official careers response was not HTML.")
            parser = _CareerLinks()
            try:
                parser.feed(response.body.decode("utf-8", "strict"))
                parser.close()
            except (UnicodeDecodeError, ValueError):
                return result("EVIDENCE_GAP", "Official careers HTML could not be read.")
            if parser.ambiguous:
                return result("EVIDENCE_GAP", "Official careers HTML contains ambiguous link attributes.")
            links = parser.links
            if parser.has_base:
                # A base tag can change a relative link's target. Never
                # reinterpret such a link as first-party authority.
                relative = [(raw, hint) for raw, hint in links
                            if not raw.startswith("https://")]
                if any(_CTA.search(raw.replace("-", " ").replace("_", " ") + " " + hint)
                       for raw, hint in relative):
                    return result("EVIDENCE_GAP", "Relative careers links depend on an unverified HTML base URL.")
                links = [(raw, hint) for raw, hint in links if (raw, hint) not in relative]
            next_redirects = 0
        else:
            return result("EVIDENCE_GAP", "Official careers response was unavailable.")

        for raw, hint in links:
            try:
                target = _public_url(urljoin(page, raw))
            except (ValueError, TypeError):
                continue
            if supported_route_identity(target) is not None:
                candidates.setdefault(target, LinkEvidence(page, fingerprint, target, navigation))
                continue
            # Only explicit navigational career CTA links on the verified
            # employer host or its dedicated career subdomain are traversed.
            p = urlsplit(target)
            relevant = bool(_CTA.search(p.path.replace("-", " ").replace("_", " ") + " " + hint))
            if not relevant:
                continue
            if not _official_host(official.official_start, target):
                incomplete = True
                continue
            if target == page and response.status in _REDIRECTS:
                return result("EVIDENCE_GAP", "Official careers redirect loop.")
            if target in visited and response.status in _REDIRECTS:
                return result("EVIDENCE_GAP", "Official careers redirect loop or ambiguous path.")
            if target not in queued:
                if len(queued) >= limits.max_pages:
                    return result("BUDGET_EXHAUSTED", "Official careers navigation exceeds the page budget.")
                queue.append((target, next_redirects,
                              navigation + (NavigationHop(page, fingerprint, target),)))
                queued.add(target)

    if len(candidates) > 1:
        return result("EVIDENCE_GAP", "Multiple exact board routes require independent scope selection.")
    if incomplete or not candidates:
        return result("EVIDENCE_GAP", "Official links do not establish a unique supported route; investigate missing scope evidence.")
    route, link = next(iter(candidates.items()))
    matches = evidence.get(route, [])
    if not matches and identity_resolver is not None:
        remaining = deadline - clock()
        if remaining <= 0:
            return result("BUDGET_EXHAUSTED", "Discovery deadline expired before board evidence resolution.")
        resolved = identity_resolver(source, route, remaining)
        if type(resolved) is IdentityResult and resolved.identity is None and resolved.disposition == "HOLD_ACCESS":
            return result("HOLD_ACCESS", resolved.reason)
        if clock() >= deadline:
            return result("BUDGET_EXHAUSTED", "Discovery deadline expired during board evidence resolution.")
        if (type(resolved) is not IdentityResult or resolved.identity is None
                or resolved.disposition != "IDENTITY_OBSERVED"):
            if type(resolved) is IdentityResult and resolved.identity is None and resolved.disposition in {
                    "HOLD_SCOPE", "HOLD_ACCESS", "HOLD_ZERO", "EVIDENCE_GAP"}:
                return result(resolved.disposition, resolved.reason)
            return result("EVIDENCE_GAP", "Invalid independent board identity resolution.")
        if type(resolved.identity) is not BoardIdentity or resolved.identity.route_url != route:
            return result("EVIDENCE_GAP", "Resolved board identity does not bind the exact route.")
        matches = [resolved.identity]
    if not matches:
        return result("EVIDENCE_GAP", "No independent board employer/tenant/partition evidence.")
    if len(matches) != 1:
        return result("EVIDENCE_GAP", "Multiple board identity observations require reconciliation.")
    board = matches[0]
    if board.source != source:
        return result("SUPERSEDED", "Board identity evidence belongs to a different original revision.")
    if supported_route_identity(route) != (board.provider, board.tenant) or not _scope_matches(source, board):
        return result("HOLD_SCOPE", "Board employer, tenant, partition or geography differs from verified source scope.")
    if board.listing_state == "blocked":
        return result("HOLD_ACCESS", "Board observation denied access or requires human verification.")
    if board.listing_state == "unproved_zero":
        return result("HOLD_ZERO", "Empty board lacks independent terminal-zero proof.")
    if board.listing_state == "adapter_defect":
        return result("ADAPTER_REVIEW", "Verified board scope but an existing adapter defect requires isolated reproduction.")
    if board.listing_state not in {"positive", "verified_zero"}:
        return result("EVIDENCE_GAP", "Verified board scope lacks positive or independently verified zero listing evidence.")

    proposal = RouteProposal(source, official, board, link)
    return result("PROPOSE_ROUTE", "Exact official link and independently observed board scope agree; qualification required.", proposal)


# The capture adapter is intentionally offline, not an alternate network path.
# A trusted collector may use the existing public-only discovery transport in
# an admitted environment. It must bind the resulting frozen response digest
# to the actual request and retain its provenance outside this pure module.
_CAPTURE_HEADERS = {"content-type", "location", "x-amzn-waf-action"}


@dataclass(frozen=True)
class FrozenPublicResponse:
    """One immutable public response projection, keyed by exact request URL."""
    url: str
    status: int
    body: bytes = field(repr=False)
    headers: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        _public_url(self.url)
        if (type(self.status) is not int or not 100 <= self.status <= 599
                or type(self.body) is not bytes or len(self.body) > 2 * 1024 * 1024
                or type(self.headers) is not tuple or len(self.headers) > len(_CAPTURE_HEADERS)):
            raise ValueError("Invalid bounded public response capture.")
        keys = set()
        for item in self.headers:
            if (type(item) is not tuple or len(item) != 2 or item[0] not in _CAPTURE_HEADERS
                    or item[0] in keys or type(item[1]) is not str or len(item[1]) > 4096
                    or any(ord(c) < 32 or ord(c) == 127 for c in item[1])):
                raise ValueError("Invalid public response metadata capture.")
            keys.add(item[0])

    @classmethod
    def from_response(cls, url: str, response: HTTPResponse) -> FrozenPublicResponse:
        """Freeze a collector's observation; this alone does not prove origin."""
        if not isinstance(response, HTTPResponse):
            raise ValueError("Expected public HTTP response.")
        selected = [(str(k).lower(), v) for k, v in response.headers.items()
                    if str(k).lower() in _CAPTURE_HEADERS]
        return cls(url, response.status, response.body, tuple(sorted(selected)))

    def as_response(self) -> HTTPResponse:
        return HTTPResponse(self.status, self.body, dict(self.headers))

    @property
    def digest(self) -> str:
        return _response_fingerprint(self.url, self.as_response())


class CaptureReader:
    """Replay only captures admitted by an external collector manifest.

    The manifest must come from the trusted collector, not an untrusted
    investigation request. Equality here proves exact replay of that admitted
    observation, not external authenticity or live freshness. Neither this
    reader nor its consumers access the network or construct missing captures.
    """
    def __init__(self, captures: Mapping[str, FrozenPublicResponse], manifest: Mapping[str, str]):
        if len(captures) > 50 or len(manifest) > 50:
            raise ValueError("Capture bundle exceeds the bounded input.")
        self._captures = dict(captures)
        self._manifest = dict(manifest)

    def capture(self, url: str, remaining: float) -> FrozenPublicResponse:
        if remaining <= 0:
            raise FetchError("partial", "Capture deadline expired.")
        item = self._captures.get(url)
        expected = self._manifest.get(url)
        if (type(item) is not FrozenPublicResponse or item.url != url
                or type(expected) is not str or not _SHA256.fullmatch(expected)
                or item.digest != expected):
            raise FetchError("partial", "Public observation is missing or its admitted digest differs.")
        return item

    def __call__(self, url: str, remaining: float) -> HTTPResponse:
        return self.capture(url, remaining).as_response()


def _strict_json(data):
    def unique_object(pairs):
        obj = {}
        for key, value in pairs:
            if key in obj:
                raise ValueError("Ambiguous JSON member.")
            obj[key] = value
        return obj
    def no_nonfinite(_):
        raise ValueError("Invalid JSON scalar.")
    return json.loads(data, object_pairs_hook=unique_object, parse_constant=no_nonfinite)


class _Organizations(HTMLParser):
    """Read only top-level public Organization JSON-LD, not scripts/code."""
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.objects: list[dict] = []
        self._active: list[str] | None = None
        self._invalid = False
        self._any_organization = False
        self._ambiguous_structured = False
        self.site_nodes: list[tuple[str, dict]] = []

    def handle_starttag(self, tag, attrs):
        if tag != "script":
            return
        types = [value for key, value in attrs if key == "type"]
        if any(isinstance(value, str) and value.split(";", 1)[0].strip().casefold() == "application/ld+json"
               for value in types):
            if len(types) != 1 or self._active is not None:
                self._invalid = True
            self._active = []

    def handle_data(self, data):
        if self._active is not None:
            self._active.append(data)

    def handle_endtag(self, tag):
        if tag == "script" and self._active is not None:
            try:
                obj = _strict_json("".join(self._active))
            except (ValueError, RecursionError):
                self._invalid = True
                self._active = None
                return
            self._active = None
            # The alternate HTML proof is allowed only when Organization
            # evidence is truly absent, not when it is nested, non-primary
            # or uses a full schema IRI/subtype the old parser cannot bind.
            # Closed reviewed set: explicitly non-employer website/page,
            # media, navigation and search-action metadata demonstrated in
            # retained captures. Unknown Schema.org subtypes (including
            # organizational subtypes not named *Organization) and custom
            # contexts/aliases are ambiguous, never evidence of absence.
            reviewed_non_employer = {
                "WebPage", "ReadAction", "BreadcrumbList", "ListItem", "WebSite",
                "SearchAction", "EntryPoint", "PropertyValueSpecification", "VideoObject",
            }
            pending = [(obj, False, True)]
            examined = 0
            while pending:
                value, schema_context, root = pending.pop()
                examined += 1
                if examined > 100_000:
                    self._invalid = True
                    break
                if isinstance(value, list):
                    if root and any(not isinstance(v, (dict, list)) for v in value):
                        self._ambiguous_structured = True
                    pending.extend((v, schema_context, root) for v in value if isinstance(v, (dict, list)))
                    continue
                if not isinstance(value, dict):
                    if root:
                        self._ambiguous_structured = True
                    continue
                if "@context" in value:
                    context = value["@context"]
                    if type(context) is str and context in {
                            "https://schema.org", "https://schema.org/",
                            "http://schema.org", "http://schema.org/"}:
                        schema_context = True
                    else:
                        self._ambiguous_structured = True
                        schema_context = False
                if "@type" in value:
                    kinds = value["@type"]
                    kinds = kinds if isinstance(kinds, list) else [kinds]
                    if not kinds:
                        self._ambiguous_structured = True
                    for kind in kinds:
                        if not isinstance(kind, str):
                            self._ambiguous_structured = True
                            continue
                        local = re.split(r"[/#:]", kind)[-1].casefold()
                        if (local.endswith(("organization", "corporation"))
                                or local == "localbusiness"):
                            self._any_organization = True
                        # Full Schema.org IRIs are unambiguous; a bare
                        # term requires the inherited canonical context.
                        recognized = (
                            (schema_context and kind in reviewed_non_employer)
                            or any(kind == prefix + term
                                   for prefix in ("https://schema.org/", "http://schema.org/")
                                   for term in reviewed_non_employer)
                        )
                        if not recognized:
                            self._ambiguous_structured = True
                        else:
                            # Website identity and primary WebPage identity
                            # are relevant structured site declarations,
                            # even though neither type denotes Organization.
                            # Nested WebPage/metadata names can refer to
                            # other pages, jobs or navigation and are not
                            # direct employer identity statements.
                            canonical_kind = kind.rsplit("/", 1)[-1]
                            if canonical_kind == "WebSite" or (canonical_kind == "WebPage" and root):
                                self.site_nodes.append((canonical_kind, value))
                else:
                    # Untyped objects are permitted only as graph wrappers
                    # or exact ID references. Any untyped entity payload may
                    # carry employer identity through unreviewed vocabulary.
                    graph_wrapper = (
                        isinstance(value.get("@graph"), list)
                        and not set(value) - {"@context", "@graph", "@id"}
                    )
                    id_reference = set(value) == {"@id"} and isinstance(value["@id"], str)
                    if not graph_wrapper and not id_reference:
                        self._ambiguous_structured = True
                if any(key in value for key in ("hiringOrganization", "parentOrganization", "subOrganization")):
                    self._any_organization = True
                pending.extend((v, schema_context, key == "@graph") for key, v in value.items()
                               if key != "@context" and isinstance(v, (dict, list)))
            nodes = obj if isinstance(obj, list) else [obj]
            for node in nodes:
                if not isinstance(node, dict):
                    continue
                candidates = [node]
                if isinstance(node.get("@graph"), list):
                    candidates += node["@graph"]
                for candidate in candidates:
                    if not isinstance(candidate, dict):
                        continue
                    kinds = candidate.get("@type")
                    kinds = kinds if isinstance(kinds, list) else [kinds]
                    if "Organization" in kinds or "Corporation" in kinds:
                        self.objects.append(candidate)


def _normalized_brand(value: str) -> str:
    """Only case/HTML whitespace normalization; no fuzzy names or aliases."""
    return " ".join(value.split()).casefold()


class _FirstPartyBranding(HTMLParser):
    """Structural branding from the exact authoritative configured HTML page.

    Head title/meta/canonical and semantic body footer are distinct signals.
    Job descriptions, arbitrary body text, scripts, hidden template text and
    search results are not employer identity evidence.
    """
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.head_depth = 0
        self.head_count = 0
        self.titles: list[str] = []
        self._title: list[str] | None = None
        self.site_names: list[str] = []
        self.application_names: list[str] = []
        self.canonicals: list[str] = []
        self.og_urls: list[str] = []
        self.footers: list[str] = []
        self._footer: list[str] | None = None
        self._footer_depth = 0
        self._hidden: list[str] = []
        self.ambiguous = False

    def handle_starttag(self, tag, attrs):
        if tag in {"script", "style", "template", "noscript", "svg"}:
            self._hidden.append(tag)
            return
        if self._hidden:
            return
        values = dict(attrs)
        if tag == "head":
            self.head_count += 1
            self.head_depth += 1
        if self.head_depth and tag in {"meta", "link", "title"} and len(attrs) != len(values):
            self.ambiguous = True
        if self.head_depth and tag == "title":
            if self._title is not None:
                self.ambiguous = True
            self._title = []
        elif self.head_depth and tag == "meta":
            key = (values.get("property") or values.get("name") or "").casefold()
            if values.get("property") and values.get("name") and values["property"].casefold() != values["name"].casefold():
                if any(v.casefold() in {"og:site_name", "application-name", "og:url"}
                       for v in (values["property"], values["name"])):
                    self.ambiguous = True
            target = {"og:site_name": self.site_names,
                      "application-name": self.application_names,
                      "og:url": self.og_urls}.get(key)
            if target is not None:
                target.append(values.get("content") or "")
        elif self.head_depth and tag == "link" and "canonical" in (values.get("rel") or "").casefold().split():
            self.canonicals.append(values.get("href") or "")
        elif not self.head_depth and tag == "footer":
            if not self._footer_depth:
                self._footer = []
            self._footer_depth += 1

    def handle_data(self, data):
        if self._hidden:
            return
        if self._title is not None:
            self._title.append(data)
        if self._footer is not None:
            self._footer.append(data)

    def handle_endtag(self, tag):
        if self._hidden:
            if tag == self._hidden[-1]:
                self._hidden.pop()
            return
        if tag == "title" and self._title is not None:
            self.titles.append(" ".join(self._title))
            self._title = None
        if tag == "head" and self.head_depth:
            if self._title is not None:
                self.ambiguous = True
                self._title = None
            self.head_depth -= 1
        if tag == "footer" and self._footer_depth:
            self._footer_depth -= 1
            if not self._footer_depth and self._footer is not None:
                self.footers.append(" ".join(self._footer))
                self._footer = None


_GENERIC_CAREER_SEGMENTS = frozenset({
    "career", "careers", "job", "jobs", "career search", "job search",
    "search careers", "search jobs", "find jobs", "all jobs", "view all jobs",
    "career opportunities", "job opportunities", "opportunities",
    "open positions", "open jobs", "job openings", "current openings",
    "view open positions", "explore careers", "explore opportunities",
    "join our team", "work with us", "current vacancies", "vacancies",
})


def _exact_branded_careers_title(title: str, company: str) -> bool:
    # A company substring in a job title, parent/subsidiary label or
    # similarly named employer is not exact. Recognize only explicit title
    # segments or a finite set of branded careers title grammars.
    name = _normalized_brand(company)
    segments = [_normalized_brand(part) for part in re.split(r"\s*\|\s*|\s+[-–—:]\s+", title)]
    exact_templates = {
        f"{name} careers", f"{name} jobs", f"{name} career opportunities",
        f"{name} job opportunities", f"{name} job openings",
        f"careers at {name}", f"jobs at {name}", f"career opportunities at {name}",
        f"job opportunities at {name}", f"work at {name}",
    }
    generic_career_segments = _GENERIC_CAREER_SEGMENTS
    named = {name, f"join {name}"} | exact_templates
    # Every non-employer segment must itself be a finite generic career
    # label. "Other Employer Careers" is not generically a career label.
    if any(part not in named and part not in generic_career_segments for part in segments):
        return False
    if any(part in exact_templates for part in segments):
        return True
    return (any(part in {name, f"join {name}"} for part in segments)
            and any(part in generic_career_segments for part in segments))


def _same_canonical_page(start: str, declared: str) -> bool:
    try:
        first, second = urlsplit(_public_url(start)), urlsplit(_public_url(declared))
        return (
            first.hostname.removeprefix("www.") == second.hostname.removeprefix("www.")
            and not first.path.endswith("//") and not second.path.endswith("//")
            and first.path.removesuffix("/") == second.path.removesuffix("/")
            and first.query == second.query
        )
    except (ValueError, TypeError, AttributeError):
        return False


def _site_url_compatible(start: str, declared: str, kind: str) -> bool:
    if _same_canonical_page(start, declared):
        return True
    if kind != "WebSite":
        return False
    # A WebSite normally declares its origin root rather than the current
    # page. Allow only that exact first-party root, not a different page,
    # sibling host, explicit scope filter or multiple-slash variant.
    try:
        first, site = urlsplit(_public_url(start)), urlsplit(_public_url(declared))
        return (first.hostname.removeprefix("www.") == site.hostname.removeprefix("www.")
                and site.path in {"", "/"} and not site.query)
    except (ValueError, TypeError, AttributeError):
        return False


def _structured_site_conflict(
    source: RouteSource, start: str, nodes: Iterable[tuple[str, dict]],
) -> bool:
    """Fail closed on conflicting recognized direct structured site claims.

    A generic exact career label is neutral, not a second employer claim.
    Site/page names that are explicitly another employer or an unresolved
    named scope cannot be outweighed by matching fallback HTML branding.
    This check is limited to canonical WebSite and direct primary WebPage
    objects, not arbitrary nested job/media/navigation titles.
    """
    expected = _normalized_brand(source.company)
    for kind, node in nodes:
        if kind not in {"WebSite", "WebPage"}:
            continue
        if "name" in node:
            name = node["name"]
            if (type(name) is not str or not name.strip() or len(name) > 512
                    or (_normalized_brand(name) not in {expected} | _GENERIC_CAREER_SEGMENTS
                        and not _exact_branded_careers_title(name, source.company))):
                return True
        if "url" in node:
            url = node["url"]
            if type(url) is not str or not _site_url_compatible(start, url, kind):
                return True
    return False


def _copyright_evidence(footers: Iterable[str], company: str) -> tuple[bool, bool]:
    """Return exact legal corroboration and explicit conflicting declaration.

    Require a semantic footer's complete copyright owner plus the fixed
    rights-reservation terminator. A bare occurrence or partial brand prefix
    does not count. A standard legal suffix can be compatible with exact
    site branding, but never acts as independent exact legal corroboration.
    """
    name = _normalized_brand(company)
    marker = r"(?:\bcopyright\s*(?:©\s*)?|©\s*)"
    rights = re.compile(marker + r"(?:\d{4}(?:\s*[-–]\s*\d{4})?\s+)?"
                        + r"(?P<owner>.{1,512}?)\s*[.]?\s*all rights reserved\b")
    legal_suffix = re.compile(re.escape(name) + r"\s*,?\s+"
                              r"(?:incorporated|inc\.?|llc\.?|ltd\.?|limited|"
                              r"corporation|corp\.?|gmbh|plc)")
    exact = False
    conflict = False
    for footer in footers:
        text = _normalized_brand(footer)
        parsed = list(rights.finditer(text))
        # A distinct unparsed copyright marker (for example, another owner
        # without an "all rights reserved" terminator) cannot be ignored in
        # favor of matching site-name metadata. Hold the ambiguity.
        if any(not any(match.start() <= item.start() < match.end() for match in parsed)
               for item in re.finditer(marker, text)):
            conflict = True
        for match in parsed:
            owner = match.group("owner").strip()
            # A punctuation terminator may be part of a configured legal
            # name. Do not remove punctuation inside a company name.
            if owner == name or (not name.endswith(".") and owner == name + "."):
                exact = True
            elif legal_suffix.fullmatch(owner):
                pass
            else:
                conflict = True
    return exact, conflict


def _derive_absent_org_branding(source: RouteSource, start: str, html: str) -> tuple[str, str]:
    """Corroborate an absent JSON-LD organization using structural branding.

    This branch cannot rescue malformed, ambiguous or contradictory
    Organization evidence. Exact authoritative configured URL is still the
    source anchor. An exact first-party careers link and independent board
    employer/tenant proof remain mandatory downstream.
    """
    parser = _FirstPartyBranding()
    try:
        parser.feed(html)
        parser.close()
    except (ValueError, RecursionError):
        return "EVIDENCE_GAP", "Structural first-party branding could not be read."
    if (parser.ambiguous or parser.head_count != 1 or parser.head_depth
            or parser._title is not None or parser._footer is not None
            or len(parser.titles) != 1 or len(parser.canonicals) != 1):
        return "EVIDENCE_GAP", "First-party branding title or canonical page is missing or ambiguous."
    if not _exact_branded_careers_title(parser.titles[0], source.company):
        return "EVIDENCE_GAP", "No exact branded careers title corroborates the configured employer."
    if not _same_canonical_page(start, parser.canonicals[0]) or any(
        not _same_canonical_page(start, value) for value in parser.og_urls
    ):
        return "HOLD_SCOPE", "Structural canonical page metadata disagrees with the authoritative configured source."

    name = _normalized_brand(source.company)
    # Explicit competing site/application identities are not ignored even
    # if another signal would otherwise match.
    identities = parser.site_names + parser.application_names
    if any(_normalized_brand(value) != name for value in identities):
        return "HOLD_SCOPE", "Structural site identity disagrees with the exact configured employer."
    # A platform application name alone is not sufficient proof; use the
    # explicit site-name declaration or exact legal footer.
    site_match = bool(parser.site_names)
    legal_match, legal_conflict = _copyright_evidence(parser.footers, source.company)
    if legal_conflict:
        return "HOLD_SCOPE", "Structural footer legal declaration disagrees with the exact configured employer."
    if not site_match and not legal_match:
        return "EVIDENCE_GAP", "No independent exact structural site or legal corroboration."
    return "OFFICIAL_OBSERVED", "Exact branded careers title, canonical page and independent structural employer corroboration agree."


@dataclass(frozen=True)
class OfficialIdentityResult:
    disposition: str
    reason: str
    official: OfficialSource | None = None


def derive_official_source(source: RouteSource, reader: CaptureReader, remaining: float, *,
                           max_bytes: int = 2 * 1024 * 1024) -> OfficialIdentityResult:
    """Establish a first-party binding when the configured site publishes it.

    Exact current company authority supplies the configured URL and company.
    A matching first-party Organization declaration on that exact admitted
    response independently corroborates the source. A missing/conflicting
    declaration, redirects, guessed website or slug never proves ownership.
    """
    try:
        start = _public_url(source.configured_source)
        capture = reader.capture(start, remaining)
    except FetchError as exc:
        if exc.status == "blocked":
            return OfficialIdentityResult("HOLD_ACCESS", "Official careers observation requires access review.")
        return OfficialIdentityResult("EVIDENCE_GAP", "No admitted configured public careers observation.")
    except ValueError:
        return OfficialIdentityResult("EVIDENCE_GAP", "No admitted configured public careers observation.")
    response = capture.as_response()
    if response.status in {401, 403, 429} or _challenge(response, expect_html=True):
        return OfficialIdentityResult("HOLD_ACCESS", "Official careers observation requires access review.")
    if len(capture.body) > max_bytes:
        return OfficialIdentityResult("BUDGET_EXHAUSTED", "Official identity response exceeds the configured byte bound.")
    headers = dict(capture.headers)
    if not 200 <= response.status < 300 or headers.get("content-type", "text/html").split(";", 1)[0].strip().lower() not in {"text/html", "application/xhtml+xml"}:
        return OfficialIdentityResult("EVIDENCE_GAP", "Configured careers website has no admitted successful HTML observation.")
    parser = _Organizations()
    try:
        html = response.body.decode("utf-8", "strict")
        parser.feed(html)
        parser.close()
    except (ValueError, UnicodeDecodeError, RecursionError):
        return OfficialIdentityResult("EVIDENCE_GAP", "Official organization metadata could not be read.")
    if parser._invalid or parser._active is not None or len(parser.objects) > 1:
        return OfficialIdentityResult("EVIDENCE_GAP", "Configured careers page has malformed or ambiguous organization metadata.")
    if not parser.objects:
        if parser._any_organization or parser._ambiguous_structured:
            return OfficialIdentityResult("EVIDENCE_GAP", "Non-primary or ambiguous structured evidence prevents absent-organization fallback.")
        if _structured_site_conflict(source, start, parser.site_nodes):
            return OfficialIdentityResult("HOLD_SCOPE", "Direct structured site identity disagrees with the configured employer or page.")
        disposition, reason = _derive_absent_org_branding(source, start, html)
        if disposition != "OFFICIAL_OBSERVED":
            return OfficialIdentityResult(disposition, reason)
        return OfficialIdentityResult(disposition, reason,
                                      OfficialSource(source, start, "sha256:" + capture.digest))
    organization = parser.objects[0]
    try:
        declared_url = _public_url(organization.get("url"))
        declared_host = urlsplit(declared_url).hostname.removeprefix("www.")
        official_host = urlsplit(start).hostname.removeprefix("www.")
    except (ValueError, TypeError, AttributeError):
        return OfficialIdentityResult("EVIDENCE_GAP", "Organization declaration does not identify its public website.")
    if organization.get("name") != source.company or declared_host != official_host:
        return OfficialIdentityResult("HOLD_SCOPE", "Organization metadata disagrees with exact configured employer or website.")
    return OfficialIdentityResult("OFFICIAL_OBSERVED", "Configured employer and admitted first-party organization metadata agree.",
                                  OfficialSource(source, start, "sha256:" + capture.digest))


def _board_metadata_endpoint(route_url: str) -> str | None:
    """Pin metadata reads to the exact reviewed public normal-adapter route."""
    route_key = supported_route_identity(route_url)
    if route_key is None:
        return None
    provider, tenant = route_key
    if provider == "Greenhouse":
        return tenant + "/jobs?content=true"
    if provider == "SmartRecruiters":
        b = board_link(route_url)
        return f"https://api.smartrecruiters.com/v1/companies/{b.slug}/postings?limit=100&offset=0"
    if provider == "Breezy HR":
        return tenant + "/json"
    return None


def resolve_captured_board_identity(
    source: RouteSource, route_url: str, reader: CaptureReader, remaining: float, *,
    max_bytes: int = 2 * 1024 * 1024,
) -> IdentityResult:
    """Derive independently observed board proof for reviewed capture schemas.

    Greenhouse's all-jobs response may carry per-job company_name;
    SmartRecruiters carries company.name and identifier; Breezy's public
    all-postings feed carries company.name and friendly_id. These are actual
    metadata fields demonstrated in retained provider fixtures, never names
    inferred from URLs, job titles or caller-stamped Inventory rows. Require
    positive bounded unique membership and exact consistent employer scope.
    Full-detail/independent reread qualification remains separate.
    """
    route_key = supported_route_identity(route_url)
    endpoint = _board_metadata_endpoint(route_url)
    if route_key is None or endpoint is None:
        return IdentityResult("EVIDENCE_GAP", "No reviewed independent employer metadata capture schema for this route.")
    provider, tenant = route_key
    try:
        capture = reader.capture(endpoint, remaining)
    except FetchError as exc:
        if exc.status == "blocked":
            return IdentityResult("HOLD_ACCESS", "Board metadata observation requires access review.")
        return IdentityResult("EVIDENCE_GAP", "No admitted public board metadata response.")
    except ValueError:
        return IdentityResult("EVIDENCE_GAP", "No admitted public board metadata response.")
    response = capture.as_response()
    if response.status in {401, 403, 429} or _challenge(response):
        return IdentityResult("HOLD_ACCESS", "Board metadata observation requires access review.")
    if len(capture.body) > max_bytes:
        return IdentityResult("EVIDENCE_GAP", "Board metadata response exceeds the configured byte bound.")
    if not 200 <= response.status < 300:
        return IdentityResult("EVIDENCE_GAP", "Board metadata response was unavailable.")
    expected_type = dict(capture.headers).get("content-type", "application/json").split(";", 1)[0].strip().lower()
    if expected_type not in {"application/json", "text/json"}:
        return IdentityResult("EVIDENCE_GAP", "Board metadata response was not JSON.")
    try:
        data = _strict_json(response.body)
        if provider == "SmartRecruiters":
            total, offset, limit, entries = data["totalFound"], data["offset"], data["limit"], data["content"]
            expected_tenant = board_link(route_url).slug
            if type(offset) is not int or offset != 0 or type(limit) is not int or limit != 100:
                raise ValueError("Unsupported bounded listing page.")
            row_limit = 100
        elif provider == "Greenhouse":
            entries, total = data["jobs"], data["meta"]["total"]
            expected_tenant = None  # Exact tenant in admitted scoped endpoint.
            row_limit = 500
        else:
            # Existing Breezy normal adapter treats /json as the complete
            # public all-postings feed. There is no advertised total field.
            # This is positive scope evidence; M3 must still qualify coverage.
            entries = data
            total = len(entries) if type(entries) is list else None
            expected_tenant = board_link(route_url).slug
            row_limit = 500
    except (ValueError, TypeError, KeyError, RecursionError):
        return IdentityResult("EVIDENCE_GAP", "Unrecognized public board metadata schema.")
    if type(total) is int and total == 0 and entries == []:
        # An empty feed does not corroborate employer metadata at all.
        return IdentityResult("HOLD_ZERO", "Empty board lacks independent employer ownership and zero proof.")
    if (type(total) is not int or not 1 <= total <= row_limit
            or type(entries) is not list or len(entries) != total):
        return IdentityResult("EVIDENCE_GAP", "Board employer metadata requires a bounded, reconciled all-postings observation.")
    observed = set()
    keys = set()
    for entry in entries:
        try:
            if provider == "SmartRecruiters":
                company = entry["company"]
                name, identifier, job_id = company["name"], company["identifier"], entry["id"]
            elif provider == "Greenhouse":
                name, identifier, job_id = entry["company_name"], None, entry["id"]
                # The existing Greenhouse public ID is an integer in captured
                # fixtures. Canonicalize integer/string representations once.
                if type(job_id) is int and job_id > 0:
                    job_id = str(job_id)
                if type(job_id) is not str or not re.fullmatch(r"[1-9][0-9]{0,30}", job_id):
                    raise ValueError("Invalid Greenhouse posting identity.")
            else:
                company = entry["company"]
                name, identifier, job_id = company["name"], company["friendly_id"], entry["id"]
                # A Breezy feed job's route must remain on its own board.
                posting = _public_url(entry["url"])
                expected_host = urlsplit(tenant).hostname
                p = urlsplit(posting)
                if (p.hostname != expected_host or p.query or p.fragment
                        or not re.fullmatch(r"/p/" + re.escape(job_id) + r"-.+", p.path)):
                    return IdentityResult("HOLD_SCOPE", "Breezy posting escaped its observed tenant board.")
            _nonempty(name, "observed public employer")
            _nonempty(job_id, "observed public posting identity")
            if identifier is not None:
                _nonempty(identifier, "observed public tenant")
        except (KeyError, TypeError, ValueError):
            return IdentityResult("EVIDENCE_GAP", "Board posting is missing independently observed employer or posting identity.")
        if job_id in keys:
            return IdentityResult("EVIDENCE_GAP", "Board employer metadata has duplicate posting identities.")
        keys.add(job_id)
        observed.add((name, identifier))
    if (observed != {(source.company, expected_tenant)}
            or source.partition != _FULL_PARTITION or source.geography != _ALL_GEOGRAPHY):
        return IdentityResult("HOLD_SCOPE", "Board company identity, tenant or requested partition differs.")
    name, _ = next(iter(observed))
    ref = "sha256:" + capture.digest
    identity = BoardIdentity(source, route_url, provider, tenant, name,
                             _FULL_PARTITION, _ALL_GEOGRAPHY, ref, "positive", ref)
    return IdentityResult("IDENTITY_OBSERVED", "Exact employer and tenant metadata observed in admitted public listing capture.", identity)


def investigate_captured_route(
    source: RouteSource, reader: CaptureReader, *, limits: InvestigationLimits = InvestigationLimits(),
    clock: Callable[[], float] = time.monotonic,
) -> InvestigationResult:
    """Run a fully evidence-derived offline route investigation where supported.

    No hand-authored OfficialSource or BoardIdentity is required. Missing
    capture, unsupported provider evidence, or an ambiguous declaration fails
    closed; no request to a model or live source is performed.
    """
    started = clock()
    ownership = derive_official_source(source, reader, limits.max_seconds, max_bytes=limits.max_bytes)
    if ownership.official is None:
        return InvestigationResult(ownership.disposition, ownership.reason, 0)
    remaining = limits.max_seconds - (clock() - started)
    if remaining <= 0:
        return InvestigationResult("BUDGET_EXHAUSTED", "Capture ownership proof consumed the discovery budget.", 0)
    bounded = InvestigationLimits(limits.max_pages, remaining, limits.max_bytes, limits.max_redirects)
    return investigate_route(
        source, ownership.official, reader, [], limits=bounded, clock=clock,
        identity_resolver=lambda src, route, timeout: resolve_captured_board_identity(
            src, route, reader, timeout, max_bytes=limits.max_bytes),
    )


@dataclass(frozen=True)
class HostCaptureLimits:
    """Overall capture limits (including the separately scoped metadata read)."""
    max_requests: int = 6
    max_total_bytes: int = 8 * 1024 * 1024
    max_response_bytes: int = 2 * 1024 * 1024
    max_seconds: float = 20.0
    min_interval: float = 0.4

    def __post_init__(self) -> None:
        if (type(self.max_requests) is not int or not 1 <= self.max_requests <= 21
                or type(self.max_total_bytes) is not int or not 1 <= self.max_total_bytes <= 20 * 1024 * 1024
                or type(self.max_response_bytes) is not int or not 1 <= self.max_response_bytes <= 2 * 1024 * 1024
                or type(self.max_seconds) not in (float, int) or not math.isfinite(self.max_seconds)
                or not 0 < self.max_seconds <= 120
                or type(self.min_interval) not in (float, int) or not math.isfinite(self.min_interval)
                or not 0.4 <= self.min_interval <= 10):
            raise ValueError("Invalid public capture limits.")


@dataclass(frozen=True)
class HostCaptureReceipt:
    request_url: str
    response_sha256: str
    observed_at: str
    status: int
    body_bytes: int


@dataclass(frozen=True)
class HostCaptureBundle:
    """Private evidence to retain locally under existing evidence custody.

    Captures are excluded from repr and not published to a job, workbook,
    dashboard or learning store. The coordinator may persist the receipts
    and exact private captures under its existing authorized private custody.
    Fixture transport results are explicitly distinct from actual host reads.
    """
    source_revision: str
    collector_mode: str
    result: InvestigationResult
    request_count: int
    body_bytes: int
    elapsed_seconds: float
    receipts: tuple[HostCaptureReceipt, ...]
    captures: tuple[FrozenPublicResponse, ...] = field(repr=False)

    def reader(self) -> CaptureReader:
        return CaptureReader(
            {item.url: item for item in self.captures},
            {item.request_url: item.response_sha256 for item in self.receipts},
        )


def _capture_worker_main() -> None:
    """Private bounded GET worker; only called by the authorized route collector.

    No credentials, cookies, automatic redirects, browser challenge handling,
    arbitrary methods or proxy fallback. Existing CareersTransport performs
    public DNS/IP and TLS hostname/certificate validation.
    """
    try:
        request = _strict_json(sys.stdin.buffer.read(16385))
        if type(request) is not dict or set(request) != {"url", "timeout", "max_bytes"}:
            raise ValueError
        url = _public_url(request["url"])
        timeout = request["timeout"]
        max_bytes = request["max_bytes"]
        if (type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= 120
                or type(max_bytes) is not int or not 1 <= max_bytes <= 2 * 1024 * 1024):
            raise ValueError
        transport = CareersTransport(timeout=min(15.0, timeout), max_bytes=max_bytes,
                                     accept="text/html,application/xhtml+xml,application/json",
                                     deny_before_body=True)
        frozen = FrozenPublicResponse.from_response(url, transport.get(url))
        if len(frozen.body) > max_bytes:
            raise ValueError
        reply = {
            "status": frozen.status,
            "headers": list(frozen.headers),
            "body": base64.b64encode(frozen.body).decode("ascii"),
        }
    except FetchError as exc:
        # No exception strings, raw network diagnostics or response body in
        # error replies. Access-denied outcome is never retried here.
        reply = {"error": exc.status if exc.status in {"blocked", "failed", "partial", "unsupported"} else "failed"}
    except (ValueError, TypeError, KeyError, OSError, RecursionError):
        reply = {"error": "failed"}
    sys.stdout.write(json.dumps(reply, separators=(",", ":")))


def _bounded_careers_get(url: str, timeout: float, max_bytes: int) -> HTTPResponse:
    """Use one private subprocess so DNS and per-address timeouts share a deadline.

    A timed-out worker is killed/waited by subprocess.run; no abandoned
    background request or retry. Parent also checks its overall monotonic
    deadline before and after the worker.
    """
    _public_url(url)
    if timeout <= 0:
        raise FetchError("failed", "Public capture deadline expired.")
    try:
        child = subprocess.run(
            [sys.executable, "-c",
             "from job_search_helper.company_repair_routing import _capture_worker_main; _capture_worker_main()"],
            # Send the private request through stdin, not arguments or shell.
            input=json.dumps({"url": url, "timeout": timeout, "max_bytes": max_bytes}).encode(),
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=timeout,
            cwd=str(Path(__file__).resolve().parents[1]), check=False,
        )
    except (subprocess.TimeoutExpired, OSError):
        raise FetchError("failed", "Bounded public capture worker could not finish.") from None
    if child.returncode != 0 or len(child.stdout) > 4 * 1024 * 1024:
        raise FetchError("failed", "Invalid bounded public capture response.")
    try:
        reply = _strict_json(child.stdout)
        if type(reply) is not dict:
            raise ValueError
        if set(reply) == {"error"}:
            status = reply["error"] if reply["error"] in {"blocked", "failed", "partial", "unsupported"} else "failed"
            raise FetchError(status, "Bounded public read did not complete.")
        if set(reply) != {"status", "headers", "body"}:
            raise ValueError
        body = base64.b64decode(reply["body"], validate=True)
        if len(body) > max_bytes:
            raise ValueError
        return FrozenPublicResponse(url, reply["status"], body,
                                    tuple(tuple(pair) for pair in reply["headers"])).as_response()
    except (ValueError, TypeError, KeyError, RecursionError):
        raise FetchError("failed", "Invalid bounded public capture response.") from None


class _RouteCaptureCollector:
    """Only the exact approved root, its observed career links, and one
    independently resolved linked-board metadata endpoint can be requested.

    Private class; callers should use collect_route_public_evidence, which
    admits employer ownership before opening further navigation.
    """
    def __init__(
        self, source: RouteSource, limits: HostCaptureLimits,
        request: Callable[[str, float, int], HTTPResponse],
        clock: Callable[[], float], sleep: Callable[[float], None],
    ):
        self.source = source
        self.limits = limits
        self.request = request
        self.clock = clock
        self.sleep = sleep
        self.started = clock()
        self.deadline = self.started + limits.max_seconds
        self.last_request: float | None = None
        self.total_bytes = 0
        self.requests = 0
        self.exhausted = False
        self.access_hold = False
        self.captures: dict[str, FrozenPublicResponse] = {}
        self.receipts: list[HostCaptureReceipt] = []
        self.official_bound = False
        self.allowed_official = {source.configured_source}
        self.linked_boards: set[str] = set()
        self.allowed_board_endpoint: str | None = None

    def _allowed(self, url: str) -> bool:
        if url == self.source.configured_source:
            return True
        if self.official_bound and url in self.allowed_official:
            return True
        return self.official_bound and url == self.allowed_board_endpoint

    def capture(self, url: str, remaining: float) -> FrozenPublicResponse:
        try:
            _public_url(url)
        except ValueError:
            raise FetchError("unsupported", "Public capture request has an invalid URL.") from None
        if not self._allowed(url):
            raise FetchError("unsupported", "Public capture request is outside admitted route traversal.")
        if self.access_hold:
            raise FetchError("blocked", "Public capture is held after access denial.")
        if url in self.captures:
            return self.captures[url]
        timeout = min(remaining, self.deadline - self.clock())
        if self.last_request is not None:
            wait = max(0.0, self.limits.min_interval - (self.clock() - self.last_request))
            if wait >= timeout:
                self.exhausted = True
                raise FetchError("failed", "Public capture request pacing would exceed deadline.")
            if wait:
                self.sleep(wait)
        timeout = min(remaining, self.deadline - self.clock())
        max_bytes = min(self.limits.max_response_bytes, self.limits.max_total_bytes - self.total_bytes)
        if timeout <= 0 or max_bytes <= 0 or self.requests >= self.limits.max_requests:
            self.exhausted = True
            raise FetchError("failed", "Public capture budget exhausted.")
        self.last_request = self.clock()
        self.requests += 1
        try:
            response = self.request(url, timeout, max_bytes)
        except FetchError as exc:
            if exc.status == "blocked":
                self.access_hold = True
            if self.clock() >= self.deadline:
                self.exhausted = True
            raise
        is_official = url in self.allowed_official
        # Classify a demonstrable denial before overlapping time or byte
        # limits. Do not retain an out-of-budget response body.
        if (isinstance(response, HTTPResponse) and type(response.status) is int
                and type(response.body) is bytes and isinstance(response.headers, Mapping)
                and (response.status in {401, 403, 429} or _challenge(response, expect_html=is_official))):
            self.access_hold = True
        if self.clock() >= self.deadline or self.clock() - self.last_request >= timeout:
            self.exhausted = True
            if self.access_hold:
                raise FetchError("blocked", "Public capture requires access review.")
            raise FetchError("failed", "Public capture deadline expired during read.")
        try:
            capture = FrozenPublicResponse.from_response(url, response)
        except (ValueError, TypeError, AttributeError):
            if self.access_hold:
                raise FetchError("blocked", "Public capture requires access review.") from None
            raise FetchError("failed", "Public capture response is invalid.") from None
        if len(capture.body) > max_bytes:
            self.exhausted = True
            if self.access_hold:
                raise FetchError("blocked", "Public capture requires access review.")
            raise FetchError("failed", "Public capture byte budget exhausted.")
        self.captures[url] = capture
        self.total_bytes += len(capture.body)
        self.receipts.append(HostCaptureReceipt(
            url, capture.digest, datetime.now(timezone.utc).isoformat(timespec="microseconds"),
            capture.status, len(capture.body),
        ))
        if not self.access_hold and self.official_bound and is_official:
            self._observe_links(capture)
        return capture

    def __call__(self, url: str, remaining: float) -> HTTPResponse:
        return self.capture(url, remaining).as_response()

    def bind_official(self, official: OfficialSource) -> None:
        capture = self.captures.get(self.source.configured_source)
        if (official.source != self.source or capture is None
                or official.official_start != self.source.configured_source
                or official.evidence_ref != "sha256:" + capture.digest or self.access_hold):
            raise ValueError("Unproved official ownership cannot authorize navigation.")
        self.official_bound = True
        self._observe_links(capture)

    def _observe_links(self, capture: FrozenPublicResponse) -> None:
        headers = dict(capture.headers)
        if capture.status in _REDIRECTS:
            links = [(headers.get("location", ""), "careers redirect")]
        elif 200 <= capture.status < 300:
            parser = _CareerLinks()
            try:
                if headers.get("content-type", "text/html").split(";", 1)[0].strip().lower() not in {
                        "text/html", "application/xhtml+xml"}:
                    return
                parser.feed(capture.body.decode("utf-8", "strict"))
                parser.close()
            except (ValueError, UnicodeDecodeError):
                return
            if parser.ambiguous:
                return
            links = parser.links
            if parser.has_base:
                # The investigator holds relative career links in this case.
                links = [(raw, hint) for raw, hint in links if raw.startswith("https://")]
        else:
            return
        for raw, hint in links:
            try:
                target = _public_url(urljoin(capture.url, raw))
            except (ValueError, TypeError):
                continue
            if supported_route_identity(target) is not None:
                self.linked_boards.add(target)
                continue
            p = urlsplit(target)
            if (_official_host(self.source.configured_source, target)
                    and _CTA.search(p.path.replace("-", " ").replace("_", " ") + " " + hint)):
                self.allowed_official.add(target)

    def resolve(self, source: RouteSource, route: str, remaining: float) -> IdentityResult:
        if self.access_hold:
            return IdentityResult("HOLD_ACCESS", "Public capture is held after access denial.")
        if (source != self.source or not self.official_bound
                or self.linked_boards != {route}):
            return IdentityResult("EVIDENCE_GAP", "Board capture is outside uniquely admitted route evidence.")
        endpoint = _board_metadata_endpoint(route)
        if endpoint is None:
            return IdentityResult("EVIDENCE_GAP", "No reviewed independent employer metadata capture schema for this route.")
        if self.allowed_board_endpoint not in (None, endpoint):
            return IdentityResult("EVIDENCE_GAP", "A different board metadata endpoint was already admitted.")
        self.allowed_board_endpoint = endpoint
        return resolve_captured_board_identity(source, route, self, remaining)

    def bundle(self, result: InvestigationResult, fixture: bool) -> HostCaptureBundle:
        if self.access_hold and result.disposition != "HOLD_ACCESS":
            result = InvestigationResult("HOLD_ACCESS", "Public capture requires access review.",
                                         result.pages_read, observations=result.observations)
        elif result.disposition != "HOLD_ACCESS" and result.proposal is None and self.exhausted:
            result = InvestigationResult("BUDGET_EXHAUSTED", "Public capture budget exhausted.",
                                         result.pages_read, observations=result.observations)
        return HostCaptureBundle(
            self.source.source_revision, "fixture" if fixture else "host-careers-transport-read-only-v1",
            result, self.requests, self.total_bytes, max(0.0, self.clock() - self.started),
            tuple(self.receipts), tuple(self.captures.values()),
        )


def collect_route_public_evidence(
    source: RouteSource, *, current_source: RouteSource,
    limits: HostCaptureLimits = HostCaptureLimits(),
    investigation_limits: InvestigationLimits = InvestigationLimits(),
    fixture_request: Callable[[str, float, int], HTTPResponse] | None = None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> HostCaptureBundle:
    """Collect private public-route evidence for one exact current company.

    Explicit host-operation entry point; caller must have current canonical
    source/eligibility and approved read-only public collection authority.
    A supplied fixture_request exercises the identical allowlist and budgets
    without network access and can never be labeled live by this result.

    The initial configured company URL must itself establish exact structured
    employer ownership. Changed facts, filtered source inputs, denied access,
    missing identity, unsupported proof schemas and competing routes hold.
    No writes, applications, browser fallback, inference or release admission.
    """
    if type(current_source) is not RouteSource or current_source != source:
        return HostCaptureBundle(source.source_revision, "fixture" if fixture_request is not None else "host-careers-transport-read-only-v1",
            InvestigationResult("SUPERSEDED", "Configured source facts changed before capture.", 0),
            0, 0, 0.0, (), ())
    try:
        initial = _public_url(source.configured_source)
        if urlsplit(initial).query:
            raise ValueError
    except ValueError:
        return HostCaptureBundle(source.source_revision, "fixture" if fixture_request is not None else "host-careers-transport-read-only-v1",
            InvestigationResult("EVIDENCE_GAP", "Exact unfiltered current public employer source required.", 0),
            0, 0, 0.0, (), ())
    effective = HostCaptureLimits(
        limits.max_requests, limits.max_total_bytes,
        min(limits.max_response_bytes, investigation_limits.max_bytes),
        min(limits.max_seconds, investigation_limits.max_seconds), limits.min_interval,
    )
    request = _bounded_careers_get if fixture_request is None else fixture_request
    collector = _RouteCaptureCollector(source, effective, request, clock, sleep)
    first_budget = effective.max_seconds
    ownership = derive_official_source(source, collector, first_budget, max_bytes=effective.max_response_bytes)
    if ownership.official is None:
        return collector.bundle(InvestigationResult(ownership.disposition, ownership.reason, 0), fixture_request is not None)
    collector.bind_official(ownership.official)
    remaining = min(collector.deadline - clock(), first_budget - (clock() - collector.started))
    if remaining <= 0:
        collector.exhausted = True
        return collector.bundle(InvestigationResult("BUDGET_EXHAUSTED", "Capture ownership proof consumed time budget.", 0),
                                fixture_request is not None)
    bounded = InvestigationLimits(
        min(investigation_limits.max_pages, limits.max_requests),
        remaining,
        min(investigation_limits.max_bytes, limits.max_response_bytes),
        investigation_limits.max_redirects,
    )
    result = investigate_route(source, ownership.official, collector, [], limits=bounded, clock=clock,
                               identity_resolver=collector.resolve)
    return collector.bundle(result, fixture_request is not None)
