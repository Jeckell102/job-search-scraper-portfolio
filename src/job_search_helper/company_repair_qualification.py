"""Independent, read-only qualification for a proposed single-company repair.

The candidate dispatcher is not a source of expectations. A QA owner freezes
listing identities, scope, terminal-page evidence and expected detail digests
before running the candidate; a separate reader records the actual public
source page evidence for each dispatch. This module does not fetch, install,
write jobs, close jobs, or publish. Qualification is evidence for a later
native release gate, not permission to reconcile absence or mutate production.
"""
from __future__ import annotations

from copy import deepcopy
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
import hashlib
import json
import re
from typing import Callable

from .ats import Inventory
from .company_events import canonical_company_fact, source_revision
from .repository import RepositoryError
from .core import canonicalize_url, excluded_title, plain_text

SCHEMA = 'company-repair-qualification-v1'
_SHA = re.compile(r'[0-9a-f]{64}')
_END_CODES = frozenset({'explicit_total', 'empty_tail', 'no_next_link'})
_MAX_POSTINGS = 50_000
_MAX_PAGES = 1_000


def _digest(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                    separators=(',', ':')).encode()).hexdigest()


def detail_digest(description: str) -> str:
    """Compare independently captured full text, not a minimum length or count."""
    return hashlib.sha256(plain_text(description).encode()).hexdigest()


def _nonempty(value):
    return isinstance(value, str) and bool(value.strip()) and value == value.strip()


def _url(value):
    try:
        return isinstance(value, str) and canonicalize_url(value)
    except (ValueError, TypeError):
        return ''


@dataclass(frozen=True)
class QualificationScope:
    case_id: str
    company_id: str
    company_name: str
    ats_source: str
    configured_url: str
    source_revision: str
    runtime_release: str
    candidate_sha256: str
    returned_ats: str
    returned_source_url: str
    employer_scope: str

    def __post_init__(self):
        if (not all(_nonempty(getattr(self, name)) for name in (
                'case_id', 'company_id', 'company_name', 'runtime_release',
                'returned_ats', 'employer_scope'))
                or not isinstance(self.ats_source, str)
                or not _url(self.configured_url) or not _url(self.returned_source_url)
                or not all(isinstance(value, str) and _SHA.fullmatch(value)
                           for value in (self.source_revision, self.candidate_sha256))):
            raise ValueError('Invalid qualification scope')
        if source_revision(self.original_company()) != self.source_revision:
            raise ValueError('Original company input does not match its native source revision')

    def original_company(self):
        return {'Company ID': self.company_id, 'Company': self.company_name,
                'Company Status': 'Active', 'Official Careers URL': self.configured_url,
                'ATS / Source': self.ats_source}

    @property
    def dispatch_input(self):
        return self.ats_source, self.configured_url, self.company_id, self.company_name


@dataclass(frozen=True)
class ExpectedPosting:
    posting_id: str
    canonical_url: str
    employer_scope: str
    title: str
    description_sha256: str
    is_listed: bool = True
    deterministic_title_exclusion: bool = False

    def __post_init__(self):
        if (not all(_nonempty(value) for value in (self.posting_id, self.employer_scope, self.title))
                or not _url(self.canonical_url) or _url(self.canonical_url) != self.canonical_url
                or type(self.is_listed) is not bool
                or type(self.deterministic_title_exclusion) is not bool
                or not isinstance(self.description_sha256, str)
                or (not _SHA.fullmatch(self.description_sha256)
                    and not (self.deterministic_title_exclusion and self.description_sha256 == ''))
                or (self.deterministic_title_exclusion and not excluded_title(self.title))):
            raise ValueError('Invalid independent posting expectation')
        if self.description_sha256 == detail_digest(''):
            raise ValueError('An empty description is not full-detail proof')


@dataclass(frozen=True)
class ExpectedInventory:
    scope: QualificationScope
    evidence_ref: str
    postings: tuple[ExpectedPosting, ...]
    page_sizes: tuple[int, ...]
    end_code: str
    advertised_total: int | None
    verified_zero: str | None = None

    def __post_init__(self):
        if (not isinstance(self.scope, QualificationScope) or type(self.postings) is not tuple
                or any(not isinstance(posting, ExpectedPosting) for posting in self.postings)):
            raise ValueError('Malformed independent inventory expectation')
        ids = [posting.posting_id for posting in self.postings]
        if (not _nonempty(self.evidence_ref)
                or type(self.page_sizes) is not tuple or not 0 < len(self.page_sizes) <= _MAX_PAGES
                or len(ids) > _MAX_POSTINGS or len(set(ids)) != len(ids)
                or len({p.canonical_url for p in self.postings}) != len(ids)
                or any(p.employer_scope != self.scope.employer_scope for p in self.postings)
                or not isinstance(self.end_code, str) or self.end_code not in _END_CODES
                or any(type(size) is not int or size < 0 for size in self.page_sizes)
                or any(size == 0 for size in self.page_sizes[:-1])
                or sum(self.page_sizes) != len(ids)
                or (self.advertised_total is not None and (type(self.advertised_total) is not int
                    or self.advertised_total != len(ids)))
                or (self.end_code == 'explicit_total' and self.advertised_total is None)
                or (self.end_code == 'empty_tail' and self.page_sizes[-1] != 0)
                or (bool(ids) and self.verified_zero is not None)
                or (not ids and (self.advertised_total != 0 or not _recognized_zero(self.scope, self.verified_zero)))):
            raise ValueError('Invalid or incomplete independent inventory expectation')


@dataclass(frozen=True)
class ListingPage:
    cursor: str
    next_cursor: str | None
    # independent page observation binds each raw identity to the actual scope
    members: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class ScanEvidence:
    scope: QualificationScope
    evidence_ref: str
    pages: tuple[ListingPage, ...]
    end_code: str | None
    advertised_total: int | None
    verified_zero: str | None = None
    # When a provider performs an internal reread, include the actual reread
    # pages too. The trusted verifier must not omit contradictory acquisitions.
    reread_pages: tuple[ListingPage, ...] | None = None
    reread_advertised_total: int | None = None

    def __post_init__(self):
        if (not isinstance(self.scope, QualificationScope) or not _nonempty(self.evidence_ref)
                or type(self.pages) is not tuple
                or self.end_code is not None and not isinstance(self.end_code, str)
                or self.verified_zero is not None and not isinstance(self.verified_zero, str)
                or self.reread_pages is not None and type(self.reread_pages) is not tuple):
            raise ValueError('Malformed independent scan observation')


@dataclass(frozen=True)
class ScanObservation:
    inventory: Inventory
    evidence: ScanEvidence

    def __post_init__(self):
        if not isinstance(self.inventory, Inventory) or not isinstance(self.evidence, ScanEvidence):
            raise ValueError('Malformed scan result')


@dataclass(frozen=True)
class EvidenceAuthority:
    """Verified immutable evidence artifacts returned by the trusted QA reader.

    Capture receipts include their independent acquisition identity (not merely
    a hash of listing bytes, which may legitimately be identical on reread).
    The verifier resolves and checks these artifacts before returning this
    statement. A caller-constructed object alone is not admission authority.
    """
    scope_sha256: str
    expectation_artifact_sha256: str
    first_capture_receipt_sha256: str
    second_capture_receipt_sha256: str
    candidate_sha256: str
    runtime_release: str

    def __post_init__(self):
        digests = (self.scope_sha256, self.expectation_artifact_sha256,
                   self.first_capture_receipt_sha256, self.second_capture_receipt_sha256,
                   self.candidate_sha256)
        if (not all(isinstance(value, str) and _SHA.fullmatch(value) for value in digests)
                or len(set(digests[1:4])) != 3 or not _nonempty(self.runtime_release)):
            raise ValueError('Invalid independent evidence authority')

    def matches(self, scope):
        return (self.scope_sha256 == _digest(asdict(scope))
                and self.candidate_sha256 == scope.candidate_sha256
                and self.runtime_release == scope.runtime_release)


@dataclass(frozen=True)
class QualificationResult:
    schema: str
    state: str
    case_id: str
    scope_sha256: str
    expectation_sha256: str
    observation_sha256s: tuple[str, ...]
    reasons: tuple[str, ...]
    retained_positive_ids: tuple[str, ...]
    qualified_receipt_sha256: str | None
    provenance_verified: bool = False
    evidence_authority_sha256: str | None = None
    evidence_authority: EvidenceAuthority | None = None

    @property
    def qualified(self):
        return self.state in {'FIXTURE_QUALIFIED', 'SOURCE_QUALIFIED'}


def _recognized_zero(scope, code):
    if code == 'greenhouse_explicit_total_zero':
        return scope.returned_ats.casefold() == 'greenhouse'
    if code == 'samtec_jobvite_explicit_zero':
        return (scope.company_id == 'COMP-63162' and scope.returned_ats.casefold() == 'jobvite'
                and scope.configured_url.rstrip('/') == 'https://jobs.jobvite.com/samtec/search')
    return False


def _check_pages(expected, observed):
    errors = set()
    members = []
    if type(observed.pages) is not tuple or not 0 < len(observed.pages) <= _MAX_PAGES:
        return {'PAGE_EVIDENCE_MISSING'}, set()
    if len(observed.pages) != len(expected.page_sizes):
        errors.add('PAGE_COUNT_MISMATCH')
    cursors = set()
    for index, page in enumerate(observed.pages):
        if not isinstance(page, ListingPage) or type(page.members) is not tuple:
            errors.add('PAGE_EVIDENCE_MALFORMED')
            continue
        if not _nonempty(page.cursor) or page.cursor in cursors:
            errors.add('REPEATED_OR_INVALID_CURSOR')
        else:
            cursors.add(page.cursor)
        last = index == len(observed.pages) - 1
        following = None if last else getattr(observed.pages[index + 1], 'cursor', None)
        if page.next_cursor != following or (not last and not _nonempty(page.next_cursor)):
            errors.add('PAGINATION_CHAIN_INCOMPLETE')
        if index >= len(expected.page_sizes) or len(page.members) != expected.page_sizes[index] or (
                not last and not page.members):
            errors.add('PAGE_SIZE_MISMATCH')
        for member in page.members:
            if (type(member) is not tuple or len(member) != 2
                    or not all(_nonempty(value) for value in member)):
                errors.add('PAGE_MEMBER_MALFORMED')
                continue
            ident, partition = member
            if partition != expected.scope.employer_scope:
                errors.add('WRONG_EMPLOYER_PARTITION')
            members.append(ident)
            if len(members) > _MAX_POSTINGS:
                return errors | {'LISTING_LIMIT_EXCEEDED'}, set()
    if len(members) != len(set(members)):
        errors.add('DUPLICATE_LISTING_IDENTITY')
    if (observed.end_code != expected.end_code or observed.end_code not in _END_CODES):
        errors.add('UNPROVED_LISTING_END')
    if (observed.advertised_total != expected.advertised_total or
            (observed.advertised_total is not None and
             (type(observed.advertised_total) is not int or len(members) != observed.advertised_total))):
        errors.add('ADVERTISED_TOTAL_MISMATCH')
    if set(members) != {p.posting_id for p in expected.postings}:
        errors.add('LISTING_IDENTITY_SET_MISMATCH')
    return errors, set(members)


def _inspect(scope, expected, observation):
    inv, evidence = observation.inventory, observation.evidence
    errors, page_ids = _check_pages(expected, evidence)
    if evidence.reread_pages is not None:
        reread_errors, reread_ids = _check_pages(expected, replace(
            evidence, pages=evidence.reread_pages, advertised_total=evidence.reread_advertised_total,
            reread_pages=None, reread_advertised_total=None))
        errors |= reread_errors
        if reread_errors or page_ids != reread_ids:
            errors.add('INTRA_ACQUISITION_LISTING_DRIFT')
    elif evidence.reread_advertised_total is not None:
        errors.add('INTRA_ACQUISITION_LISTING_DRIFT')
    if evidence.scope != scope:
        errors.add('OBSERVATION_SCOPE_MISMATCH')
    if not _nonempty(evidence.evidence_ref):
        errors.add('OBSERVATION_REFERENCE_MISSING')
    if (inv.status != 'complete' or inv.browser_pending_urls != [] or inv.browser_discovery_incomplete is not False
            or inv.outcome_failure is not None):
        errors.add('INVENTORY_INCOMPLETE')
    if inv.ats != scope.returned_ats or _url(inv.source_url) != _url(scope.returned_source_url):
        errors.add('RETURNED_SOURCE_SCOPE_MISMATCH')
    if (inv.verified_zero != expected.verified_zero or evidence.verified_zero != expected.verified_zero):
        errors.add('VERIFIED_ZERO_MISMATCH')
    expectations = {p.posting_id: p for p in expected.postings}
    rows, invalid_ids, observations, missing_full_detail = set(), set(), [], set()
    if type(inv.jobs) is not list or len(inv.jobs) > _MAX_POSTINGS:
        return errors | {'INVALID_INVENTORY_ROWS'}, set(), set(), _digest({'state': 'invalid_rows'})
    # Positive retention requires a correctly scoped row AND independently
    # observed member evidence for this identity. A failed qualify never owns
    # the stored positives; caller must preserve the preexisting positive set.
    scoped_members = {member[0] for page in evidence.pages if isinstance(page, ListingPage)
                      and type(page.members) is tuple for member in page.members
                      if type(member) is tuple and len(member) == 2
                      and _nonempty(member[0]) and member[1] == scope.employer_scope} if type(evidence.pages) is tuple else set()
    for row in inv.jobs:
        if not isinstance(row, dict) or not _nonempty(row.get('posting_id')):
            errors.add('INVALID_POSTING_IDENTITY')
            continue
        ident = row['posting_id']
        if ident in rows:
            errors.add('DUPLICATE_POSTING_IDENTITY')
            invalid_ids.add(ident)
        rows.add(ident)
        p = expectations.get(ident)
        if p is None or ident not in page_ids:
            errors.add('UNEXPECTED_POSTING_IDENTITY')
            invalid_ids.add(ident)
            continue
        if (row.get('company_id') != scope.company_id or row.get('company') != scope.company_name
                or row.get('ats') != scope.returned_ats or ident not in scoped_members
                or _url(row.get('url')) != p.canonical_url):
            errors.add('POSTING_EMPLOYER_OR_SOURCE_MISMATCH')
            invalid_ids.add(ident)
        title = row.get('title')
        description = row.get('description')
        candidate_hash = detail_digest(description) if isinstance(description, str) else ''
        if (not isinstance(title, str) or plain_text(title) != plain_text(p.title)
                or row.get('is_listed') is not p.is_listed):
            errors.add('POSTING_METADATA_MISMATCH')
            invalid_ids.add(ident)
        if p.deterministic_title_exclusion and not p.description_sha256:
            # This is an explicitly independently expected native exclusion,
            # not a way to make missing details from an otherwise eligible job pass.
            full_detail = isinstance(title, str) and excluded_title(title)
            missing_full_detail.add(ident)
        else:
            full_detail = bool(isinstance(description, str) and plain_text(description)
                               and candidate_hash == p.description_sha256)
        if not full_detail:
            errors.add('FULL_DETAIL_PROOF_MISMATCH')
            invalid_ids.add(ident)
        observations.append((ident, _url(row.get('url')) or '', candidate_hash))
    if rows != set(expectations):
        errors.add('DETAIL_IDENTITY_SET_MISMATCH')
    unreliable_pages = {'PAGE_EVIDENCE_MISSING', 'PAGE_EVIDENCE_MALFORMED',
                        'REPEATED_OR_INVALID_CURSOR', 'PAGINATION_CHAIN_INCOMPLETE',
                        'PAGE_MEMBER_MALFORMED', 'DUPLICATE_LISTING_IDENTITY',
                        'WRONG_EMPLOYER_PARTITION', 'LISTING_LIMIT_EXCEEDED',
                        'INTRA_ACQUISITION_LISTING_DRIFT'}
    trustworthy = (rows - invalid_ids - missing_full_detail
                   if evidence.scope == scope and _nonempty(evidence.evidence_ref)
                   and inv.ats == scope.returned_ats and _url(inv.source_url) == _url(scope.returned_source_url)
                   and not (errors & unreliable_pages) else set())
    # No raw posting detail is embedded in receipts. Sort to be order neutral.
    fingerprint = _digest({'scope': asdict(scope), 'evidence': asdict(evidence),
                           'returned_status': inv.status, 'observations': sorted(observations),
                           'errors': sorted(errors)})
    return errors, rows, trustworthy, fingerprint


def qualify_inventory(scope: QualificationScope, expected: ExpectedInventory,
                      first: ScanObservation, second: ScanObservation, *,
                      current_source_revision: str, preserved_positive_ids=()) -> QualificationResult:
    """Compare a frozen expectation and two observations; fixture comparator only.

    Distinct labels alone cannot authenticate independent evidence or the loaded
    artifact. Use qualify_normal_dispatch with a trusted verifier for source qualification.
    """
    errors = set()
    if (not isinstance(scope, QualificationScope) or not isinstance(expected, ExpectedInventory)
            or not isinstance(first, ScanObservation) or not isinstance(second, ScanObservation)
            or isinstance(preserved_positive_ids, (str, bytes))):
        raise ValueError('Malformed qualification input')
    preserved = set(preserved_positive_ids)
    if not all(_nonempty(i) for i in preserved):
        raise ValueError('Invalid preserved positive identity')
    if expected.scope != scope:
        errors.add('EXPECTATION_SCOPE_MISMATCH')
    if current_source_revision != scope.source_revision:
        errors.add('SOURCE_REVISION_CHANGED')
    evidence_refs = (expected.evidence_ref, first.evidence.evidence_ref, second.evidence.evidence_ref)
    if len(set(evidence_refs)) != 3:
        errors.add('INDEPENDENT_OBSERVATIONS_REQUIRED')
    first_errors, first_ids, first_positive, first_hash = _inspect(scope, expected, first)
    second_errors, second_ids, second_positive, second_hash = _inspect(scope, expected, second)
    errors |= first_errors | second_errors
    if first_ids != second_ids:
        errors.add('REREAD_IDENTITY_DRIFT')
    if not preserved <= first_ids & second_ids:
        errors.add('PREVIOUS_POSITIVE_MISSING')
    # Always return the preexisting positives and newly evidenced same-scope
    # positives. This list is evidence only; no writer is called.
    fresh_positives = first_positive | second_positive
    if current_source_revision != scope.source_revision or expected.scope != scope:
        fresh_positives = set()
    retained = tuple(sorted(preserved | fresh_positives))
    fields = {'schema': SCHEMA, 'case_id': scope.case_id,
              'scope_sha256': _digest(asdict(scope)), 'expectation_sha256': _digest(asdict(expected)),
              'observation_sha256s': (first_hash, second_hash), 'retained_positive_ids': retained}
    receipt = None if errors else _digest({**fields, 'level': 'fixture'})
    return QualificationResult(**fields, state='HELD' if errors else 'FIXTURE_QUALIFIED',
                               reasons=tuple(sorted(errors)), qualified_receipt_sha256=receipt)


def qualification_scope_digest(scope: QualificationScope) -> str:
    """Canonical fingerprint shared with the independent rollout reader."""
    return _digest(asdict(scope))


def source_qualification_receipt_matches(scope: QualificationScope, result: QualificationResult) -> bool:
    """Recompute receipt integrity before any later gate interprets it.

    This is structural consistency, not a signature or authorization: the
    host-owned independent reader must separately resolve and verify the
    actual evidence/artifact contents identified by the authority digests.
    """
    if (not isinstance(scope, QualificationScope) or not isinstance(result, QualificationResult)
            or result.schema != SCHEMA or result.state != 'SOURCE_QUALIFIED'
            or result.provenance_verified is not True or result.reasons != ()
            or result.case_id != scope.case_id or result.scope_sha256 != qualification_scope_digest(scope)
            or not isinstance(result.evidence_authority, EvidenceAuthority)
            or not result.evidence_authority.matches(scope)
            or type(result.observation_sha256s) is not tuple or len(result.observation_sha256s) != 2
            or not all(isinstance(digest, str) and _SHA.fullmatch(digest)
                       for digest in (result.expectation_sha256, *result.observation_sha256s))
            or result.observation_sha256s[0] == result.observation_sha256s[1]
            or type(result.retained_positive_ids) is not tuple
            or not all(_nonempty(ident) for ident in result.retained_positive_ids)
            or tuple(sorted(set(result.retained_positive_ids))) != result.retained_positive_ids):
        return False
    fields = {'schema': result.schema, 'case_id': result.case_id,
              'scope_sha256': result.scope_sha256, 'expectation_sha256': result.expectation_sha256,
              'observation_sha256s': result.observation_sha256s,
              'retained_positive_ids': result.retained_positive_ids}
    fixture_receipt = _digest({**fields, 'level': 'fixture'})
    authority_hash = _digest(asdict(result.evidence_authority))
    return (result.evidence_authority_sha256 == authority_hash and
            result.qualified_receipt_sha256 == _digest({'fixture_receipt': fixture_receipt,
                                                        'evidence_authority_sha256': authority_hash,
                                                        'level': 'trusted_source'}))


def current_company_matches(scope: QualificationScope, company) -> bool:
    """Check exact original dispatch input plus native current eligibility/controls.

    The caller must obtain the unique full current Company row from the trusted
    repository. A canonical source revision alone excludes the employer name
    and progress/claim controls; it cannot authorize a stale repair.
    """
    required = {'Company ID', 'Company', 'Company Status', 'ATS / Source',
                'Official Careers URL', 'Claimed By', 'Claim Token',
                'Scan State', 'Automatic Retry?'}
    if not isinstance(company, dict) or not required <= company.keys():
        return False
    if (any(not isinstance(company[k], str) for k in required)
            or (company['ATS / Source'], company['Official Careers URL'],
                company['Company ID'], company['Company']) != scope.dispatch_input
            or company['Company Status'].strip().casefold() != 'active'
            or company['Claimed By'] or company['Claim Token']
            or company['Scan State'].strip().casefold() == 'blocked / manual review'):
        return False
    try:
        return (canonical_company_fact(company)['eligible'] is True
                and source_revision(company) == scope.source_revision)
    except (RepositoryError, ValueError, TypeError):
        return False


def qualify_normal_dispatch(scope: QualificationScope, expected: ExpectedInventory, *,
                            dispatch: Callable[..., Inventory],
                            read_evidence: Callable[[int], ScanEvidence],
                            current_source_revision: Callable[[], str],
                            current_company: Callable[[], dict | None],
                            loaded_candidate_sha256: Callable[[], str],
                            loaded_runtime_release: Callable[[], str],
                            verify_evidence: Callable[[QualificationScope, ExpectedInventory,
                                                       ScanEvidence, ScanEvidence], EvidenceAuthority | None],
                            preserved_positive_ids=(),
                            retain_verified_acquisition: Callable[
                                [QualificationResult, str, Inventory], None
                            ] | None = None) -> QualificationResult:
    """Caller must inject a read-only normal dispatcher and trusted independent reader.

    The verifier must resolve actual immutable expectation/capture evidence,
    establish distinct acquisitions independent of candidate output, and bind
    them to the exact loaded candidate/release. Evidence labels or self-reported
    hashes alone do not establish authority. Return an EvidenceAuthority with
    verified artifact/receipt digests, not a success boolean. No network or
    writer is supplied.
    The current-company reader must return the unique full current company and
    controls, not a reconstructed row from scope. This is still SOURCE
    qualification; admission and operational proof are separate. An optional
    owner-provided sink can retain the exact second acquisition after proof,
    with its capture start time and verified result, for guarded delivery.
    """
    preserved_positive_ids = tuple(preserved_positive_ids)
    def matches_current():
        return (current_source_revision() == scope.source_revision
                and current_company_matches(scope, current_company()))

    def matches_runtime():
        return (loaded_candidate_sha256() == scope.candidate_sha256 and
                loaded_runtime_release() == scope.runtime_release)

    if not matches_current() or expected.scope != scope:
        raise ValueError('Stale qualification scope; dispatch not attempted')
    observations = []
    for number in (1, 2):
        if not matches_current():
            raise ValueError('Company source, identity or controls changed before independent reread')
        if not matches_runtime():
            raise ValueError('Candidate artifact mismatch or runtime changed; dispatch not attempted')
        # Freeze immediately so reusing the same mutable Inventory object on the
        # second run cannot overwrite what the first acquisition contained.
        captured_at = datetime.now(timezone.utc).isoformat()
        inventory = deepcopy(dispatch(*scope.dispatch_input))
        observations.append(ScanObservation(inventory, read_evidence(number)))
    source_after = scope.source_revision if matches_current() else None
    result = qualify_inventory(scope, expected, *observations, current_source_revision=source_after,
                               preserved_positive_ids=preserved_positive_ids)
    authority = (verify_evidence(scope, expected, observations[0].evidence, observations[1].evidence)
                 if matches_runtime() and matches_current() else None)
    provenance = (isinstance(authority, EvidenceAuthority) and authority.matches(scope)
                  and matches_current() and matches_runtime())
    if not provenance:
        return replace(result, state='HELD', reasons=tuple(sorted(set(result.reasons) | {'PROVENANCE_UNVERIFIED'})),
                       retained_positive_ids=tuple(sorted(set(preserved_positive_ids))),
                       qualified_receipt_sha256=None)
    authority_hash = _digest(asdict(authority))
    if result.qualified:
        qualified = replace(
            result, state='SOURCE_QUALIFIED', provenance_verified=True,
            evidence_authority_sha256=authority_hash, evidence_authority=authority,
            qualified_receipt_sha256=_digest({'fixture_receipt': result.qualified_receipt_sha256,
                                              'evidence_authority_sha256': authority_hash,
                                              'level': 'trusted_source'}),
        )
        if retain_verified_acquisition is not None and qualified.retained_positive_ids:
            retain_verified_acquisition(qualified, captured_at, deepcopy(observations[1].inventory))
        return qualified
    return replace(result, provenance_verified=True, evidence_authority_sha256=authority_hash,
                   evidence_authority=authority)
