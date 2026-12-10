"""Bounded evidence for a specific rejected Jobs2Web HTML listing shape."""

from hashlib import sha256
import json
import re

from .company_repair_checkpoint import SAVED_PARTIAL_REF, project_saved_partial


PAGE_CODE = "jobs2web_short_complete_listing_range"
KOMATSU_OPERATION = "komatsu-html/jobTitle-link/fixed-50-row-page/v1"
SHARED_OPERATION = "successfactors-html/jobTitle-link/fixed-25-row-page/v1"
# Exact, reviewed dispatch paths for these two parser implementations. The
# public board and employer name themselves come from the existing route map.
_ROUTES = {
    "COMP-78348": (KOMATSU_OPERATION, 50),
    "COMP-89170": (SHARED_OPERATION, 25),
    "COMP-64435": (SHARED_OPERATION, 25),
}
_SHA = re.compile(r"[a-f0-9]{64}")
_COMPANY = re.compile(r"COMP-[0-9]{4,}")
_NUMBERS = {"offset", "first", "last", "total", "distinct_count"}
_SAMPLE = _NUMBERS | {"board", "company_id", "operation", "card_aliases"}
_ENVELOPE = {"company_id", "source_revision", "checkpoint_ref", "sample"}


def _digest(value):
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return sha256(raw.encode()).hexdigest()


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def page_example(*, company_id, board, offset, first, last, total, distinct_ids, operation=KOMATSU_OPERATION):
    """Keep only the validated range and source-specific anonymized ID shape."""
    if (not isinstance(distinct_ids, (list, tuple, set, frozenset))
            or not 0 < len(distinct_ids) < 50
            or any(not isinstance(ident, str) or not re.fullmatch(r"[0-9]{3,25}", ident) for ident in distinct_ids)
            or len(set(distinct_ids)) != len(distinct_ids)):
        return None
    aliases = sorted(str(10**18 + int(_digest([board, ident])[:15], 16)) for ident in distinct_ids)
    sample = {
        "company_id": company_id, "board": board, "operation": operation,
        "offset": offset, "first": first, "last": last, "total": total,
        "distinct_count": len(distinct_ids), "card_aliases": aliases,
    }
    return sample if confirmed_page_example(sample) else None


def confirmed_page_example(sample):
    """The page's distinct canonical IDs fill its range, but the parser demands more.

    A changing total, an unvisited next page, or fewer parsed IDs than the
    published range alone cannot establish this particular defect.
    """
    if (type(sample) is not dict or set(sample) != _SAMPLE
            or not _matches(_COMPANY, sample["company_id"]) or sample["company_id"] not in _ROUTES
            or any(type(sample[key]) is not int for key in _NUMBERS)):
        return False
    from .company_sources import REPAIRS
    operation, width = _ROUTES[sample["company_id"]]
    if sample["operation"] != operation or sample["board"] != REPAIRS[sample["company_id"]]["url"]:
        return False
    aliases = sample["card_aliases"]
    if (type(aliases) is not list or not 0 < len(aliases) == sample["distinct_count"] < width
            or any(not isinstance(ident, str) or not re.fullmatch(r"[0-9]{19}", ident) for ident in aliases)
            or sorted(set(aliases)) != aliases):
        return False
    offset, first, last, total = (sample[k] for k in ("offset", "first", "last", "total"))
    return (0 <= offset < 100 * width and offset % width == 0 and 0 < first == offset + 1 <= last < total
            and total <= 1_000_000 and sample["distinct_count"] == last - first + 1
            and sample["distinct_count"] < min(width, total - offset))


def _reproduces(sample):
    """Replay this bounded structural example against its actual listing parser."""
    from .ats import FetchError, HTTPResponse
    from .komatsu import _html_page, _RangeMismatch
    from .successfactors import _listing

    header = f"Results <b>{sample['first']} – {sample['last']}</b> of <b>{sample['total']}</b>"
    links = "".join(f'<a class="jobTitle-link" href="/job/role/{ident}/">Role</a>'
                    for ident in sample["card_aliases"])

    class Page:
        def get(self, url):
            return HTTPResponse(200, (header + links).encode())

    try:
        if sample["operation"] == KOMATSU_OPERATION:
            _html_page(Page(), sample["offset"])
        else:
            _listing(Page(), sample["board"], sample["offset"], company_id=sample["company_id"])
    except FetchError as exc:
        replay = exc.sample if isinstance(exc, _RangeMismatch) else getattr(exc, "case_evidence", None)
        return (confirmed_page_example(replay)
                and all(replay[key] == sample[key] for key in _SAMPLE - {"card_aliases"}))
    return False


def verified_defect(evidence, *, company_id, source_revision, checkpoint_ref):
    """Verify a scoped artifact obtained from the native binder or trusted investigator.

    The evidence ID detects substitution after capture. Permission to supply
    an investigation artifact and current queue admission belong to the caller.
    """
    if (type(evidence) is not dict or set(evidence) != _ENVELOPE | {"evidence_id"}
            or not _matches(_COMPANY, company_id) or not _matches(_SHA, source_revision)
            or not isinstance(checkpoint_ref, str) or not checkpoint_ref.startswith(SAVED_PARTIAL_REF)
            or not _matches(_SHA, checkpoint_ref[len(SAVED_PARTIAL_REF):])
            or evidence["company_id"] != company_id or evidence["source_revision"] != source_revision
            or evidence["checkpoint_ref"] != checkpoint_ref or not confirmed_page_example(evidence["sample"])
            or evidence["sample"]["company_id"] != company_id
            or evidence["evidence_id"] != _digest({k: evidence[k] for k in _ENVELOPE})):
        return None
    return _digest([PAGE_CODE, evidence["sample"]["operation"]])


def bind_supplied_evidence(cycle, company_id, item, sample):
    """Attach a trusted, employer-specific example to an exact native occurrence."""
    if not confirmed_page_example(sample) or sample["company_id"] != company_id:
        return None
    projection, _, ref = project_saved_partial(cycle, company_id, item)
    if (projection is None or item.get("ats") != "SuccessFactors"
            or projection["source_url"] != sample["board"]):
        return None
    from .company_repair_shadow import _frozen_company
    from .company_sources import REPAIRS, repair_source
    try:
        row = _frozen_company(company_id, item, {})
    except ValueError:
        return None
    _, board, _ = repair_source(row["ATS / Source"], row["Official Careers URL"], company_id, row["Company"])
    if row["Company"] != REPAIRS[company_id]["company"] or board != sample["board"] or not _reproduces(sample):
        return None
    evidence = {"company_id": company_id, "source_revision": item["outcome_source_revision"],
                "checkpoint_ref": ref, "sample": dict(sample)}
    evidence["evidence_id"] = _digest(evidence)
    return evidence


def bind_checkpoint_evidence(cycle, company_id, item):
    """Read the direct producer's sample only after its native checkpoint verifies."""
    return bind_supplied_evidence(cycle, company_id, item, item.get("case_evidence"))
