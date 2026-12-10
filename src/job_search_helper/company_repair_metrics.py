"""Company repair pilot measurements; no runtime or production access.

Caller supplies reconciled case-level observations from the pilot ledger.
Missing observations remain visible; they are never converted to zero calls,
success, or a completed ordinary rescan.
"""
from dataclasses import dataclass
from math import isfinite
import re
from statistics import median


@dataclass(frozen=True)
class PilotCase:
    case_id: str
    status: str  # open, hold, restored, regressed
    company_id: str
    source_revision: str
    jetson_calls: int | None = None
    jetson_minutes: float | None = None
    mulelab_seconds: float | None = None
    verification_seconds: float | None = None
    elapsed_seconds: float | None = None
    human_assisted: bool | None = None
    installed: bool = False
    next_ordinary: str = "awaiting"  # awaiting, complete, incomplete
    publication: str = "not_requested"  # not_requested, pending, confirmed
    wrong_scope_or_false_complete: bool = False

    def __post_init__(self):
        if not isinstance(self.case_id, str) or not self.case_id.strip():
            raise ValueError("Missing stable case ID")
        if not re.fullmatch(r"COMP-[0-9]{4,}", self.company_id) or not re.fullmatch(r"[0-9a-f]{64}", self.source_revision):
            raise ValueError("Missing canonical company and source identity")
        if self.status not in {"open", "hold", "restored", "regressed"}:
            raise ValueError("Invalid case status")
        if self.jetson_calls is not None and (type(self.jetson_calls) is not int or self.jetson_calls < 0):
            raise ValueError("Invalid call count")
        for name in ("jetson_minutes", "mulelab_seconds", "verification_seconds", "elapsed_seconds"):
            value = getattr(self, name)
            if value is not None and (type(value) not in (float, int) or not isfinite(value) or value < 0):
                raise ValueError("Invalid time observation")
        if self.jetson_calls == 0 and self.jetson_minutes not in (None, 0):
            raise ValueError("Zero calls cannot have model execution time")
        if self.human_assisted is not None and type(self.human_assisted) is not bool:
            raise ValueError("Invalid assistance observation")
        if type(self.installed) is not bool or type(self.wrong_scope_or_false_complete) is not bool:
            raise ValueError("Invalid boolean evidence")
        if self.next_ordinary not in {"awaiting", "complete", "incomplete"} or self.publication not in {
            "not_requested", "pending", "confirmed"
        }:
            raise ValueError("Invalid adoption/publication state")
        if self.status == "restored" and (not self.installed or self.verification_seconds is None):
            raise ValueError("Restored status needs installation and measured verification")
        if self.publication == "confirmed" and not self.installed:
            raise ValueError("Publication requires installed evidence")
        if self.next_ordinary != "awaiting" and not self.installed:
            raise ValueError("Adoption requires installed evidence")


def _measurement(cases, attribute):
    known = [getattr(case, attribute) for case in cases if getattr(case, attribute) is not None]
    return {"observed": len(known), "missing": len(cases) - len(known),
            "total": sum(known) if known else None, "median": median(known) if known else None}


def summarize_pilot(cases):
    """Descriptive arithmetic over already verified cohort projections.

    This function does not validate native receipts and must not be used on
    untrusted caller claims as operational evidence. The ledger integration
    must independently establish each projected observation.
    """
    cases = tuple(cases)
    if len({case.case_id for case in cases}) != len(cases):
        raise ValueError("Duplicate case in cohort")
    if len({(case.company_id, case.source_revision) for case in cases}) != len(cases):
        raise ValueError("Aggregate distinct failure classes for one company/source before reporting")
    restored = [c for c in cases if c.status == "restored" and not c.wrong_scope_or_false_complete]
    offloaded = [c for c in restored if c.jetson_calls == 0]
    adopted = [c for c in cases if c.installed and c.next_ordinary != "awaiting"]
    count = len(cases)
    unattended = sum(c.human_assisted is False for c in offloaded)
    return {
        "cohort": count,
        "restored": len(restored),
        "open": sum(c.status == "open" for c in cases),
        "held": sum(c.status == "hold" for c in cases),
        "regressed": sum(c.status == "regressed" for c in cases),
        "mulelab_zero_inference_restored": len(offloaded),
        "mulelab_offload_rate": len(offloaded) / count if count else None,
        "unattended_restored": unattended,
        "unattended_rate": unattended / count if count else None,
        "human_assisted_zero_inference_restored": sum(c.human_assisted is True for c in offloaded),
        "unknown_assistance_zero_inference_restored": sum(c.human_assisted is None for c in offloaded),
        "restored_unknown_inference": sum(c.jetson_calls is None for c in restored),
        "wrong_scope_or_false_complete": sum(c.wrong_scope_or_false_complete for c in cases),
        "installed_awaiting_ordinary": sum(c.installed and c.next_ordinary == "awaiting" for c in cases),
        "installed_observed_ordinary": len(adopted),
        "ordinary_complete": sum(c.next_ordinary == "complete" and not c.wrong_scope_or_false_complete for c in adopted),
        "publication_confirmed": sum(c.publication == "confirmed" for c in cases),
        "publication_pending": sum(c.publication == "pending" for c in cases),
        **{name: _measurement(cases, name) for name in (
            "jetson_calls", "jetson_minutes", "mulelab_seconds", "verification_seconds", "elapsed_seconds")},
    }
