"""Collector host diagnostic coordinator for a single, already captured company case.

Default-off. The source-qualified registry proposal is not installation, nor
an engineering authorization. This coordinator intentionally has no model or
native wrapper admission dependency on the reusable routing path.
"""
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re

from .company_events import source_revision
from .company_repair_routing import CaptureReader, HostCaptureBundle, RouteSource, investigate_captured_route


class CaptureUncertain(RuntimeError):
    """A public capture intent remains unsettled; never release its claim."""


@dataclass(frozen=True)
class DiagnosticResult:
    state: str
    evidence_ref: str | None = None
    route_candidate_sha256: str | None = None


def _current_controls(observation, row):
    if (not isinstance(row, dict)
            or row.get("Company ID") != observation.company_id
            or row.get("Company") != observation.company_name
            or row.get("Official Careers URL") != observation.configured_source
            or str(row.get("Company Status", "")).strip().casefold() != "active"
            or source_revision(row) != observation.source_revision
            or row.get("Claimed By") or row.get("Claim Token")
            or (str(row.get("Scan State", "")).strip().casefold() == "blocked / manual review"
                and str(row.get("Automatic Retry?", "")).strip().casefold() == "no")):
        return None
    return {
        "current_source_revision": observation.source_revision,
        "current_company_name": observation.company_name,
        "current_manual_hold": False,
        "current_external_claim": False,
    }


class DiagnosticEvidenceStore:
    """Private content-addressed immutable diagnostic receipts, not host authority."""

    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(mode=0o700, parents=False, exist_ok=True)
        if self.root.is_symlink() or not self.root.is_dir() or self.root.stat().st_mode & 0o077:
            raise ValueError("Diagnostic evidence directory must be private and non-symlink")

    def _atomic_record(self, path, data):
        if len(data) > 256 * 1024:
            raise ValueError("Diagnostic receipt exceeds bounded size")
        temp = self.root / (".tmp-" + os.urandom(16).hex())
        fd = os.open(temp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            with os.fdopen(fd, "wb") as output:
                output.write(data)
                output.flush()
                os.fsync(output.fileno())
            try:
                os.link(temp, path)
            except FileExistsError:
                if path.is_symlink() or not path.is_file() or path.stat().st_size > 256 * 1024 or path.read_bytes() != data:
                    raise ValueError("Existing diagnostic receipt differs")
            directory = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            temp.unlink(missing_ok=True)

    def _claim_path(self, token):
        if not isinstance(token, str) or not re.fullmatch(r"[0-9a-f]{32}", token):
            raise ValueError("Invalid diagnostic claim token")
        return self.root / ("claim-" + token + ".json")

    def put_for_claim(self, token, record):
        # The durable receipt is discoverable by exact claim before the
        # content-addressed link is created, closing the restart gap.
        data = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
        self._atomic_record(self._claim_path(token), data)
        digest = sha256(data).hexdigest()
        self._atomic_record(self.root / (digest + ".json"), data)
        return "sha256:" + digest

    def resume_claim(self, token):
        path = self._claim_path(token)
        if not path.exists() and not path.is_symlink():
            return None
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 256 * 1024:
            raise ValueError("Invalid persisted diagnostic claim receipt")
        raw = path.read_bytes()
        record = json.loads(raw)
        digest = sha256(raw).hexdigest()
        self._atomic_record(self.root / (digest + ".json"), raw)
        return "sha256:" + digest, record

    def read(self, ref):
        if not isinstance(ref, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", ref):
            raise ValueError("Invalid diagnostic reference")
        digest = ref.split(":", 1)[1]
        path = self.root / (digest + ".json")
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 256 * 1024:
            raise ValueError("Diagnostic receipt unavailable")
        raw = path.read_bytes()
        if sha256(raw).hexdigest() != digest:
            raise ValueError("Diagnostic receipt digest differs")
        return json.loads(raw)


def investigate_case(ledger, case_id, *, owner, read_current_company,
                     read_capture, evidence_store, enabled=False,
                     expected_observation_fingerprint=None, expected_cycle_id=None,
                     resume_existing=True):
    """Investigate an eligible case using admitted immutable public captures.

    read_capture(case, source) must resolve actual independently retained
    capture bytes and authenticated manifest; this function does not invent
    observations or accept route proposals supplied by an engineering model.
    It does not create a wrapper task, install source, or write inventory.
    """
    if enabled is not True:
        return DiagnosticResult("DISPATCH_DISABLED")
    case = ledger.get(case_id)
    if case is None or case.disposition not in {"investigate_route", "investigate_coverage", "investigate_adapter"}:
        return DiagnosticResult("DIAGNOSTIC_HOLD")
    observation = case.observation
    if ((expected_observation_fingerprint is not None and
         observation.observation_fingerprint != expected_observation_fingerprint)
            or (expected_cycle_id is not None and observation.cycle_id != expected_cycle_id)):
        return DiagnosticResult("NOT_CLAIMABLE")
    try:
        current = read_current_company(observation.company_id)
        controls = _current_controls(observation, current)
    except (ValueError, TypeError, OSError):
        controls = None
    if controls is None:
        return DiagnosticResult("CURRENT_SCOPE_HELD")
    if case.status == "INVESTIGATED" and case.verification_ref:
        stored = evidence_store.read(case.verification_ref)
        latest = ledger.get(case_id)
        if (stored.get("observation_fingerprint") != observation.observation_fingerprint
                or latest is None or latest.status != "INVESTIGATED"
                or latest.observation.observation_fingerprint != observation.observation_fingerprint
                or latest.verification_ref != case.verification_ref):
            return DiagnosticResult("RECONCILIATION_REQUIRED")
        return DiagnosticResult(stored["state"], case.verification_ref, stored.get("route_candidate_sha256"))
    try:
        claimed = ledger.claim(case_id, owner=owner,
                               expected_observation_fingerprint=observation.observation_fingerprint,
                               resume_existing=resume_existing,
                               **controls)
    except ValueError:
        return DiagnosticResult("NOT_CLAIMABLE")
    if claimed.observation.observation_fingerprint != observation.observation_fingerprint:
        return DiagnosticResult("RECONCILIATION_REQUIRED")
    recovered = evidence_store.resume_claim(claimed.claim_token)
    if recovered is not None:
        receipt, record = recovered
        if (record.get("case_id") != case_id
                or record.get("observation_fingerprint") != observation.observation_fingerprint
                or record.get("owner") != owner):
            return DiagnosticResult("RECONCILIATION_REQUIRED", receipt)
        proposal_hash = record.get("route_candidate_sha256")
    else:
        current = read_current_company(observation.company_id)
        if _current_controls(observation, current) is None:
            return DiagnosticResult("RECONCILIATION_REQUIRED")
        source = RouteSource(observation.company_id, observation.company_name,
                             str(current.get("ATS / Source") or ""),
                             observation.configured_source, observation.source_revision,
                             observation.employer_scope)
        try:
            reader = read_capture(claimed, source)
            capture_summary = None
            if type(reader) is HostCaptureBundle:
                if reader.source_revision != source.source_revision:
                    raise ValueError("Captured source revision differs")
                capture_summary = {"mode": reader.collector_mode, "requests": reader.request_count,
                                   "body_bytes": reader.body_bytes, "elapsed_seconds": reader.elapsed_seconds,
                                   "receipts": [asdict(r) for r in reader.receipts]}
                if reader.result.proposal is None:
                    # Preserve native access/budget/transport hold rather than
                    # recasting missing captured bytes as a new investigation.
                    outcome = reader.result
                else:
                    outcome = investigate_captured_route(source, reader.reader())
                    if not outcome.proposal or outcome.proposal.candidate_hash != reader.result.proposal.candidate_hash:
                        raise ValueError("Independent capture replay differs")
            elif type(reader) is CaptureReader:
                outcome = investigate_captured_route(source, reader)
            else:
                raise ValueError("An admitted immutable capture reader is required")
        except CaptureUncertain:
            return DiagnosticResult("RECONCILIATION_REQUIRED")
        except (ValueError, TypeError, OSError):
            outcome = None
            capture_summary = None
        proposal = outcome.proposal if outcome and outcome.disposition == "PROPOSE_ROUTE" else None
        proposal_hash = proposal.candidate_hash if proposal else None
        record = {
            "schema": "company-repair-routing-diagnostic-v1", "case_id": case_id,
            "owner": owner,
            "observation_fingerprint": observation.observation_fingerprint,
            "company_id": observation.company_id, "source_revision": observation.source_revision,
            "state": "ROUTE_PROPOSED" if proposal else "DIAGNOSTIC_HOLD",
            "route_candidate_sha256": proposal_hash,
            "outcome": asdict(outcome) if outcome else None,
            "capture_summary": capture_summary,
            "jetson_calls_in_this_diagnostic": 0,
        }
        receipt = evidence_store.put_for_claim(claimed.claim_token, record)
    controls = _current_controls(observation, read_current_company(observation.company_id))
    if controls is None:
        return DiagnosticResult("RECONCILIATION_REQUIRED", receipt)
    try:
        ledger.finish_claim(case_id, owner=owner, claim_token=claimed.claim_token,
                            status="INVESTIGATED" if proposal_hash else "DIAGNOSTIC_HOLD",
                            evidence_ref=receipt, **controls)
    except ValueError:
        return DiagnosticResult("RECONCILIATION_REQUIRED", receipt)
    return DiagnosticResult(record["state"], receipt, record["route_candidate_sha256"])
