"""Retain small diagnostic collection evidence before an ordinary inbox is acknowledged.

The enclosing cycle is the native durable source. This compact projection is
not a release/qualification or publication receipt; it prevents a subsequent
diagnostic reader from confusing legitimately acknowledged raw inbox rows with
missing collection evidence. It contains no jobs, descriptions or raw errors.
"""
from hashlib import sha256
import json
import re

SCHEMA = "company-repair-checkpoint-v2"
FIELD = "company_repair_checkpoint"
ZERO_FIELD = "company_repair_zero_witness"
PUBLICATION_FIELD = "company_repair_publication_proof"
SAVED_PARTIAL_REF = "native-checkpoint:"
_FIELDS = ("fetched_at", "requested_url", "source_url", "inventory_status",
           "browser_pending_urls", "browser_discovery_incomplete")
_SHA = re.compile(r"[a-f0-9]{64}")


def _digest(value):
    return sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _zero_allowed(company_id, item, code):
    if code not in {"greenhouse_explicit_total_zero", "samtec_jobvite_explicit_zero"}:
        return False
    try:
        from .scoped_provider_observation import provider_identity
        from .company_sources import repair_source
        from .repository import _url
        from .company_events import source_revision
        fact = item["outcome_source_fact"]
        name = item["company"]
        original = {"Company ID": company_id, "Company": name,
                    "Company Status": fact["company_status"], "ATS / Source": fact["ats_source"],
                    "Official Careers URL": item["requested_url"]}
        expected_ats, board, _ = repair_source(fact["ats_source"], item["requested_url"], company_id, name)
        provider = provider_identity(expected_ats, board)
        return (source_revision(original) == item["outcome_source_revision"]
                and _url(item["requested_url"]) == fact["official_careers_url"]
                and item["inventory_status"] == "complete"
                and item.get("browser_pending_urls") == []
                and item.get("browser_discovery_incomplete") is False
                and item.get("outcome_failure") is None
                and provider and provider == provider_identity(item["ats"], item["source_url"])
                and ((code == "greenhouse_explicit_total_zero" and provider.startswith("greenhouse:"))
                     or (code == "samtec_jobvite_explicit_zero" and company_id == "COMP-63162"
                         and fact["official_careers_url"].rstrip("/") == "https://jobs.jobvite.com/samtec/search")))
    except (ValueError, KeyError, TypeError):
        return False


def _fingerprint(cycle, company_id, item, count, zero):
    binding = cycle.get("runtime_binding") or {}
    data = {
        "schema": SCHEMA, "cycle": cycle.get("id"), "company": company_id,
        "source_revision": item.get("outcome_source_revision"),
        "source_manifest_sha256": binding.get("source_manifest_sha256"),
        "release_id": binding.get("release_id"), "positive_count": count,
        "verified_zero": zero, "ats": item.get("ats"), "company_name": item.get("company"),
        "source_fact": item.get("outcome_source_fact"),
        "outcome_failure": item.get("outcome_failure"),
        "fields": {field: item.get(field) for field in _FIELDS},
    }
    if item.get("case_evidence") is not None:
        data["case_evidence"] = item["case_evidence"]
    encoded = json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    return sha256(encoded).hexdigest()


def capture_checkpoint(cycle, company_id, item, payload):
    """Capture only from ordinary durable inventory after the native item update.

    Return None for insufficient or contradictory evidence; caller leaves an
    explicit missing-proof hold, not affirmative completeness. Do not put
    result into frozen plan/receipt canonical bytes.
    """
    operator_origin = False
    if cycle.get("operator_request") is not None:
        from .wrapper_handoff import scoped_wrapper_origin
        operator_origin = scoped_wrapper_origin(cycle) is not None
    if (cycle.get("companies", {}).get(company_id) is not item
            or item.get("durable_inventory") is not True
            or any(cycle.get(key) is not None for key in (
                "company_event", "repair_retry", "temporary_retry",
                "recovery_pause", "retained_work_exception", "selected_retry_reservation_sha256"))
            or (cycle.get("operator_request") is not None and not operator_origin)
            or not isinstance(payload, dict)
            or not isinstance(payload.get("jobs"), list)
            or any(item.get(field) != payload.get(field) for field in _FIELDS)
            or item.get("ats") != payload.get("ats")
            or not isinstance(item.get("outcome_source_revision"), str)
            or not _SHA.fullmatch(item["outcome_source_revision"])
            or not isinstance((cycle.get("runtime_binding") or {}).get("source_manifest_sha256"), str)
            or not _SHA.fullmatch(cycle["runtime_binding"]["source_manifest_sha256"])):
        return None
    count = len(payload["jobs"])
    zero = None
    if isinstance(item.get(ZERO_FIELD), dict):
        witness = item[ZERO_FIELD]
        if witness.get("payload_sha256") == _digest(payload):
            zero = witness.get("verified_zero")
    if zero is not None and (count != 0 or not _zero_allowed(company_id, item, zero)):
        zero = None
    return {"schema": SCHEMA, "positive_count": count, "verified_zero": zero,
            "sha256": _fingerprint(cycle, company_id, item, count, zero)}


def project_checkpoint(cycle, company_id, item):
    """Read retained collection evidence only if exact native scope still binds."""
    proof = item.get(FIELD)
    if (cycle.get("companies", {}).get(company_id) is not item
            or item.get("durable_inventory") is not True
            or type(proof) is not dict or set(proof) != {"schema", "positive_count", "verified_zero", "sha256"}
            or proof["schema"] != SCHEMA
            or type(proof["positive_count"]) is not int or proof["positive_count"] < 0
            or not isinstance(proof["sha256"], str)
            or not _SHA.fullmatch(proof["sha256"])):
        return None, None
    count = proof["positive_count"]
    zero = proof["verified_zero"]
    if (zero is not None and (count != 0 or not _zero_allowed(company_id, item, zero))
            or proof["sha256"] != _fingerprint(cycle, company_id, item, count, zero)):
        return None, None
    return {field: item.get(field) for field in _FIELDS}, count


def project_saved_partial(cycle, company_id, item):
    """Read already-saved incomplete coverage independent of cycle status."""
    if item.get("stage") in {"inventory", "partial"}:
        inventory, count = project_checkpoint(cycle, company_id, item)
        if inventory is not None:
            status = inventory["inventory_status"]
            if status == "partial" or (status == "complete" and (
                    inventory["browser_pending_urls"] or inventory["browser_discovery_incomplete"])):
                return inventory, count, SAVED_PARTIAL_REF + item[FIELD]["sha256"]
    return None, None, None



def project_zero_proof(cycle, company_id, item):
    projected, count = project_checkpoint(cycle, company_id, item)
    if projected is not None and count == 0:
        return item[FIELD]["verified_zero"]
    return None


def capture_zero_witness(item, payload, code):
    """Only the fetch-worker handoff supplies the Inventory's typed zero code.

    A crash before the handoff loses the witness and holds zero rather than
    inferring it from a boolean or from an empty saved inventory.
    """
    if code not in {"greenhouse_explicit_total_zero", "samtec_jobvite_explicit_zero"} or payload.get("jobs") != []:
        return None
    return {"verified_zero": code, "payload_sha256": _digest(payload)}


def capture_publication_evidence(cycle, company_id, item, *, payload, plan, details, receipt, cursor):
    """Seal exact local handoff evidence from the native complete plan cursor.

    This never claims remote confirmation; a later reader must inspect the
    live native receipt and its verified acknowledgement.
    """
    from .publication_receipts import record_fingerprints, _receipt_id
    projected, count = project_checkpoint(cycle, company_id, item)
    if projected is None:
        return None
    try:
        binding, records, schedule = details["binding"], details["records"], details["schedule"]
        inventory_sha = _digest(payload)
        final = plan["final"]
        if (not isinstance(payload.get("jobs"), list) or len(payload["jobs"]) != count
                or any(payload.get(k) != item.get(k) or final.get(k) != item.get(k) for k in _FIELDS)
                or payload.get("ats") != item.get("ats")
                or final.get("outcome_source_revision") != item.get("outcome_source_revision")
                or plan.get("requested_url") != item.get("requested_url")
                or binding.get("release_id") != _digest({"records":records,"final":final})
                or cursor != len(plan["operations"]) or not receipt
                or receipt["receipt_id"] != _receipt_id(binding)
                or receipt["binding"] != binding or receipt["records"] != records
                or receipt["schedule"] != schedule or records != record_fingerprints(plan["operations"])
                or receipt["state"] not in {"LOCAL_OUTBOX","LOCAL_COMMITTED","SYNC_PENDING","SYNC_CONFIRMED"}
                or binding["company_id"] != company_id
                or binding["request_id"] != (cycle.get("start_request_id") or cycle["id"])
                or (binding.get("source_revision_origin") == "frozen_inventory"
                    and binding["source_revision"] != "frozen-inventory:" + inventory_sha)):
            return None
        proof = {"receipt_id":receipt["receipt_id"], "binding_sha256":_digest(binding),
                 "records_sha256":_digest(records), "inventory_sha256":inventory_sha,
                 "plan_sha256":_digest(plan)}
        return {"projection":proof, "sha256": _digest([item[FIELD]["sha256"], proof])}
    except (ValueError, TypeError, KeyError):
        return None


def project_publication_evidence(cycle, company_id, item):
    if project_checkpoint(cycle, company_id, item)[0] is None:
        return None
    proof = item.get(PUBLICATION_FIELD)
    if not isinstance(proof,dict) or set(proof) != {"projection","sha256"}:
        return None
    projection = proof["projection"]
    if (not isinstance(projection,dict) or set(projection) != {
        "receipt_id","binding_sha256","records_sha256","inventory_sha256","plan_sha256"}
            or not all(isinstance(value,str) and _SHA.fullmatch(value) for value in projection.values())
            or proof["sha256"] != _digest([item[FIELD]["sha256"],projection])):
        return None
    return dict(projection)
