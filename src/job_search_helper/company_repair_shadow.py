"""Bounded, read-only intake of a selected retained ordinary-cycle checkpoint.

The native databases are read through query-only connections. The destination
must be a separate private diagnostic ledger; there is no dispatch, release,
wrapper, model, or workbook action in this adapter. A retained checkpoint can
outlive its raw inbox: absent proof is explicitly held, never reconstructed
as successful coverage. Current freshness is local only, not workbook proof.
"""
from collections import Counter
from dataclasses import asdict, dataclass, replace
import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import re
import sqlite3
from time import monotonic

from .company_events import source_revision, canonical_company_fact
from .company_repair_intake import RepairLedger, freeze_observation
from .company_repair_checkpoint import project_checkpoint, project_saved_partial
from .outcomes import validate_public_outcome_record, STORAGE_OR_SYNC_FAILURE

_CYCLE = re.compile(r"CYC-[0-9A-F]{12}")
_STAGES = {"partial", "blocked", "failed", "unsupported", "complete"}
_MAX_CYCLE_BYTES = 4 * 1024 * 1024
_MAX_INVENTORY_BYTES = 8 * 1024 * 1024
_MAX_COMPANIES = 2000


@dataclass(frozen=True)
class ShadowReport:
    selected: int
    recorded: int
    no_failure: int
    unavailable: int
    stale: int
    unassessed_complete: int
    dispositions: dict
    statuses: dict


@contextmanager
def _read(path, seconds):
    path = Path(path).resolve(strict=True)
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.2)
    try:
        db.execute("PRAGMA query_only=ON")
        deadline = monotonic() + seconds
        db.set_progress_handler(lambda: int(monotonic() >= deadline), 500)
        yield db
    finally:
        db.close()


def _frozen_company(company_id, item, current):
    fact = item.get("outcome_source_fact")
    if not isinstance(fact, dict) or fact.get("company_id") != company_id:
        raise ValueError("Missing frozen company source")
    row = {
        "Company ID": company_id, "Company Status": fact.get("company_status"),
        "Official Careers URL": item.get("requested_url") or fact.get("official_careers_url"),
        "ATS / Source": fact.get("ats_source"), "Company": item.get("company"),
        # Current protected control signals may prevent investigation, even for
        # historical observations; a stale source never permits a claim.
        "Scan State": current.get("Scan State"), "Automatic Retry?": current.get("Automatic Retry?"),
        "Claimed By": current.get("Claimed By"), "Claim Token": current.get("Claim Token"),
    }
    if (not row["Company"] or canonical_company_fact(row) != fact
            or source_revision(row) != item.get("outcome_source_revision")):
        raise ValueError("Incomplete or contradictory frozen source")
    return row


def replay_cycle(cycle, companies, *, read_inventory, ledger, publication_status=None,
                 retry_eligibility=None, deadline=None, early_partials=False):
    """Replay saved facts; callbacks must return native metadata/proof only.

    This API does not claim or dispatch; a missing/ambiguous current Company
    row or failed projection is counted as unavailable. No broad exception
    catch around durable ledger writes. Early intake is limited to committed
    partial checkpoints of an ordinary full scan. It can run while unrelated
    companies are collecting, without looking at their inbox or queue items.
    """
    if not isinstance(cycle, dict) or not _CYCLE.fullmatch(str(cycle.get("id", ""))):
        raise ValueError("A selected ordinary cycle is required")
    items = cycle.get("companies")
    if not isinstance(items, dict) or len(items) > _MAX_COMPANIES:
        raise ValueError("Missing or oversized cycle scope")
    if any(cycle.get(k) is not None for k in (
        "company_event", "repair_retry", "temporary_retry", "recovery_pause",
        "retained_work_exception", "selected_retry_reservation_sha256", "operator_request",
    )):
        raise ValueError("Special work is outside shadow intake")
    request_id = cycle.get("start_request_id")
    if early_partials and (cycle.get("all") is not True or not isinstance(request_id, str)
                           or not request_id.startswith("start-")):
        raise ValueError("Early intake requires an ordinary full scan")
    counts, states = Counter(), Counter()
    selected = recorded = no_failure = unavailable = stale = unassessed = 0
    stages = {"inventory", "partial"} if early_partials else _STAGES
    for cid, item in sorted(items.items()):
        if not isinstance(item, dict) or item.get("stage") not in stages:
            continue
        partial_inventory, partial_count, partial_ref = project_saved_partial(cycle, cid, item)
        if early_partials and partial_inventory is None:
            continue
        selected += 1
        if deadline is not None and monotonic() >= deadline:
            unavailable += 1
            continue
        current = companies.get(cid)
        if not current:
            unavailable += 1
            continue
        try:
            frozen = _frozen_company(cid, item, current)
            revision = source_revision(current)
            if revision != item.get("outcome_source_revision") or frozen["Company"] != current.get("Company"):
                stale += 1
                continue
            if partial_inventory is not None:
                # This is coverage evidence. Later publication information
                # must not change the identity of the same saved observation.
                pending = None
                inventory, count = partial_inventory, partial_count
            else:
                pending = publication_status(cid, item) if publication_status else None
                inventory, count = read_inventory(cid, item)
                if inventory is None:
                    inventory, count = project_checkpoint(cycle, cid, item)
            # A complete checkpoint without retained affirmative evidence is
            # not counted as a verified complete or newly incomplete case.
            unassessed_item = (item["stage"] == "complete" and pending is not True and inventory is None
                    and not item.get("browser_pending_urls") and not item.get("browser_discovery_incomplete")
                    and not item.get("outcome_failure"))
            retry = retry_eligibility(cid, item) if retry_eligibility else False
            cycle_ref = ("native-cycle:" + cycle["id"],)
            observation = freeze_observation(
                cycle, frozen, item, inventory, employer_scope=frozen["Company"],
                evidence_refs=cycle_ref + (partial_ref,) if partial_ref else cycle_ref,
                publication_pending=pending, retry_eligible=retry, positive_count=count,
            )
        except (ValueError, TypeError, KeyError, sqlite3.Error):
            unavailable += 1
            continue
        if unassessed_item:
            ledger.fence_unassessed_complete(observation, current_source_revision=revision,
                                              current_company_name=current["Company"])
            unassessed += 1
            continue
        # An older terminal observer could have recorded the very same native
        # partial before checkpoint references were added. Keeping its record
        # avoids manufacturing a conflict or clearing its existing claim.
        case = ledger.get(observation.case_id) if partial_ref else None
        if case is None or case.observation != replace(observation, evidence_refs=cycle_ref):
            case = ledger.ingest(observation, current_source_revision=revision,
                                 current_company_name=current["Company"])
        if observation.disposition == "no_failure":
            no_failure += 1
            continue
        recorded += 1
        counts[case.disposition] += 1
        states[case.status] += 1
    return ShadowReport(selected, recorded, no_failure, unavailable, stale, unassessed, dict(counts), dict(states))


def _load_cycle(db, cycle_id):
    entry = db.execute("SELECT length(data),CASE WHEN length(data)<=? THEN data END FROM cycles WHERE id=?",
                       (_MAX_CYCLE_BYTES, cycle_id)).fetchone()
    if not entry or entry[1] is None:
        raise ValueError("Selected cycle missing or exceeds byte cap")
    cycle = json.loads(entry[1])
    if cycle.get("id") != cycle_id:
        raise ValueError("Selected cycle identity disagrees")
    return cycle


def _company_rows(db):
    fields = ("Company ID", "Company", "Company Status", "Official Careers URL", "ATS / Source",
              "Scan State", "Automatic Retry?", "Active Cycle ID")
    # Avoid reading actual claim tokens/owners. Only their presence is required.
    paths = tuple('$."' + name + '"' for name in fields)
    records = db.execute(
        "SELECT " + ",".join("json_extract(data,?)" for _ in paths) +
        ", CASE WHEN coalesce(json_extract(data,'$.\"Claimed By\"'),'')<>'' THEN 1 ELSE 0 END"
        ", CASE WHEN coalesce(json_extract(data,'$.\"Claim Token\"'),'')<>'' THEN 1 ELSE 0 END"
        " FROM records WHERE tab='Companies' LIMIT ?",
        (*paths, _MAX_COMPANIES + 1)).fetchall()
    if len(records) > _MAX_COMPANIES:
        raise ValueError("Local Company projection exceeds cap")
    rows, duplicates = {}, set()
    for record in records:
        row = dict(zip((*fields, "Claimed By", "Claim Token"), record))
        cid = row["Company ID"]
        if cid in rows:
            duplicates.add(cid)
        rows[cid] = row
    for cid in duplicates:
        rows.pop(cid, None)
    return rows


def _inventory_reader(db, cycle_id):
    def read(cid, item):
        if item.get("durable_inventory") is not True:
            return None, None
        fields = ("fetched_at", "requested_url", "source_url", "inventory_status",
                  "browser_pending_urls", "browser_discovery_incomplete")
        paths = tuple("$." + f for f in fields)
        record = db.execute(
            "SELECT " + ",".join("json_extract(payload,?)" for _ in paths) +
            ",CASE WHEN json_type(payload,'$.jobs')='array' THEN json_array_length(payload,'$.jobs') END"
            " FROM inventories WHERE cycle=? AND company=? AND length(payload)<=?",
            (*paths, cycle_id, cid, _MAX_INVENTORY_BYTES)).fetchone()
        if record is None:
            return None, None
        value = dict(zip(fields, record))
        if isinstance(value["browser_pending_urls"], str):
            value["browser_pending_urls"] = json.loads(value["browser_pending_urls"])
        if value["browser_discovery_incomplete"] in (0, 1):
            value["browser_discovery_incomplete"] = bool(value["browser_discovery_incomplete"])
        return value, record[-1]
    return read


def _publication_pending(db, cycle, cid, item):
    """Native recorded storage failure only, never synthetic confirmation."""
    # Company-indexed exact scope, no payloads outside the selected company.
    # A previous confirmed local result is not a workbook receipt.
    try:
        rows = db.execute(
            "SELECT outcome_id,outcome,action,CASE WHEN length(payload)<=16384 THEN payload END "
            "FROM scrape_outcomes WHERE company_id=? AND source_revision=? AND request_id=? LIMIT 3",
            (cid, item.get("outcome_source_revision"), cycle.get("start_request_id") or cycle["id"]),
        ).fetchall()
    except sqlite3.Error:
        return None
    if len(rows) != 1:
        return None
    outcome_id, status, action, raw = rows[0]
    try:
        record = json.loads(raw)
        if not validate_public_outcome_record(record):
            return None
        identity = record["identity"]
        if (identity.get("cycle_id") == cycle["id"] and identity.get("company_id") == cid
                and identity.get("request_id") == (cycle.get("start_request_id") or cycle["id"])
                and identity.get("source_revision") == item.get("outcome_source_revision")
                and record.get("outcome") == status == STORAGE_OR_SYNC_FAILURE
                and record.get("outcome_id") == outcome_id and record.get("action") == action):
            return True
    except (ValueError, TypeError, KeyError):
        pass
    return None


def run_shadow(*, cycle_id, state_path, companies_path, inventories_path, ledger_path,
               seconds=2, total_seconds=15, early_partials=False):
    """One explicit bounded local shadow pass; no implicit scheduling."""
    if not _CYCLE.fullmatch(cycle_id) or not 0 < seconds <= 10 or not 0 < total_seconds <= 60:
        raise ValueError("Invalid shadow scope or deadline")
    native = [Path(p).resolve(strict=True) for p in (state_path, companies_path, inventories_path)]
    target = Path(ledger_path).resolve()
    if target in native:
        raise ValueError("Diagnostic ledger must not be a native database")
    # Limit native read transactions; do not keep state/jobs DBs open while
    # doing per-case ledger writes. Inventory reads are short, per company.
    deadline = monotonic() + total_seconds
    with _read(native[0], min(seconds, total_seconds)) as db:
        cycle = _load_cycle(db, cycle_id)
    with _read(native[1], min(seconds, max(0.001, deadline-monotonic()))) as db:
        companies = _company_rows(db)
    ledger = RepairLedger(ledger_path)
    def read_inventory(cid, item):
        with _read(native[2], min(seconds, max(0.001, deadline-monotonic()))) as db:
            return _inventory_reader(db, cycle_id)(cid, item)
    def publication_status(cid, item):
        if item.get("stage") != "complete" and item.get("inventory_status") != "complete":
            return None
        with _read(native[1], min(seconds, max(0.001, deadline-monotonic()))) as db:
            return _publication_pending(db, cycle, cid, item)
    return replay_cycle(cycle, companies, read_inventory=read_inventory, ledger=ledger,
                        publication_status=publication_status, deadline=deadline,
                        early_partials=early_partials)


def main():
    parser = argparse.ArgumentParser(description="Read one selected ordinary saved cycle into a private diagnostic ledger (no dispatch).")
    parser.add_argument("--cycle-id", required=True)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--companies", required=True, type=Path)
    parser.add_argument("--inventories", required=True, type=Path)
    parser.add_argument("--ledger", required=True, type=Path)
    args = parser.parse_args()
    report = run_shadow(cycle_id=args.cycle_id, state_path=args.state, companies_path=args.companies,
                        inventories_path=args.inventories, ledger_path=args.ledger)
    print(json.dumps(asdict(report), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
