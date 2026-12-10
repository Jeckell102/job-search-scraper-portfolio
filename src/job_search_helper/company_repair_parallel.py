"""One bounded pass over saved ordinary partials, independent of scrape completion."""

from dataclasses import asdict
import re

from .company_repair_checkpoint import project_checkpoint, project_saved_partial, project_zero_proof
from .company_repair_coordinator import DiagnosticEvidenceStore
from .company_repair_driver import CaptureVault, run_diagnostics
from .company_repair_intake import RepairLedger
from .company_repair_ordinary_observer import (
    CONTROL,
    NativeReader,
    _eligible,
    _private_lock,
    natural,
    need,
    private_root,
    runtime_ok,
    stamp,
)
from .company_repair_shadow import _company_rows, run_shadow


_CYCLE_ID = re.compile(r"CYC-[0-9A-F]{12}")


def ordinary_saved_partial_cycle(cycle):
    """Recognize full collection runs, including a valid replacement run."""
    if not isinstance(cycle, dict):
        return False
    supersedes = cycle.get("supersedes")
    if supersedes is None or supersedes == []:
        return natural(cycle)
    if (
        not isinstance(supersedes, list)
        or len(supersedes) > 64
        or any(not isinstance(value, str) or not _CYCLE_ID.fullmatch(value) for value in supersedes)
        or len(set(supersedes)) != len(supersedes)
        or cycle.get("id") in supersedes
    ):
        return False
    return natural({**cycle, "supersedes": None})


class SavedPartialReader(NativeReader):
    """Use read-only native connections while collection owns its own writers."""

    def intake(self, cycle_id, ledger):
        return run_shadow(
            cycle_id=cycle_id,
            state_path=self.root / "state.db",
            companies_path=self.root / "jobs.sqlite3",
            inventories_path=self.root / "inventories.sqlite3",
            ledger_path=ledger,
            early_partials=True,
        )

    def eligible_companies(self, cycle):
        with self.readers() as (repo, state):
            rows = _company_rows(repo.db)
            later_cycles = {}

            def read_later(cycle_id):
                if cycle_id not in later_cycles:
                    later_cycles[cycle_id] = state.cycle(cycle_id)
                return later_cycles[cycle_id]

            eligible = []
            for company_id, item in cycle["companies"].items():
                row = rows.get(company_id)
                if not isinstance(item, dict) or not _eligible(row, item, company_id):
                    continue
                saved, _, _ = project_saved_partial(cycle, company_id, item)
                if saved is not None and not later_verified_complete(
                    cycle, company_id, saved["fetched_at"], row, read_later
                ):
                    eligible.append(company_id)
            return tuple(eligible)

    def repair_controls(self, observation, origin_runtime):
        with self.readers() as (repo, state):
            cycle = state.cycle(observation.cycle_id)
            company_matches = repo.matches("Companies", {"Company ID": observation.company_id})
            return current_partial_controls(
                cycle, observation, company_matches, origin_runtime, read_later=state.cycle
            )


def later_verified_complete(origin, company_id, saved_at, company, read_later):
    """A newer proved complete company result removes stale repair work."""
    current_id = company.get("Active Cycle ID")
    if not isinstance(current_id, str) or not _CYCLE_ID.fullmatch(current_id) or current_id == origin["id"]:
        return False
    later = read_later(current_id)
    if (not ordinary_saved_partial_cycle(later) or later["id"] != current_id
            or not runtime_ok(later.get("runtime_binding"))):
        return False
    item = later.get("companies", {}).get(company_id)
    if not isinstance(item, dict) or not _eligible(company, item, company_id):
        return False
    saved, count = project_checkpoint(later, company_id, item)
    return (
        saved is not None and saved["inventory_status"] == "complete"
        and not item.get("outcome_failure")
        and not saved["browser_pending_urls"] and not saved["browser_discovery_incomplete"]
        and stamp(saved["fetched_at"]) > stamp(saved_at)
        and (count > 0 or project_zero_proof(later, company_id, item) is not None)
    )


def current_partial_controls(cycle, observation, company_matches, origin_runtime, *, read_later):
    """Recheck the same saved fetch and current controls before claiming it."""
    if not ordinary_saved_partial_cycle(cycle) or cycle.get("runtime_binding") != origin_runtime:
        return None
    company_id = observation.company_id
    item = cycle.get("companies", {}).get(company_id)
    if not isinstance(item, dict) or item.get("stage") not in {"inventory", "partial"}:
        return None
    saved, count, checkpoint_ref = project_saved_partial(cycle, company_id, item)
    if (
        saved is None
        or checkpoint_ref not in observation.evidence_refs
        or saved["source_url"] != observation.resolved_source
        or stamp(saved["fetched_at"]) != stamp(observation.fetched_at)
        or count != observation.positive_count
        or item.get("outcome_source_revision") != observation.source_revision
        or observation.runtime_release != origin_runtime["release_id"]
        or observation.runtime_manifest_sha256 != origin_runtime["source_manifest_sha256"]
        or len(company_matches) != 1
    ):
        return None
    _, row = company_matches[0]
    if not _eligible(row, item, company_id) or later_verified_complete(
        cycle, company_id, observation.fetched_at, row, read_later
    ):
        return None
    return {key: row.get(key) for key in CONTROL}


def run_saved_partial_pass(
    reader, root, cycle_id, *, enabled=False, diagnostics_enabled=False, diagnostic_limit=1,
    expected_runtime=None,
):
    """Admit durable work without acquiring collection or publication ownership."""
    if enabled is not True:
        return {"state": "DISABLED"}
    need(type(diagnostics_enabled) is bool, "DIAGNOSTIC_SETTING_INVALID")
    need(type(diagnostic_limit) is int and 1 <= diagnostic_limit <= 5, "DIAGNOSTIC_LIMIT_INVALID")
    root = private_root(root)
    with _private_lock(root):
        return _run_saved_partial_pass_locked(
            reader, root, cycle_id, diagnostics_enabled=diagnostics_enabled,
            diagnostic_limit=diagnostic_limit, expected_runtime=expected_runtime,
        )


def _run_saved_partial_pass_locked(
    reader, root, cycle_id, *, diagnostics_enabled, diagnostic_limit, expected_runtime
):
    """The existing observer owns the private lock for this entire pass."""
    runtime = reader.runtime()
    need(runtime_ok(runtime), "INSTALLED_RUNTIME_UNAVAILABLE")
    need(expected_runtime is None or runtime == expected_runtime, "INSTALLED_RUNTIME_CHANGED")
    cycle = reader.cycle(cycle_id)
    need(ordinary_saved_partial_cycle(cycle) and cycle["id"] == cycle_id, "NATURAL_ORDINARY_CYCLE_REQUIRED")
    # The producer recorded its admitted release inside the native
    # checkpoint. Compatible saved evidence survives later installations.
    origin_runtime = cycle.get("runtime_binding")
    need(runtime_ok(origin_runtime), "ORIGIN_RUNTIME_UNAVAILABLE")
    ledger_path = root / "cases.sqlite3"
    intake = reader.intake(cycle_id, ledger_path)
    result = {"state": "SAVED_PARTIALS_OBSERVED", "intake": asdict(intake)}
    if diagnostics_enabled:
        need(reader.runtime() == runtime, "INSTALLED_RUNTIME_CHANGED")
        current = reader.cycle(cycle_id)
        need(
            ordinary_saved_partial_cycle(current) and current.get("runtime_binding") == origin_runtime,
            "SAVED_CYCLE_CHANGED",
        )
        result["diagnostics"] = run_diagnostics(
            ledger=RepairLedger(ledger_path),
            owner="company-repair-parallel",
            read_current_company=None,
            read_current_observation=lambda observation: reader.repair_controls(observation, origin_runtime),
            evidence_store=DiagnosticEvidenceStore(root / "diagnostics"),
            capture_vault=CaptureVault(root / "captures"),
            cycle_id=cycle_id,
            enabled=True,
            limit=diagnostic_limit,
            report_preclaim=True,
            open_only=True,
            eligible_company_ids=reader.eligible_companies(current),
        )
    return result
