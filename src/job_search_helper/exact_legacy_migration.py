"""Build an immutable v2 candidate from one explicitly reviewed legacy plan.

This module is local-only planning. It never opens Google, writes either
database, replaces a plan, creates a receipt, publishes, or cleans up work.
"""
from __future__ import annotations

import copy
from typing import Mapping

from .exact_cycle_planner import (
    _control_evidence,
    _digest,
    _exact_plan_digest,
    _require_independent_targets,
    _seal_exact_plan_v2,
)
from .exact_local_plan import _final_identity
from .publication_receipts import record_fingerprints
from .repository import _equivalent


MIGRATION_VERSION = "legacy-exact-plan-migration-v1"
DELIVERY_EVIDENCE_VERSION = "legacy-delivery-evidence-v2"
OBSERVATION_ONLY = "observation_only"
WRITE_ONCE = "write_once"
PROTECTED_DRIFT_FIELDS = frozenset({"Review Status", "Decision"})
_BINDING_PREVIEW = object()


def _legacy_shape(plan, payload, cursor):
    if (not isinstance(plan, Mapping)
            or set(plan) != {"operations", "final", "requested_url"}
            or not isinstance(plan.get("operations"), list)
            or not plan["operations"]
            or not isinstance(plan.get("final"), Mapping)
            or plan.get("requested_url") != payload.get("requested_url")):
        raise ValueError("legacy_plan_shape_invalid")
    if type(cursor) is not int or cursor != len(plan["operations"]):
        raise ValueError("legacy_plan_local_cursor_not_complete")
    _require_independent_targets(plan["operations"])


def _identity_digest(operation):
    return _digest({
        "tab": operation.get("tab"),
        "identity": operation.get("identity"),
    })


def _base_binding(repository, cycle_id, company_id, payload, legacy_plan, cursor):
    """Return immutable identity pins supplied by the authoritative adopter."""
    workbook = str(getattr(repository, "spreadsheet_id", "") or "").strip()
    if not workbook:
        raise ValueError("legacy_migration_workbook_identity_missing")
    return {
        "cycle_id": cycle_id,
        "company_id": company_id,
        "workbook_id_digest": _digest(workbook),
        "legacy_plan_digest": _digest(legacy_plan),
        "inventory_payload_digest": _digest(payload),
        "legacy_operation_count": len(legacy_plan["operations"]),
        "original_local_cursor": cursor,
    }


def _capture_full_snapshot(repository, operations):
    """Read every selected row and digest its complete current local schema."""
    schemas = getattr(repository, "schemas", None)
    if not isinstance(schemas, Mapping):
        raise ValueError("legacy_migration_local_schema_missing")
    records, rows, seen = [], [], set()
    for operation in operations:
        tab = operation.get("tab")
        identity = _final_identity(operation)
        matches = repository.matches(tab, identity)
        if len(matches) != 1:
            raise ValueError("legacy_migration_identity_missing_or_ambiguous")
        row_id, row = matches[0]
        label = (tab, row_id)
        if label in seen:
            raise ValueError("legacy_migration_duplicate_local_target")
        headers = schemas.get(tab)
        if not isinstance(headers, (list, tuple)) or not headers:
            raise ValueError("legacy_migration_local_schema_invalid")
        normalized = {str(header): copy.deepcopy(row.get(header, ""))
                      for header in headers}
        records.append({"tab": tab, "identity": copy.deepcopy(identity),
                        "record": normalized})
        rows.append(normalized)
        seen.add(label)
    return rows, _digest(records)


def _validate_operation_ownership(company_id, operations, rows):
    company_rows = [(operation, row) for operation, row in zip(operations, rows)
                    if operation.get("tab") == "Companies"]
    if (len(company_rows) != 1
            or company_rows[0][0].get("identity") != {"Company ID": company_id}
            or str(company_rows[0][1].get("Company ID", "")).strip() != company_id):
        raise ValueError("legacy_migration_company_operation_mismatch")
    company_name = str(company_rows[0][1].get("Company", "")).strip()
    history_keys, evidence_keys = set(), set()
    for operation, row in zip(operations, rows):
        if operation.get("tab") == "Job History":
            if not company_name or str(row.get("Company", "")).strip() != company_name:
                raise ValueError("legacy_migration_job_company_mismatch")
            history_keys.add(str(row.get("Job Key", "")).strip())
        elif operation.get("tab") == "Job Evidence":
            evidence_keys.add(str(row.get("Job Key", "")).strip())
    if "" in history_keys | evidence_keys or evidence_keys - history_keys:
        raise ValueError("legacy_migration_job_evidence_ownership_mismatch")
    return company_rows[0][1]


def _validate_local_controls(company_row, controls):
    expected = {
        "company_id": company_row.get("Company ID", ""),
        "official_careers_url": company_row.get("Official Careers URL", ""),
        "company_status": company_row.get("Company Status", ""),
        "claimed_by": company_row.get("Claimed By", ""),
        "claim_token": company_row.get("Claim Token", ""),
    }
    if any(not _equivalent(header, controls.get(key, ""), value)
           for key, header, value in (
               ("company_id", "Company ID", expected["company_id"]),
               ("official_careers_url", "Official Careers URL",
                expected["official_careers_url"]),
               ("company_status", "Company Status", expected["company_status"]),
               ("claimed_by", "Claimed By", expected["claimed_by"]),
               ("claim_token", "Claim Token", expected["claim_token"]),
           )):
        raise ValueError("legacy_migration_local_controls_mismatch")


def _reconcile_local_operations(operations, rows, *, repository=None, ordinary_scoped_complete=False):
    """Preserve recognized later review decisions and reject all other drift."""
    migrated, conflicts = [], []
    for source, row in zip(operations, rows):
        operation = copy.deepcopy(source)
        changed = {}
        for mapping_name in ("on_insert", "values"):
            mapping = operation.get(mapping_name, {})
            if not isinstance(mapping, Mapping):
                raise ValueError("legacy_operation_mapping_invalid")
            for header, old_value in tuple(mapping.items()):
                if _equivalent(header, row.get(header, ""), old_value):
                    continue
                preserve_reason = False
                if (ordinary_scoped_complete and operation.get("tab") == "Job History"
                        and header == "Rejection Reason" and repository is not None):
                    [(rid, current)] = repository.matches("Job History", _final_identity(operation))
                    baseline = repository.baseline("Job History", rid)
                    pin = repository.db.execute(
                        "SELECT value FROM manual_choices WHERE tab='Job History' AND row_id=?", (rid,)).fetchone()
                    dirty = repository.db.execute(
                        "SELECT 1 FROM dirty WHERE tab='Job History' AND row_id=? AND header=?",
                        (rid, header)).fetchone()
                    pending = repository.db.execute(
                        "SELECT 1 FROM delivery_attempts WHERE tab='Job History' AND row_id=?",
                        (rid,)).fetchone()
                    conflict = repository.db.execute(
                        "SELECT 1 FROM conflicts WHERE tab='Job History' AND row_id=?",
                        (rid,)).fetchone()
                    preserve_reason = bool(baseline and pin and not dirty and not pending and not conflict
                        and pin[0] in {"Yes", "No"} and pin[0] == current.get("Added to Opportunities?")
                        and _equivalent(header, baseline.get(header, ""), current.get(header, ""))
                        and any(field in source.get("values", {}) and not _equivalent(
                            field, row.get(field, ""), source["values"][field])
                            for field in PROTECTED_DRIFT_FIELDS))
                if (operation.get("tab") != "Job History"
                        or header not in PROTECTED_DRIFT_FIELDS and not preserve_reason):
                    raise ValueError("legacy_local_nonprotected_drift")
                changed[header] = {
                    "legacy_digest": _digest(old_value),
                    "current_digest": _digest(row.get(header, "")),
                }
                mapping.pop(header)
                operation.setdefault("expected", {})[header] = copy.deepcopy(
                    row.get(header, ""))
        if changed:
            if not any(operation.get(key) for key in
                       ("values", "on_insert", "append_notes")):
                raise ValueError("legacy_conflict_removal_emptied_operation")
            conflicts.append({
                "identity_digest": _identity_digest(operation),
                "fields": sorted(changed),
                "legacy_values_digest": _digest({
                    key: changed[key]["legacy_digest"] for key in sorted(changed)}),
                "current_values_digest": _digest({
                    key: changed[key]["current_digest"] for key in sorted(changed)}),
            })
        migrated.append(operation)
    return migrated, conflicts


def _protected_guard_digest(operations, *, ordinary_scoped_complete=False):
    guards = []
    for operation in operations:
        protected = {header: copy.deepcopy(value)
                     for header, value in operation.get("expected", {}).items()
                     if header in PROTECTED_DRIFT_FIELDS or ordinary_scoped_complete and header == "Rejection Reason"}
        if protected:
            guards.append({"tab": operation["tab"],
                           "identity": _final_identity(operation),
                           "guards": protected})
    return _digest(guards)


def _order_remote_projection(repository, operations):
    """Freeze the same tab/row order used by exact Sheets scope planning."""
    from .sheets_sync import ORDER
    ordered = []
    for operation in operations:
        matches = repository.matches(operation["tab"], _final_identity(operation))
        if len(matches) != 1 or operation["tab"] not in ORDER:
            raise ValueError("legacy_migration_remote_order_unresolvable")
        ordered.append((ORDER[operation["tab"]], matches[0][0], operation))
    return [copy.deepcopy(operation) for _tab_order, _row_id, operation
            in sorted(ordered, key=lambda item: (item[0], item[1]))]


def capture_legacy_delivery_evidence(repository, operations):
    """Classify local delivery evidence without inferring remote delivery.

    The result deliberately contains no cell values.  A clean baseline match
    means only that no local difference is pending; observation-only remote
    reconciliation is still required before acknowledgement or cleanup.
    """
    if not isinstance(operations, list) or not operations:
        raise ValueError("legacy_delivery_operations_invalid")
    fields, seen = [], set()
    counts = {"dirty": 0, "baseline_equal": 0,
              "baseline_missing": 0, "baseline_different": 0}
    targets = []
    for operation in operations:
        tab = operation.get("tab")
        identity = _final_identity(operation)
        matches = repository.matches(tab, identity)
        if len(matches) != 1:
            raise ValueError("legacy_delivery_identity_missing_or_ambiguous")
        row_id, current = matches[0]
        label = (tab, row_id)
        if label in seen:
            raise ValueError("legacy_delivery_duplicate_target")
        seen.add(label)
        baseline = repository.baseline(tab, row_id)
        dirty = {header for (header,) in repository.db.execute(
            "SELECT header FROM dirty WHERE tab=? AND row_id=?", label)}
        identity_fields = set(identity)
        selected = set(operation.get("values", {}))
        selected.update(operation.get("on_insert", {}))
        selected.update(operation.get("append_notes", {}))
        selected -= identity_fields
        if not selected:
            raise ValueError("legacy_delivery_selected_fields_missing")
        target = {"tab": tab, "row_id": row_id,
                  "identity_digest": _digest(identity),
                  "fields": sorted(selected)}
        targets.append(target)
        for header in sorted(selected):
            baseline_present = isinstance(baseline, Mapping) and header in baseline
            if header in dirty:
                classification = "dirty"
            elif not baseline_present:
                classification = "baseline_missing"
            elif _equivalent(header, baseline[header], current.get(header, "")):
                classification = "baseline_equal"
            else:
                classification = "baseline_different"
            counts[classification] += 1
            fields.append({
                "tab": tab,
                "row_id": row_id,
                "identity_digest": target["identity_digest"],
                "header": header,
                "dirty": header in dirty,
                "baseline_present": baseline_present,
                # Values remain private, but their canonical presence/value
                # pair is pinned even for dirty fields.  Classification alone
                # cannot distinguish two different prior delivery baselines.
                "baseline_value_digest": _digest({
                    "present": baseline_present,
                    "value": copy.deepcopy(baseline[header])
                    if baseline_present else None,
                }),
                "classification": classification,
            })
    conflict_rows, conflict_details = [], []
    conflict_columns = [row[1] for row in repository.db.execute(
        "PRAGMA table_info(conflicts)")]
    for target in targets:
        for conflict in repository.db.execute(
                "SELECT " + ",".join(conflict_columns)
                + " FROM conflicts WHERE tab=? AND row_id=? ORDER BY header",
                (target["tab"], target["row_id"])):
            detail = dict(zip(conflict_columns, conflict))
            conflict_rows.append({"tab": target["tab"],
                                  "identity_digest": target["identity_digest"],
                                  "header": detail["header"]})
            conflict_details.append(detail)
    attempts = []
    tables = {row[0] for row in repository.db.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}
    if "delivery_attempts" in tables:
        columns = [row[1] for row in repository.db.execute(
            "PRAGMA table_info(delivery_attempts)")]
        if {"tab", "row_id"} <= set(columns):
            for target in targets:
                query = ("SELECT " + ",".join(columns)
                         + " FROM delivery_attempts WHERE tab=? AND row_id=?")
                for row in repository.db.execute(
                        query, (target["tab"], target["row_id"])):
                    attempts.append({name: value for name, value in
                                     zip(columns, row)})
    manual_choices = []
    if "manual_choices" in tables:
        columns = [row[1] for row in repository.db.execute(
            "PRAGMA table_info(manual_choices)")]
        if {"tab", "row_id"} <= set(columns):
            for target in targets:
                query = ("SELECT " + ",".join(columns)
                         + " FROM manual_choices WHERE tab=? AND row_id=?")
                for row in repository.db.execute(
                        query, (target["tab"], target["row_id"])):
                    manual_choices.append({name: value for name, value in
                                           zip(columns, row)})
    # Every retained legacy cursor predates the exact remote-attempt journal.
    # Dirty state is local intent, not proof that Google was never updated, so
    # migration always observes first and never automatically replays a write.
    mode = OBSERVATION_ONLY
    evidence = {
        "version": DELIVERY_EVIDENCE_VERSION,
        "delivery_mode": mode,
        "field_count": len(fields),
        "classification_counts": counts,
        "fields": fields,
        "conflicts": conflict_rows,
        "conflict_evidence_digest": _digest(conflict_details),
        "delivery_attempts_digest": _digest(attempts),
        "delivery_attempt_count": len(attempts),
        "manual_choices_digest": _digest(manual_choices),
        "manual_choice_count": len(manual_choices),
    }
    evidence["evidence_digest"] = _digest(evidence)
    return evidence


def _missing_baselines_are_blank(repository, operations, evidence):
    """Allow only pinned, clean, blank fields to await remote observation.

    A missing baseline is not evidence that a value reached Google.  For a
    blank target, however, observation-only delivery can safely establish that
    fact without replaying a write.  Require both the immutable target and the
    current local value to remain blank.  The full local snapshot, delivery
    evidence, and this check are revalidated at every migration boundary.
    """
    missing = {
        (field["tab"], field["row_id"], field["header"])
        for field in evidence["fields"]
        if field["classification"] == "baseline_missing"
    }
    if not missing:
        return True
    for operation in operations:
        tab = operation.get("tab")
        identity = _final_identity(operation)
        matches = repository.matches(tab, identity)
        if len(matches) != 1:
            return False
        row_id, current = matches[0]
        targets = {}
        for group in ("values", "on_insert"):
            selected = operation.get(group, {})
            if not isinstance(selected, Mapping):
                return False
            for header, value in selected.items():
                if header in targets and not _equivalent(
                        header, targets[header], value):
                    return False
                targets[header] = value
        notes = operation.get("append_notes", {})
        if not isinstance(notes, Mapping):
            return False
        for key in [item for item in missing
                    if item[0] == tab and item[1] == row_id]:
            header = key[2]
            if (header in notes
                    or header not in targets
                    or not _equivalent(header, targets[header], "")
                    or not _equivalent(header, current.get(header, ""), "")):
                return False
            missing.remove(key)
    return not missing


def validate_legacy_delivery_evidence(repository, operations, expected):
    """Re-capture and require the exact separately approved local evidence."""
    current = capture_legacy_delivery_evidence(repository, operations)
    if not isinstance(expected, Mapping) or dict(expected) != current:
        raise ValueError("legacy_delivery_evidence_changed")
    unsupported = current["classification_counts"]
    if (unsupported["baseline_different"]
            or (unsupported["baseline_missing"]
                and not _missing_baselines_are_blank(
                    repository, operations, current))):
        raise ValueError("legacy_delivery_evidence_unverifiable")
    if current["conflicts"]:
        raise ValueError("legacy_delivery_conflict_present")
    # A legacy delivery attempt is an unresolved normal-publisher write.  Its
    # contents may conflict with the frozen target, and observation-only
    # migration must not silently clean up around it.  Reconcile it first.
    if current["delivery_attempt_count"]:
        raise ValueError("legacy_delivery_attempt_unresolved")
    return current


def build_legacy_v2_plan(repository, *, cycle_id, company_id, payload,
                         legacy_plan, cursor, controls, binding, typed_scoped_unsupported=None,
                         ordinary_scoped_complete=False):
    """Return a sealed, non-persisted v2 candidate and sanitized evidence."""
    if (not isinstance(cycle_id, str) or not cycle_id.strip()
            or not isinstance(company_id, str) or not company_id.strip()):
        raise ValueError("legacy_migration_identity_invalid")
    # Only the exact scoped selected publisher supplies this already
    # producer/index-verified typed request. Keep the generic migration
    # inventory status boundary unchanged.
    unsupported = typed_scoped_unsupported is not None
    if unsupported:
        from .wrapper_handoff import _ordinary_failure_request, wrapper_marker
        request = typed_scoped_unsupported
        if (not _ordinary_failure_request(request) or request["cycle_id"] != cycle_id
                or request["company_id"] != company_id or not isinstance(payload, Mapping)
                or payload.get("inventory_status") != "unsupported" or payload.get("jobs") != []
                or not isinstance(legacy_plan, Mapping)
                or legacy_plan.get("final", {}).get("stage") != "unsupported"
                or legacy_plan.get("final", {}).get("outcome_source_revision") != request["source_revision"]
                or not isinstance(legacy_plan.get("operations"), list)
                or len(legacy_plan["operations"]) != 1
                or legacy_plan["operations"][0].get("tab") != "Companies"
                or legacy_plan["operations"][0].get("identity") != {"Company ID":company_id}
                or legacy_plan["operations"][0].get("values", {}).get("Next Action") != wrapper_marker(cycle_id)):
            raise ValueError("legacy_migration_typed_scoped_unsupported_invalid")
    if (not isinstance(payload, Mapping)
            or (payload.get("inventory_status") not in {"complete", "partial"} and not unsupported)
            or not isinstance(payload.get("jobs"), list)
            or not str(payload.get("requested_url") or "").strip()):
        raise ValueError("legacy_migration_inventory_invalid")
    if ordinary_scoped_complete and payload.get("inventory_status") != "complete":
        raise ValueError("legacy_migration_complete_scope_required")
    _legacy_shape(legacy_plan, payload, cursor)
    cycle_id, company_id = cycle_id.strip(), company_id.strip()
    base_binding = _base_binding(
        repository, cycle_id, company_id, payload, legacy_plan, cursor)
    evidence, evidence_digest = _control_evidence(
        controls, company_id, payload["requested_url"])
    first_rows, first_snapshot_digest = _capture_full_snapshot(
        repository, legacy_plan["operations"])
    company_row = _validate_operation_ownership(
        company_id, legacy_plan["operations"], first_rows)
    _validate_local_controls(company_row, controls)
    operations, conflicts = _reconcile_local_operations(
        legacy_plan["operations"], first_rows, repository=repository,
        ordinary_scoped_complete=ordinary_scoped_complete)
    final_rows, final_snapshot_digest = _capture_full_snapshot(
        repository, legacy_plan["operations"])
    if first_snapshot_digest != final_snapshot_digest:
        raise ValueError("legacy_migration_local_snapshot_changed")
    observed = record_fingerprints(
        operations, {tab: [row for operation, row in zip(legacy_plan["operations"], final_rows)
                           if operation.get("tab") == tab]
                     for tab in {operation.get("tab") for operation in legacy_plan["operations"]}},
        include_guard_only=True)
    expected = record_fingerprints(operations, include_guard_only=True)
    if observed != expected:
        raise ValueError("legacy_migrated_selected_fields_mismatch")
    base = {
        "operations": operations,
        "final": copy.deepcopy(legacy_plan["final"]),
        "requested_url": legacy_plan["requested_url"],
        "control_evidence": evidence,
        "control_evidence_version": 1,
        "control_evidence_digest": evidence_digest,
    }
    sealed = _seal_exact_plan_v2(
        base, payload, repository, cycle_id, company_id)
    sealed["record_fingerprint_version"] = 2
    sealed["local_expected_records"] = record_fingerprints(
        sealed["local_operations"], include_guard_only=True)
    sealed["local_expected_records_digest"] = _digest(
        sealed["local_expected_records"])
    sealed["remote_projection"] = _order_remote_projection(
        repository, sealed["remote_projection"])
    sealed["remote_projection_digest"] = _digest(sealed["remote_projection"])
    sealed["remote_records"] = record_fingerprints(
        sealed["remote_projection"], include_guard_only=True)
    sealed["remote_records_digest"] = _digest(sealed["remote_records"])
    guard_digest = _protected_guard_digest(operations, ordinary_scoped_complete=ordinary_scoped_complete)
    exact_binding = {
        **base_binding,
        "inventory_blocked": False,
        "current_local_snapshot_digest": final_snapshot_digest,
        "selected_fields_readback_digest": _digest(observed),
        "protected_guard_digest": guard_digest,
        "approved_conflicts": copy.deepcopy(conflicts),
        "publication_profile": sealed["publication_profile"],
        "publication_schema_digest": sealed["publication_schema_digest"],
    }
    if binding is _BINDING_PREVIEW:
        return copy.deepcopy(exact_binding)
    if not isinstance(binding, Mapping) or dict(binding) != exact_binding:
        raise ValueError("legacy_migration_binding_mismatch")
    migration = {
        "version": MIGRATION_VERSION,
        **exact_binding,
        "protected_fields": sorted(PROTECTED_DRIFT_FIELDS | ({"Rejection Reason"} if ordinary_scoped_complete else set())),
        "protected_conflicts": conflicts,
    }
    sealed["legacy_migration"] = migration
    sealed["plan_digest"] = _exact_plan_digest(sealed)
    report = {
        "version": MIGRATION_VERSION,
        "cycle_id": cycle_id,
        "company_id": company_id,
        "legacy_plan_digest": migration["legacy_plan_digest"],
        "inventory_payload_digest": migration["inventory_payload_digest"],
        "current_local_snapshot_digest": final_snapshot_digest,
        "selected_fields_readback_digest": migration["selected_fields_readback_digest"],
        "protected_guard_digest": guard_digest,
        "legacy_operation_count": migration["legacy_operation_count"],
        "local_operation_count": len(sealed["local_operations"]),
        "remote_operation_count": len(sealed["remote_projection"]),
        "local_only_operation_count": (
            len(sealed["local_operations"]) - len(sealed["remote_projection"])),
        "protected_conflict_count": len(conflicts),
        "protected_conflict_identity_digests": [
            item["identity_digest"] for item in conflicts],
        "plan_digest": sealed["plan_digest"],
        "remote_projection_digest": sealed["remote_projection_digest"],
        "mutation_performed": False,
    }
    return sealed, report


def preview_legacy_migration_binding(repository, *, cycle_id, company_id,
                                     payload, legacy_plan, cursor, controls, typed_scoped_unsupported=None,
                                     ordinary_scoped_complete=False):
    """Return sanitized current pins for a separate human review/approval."""
    return build_legacy_v2_plan(
        repository, cycle_id=cycle_id, company_id=company_id, payload=payload,
        legacy_plan=legacy_plan, cursor=cursor, controls=controls,
        binding=_BINDING_PREVIEW, typed_scoped_unsupported=typed_scoped_unsupported,
        ordinary_scoped_complete=ordinary_scoped_complete)
