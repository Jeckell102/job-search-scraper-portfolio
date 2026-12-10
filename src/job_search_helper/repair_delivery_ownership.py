"""Durable ownership of the exact Job History rows in a repair delivery."""
import json
import sqlite3

from .repository import RepositoryError, _identity_key

_TABLE = "repair_delivery_targets"


def _target(row):
    return (
        _identity_key("Job Key", row.get("Job Key", "")),
        _identity_key("Company", row.get("Company", "")),
        _identity_key("Official Job URL", row.get("Official Job URL", row.get("Job URL", ""))),
    )


def _targets(plan):
    keys = set()
    aliases = set()
    targets = []
    for operation in plan["remote_projection"]:
        proposed = {**operation.get("on_insert", {}), **operation.get("values", {})}
        key, company, url = _target({**proposed, **operation["identity"]})
        if (operation["tab"] != "Job History" or operation.get("append_if_missing") is not True
                or set(operation["identity"]) != {"Job Key"} or not all((key, company, url))
                or key in keys or (company, url) in aliases):
            raise ValueError("Repair writer requires a distinct new posting for every target.")
        keys.add(key)
        aliases.add((company, url))
        targets.append((key, company, url))
    return sorted(targets)


def claim_repair_targets(local, delivery_id, plan, artifact_sha256):
    """Reserve posting keys and aliases before any local dirty cells exist."""
    targets = _targets(plan)
    if not targets:
        return None
    proof = (plan["plan_digest"], artifact_sha256)
    with local.transaction():
        local.db.execute("""
            CREATE TABLE IF NOT EXISTS repair_delivery_targets (
              delivery_id TEXT NOT NULL, job_key TEXT NOT NULL,
              company TEXT NOT NULL, url TEXT NOT NULL,
              plan_digest TEXT NOT NULL, artifact_sha256 TEXT NOT NULL,
              acknowledgement_id TEXT,
              PRIMARY KEY (delivery_id, job_key)
            )
        """)
        local.db.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS repair_delivery_active_key
            ON repair_delivery_targets (job_key) WHERE acknowledgement_id IS NULL
        """)
        local.db.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS repair_delivery_active_alias
            ON repair_delivery_targets (company, url) WHERE acknowledgement_id IS NULL
        """)
        current = _read_delivery_claim(local, delivery_id, targets, proof)
        if current is not None:
            return current[0]
        try:
            local.db.executemany("""
                INSERT INTO repair_delivery_targets
                    (delivery_id,job_key,company,url,plan_digest,artifact_sha256)
                VALUES (?,?,?,?,?,?)
            """, [(delivery_id, *target, *proof) for target in targets])
        except sqlite3.IntegrityError as error:
            raise RepositoryError("Posting is already reserved by another repair delivery.") from error
    return None


def _read_delivery_claim(local, delivery_id, targets, proof):
    current = local.db.execute("""
        SELECT job_key,company,url,plan_digest,artifact_sha256,acknowledgement_id
        FROM repair_delivery_targets WHERE delivery_id=? ORDER BY job_key
    """, (delivery_id,)).fetchall()
    if not current:
        return None
    if [row[:5] for row in current] != [(*target, *proof) for target in targets]:
        raise ValueError("Repair delivery already reserved different posting targets.")
    acknowledgements = {row[5] for row in current}
    if len(acknowledgements) != 1:
        raise ValueError("Repair delivery has inconsistent target acknowledgement.")
    return (current[0][5],)


def release_repair_targets(local, delivery_id, plan, artifact_sha256, acknowledgement_id):
    """Release only the exact lease whose writer proved durable acknowledgement."""
    if not acknowledgement_id:
        raise ValueError("Repair target release requires the exact acknowledgement.")
    targets = _targets(plan)
    proof = (plan["plan_digest"], artifact_sha256)
    with local.transaction():
        existing = _read_delivery_claim(local, delivery_id, targets, proof)
        if existing is None:
            raise ValueError("Repair delivery has no reserved posting targets to release.")
        if existing[0] is not None:
            if existing[0] != acknowledgement_id:
                raise ValueError("Repair target acknowledgement cannot change.")
            return
        updated = local.db.execute("""
            UPDATE repair_delivery_targets SET acknowledgement_id=?
            WHERE delivery_id=? AND plan_digest=? AND artifact_sha256=?
                AND acknowledgement_id IS NULL
        """, (acknowledgement_id, delivery_id, *proof))
        if updated.rowcount != len(targets):
            raise ValueError("Exact repair target ownership changed before release.")



def outstanding_repair_targets(local):
    """Read outstanding row ownership once for a generic or exact write batch."""
    if not local.db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (_TABLE,),
    ).fetchone():
        return {}, {}
    by_key = {}
    by_alias = {}
    for key, company, url, delivery_id, plan_digest in local.db.execute("""
        SELECT job_key,company,url,delivery_id,plan_digest FROM repair_delivery_targets
        WHERE acknowledgement_id IS NULL
    """):
        by_key[key] = by_alias[company, url] = (delivery_id, plan_digest)
    return by_key, by_alias


def repair_target_owners(targets, row):
    by_key, by_alias = targets
    key, company, url = _target(row)
    return {owner for owner in (by_key.get(key), by_alias.get((company, url))) if owner is not None}


def repair_operation_owners(targets, operation):
    if operation["tab"] not in {"Job History", "Job Evidence", "Opportunities"}:
        return set()
    row = dict(operation["identity"])
    matched = repair_target_owners(targets, row)
    row.update(operation.get("on_insert", {}))
    row.update(operation.get("values", {}))
    return matched | repair_target_owners(targets, row)


def require_repair_publication_owner(local, operations, *, owner=None):
    targets = outstanding_repair_targets(local)
    repair_write = owner is not None and owner[0].startswith("REPAIR-")
    if not any(targets) and not repair_write:
        return
    for operation in operations:
        matched = repair_operation_owners(targets, operation)
        if (repair_write and matched != {owner}) or matched - {owner}:
            raise RepositoryError("Posting is reserved by an unsettled repair delivery.")



def ordinary_pending_counts(local):
    """Count ordinary dirty cells and rows without hiding repair-owned data."""
    own_snapshot = not local.db.in_transaction
    if own_snapshot:
        local.db.execute("BEGIN")
    try:
        return _ordinary_pending_counts(local)
    finally:
        if own_snapshot:
            local.db.execute("ROLLBACK")


def _ordinary_pending_counts(local):
    targets = outstanding_repair_targets(local)
    if not any(targets):
        return local.db.execute("""
            SELECT COALESCE(SUM(cells),0), COUNT(*) FROM
                (SELECT count(*) AS cells FROM dirty GROUP BY tab,row_id)
        """).fetchone()

    cells = rows = 0
    for tab, count, current, baseline in local.db.execute("""
        WITH grouped AS (SELECT tab,row_id,count(*) AS cells FROM dirty GROUP BY tab,row_id)
        SELECT g.tab,g.cells,r.data,b.data FROM grouped g
        JOIN records r ON (r.tab,r.row_id) = (g.tab,g.row_id)
        LEFT JOIN baseline b ON (b.tab,b.row_id) = (g.tab,g.row_id)
    """):
        if tab in {"Job History", "Job Evidence", "Opportunities"} and (
            repair_target_owners(targets, json.loads(current))
            or (baseline and repair_target_owners(targets, json.loads(baseline)))
        ):
            continue
        rows += 1
        cells += count
    return cells, rows
