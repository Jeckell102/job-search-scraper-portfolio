"""Scan-bound Pending insertion observation, in the existing Jobs transaction.

No credentials, remote calls, or spreadsheet schema changes. Unknown publication
outcomes remain unsettled; never turn a lost acknowledgement into a zero.
"""

import re


def valid_cycle(cycle):
    return isinstance(cycle, str) and re.fullmatch(r"CYC-[A-Za-z0-9]{1,32}", cycle) is not None


def enabled(db):
    return db.execute(
        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pending_scan_receipts'"
    ).fetchone() is not None


def begin(db, cycle_id, started_at):
    if not valid_cycle(cycle_id):
        raise ValueError("Invalid Pending scan cycle")
    db.execute("""CREATE TABLE IF NOT EXISTS pending_scan_coverage (
        cycle_id TEXT PRIMARY KEY, started_at TEXT NOT NULL, coverage_complete INTEGER NOT NULL DEFAULT 1, sealed_at TEXT)""")
    db.execute("""CREATE TABLE IF NOT EXISTS pending_scan_receipts (
        cycle_id TEXT NOT NULL, job_key TEXT NOT NULL, row_id INTEGER NOT NULL,
        attempted INTEGER NOT NULL DEFAULT 0,
        state TEXT NOT NULL DEFAULT 'unsettled'
            CHECK(state IN ('unsettled','confirmed','excluded')),
        confirmed_at TEXT, PRIMARY KEY(cycle_id, job_key))""")
    db.execute("""CREATE INDEX IF NOT EXISTS pending_scan_receipts_row
                  ON pending_scan_receipts(row_id, job_key, state)""")
    db.execute("INSERT INTO pending_scan_coverage(cycle_id,started_at) VALUES (?,?)", (cycle_id, started_at))


def unseal(db, cycle_id):
    db.execute("UPDATE pending_scan_coverage SET sealed_at=NULL WHERE cycle_id=?", (cycle_id,))


def seal(db, cycle_id, completed_at):
    db.execute("UPDATE pending_scan_coverage SET sealed_at=? WHERE cycle_id=?", (completed_at, cycle_id))


def capture(db, cycle_id, row_id, row):
    if row.get("Added to Opportunities?") != "Pending":
        return
    key = row.get("Job Key")
    if not isinstance(key, str) or not key:
        db.execute("UPDATE pending_scan_coverage SET coverage_complete=0 WHERE cycle_id=?", (cycle_id,))
        return
    prior = db.execute("SELECT row_id FROM pending_scan_receipts WHERE cycle_id=? AND job_key=?", (cycle_id,key)).fetchone()
    if prior is not None and prior[0] != row_id:
        db.execute("UPDATE pending_scan_coverage SET coverage_complete=0 WHERE cycle_id=?", (cycle_id,))
        return
    db.execute("""INSERT INTO pending_scan_receipts(cycle_id,job_key,row_id)
                  VALUES (?,?,?) ON CONFLICT(cycle_id,job_key) DO NOTHING""",
               (cycle_id, key, row_id))


def covered(db, cycle_id):
    return enabled(db) and db.execute(
        "SELECT 1 FROM pending_scan_coverage WHERE cycle_id=?", (cycle_id,)
    ).fetchone() is not None


def mark_attempt(db, row_id, job_key):
    """Return the exact previously unsettled row and its first-attempt proof."""
    rows = db.execute(
        "SELECT cycle_id,attempted FROM pending_scan_receipts "
        "WHERE row_id=? AND job_key=? AND state='unsettled'", (row_id, job_key)
    ).fetchall()
    if len(rows) != 1:
        return None
    cycle, prior = rows[0]
    db.execute("UPDATE pending_scan_receipts SET attempted=1 WHERE cycle_id=? AND job_key=?",
               (cycle, job_key))
    return cycle, not prior


def acknowledge(db, receipt, job_key, inserted, actual, confirmed_at):
    """Only a successful remote append with exact Pending acknowledgement counts.

    If an earlier write may have completed, a no-op or different status on replay
    cannot prove the original outcome. Leave it unsettled.
    """
    if receipt is None or inserted is None or actual.get("Job Key") != job_key:
        return
    cycle, first = receipt
    if inserted.get(job_key) == "Pending" and actual.get("Added to Opportunities?") == "Pending":
        state = "confirmed"
    elif first:
        # Successful fresh remote preparation proved either an existing row
        # or an append with a non-Pending status.
        state = "excluded"
    else:
        return
    db.execute("""UPDATE pending_scan_receipts SET state=?,confirmed_at=?
                  WHERE cycle_id=? AND job_key=? AND state='unsettled'""",
               (state, confirmed_at if state == "confirmed" else None, cycle, job_key))


def reset_preflight(db, receipts):
    # Only the first attempt of this known-unsent batch may be undone.
    for key, (cycle, first) in receipts.items():
        if first:
            db.execute("""UPDATE pending_scan_receipts SET attempted=0
                          WHERE cycle_id=? AND job_key=? AND state='unsettled'""", (cycle, key))
