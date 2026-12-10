"""Production-derived local evidence storage for engineering learning.

Extracted from the private wrapper learning library. The production default
database path and live retrieval/worker integration are intentionally absent.
Callers must provide an explicit local database path and synthetic evidence.
"""
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from contextlib import closing


def key(value):
    return re.sub("[^a-z0-9]", "", Path(value).name.removesuffix(".py").casefold())


def identities(values):
    if isinstance(values, str) or not values or any(not key(v) for v in values):
        raise ValueError("Provide at least one nonempty identity.")
    return sorted({key(v) for v in values})


class CuratedConflict(ValueError):
    """An existing immutable case or evidence object conflicts with the curated record."""


def store(metadata, artifacts, db_path, *, strict=False):
    if not artifacts or any(not isinstance(v,(str,bytes)) for v in artifacts.values()):
        raise ValueError("Supply exact evidence contents.")
    blobs = {}
    pins = {}
    for label, value in artifacts.items():
        data = value.encode() if isinstance(value,str) else value
        digest = hashlib.sha256(data).hexdigest()
        blobs[digest] = data
        pins[label] = digest
    record = dict(metadata, artifacts=pins)
    body = json.dumps(record, sort_keys=True)
    with closing(sqlite3.connect(db_path, timeout=15)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS evidence(sha TEXT PRIMARY KEY, content BLOB NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS cases(id TEXT PRIMARY KEY, metadata TEXT NOT NULL)")
        db.execute("BEGIN IMMEDIATE")
        previous = db.execute("SELECT metadata FROM cases WHERE id=?", (record["id"],)).fetchone()
        if previous and body != previous[0]:
            error = CuratedConflict if strict else ValueError
            raise error("Conflicting reuse of case ID: "+record["id"])
        if strict:
            for sha, data in blobs.items():
                existing = db.execute("SELECT content FROM evidence WHERE sha=?", (sha,)).fetchone()
                if (existing and existing[0] != data) or (previous and not existing):
                    raise CuratedConflict("Conflicting or missing immutable evidence: "+record["id"])
            if previous:
                return "duplicate"
        db.executemany("INSERT OR IGNORE INTO evidence VALUES(?,?)",blobs.items())
        db.execute("INSERT OR IGNORE INTO cases VALUES(?,?)",(record["id"],body))
    return "inserted" if strict else record["id"]


def record_closed(case_id, provider, targets, families, interface, behavior, outcome, diagnostic, artifacts, db_path):
    """Keep exact closed evidence for review; a caller-supplied outcome never promotes a case."""
    if any(not isinstance(v,str) or not v.strip() for v in (case_id,provider,interface,behavior,outcome)):
        raise ValueError("Incomplete closed case identity or outcome.")
    return store(dict(id=case_id,provider=provider,targets=identities(targets),families=identities(families),
                      interface=interface,behavior=behavior,outcome=outcome,diagnostic=diagnostic,
                      grade="history",kind="closed",rank=0),artifacts,db_path)



def read_case(case_id, db_path):
    """Retrieve one explicitly requested historical case and verify its evidence.

    This public-only offline reader adapts the production library's read-only
    SQLite and content-hash verification patterns. It does not select lessons
    for a model, authorize a task, or consult a live service.
    """
    path = Path(db_path).resolve()
    if not path.is_file():
        raise FileNotFoundError(path)
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        row = db.execute("SELECT metadata FROM cases WHERE id=?", (case_id,)).fetchone()
        if row is None:
            return None
        metadata = json.loads(row[0])
        evidence = {}
        for label, pin in metadata["artifacts"].items():
            blob = db.execute("SELECT content FROM evidence WHERE sha=?", (pin,)).fetchone()
            if blob is None or hashlib.sha256(blob[0]).hexdigest() != pin:
                raise CuratedConflict("Historical evidence integrity failure: " + case_id)
            evidence[label] = blob[0]
        return {"metadata": metadata, "evidence": evidence}
