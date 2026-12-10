import json
import sqlite3
import pytest

from engineering_evidence.coordinator_evidence import evidence_fingerprint, manifest_digest
from engineering_evidence.wrapper_library import CuratedConflict, record_closed, store


def test_manifest_is_order_independent():
    assert manifest_digest({"a": "1", "b": "2"}) == manifest_digest({"b": "2", "a": "1"})


def test_evidence_is_stable_and_failed_observation_is_not_success():
    a = {"name": "code_test", "result": {"ok": True, "elapsed": 1, "result": {"output": "2 passed in 0.1s"}}}
    b = {"name": "code_test", "result": {"ok": True, "elapsed": 2, "result": {"output": "2 passed in 0.8s"}}}
    assert evidence_fingerprint(a) == evidence_fingerprint(b)
    assert evidence_fingerprint({"result": {"ok": False}}) is None


def test_immutable_case_and_evidence_deduplication(tmp_path):
    db = tmp_path / "synthetic.sqlite"
    assert store({"id": "example"}, {"test": "fictional result"}, db, strict=True) == "inserted"
    assert store({"id": "example"}, {"test": "fictional result"}, db, strict=True) == "duplicate"
    with pytest.raises(CuratedConflict):
        store({"id": "example"}, {"test": "different result"}, db, strict=True)
    with sqlite3.connect(db) as conn:
        assert conn.execute("select count(*) from evidence").fetchone()[0] == 1


def test_closed_case_stays_history_not_qualification(tmp_path):
    db = tmp_path / "synthetic.sqlite"
    record_closed("case-1", "fictional", ["example"], ["family"], "fixture", "test",
                  "failed", "synthetic diagnostic", {"report": "fictional result"}, db)
    with sqlite3.connect(db) as conn:
        case = json.loads(conn.execute("select metadata from cases").fetchone()[0])
    assert case["grade"] == "history"
    assert case["rank"] == 0
