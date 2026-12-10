import json
import sqlite3
from portfolio_demo.__main__ import run


def test_production_derived_workflow_from_fixture_to_verified_publication(tmp_path):
    result = run(tmp_path / "run")
    assert result["first_cycle"]["status"] == "Complete with exceptions"
    assert result["resumed_cycle"]["status"] == "Complete"
    assert result["first_cycle"]["cycle_id"] == result["resumed_cycle"]["cycle_id"]
    assert result["parallel_workers_observed"] == 2
    assert {entry["provider"] for entry in result["adapter_outcomes"]} == {"Greenhouse", "Lever"}
    assert result["job_history_rows"] == result["opportunity_rows"] == 2
    assert result["pass_one_finish"]["state"] == result["pass_two_finish"]["state"] == "DRAINED"
    assert result["review_publication_receipts"]["counts"] == {"Written": 2}
    assert result["final_publication"]["pending_cells"] == 0
    run_dir = tmp_path / "run"
    snapshot = json.loads((run_dir / "dashboard-snapshot.json").read_text())
    assert snapshot["sources"]["cycles"]["data"]["complete"] == 2
    assert snapshot["sources"]["companies"]["data"]["monitored_count"] == 2
    assert "Synthetic fixture preview" in (run_dir / "dashboard.html").read_text()
    with sqlite3.connect(run_dir / "jobs.sqlite3") as db:
        names = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"records", "dirty", "events", "company_event_outbox", "delivery_attempts"} <= names
