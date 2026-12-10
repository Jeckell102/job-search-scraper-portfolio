"""Credential-free replay of the production engine, storage and review workflow."""
from argparse import ArgumentParser
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
from threading import Barrier, Lock
from urllib.parse import parse_qs, urlsplit
import json
import sqlite3

from job_search_helper.ats import HTTPResponse, fetch_inventory
from job_search_helper.engine import Engine, State
from job_search_helper.inbox import InventoryInbox
from job_search_helper.sqlite_repository import SQLiteRepository
from job_search_helper.repository import MemoryRepository
from job_search_helper.sqlite_bootstrap import bootstrap
from job_search_helper.sheets_sync import SheetsSynchronizer
from job_search_helper.sync_cli import cycle as publish_cycle
from job_search_helper.review_queue import export_review_queues
from job_search_helper.review_runtime import Runtime
from job_search_helper.review_writeback import sync_pending
from job_search_helper.review_publication import publish_reviews
from job_search_helper.review_controls import refresh_sheet_controls

COMPANIES = [
    {"Company": "Fictional Orbitworks", "Company ID": "DEMO-GH", "Company Status": "Active",
     "ATS / Source": "Greenhouse", "Official Careers URL": "https://boards.greenhouse.io/demo-orbitworks"},
    {"Company": "Fictional Rivermill", "Company ID": "DEMO-LV", "Company Status": "Active",
     "ATS / Source": "Lever", "Official Careers URL": "https://jobs.lever.co/demo-rivermill"},
]
DESCRIPTION = ("Lead customer deployments, integration, and technical discovery. "
               "Permanent role; annual base salary $150,000–$190,000. Explicit Remote, US location.")
TITLE = "Field Solutions Engineering Lead"
CLAIM_FIELDS = ("job_key", "source_hash", "claim_token", "input_version")


class FixtureTransport:
    def __init__(self, provider, incomplete=False):
        self.provider, self.incomplete = provider, incomplete
        self.calls = []

    def get(self, url):
        self.calls.append(url)
        address = urlsplit(url)
        if self.provider == "Greenhouse":
            if address.hostname not in {"boards-api.greenhouse.io", "job-boards-api.greenhouse.io"}:
                raise AssertionError("Unexpected fixture host")
            data = {"jobs": [
                {"id": 101, "title": TITLE, "location": {"name": "Remote, US"},
                 "absolute_url": "https://boards.greenhouse.io/demo-orbitworks/jobs/101",
                 "content": DESCRIPTION, "departments": [{"name": "Engineering"}]},
                {"id": 102, "title": "Software Engineer", "location": {"name": "Remote, US"},
                 "absolute_url": "https://boards.greenhouse.io/demo-orbitworks/jobs/102",
                 "content": "Fictional development role.", "departments": []},
            ], "meta": {"total": 3 if self.incomplete else 2}}
        else:
            if address.hostname != "api.lever.co":
                raise AssertionError("Unexpected fixture host")
            skip = int(parse_qs(address.query).get("skip", ["0"])[0])
            data = [] if skip else [{"id": "demo-201", "text": TITLE,
                "categories": {"location": "Remote, US", "department": "Solutions"},
                "descriptionPlain": DESCRIPTION, "lists": [],
                "hostedUrl": "https://jobs.lever.co/demo-rivermill/demo-201",
                "workplaceType": "remote"}]
        return HTTPResponse(200, json.dumps(data).encode(), {})


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2, default=str) + "\n", encoding="utf-8")


def run(destination):
    destination = destination.resolve()
    destination.mkdir(parents=True, exist_ok=True)
    if any(destination.iterdir()):
        raise ValueError("Provide a new, empty output directory")
    calls, outcomes = [], []
    lock = Lock()
    first_wave = Barrier(2, timeout=10)
    phase = 1

    def fetch(provider, url, cid, name):
        with lock:
            current = phase
        # Prove two independent fetch workers overlap instead of assuming concurrency.
        if current == 1:
            first_wave.wait()
        transport = FixtureTransport(provider, incomplete=current == 1 and provider == "Greenhouse")
        inventory = fetch_inventory(provider, url, cid, name, transport=transport,
                                    discovery_transport=transport)
        with lock:
            calls.extend(transport.calls)
            outcomes.append({"phase": current, "provider": provider, "status": inventory.status,
                             "normalized_jobs": len(inventory.jobs)})
        return inventory

    remote = MemoryRepository({"Companies": COMPANIES})
    remote.spreadsheet_id = "synthetic-workbook"
    file = destination / "jobs.sqlite3"
    bootstrap(remote, file, shadow=False)
    with ExitStack() as stack:
        repo = SQLiteRepository(file, remote.spreadsheet_id)
        stack.callback(repo.close)
        state = State(destination / "cycles.db")
        stack.callback(state.close)
        inbox = InventoryInbox(destination / "inventories.db", remote.spreadsheet_id)
        stack.callback(inbox.close)
        engine = Engine(repo, state, fetcher=fetch, batch_size=2, inbox=inbox,
                        error_log_path=destination / "errors.jsonl")
        cycle_id = engine.start_cycle([c["Company ID"] for c in COMPANIES])
        initial = engine.resume_parallel(cycle_id, fetch_workers=2)
        first_state = state.cycle(cycle_id)
        assert {c["stage"] for c in first_state["companies"].values()} == {"partial", "complete"}, first_state
        phase = 2
        final = engine.resume_parallel(cycle_id, retry_blocked=True, fetch_workers=2)
        second_state = state.cycle(cycle_id)
        assert all(c["stage"] == "complete" for c in second_state["companies"].values()), second_state
        # Publish local dirty data using the actual three-way synchronizer to an
        # in-memory synthetic remote; no Google identity or client is constructed.
        published = publish_cycle(SheetsSynchronizer(repo, remote))
        assert published["pending_cells"] == 0, published
        assert len(remote.read("Job History")) == 2
        queue = destination / "review"
        export_review_queues(repo, queue)
        runtime = Runtime(queue)
        stack.callback(runtime.close)
        refresh_sheet_controls(runtime, local=repo, remote=remote)
        owner = runtime.start(1)["run_id"]
        claims = runtime.next(1, owner)["items"]
        if claims:
            runtime.submit(1, owner, [
                {**{k: item[k] for k in CLAIM_FIELDS}, "decision": "RESCUE",
                 "reason": "Synthetic mock adapter: fictional title merits review."}
                for item in claims])
        first_finish = runtime.finish(1, owner)
        assert first_finish["state"] == "DRAINED", first_finish
        owner = runtime.start(2)["run_id"]
        items = runtime.next(2, owner, limit=2, repo=repo)["items"]
        assert len(items) == 2, items
        runtime.submit(2, owner, [
            {**{k: item[k] for k in CLAIM_FIELDS}, "decision": "Accept",
             "fit_level": "Strong", "reason": "Synthetic mock adapter: explicit deployment experience.",
             "location_check": {"status": "verified_us", "source_value": "Remote, US",
                                "evidence": "Explicit fictional Remote, US location."},
             "policy_conflicts": []} for item in items])
        delivery = sync_pending(runtime, 2, owner, repo=repo,
                                lock_path=destination / "review.lock")
        assert delivery["counts"] == {"Written": 2}, delivery
        review_publish = publish_reviews(runtime, 2, owner, local=repo, remote=remote,
                                         lock_path=destination / "publication.lock")
        assert review_publish["counts"] == {"Written": 2}, review_publish
        second_finish = runtime.finish(2, owner)
        assert second_finish["state"] == "DRAINED", second_finish
        review = runtime.status(2, owner)
        reviewed = repo.status()
        assert reviewed["pending_cells"] == 0, reviewed
        assert len(remote.read("Opportunities")) == 2
        result = {"label": "SYNTHETIC DEMONSTRATION — no live job data, Google writes or model calls",
                  "companies": len(COMPANIES), "providers": ["Greenhouse", "Lever"],
                  "parallel_workers_observed": 2, "adapter_outcomes": outcomes,
                  "first_cycle": initial, "resumed_cycle": final, "publication": published,
                  "review_delivery": delivery, "review_status": review,
                  "review_publication_receipts": review_publish, "pass_one_finish": first_finish,
                  "pass_two_finish": second_finish,
                  "final_publication": reviewed,
                  "job_history_rows": len(remote.read("Job History")),
                  "opportunity_rows": len(remote.read("Opportunities")),
                  "transport_calls": len(calls)}
        write_json(destination / "results.json", result)

    # Use real read-only projections and real dashboard renderer. Optional
    # native hardware/queue sources remain unavailable, not fabricated.
    from monitoring_dashboard.scraper_sources import collect_summaries, collect_pending_dates
    from monitoring_dashboard.contract import normalize
    from monitoring_dashboard.render import render
    now = datetime.now(timezone.utc)
    sources = collect_summaries(file, now)
    sources["pending_dates"] = collect_pending_dates(file, now)
    snapshot = {"version": 1, "sources": sources}
    write_json(destination / "dashboard-snapshot.json", snapshot)
    (destination / "dashboard.html").write_text(render(normalize(snapshot, now), fixture=True), encoding="utf-8")
    return result


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = run(args.output)
    print(json.dumps({k: result[k] for k in ("label", "companies", "providers",
                     "parallel_workers_observed", "job_history_rows", "opportunity_rows")}, indent=2))


if __name__ == "__main__":
    main()
