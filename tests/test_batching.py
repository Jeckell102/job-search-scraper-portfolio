"""Failure/recovery and request-count acceptance checks; entirely offline."""
import copy
from contextlib import redirect_stdout, redirect_stderr
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from job_search_helper import cli
from job_search_helper.ats import Inventory
from job_search_helper.batching import PlanningRepository
from job_search_helper.core import POLICY_VERSION, excluded_title, plain_text
from job_search_helper.engine import Engine, State
from job_search_helper.repository import GoogleRepository, MemoryRepository, RepositoryError, SCHEMAS
from test_engine import company, posting
from test_repository import FakeSheets


class StatefulSheets(FakeSheets):
    """Apply actual updateCells requests to an in-memory Sheets service."""
    def batchUpdate(self, **kwargs):
        self.batches.append(copy.deepcopy(kwargs))
        outer = self
        class Response:
            def execute(self):
                if outer.write_error:
                    raise outer.write_error
                saved = copy.deepcopy(outer.sheets)
                for request in kwargs["body"]["requests"]:
                    if "updateCells" in request:
                        update = request["updateCells"]
                        start = update["start"]
                        sheet = next(s for s in saved if s["properties"]["sheetId"] == start["sheetId"])
                        rows = sheet["data"][0]["rowData"]
                        for i, row in enumerate(update["rows"], start["rowIndex"]):
                            while len(rows) <= i:
                                rows.append({"values": []})
                            values = rows[i]["values"]
                            for j, cell in enumerate(row["values"], start["columnIndex"]):
                                while len(values) <= j:
                                    values.append({})
                                values[j]["userEnteredValue"] = copy.deepcopy(cell["userEnteredValue"])
                                values[j]["effectiveValue"] = copy.deepcopy(cell["userEnteredValue"])
                    elif "setBasicFilter" in request:
                        value = request["setBasicFilter"]["filter"]
                        sheet = next(s for s in saved if s["properties"]["sheetId"] == value["range"]["sheetId"])
                        sheet["basicFilter"] = copy.deepcopy(value)
                    elif "appendDimension" in request:
                        update = request["appendDimension"]
                        sheet = next(s for s in saved if s["properties"]["sheetId"] == update["sheetId"])
                        sheet["properties"]["gridProperties"]["rowCount"] += update["length"]
                    elif "updateTable" in request:
                        table = request["updateTable"]["table"]
                        old = next(t for s in saved for t in s["tables"] if t["tableId"] == table["tableId"])
                        old["range"] = table["range"]
                    else:
                        raise AssertionError("Unexpected write operation")
                outer.sheets = saved
                return {}
        return Response()


class BatchTests(unittest.TestCase):
    def setUp(self):
        self.state = State()
        self.addCleanup(self.state.close)
        self.repo = MemoryRepository({"Companies": [company()]})
        self.jobs = [posting(str(i)) for i in range(61)]
        self.fetch_count = 0
        self.engine = Engine(self.repo, self.state, fetcher=self.fetch, batch_size=25)
        self.output = io.StringIO()
        capture = redirect_stdout(self.output)
        capture.__enter__()
        self.addCleanup(capture.__exit__, None, None, None)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

    def fetch(self, *args):
        self.fetch_count += 1
        return Inventory("complete", copy.deepcopy(self.jobs))

    def start(self):
        return self.engine.start_cycle(["C-1"])

    def pending(self, cycle):
        return [row for row in self.repo.read("Job History") if row.get("Review Status") == "Needs Review"]

    def index(self, cycle):
        return self.state.cycle(cycle)["companies"]["C-1"].get("next_job_index", 0)

    def test_61_jobs_saved_in_three_batches_with_progress(self):
        cycle = self.start()
        original = self.repo.commit
        batches = []
        def commit(ops):
            if any(op["tab"] == "Job History" for op in ops):
                batches.append(copy.deepcopy(ops))
            return original(ops)
        with patch.object(self.repo, "commit", side_effect=commit):
            result = self.engine.resume(cycle)
        self.assertEqual([sum(op["tab"] == "Job History" for op in b) for b in batches], [25, 25, 11])
        self.assertEqual(result["pending_reviews"], 61)
        self.assertEqual(result["status"], "Complete")
        self.assertEqual(self.index(cycle), 61)
        self.assertIn("saved 25/61", self.output.getvalue())
        self.assertIn("saved 61/61", self.output.getvalue())

    def test_failed_second_batch_resumes_saved_inventory_without_duplicates(self):
        cycle = self.start()
        original = self.repo.commit
        attempts = 0
        def commit(ops):
            nonlocal attempts
            if any(op["tab"] == "Job History" for op in ops):
                attempts += 1
                if attempts == 2:
                    raise TimeoutError("Simulated transport failure")
            return original(ops)
        with patch.object(self.repo, "commit", side_effect=commit), self.assertRaises(TimeoutError):
            self.engine.resume(cycle)
        self.assertEqual(self.index(cycle), 25)
        self.assertEqual(len(self.repo.read("Job History")), 25)
        self.assertEqual(len(self.pending(cycle)), 25)
        self.engine.resume(cycle)
        # The legacy no-inbox path refetches; durable no-refetch recovery is
        # exercised by test_durable_inbox and test_local_pipeline.
        self.assertEqual(self.fetch_count, 2)
        self.assertEqual(self.index(cycle), 61)
        rows = self.repo.read("Job History")
        self.assertEqual(len(rows), 61)
        self.assertEqual(len({r["Job Key"] for r in rows}), 61)

    def test_remote_success_lost_response_replay_repairs_queue(self):
        cycle = self.start()
        original = self.repo.commit
        def commit(ops):
            result = original(ops)
            if any(op["tab"] == "Job History" for op in ops):
                raise TimeoutError("Server committed; response was lost")
            return result
        with patch.object(self.repo, "commit", side_effect=commit), self.assertRaises(TimeoutError):
            self.engine.resume(cycle)
        self.assertEqual(self.index(cycle), 0)
        self.assertEqual(len(self.pending(cycle)), 25)
        self.assertEqual(len(self.repo.read("Job History")), 25)
        self.engine.resume(cycle)
        self.assertEqual(len(self.pending(cycle)), 61)
        self.assertEqual(len(self.repo.read("Job History")), 61)
        self.assertEqual(self.fetch_count, 2)

    def test_local_checkpoint_failure_replays_acknowledged_batch(self):
        cycle = self.start()
        with patch.object(self.state, "apply_buffer", side_effect=OSError("disk full")), self.assertRaises(OSError):
            self.engine.resume(cycle)
        self.assertEqual(self.index(cycle), 0)
        self.assertEqual(len(self.repo.read("Job History")), 25)
        self.engine.resume(cycle)
        self.assertEqual(len(self.pending(cycle)), 61)
        self.assertEqual(len(self.repo.read("Job History")), 61)

    def test_ctrl_c_mid_plan_saves_neither_partial_rows_nor_checkpoint(self):
        cycle = self.start()
        original = self.engine._stage_posting
        count = 0
        def stage(*args):
            nonlocal count
            count += 1
            if count == 8:
                raise KeyboardInterrupt()
            return original(*args)
        with patch.object(self.engine, "_stage_posting", side_effect=stage), self.assertRaises(KeyboardInterrupt):
            self.engine.resume(cycle)
        self.assertEqual(self.index(cycle), 0)
        self.assertEqual(self.pending(cycle), [])
        self.assertEqual(self.repo.read("Job History"), [])
        self.assertIs(self.engine.repo, self.repo)
        self.assertIs(self.engine.state, self.state)
        self.engine.resume(cycle)
        self.assertEqual(len(self.pending(cycle)), 61)

    def test_new_pause_between_batches_preserves_first_checkpoint(self):
        cycle = self.start()
        original = self.repo.commit
        def commit(ops):
            result = original(ops)
            if any(op["tab"] == "Job History" for op in ops):
                tables = self.repo.tables
                tables["Companies"][0]["Company Status"] = "Paused"
                self.repo._sheets = MemoryRepository(tables)._sheets
            return result
        with patch.object(self.repo, "commit", side_effect=commit), self.assertRaisesRegex(ValueError, "paused"):
            self.engine.resume(cycle)
        self.assertEqual(self.index(cycle), 25)
        self.assertEqual(len(self.pending(cycle)), 25)

    def test_formula_conflict_rejects_whole_batch_before_checkpoint(self):
        self.jobs = self.jobs[:2]
        cycle = self.start()
        self.repo.commit([{"tab": "Job History", "identity": {"Job Key": "c-1:greenhouse:1"},
                           "values": {"Company": "Acme", "Job Title": "old"}, "append_if_missing": True}])
        sheet = self.repo._sheets["Job History"]
        col = sheet.headers.index("Job Title")
        sheet.cells[(1, col)] = {"userEnteredValue": {"formulaValue": '="old"'},
                                 "effectiveValue": {"stringValue": "old"}}
        before = self.repo.read("Job History")
        with self.assertRaises(RepositoryError):
            self.engine.resume(cycle)
        self.assertEqual(self.repo.read("Job History"), before)
        self.assertEqual(self.index(cycle), 0)
        self.assertEqual(self.pending(cycle), [])

    def test_blacklisted_jobs_do_not_create_history_or_discard_existing_opportunities(self):
        self.jobs = [posting("1", title="Software Engineer"), posting("2")]
        existing = {"Company": "Acme", "Job Title": self.jobs[0]["title"],
                    "Job URL": self.jobs[0]["url"], "Application Status": "Applied",
                    "Date Applied": "2026-09-01", "Notes": "My note"}
        tables = self.repo.tables
        tables["Opportunities"] = [existing]
        self.repo._sheets = MemoryRepository(tables)._sheets
        before = self.repo.read("Opportunities")
        cycle = self.start()
        self.engine.resume(cycle)
        self.assertEqual(len(self.pending(cycle)), 1)
        self.assertEqual(len(self.repo.read("Job History")), 1)
        self.assertEqual(self.repo.read("Companies")[0]["Last Inventory Count"], 2)
        self.assertEqual(self.repo.read("Opportunities"), before)
        # Full filtered evidence retention is tested through InventoryInbox in
        # test_title_audit, the current runtime rather than retired State reviews.

    def test_current_scan_legacy_import_fails_explicitly_without_writes(self):
        self.jobs = self.jobs[:1]
        cycle = self.start()
        self.engine.resume(cycle)
        path = Path(self.temp.name) / "decisions.jsonl"
        path.write_text(json.dumps({"job_key": "c-1:greenhouse:0", "decision": "accept"}) + "\n")
        before = self.repo.tables
        with self.assertRaisesRegex(ValueError, "job-search-reviewer submit"):
            self.engine.import_decisions(cycle, path)
        self.assertEqual(self.repo.tables, before)

    def test_repeated_completed_scan_does_not_duplicate_history_or_evidence(self):
        cycle = self.start()
        self.engine.resume(cycle)
        before = self.repo.tables
        self.engine.resume(cycle)
        self.assertEqual(self.repo.tables, before)
        self.assertEqual(self.fetch_count, 1)
        self.assertEqual(len(self.repo.read("Job History")), 61)
        self.assertEqual(len(self.repo.read("Job Evidence")), 61)

    def test_fresh_commit_preserves_manual_edits_after_planning_read(self):
        self.jobs = self.jobs[:1]
        cycle = self.start()
        self.engine.resume(cycle)
        tables = self.repo.tables
        tables["Job History"][0]["Added to Opportunities?"] = "Yes"
        self.repo._sheets = MemoryRepository(tables)._sheets
        self.engine.sync_manual_opportunities()
        planner = PlanningRepository(self.repo)
        tables = self.repo.tables
        tables["Opportunities"][0].update({"Application Status": "Not Interested", "Notes": "Just entered"})
        self.repo._sheets = MemoryRepository(tables)._sheets
        def plan():
            self.engine.repo.commit([{"tab": "Opportunities", "identity": {"Company": "Acme", "Job URL": self.jobs[0]["url"]},
                                     "values": {"Location": "Florida"}, "append_notes": {"Notes": "Scanner update"}}])
        self.engine._planned_batch(planner, plan)
        row = self.repo.read("Opportunities")[0]
        self.assertEqual(row["Application Status"], "Not Interested")
        self.assertEqual(row["Notes"], "Just entered\n\nScanner update")
        self.assertEqual(planner.read("Opportunities")[0], row)

    def test_history_url_index_preserves_aliases_and_tracks_planned_updates(self):
        from job_search_helper.batching import PlanningRepository
        from job_search_helper.repository import MemoryRepository
        rows = [
            {'Company': 'Acme', 'Job Key': 'old', 'Official Job URL': 'https://example.com/jobs/1?utm_source=old'},
            {'Company': 'Peer', 'Job Key': 'peer', 'Official Job URL': 'https://example.com/jobs/1'},
            {'Company': 'Acme', 'Job Key': 'invalid', 'Official Job URL': 'not a URL'},
        ]
        planner = PlanningRepository(MemoryRepository({'Job History': rows}))
        self.assertEqual([row['Job Key'] for row in planner.history_candidates(
            ' ACME ', 'provider', 'https://example.com/jobs/1')], ['old'])
        planner.commit([{'tab': 'Job History', 'identity': {'Job Key': 'old'},
                         'values': {'Official Job URL': 'https://example.com/jobs/2'}}])
        self.assertEqual(planner.history_candidates('Acme', 'provider', 'https://example.com/jobs/1'), [])
        self.assertEqual([row['Job Key'] for row in planner.history_candidates(
            'Acme', 'provider', 'https://example.com/jobs/2')], ['old'])

    def test_cached_identity_error_names_tab_and_identity(self):
        repo = MemoryRepository({"Job History": [
            {"Company": "Saildrone", "Job Title": "One", "Job Key": "duplicate"},
            {"Company": "Saildrone", "Job Title": "Two", "Job Key": "duplicate"},
        ]})
        planner = PlanningRepository(repo)
        with self.assertRaisesRegex(RepositoryError, "Ambiguous cached identity in Job History") as ctx:
            planner.commit([{"tab": "Job History", "identity": {"Job Key": "duplicate"},
                             "values": {"Last Checked": "2026-09-24"}}])
        message = str(ctx.exception)
        self.assertIn("Job Key='duplicate'", message)
        self.assertIn("matched 2 rows", message)
        self.assertIn("Saildrone", message)

    def test_duplicate_legacy_keys_migrate_by_unique_job_url(self):
        saildrone = company("Saildrone", "COMP-97330")
        saildrone["Official Careers URL"] = "https://www.saildrone.com/careers/available-jobs"
        legacy_key = "saildrone|url:https://www.saildrone.com/careers/available-jobs"
        jobs = [
            posting(str(identifier), company_id="COMP-97330", company="Saildrone",
                    url=f"https://www.saildrone.com/careers/available-jobs?gh_jid={identifier}",
                    title=title)
            for identifier, title in ((4382651009, "Mission Manager"),
                                      (4400908009, "Technical Operations Engineer"),
                                      (4415102009, "Product Manager"))
        ]
        repo = MemoryRepository({
            "Companies": [saildrone],
            "Job History": [
                {"Company": "Saildrone", "Job Title": job["title"],
                 "Job Key": legacy_key, "Requisition ID": job["posting_id"],
                 "Official Job URL": job["url"]}
                for job in jobs
            ],
        })
        planner = PlanningRepository(repo)
        state = State()
        self.addCleanup(state.close)
        engine = Engine(planner, state)
        cycle = {"id": "CYC-LEGACY", "companies": {
            "COMP-97330": {"source_url": saildrone["Official Careers URL"]}
        }}

        for job in jobs:
            engine._stage_posting(cycle, saildrone, job)

        history_ops = [op for op in planner.operations if op["tab"] == "Job History"]
        self.assertEqual(len(history_ops), 3)
        self.assertEqual(len(planner.operations), 6)
        for operation, job in zip(history_ops, jobs):
            self.assertEqual(operation["identity"], {
                "Company": "Saildrone", "Official Job URL": job["url"]})
            self.assertEqual(operation["values"]["Prior Job Key"], legacy_key)
            self.assertEqual(operation["values"]["Job Key"],
                             f"comp-97330:greenhouse:{job['posting_id']}")
            self.assertFalse(operation["append_if_missing"])

        repo.commit(planner.operations)
        rows = repo.read("Job History")
        self.assertEqual(len(rows), 3)
        self.assertEqual(len({row["Job Key"] for row in rows}), 3)
        self.assertEqual({row["Prior Job Key"] for row in rows}, {legacy_key})

    def test_legacy_url_migration_refuses_different_requisition(self):
        old = posting("OLD", url="https://example.com/careers?gh_jid=shared")
        repo = MemoryRepository({"Companies": [company()], "Job History": [{
            "Company": "Acme", "Job Title": old["title"], "Job Key": "legacy",
            "Requisition ID": "OLD", "Official Job URL": old["url"],
        }]})
        engine = Engine(PlanningRepository(repo), State())
        self.addCleanup(engine.state.close)
        replacement = posting("NEW", url=old["url"])

        with self.assertRaisesRegex(ValueError, "[Mm]anual disambiguation"):
            engine._stage_posting({"id": "CYC", "companies": {
                "C-1": {"source_url": company()["Official Careers URL"]}
            }}, company(), replacement)


class RequestAndFilterTests(unittest.TestCase):
    def test_448_job_google_staging_uses_under_150_requests(self):
        from sheets_fixture import RangeSheets
        service = RangeSheets({"Companies": [company()]})
        repo = GoogleRepository(service, "fixture-id", min_request_interval=0)
        state = State()
        self.addCleanup(state.close)
        engine = Engine(repo, state, batch_size=25, fetcher=lambda *args: Inventory("complete", [posting(str(i)) for i in range(448)]))
        with redirect_stdout(io.StringIO()):
            cycle = engine.start_cycle(["C-1"])
            result = engine.resume(cycle)
        request_count = len(service.get_calls) + len(service.batches)
        self.assertLess(request_count, 150)
        self.assertEqual(result["pending_reviews"], 448)
        history_id = service.sheet("Job History")["properties"]["sheetId"]
        history_batches = [batch for batch in service.batches if any(
            r.get("updateCells", {}).get("start", {}).get("sheetId") == history_id for r in batch["body"]["requests"])]
        self.assertEqual(len(history_batches), 18)
        self.assertEqual(len(repo.read("Job History")), 448)

    def test_large_payload_refused_before_write(self):
        service = FakeSheets()
        repo = GoogleRepository(service, "fixture-id", min_request_interval=0)
        operations = [{"tab": "Job History", "identity": {"Job Key": str(i)}, "append_if_missing": True,
                       "values": {"Review Notes": "x" * 44_000, "Current Snapshot": "y" * 44_000}}
                      for i in range(25)]
        with self.assertRaisesRegex(RepositoryError, "--batch-size"):
            repo.commit(operations)
        self.assertEqual(service.batches, [])

    def test_all_tab_lookup_uses_two_reads_and_excludes_prompt(self):
        service = FakeSheets()
        repo = GoogleRepository(service, "fixture-id", min_request_interval=0)
        self.assertEqual(set(repo.read_many(SCHEMAS)), set(SCHEMAS))
        self.assertEqual(len(service.get_calls), 2)
        self.assertNotIn("Prompt Library", json.dumps(service.get_calls))

    def test_explicit_title_exclusions(self):
        for title in ("Software Engineer", "Payroll Analyst", "Administrative Assistant",
                      "Senior Staff Talent Sourcer - G&A", "Technical Sourcer", "Executive Assistant",
                      "Warehouse Associate", "Material Handler", "Machinist", "Engineering Intern"):
            with self.subTest(title=title):
                self.assertTrue(excluded_title(title))

    def test_contextual_titles_still_need_review(self):
        for title in ("Field Operations Manager", "Product Marketing Manager", "Technical Program Manager",
                      "Associate Solutions Engineer", "Customer Implementation Coordinator", "Integration Lead",
                      "Senior Field Engineer", "Field Applications Engineer", "Deployment Manager",
                      "Customer Support Manager", "Technical Operations Manager"):
            with self.subTest(title=title):
                self.assertFalse(excluded_title(title))

    def test_trailing_ampersand_fix_preserved(self):
        self.assertEqual(plain_text("Senior Staff Talent Sourcer - G&A"), "Senior Staff Talent Sourcer - G&A")

    def test_batch_size_bounds_validated_by_cli(self):
        for size in ("0", "201", "-1", "word"):
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                cli.parser().parse_args(["resume", "--cycle", "test", "--batch-size", size])
        self.assertEqual(cli.parser().parse_args(["resume", "--cycle", "test"]).batch_size, 100)
        self.assertEqual(cli.parser().parse_args(["resume", "--cycle", "test", "--batch-size", "200"]).batch_size, 200)


if __name__ == "__main__":
    unittest.main()
