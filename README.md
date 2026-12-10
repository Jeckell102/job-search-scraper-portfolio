# Job Search Scraper
### A resilient job-discovery, AI review, and integration-engineering system

[![CI](https://github.com/Jeckell102/job-search-scraper-portfolio/actions/workflows/ci.yml/badge.svg)](https://github.com/Jeckell102/job-search-scraper-portfolio/actions/workflows/ci.yml)

Job searches don't scale when every employer has a different careers site and every listing needs to be read manually. I built a system that collects listings across hundreds of employers, keeps their job inventories up to date, and uses AI to help surface promising opportunities for human review.

The system uses AI in two distinct ways: to assess job opportunities and to assist development of the employer-specific software integrations (adapters) that collect them. In the private engineering workflow, an independent development coordinator owns the development lifecycle and release evidence; NVIDIA Jetson supplies local model inference. A separate experience library records engineering outcomes and lessons for future work.

It is designed to keep working when a careers site changes, a scan is interrupted, or an AI review is retried, without duplicating work or overwriting human decisions.

## Results at a glance

| **960+** | **71,000+** | **490+** | **513** | **8×+** | **3** |
| :---: | :---: | :---: | :---: | :---: | :---: |
| Companies tracked | Job posting records collected | Qualified opportunities identified | Baseline regression tests passed locally | Faster controlled processing | AI-authored integrations validated |

The first three figures are drawn from December 2026 operating records of the private application. They are not counts from the public demo. The regression count was verified locally, and the speedup comes from controlled historical benchmarks, not live network performance. The three integrations passed documented live validation in the private workflow. [Metric definitions and evidence](docs/METRICS.md).

This repository is a **sanitized, production-derived edition of the privately operated system**, not a rewritten proof of concept. It preserves core collection, storage, review, recovery, and monitoring mechanisms, using fictional data and mock AI assessments so the public demonstration can run without credentials.

## What is included in the public edition?

| System area | Public repository | Private operating system |
| --- | --- | --- |
| Collection, review and reconciliation | Executable production-derived mechanisms and synthetic end-to-end demo | Live employer configuration, model inference and workbook integration |
| Development coordinator and Jetson | Representative scraper-side engineering boundaries, offline coordinator state and assignment digests, and evidence fingerprints | Independent engineering runtime, native inference service and operational release authorization |
| Engineering experience library | Local immutable evidence, closed-case history, and human-directed read-only case lookup with content integrity verification | Production lesson capture, runtime feedback and private task history |
| Monitoring | Actual renderer with synthetic database projections | Live operational data and private infrastructure |

The public edition is intentionally **not** a live deployment of the complete native system. The [engineering subsystem documentation](docs/ENGINEERING_SUBSYSTEM.md) maps each component to its public or private boundary.

## AI-assisted adapter development on NVIDIA Jetson

The private application also has an independent engineering workflow that addresses employer integration failures. Collection, job-fit review and engineering have separate responsibilities. An independent coordinator owns development task state, evidence and qualification; an NVIDIA Jetson edge-computing platform supplies bounded local inference.

- **Failure intake:** Collection failures are categorized and routed to an independent engineering queue, with ownership and duplicate-work controls.
- **Candidate development:** The Jetson-based workflow produces employer-specific wrapper candidates and preserves the evidence associated with each candidate.
- **Validation and controlled release:** Candidates must satisfy functional and data-quality checks before the release controller can install the exact qualified version. Incomplete results remain incomplete; unsuccessful candidates are held, not silently promoted.
- **Feedback and recovery:** Validation outcomes return to the engineering workflow. Release records and rollback safeguards preserve accountability when a candidate fails.

Historical internal verification documented three model-authored wrapper releases that passed end-to-end live validation, returning 31 aggregate posting entries across the three integrations. A separate Jetson-authored candidate was held after its validation failed, demonstrating that creation alone does not authorize deployment.

**Continuous engineering learning.** A separate experience library records eligible engineering outcomes and lessons. Its evidence and closed-case records are immutable and distinguish historical observations from authorization to release. The public repository includes production-derived state and assignment digests, evidence fingerprints, content-addressed SQLite evidence storage, and human-directed read-only case lookup with integrity verification. The human-directed case reader is an offline public adaptation of the private library's read-only and hash-verification patterns, not its native automated lesson-selection runtime. These functions can be inspected and tested offline with synthetic records; they do not dispatch work, invoke models, modify adapter source, or authorize release. Six focused regression tests passed locally (Python 3.10 with the source directory on the import path); the supported package and CI environment remains Python 3.11+. The headline 513 count is the earlier baseline, not an updated full-suite total.

The public repository retains representative repair, qualification, release-control and evidence-storage source. Its offline demo does not execute Jetson inference, contact live employers, deploy wrappers or run the complete private learning service. The native production worker, model configuration and release authorization remain private.

[Independent engineering and learning subsystem architecture](docs/ENGINEERING_SUBSYSTEM.md) · [Coordinator records](src/engineering_evidence/coordinator_records.py) · [Evidence and learning source](src/engineering_evidence/) · [Offline regression tests](tests/test_engineering_evidence.py) · [Illustrative sanitized outcome records](docs/evidence/engineering-outcomes.json)

## Operational dashboard

Actual dashboard UI, rendered from the synthetic two-company demo. The private hardware and model services are not connected, so their status is unavailable rather than invented.

![Desktop dashboard overview from the offline demonstration](docs/media/dashboard-overview.png)

[Full desktop dashboard](docs/media/dashboard-desktop.png) · [Mobile view](docs/media/dashboard-mobile.png) · [Illustrative larger fixture showing optional operational cards](docs/media/dashboard-scenario.png)

## How the AI system works

The architecture separates fast screening, detailed assessment, and engineering recovery so that each role has a well-defined job.

| Specialized role | What it does |
| --- | --- |
| Collection workers | Fetch and normalize public job listings concurrently; save results before starting more work. |
| First-pass review agents | Screen titles and route uncertain or promising jobs to a deeper review without needing to process every full description at once. |
| Second-pass review agents | Examine full posting evidence, record a reasoned decision, or flag a job for further manual review when evidence is insufficient. |
| Repair workflow | Separately investigates provider failures and qualifies proposed adapter repairs; it cannot silently turn an incomplete scan into a successful one. |

**Parallel work with accountability.** Review workers receive separately owned tasks with expiration and input-version checks. If a worker is interrupted, another can resume available work; stale or duplicate decisions cannot silently replace newer results. Multiple review runs can coexist, and the system tracks unresolved work instead of treating an empty batch as completion.

**Validation before delivery.** The orchestrator validates decisions, refreshes human choices, and verifies the remote record before reporting delivery. The human remains in control of final application choices and notes.

**Real architecture, safe public demo.** The production system uses a managed AI assessment workflow and separate repair engineering. In this edition, deterministic assessment responses stand in for model inference, while the real claim, validation, writeback, and recovery machinery runs. No model service, private prompt, or API credential is included.

![System architecture](docs/media/architecture.svg)

[Detailed architecture and trust boundaries](docs/ARCHITECTURE.md) · [Review runtime](src/job_search_helper/review_runtime.py) · [Orchestration controller](src/job_search_helper/scrape_first_pass.py)

## Run it in under five minutes

Python 3.11+ is required. From the repository root:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[test]'
job-scraper-demo --output ./demo-output/run-1
python -m pytest -q
```

Use a new, empty output directory for each demo. No API keys, model account, Google account, browser installation, external job-board requests or production services are required for the demo. All provider responses and the remote workbook are injected fixtures. Open `demo-output/run-1/dashboard.html` in your browser to explore the actual dashboard renderer.

The run creates actual SQLite databases for job records, cycle checkpoints, the durable inventory inbox, and review queue. It also writes the result report and read-only dashboard snapshot. Nothing is sent to a live service.

## What the demonstration proves

| Stage | Observed behavior |
| --- | --- |
| Provider collection | Greenhouse and Lever responses are normalized by real adapters. Two concurrently active fetch workers were verified. |
| Incomplete scan | A deliberately inconsistent inventory total produces a partial cycle, preserving positive postings. |
| Recovery | The saved cycle resumes the incomplete company; the already complete company is not collected again. No duplicate jobs are created. |
| Storage and publication | The production SQLite repository, inbox, and three-way synchronizer store and publish the records to a synthetic workbook. |
| AI orchestration | Version-bound claims flow through title triage and final decision review. A deterministic mock supplies two fictional assessments; the real orchestration validates them. |
| Guarded writeback | Two final decisions are saved, verified against the synthetic remote, and receive publication receipts. Both review passes reach DRAINED; zero dirty cells remain. |
| Monitoring | The actual bounded read-only database projections feed the operational HTML dashboard. Unconnected host metrics remain unavailable. |

The complete [synthetic run summary](docs/evidence/demo-results.json) is separate from historical operating data.

## Engineering highlights

- **Provider contracts:** stable posting identifiers, normalized descriptions, pagination, explicit completeness and verified-empty checks. Failed or partial inventories cannot establish that absent jobs are closed.
- **Concurrent collection, serialized writes:** fetch workers operate on isolated inputs; a durable inbox decouples collection from persistence. A single coordinating writer applies job changes and checkpoints.
- **Durability and consistency:** jobs and progress are saved in SQLite, pending changes are queued, conflicting updates are held for review, and interrupted scans can resume. The implementation uses WAL, revision fencing, field-level outboxes and scoped delivery receipts.
- **Two-pass AI review:** inexpensive title triage followed by evidence-based final assessment. Owned, lease-bound claims and source/version checks prevent stale or duplicate results from silently overwriting newer work.
- **Human control:** manual job decisions and application notes take precedence over automatic changes. Local saves are distinct from verified remote publication.
- **Independent repair architecture:** typed failures can enter a separate engineering queue. Candidate evidence, validation, release admission and rollback are separate from ordinary scraping. The production repair host and live model connection are not included or operated by the offline demo.
- **Read-only operations monitor:** bounded SQLite projections, independent source freshness, explicit unavailable states and responsive static rendering; the dashboard does not control producer systems.

See [architecture and source map](docs/ARCHITECTURE.md) for implementation paths, trust boundaries and verification scope.

## Historical measurements — private application

These dated aggregates come from historical private-system reports. They were **not** produced by the public demo and are not claims of current production uptime, total unique jobs, or public-edition throughput.

| Observation | Reported result | Important limitation |
| --- | --- | --- |
| Dec 2, 2026 completed scan | 801 companies in scope; 429 complete, 268 partial, 104 blocked/other exceptions | A dated coverage snapshot, not 801 successful collections |
| Dec 2, 2026 saved run report | 47,053 locally processed posting entries, ~4,281 seconds elapsed | Includes repeated/known entries; report was not cycle-bound |
| Dec 2, 2026 installed targeted checks | 10/10 complete selected inventories, 2,201 aggregate listing entries | Selected corrected companies; not a full scan or publication benchmark |

### Historical offline benchmarks (not production latency)

- Single-writer refactor: median 31.397s to 3.635s on a fixed 1,200-record, in-memory API workload (three trials per version).
- Local pipeline refactor: median 18.893s to 2.138s on 600 existing rows plus 192 new fixture jobs; simulated Sheets requests fell from 326 to 28.

The two benchmark comparisons are historical controlled experiments, not live network speedups. [Measurement definitions and provenance](docs/METRICS.md).

## Source map

| Component | Implementation |
| --- | --- |
| Collection and provider adapters | [ats.py](src/job_search_helper/ats.py), [browser_scraper.py](src/job_search_helper/browser_scraper.py), [provider modules](src/job_search_helper/) |
| Pipeline and recovery | [engine.py](src/job_search_helper/engine.py), [local_pipeline.py](src/job_search_helper/local_pipeline.py), [inbox.py](src/job_search_helper/inbox.py) |
| Storage, synchronization | [sqlite_repository.py](src/job_search_helper/sqlite_repository.py), [sheets_sync.py](src/job_search_helper/sheets_sync.py), [run_sync.py](src/job_search_helper/run_sync.py) |
| AI review | [scrape_first_pass.py](src/job_search_helper/scrape_first_pass.py), [review_queue.py](src/job_search_helper/review_queue.py), [review_runtime.py](src/job_search_helper/review_runtime.py), [review_publication.py](src/job_search_helper/review_publication.py) |
| Repair workflow | [company_repair_intake.py](src/job_search_helper/company_repair_intake.py), [ordinary_wrapper_queue.py](src/job_search_helper/ordinary_wrapper_queue.py), [release_qualification.py](src/job_search_helper/release_qualification.py) |
| Engineering coordinator and learning records | [Coordinator record digests](src/engineering_evidence/coordinator_records.py), [evidence fingerprints and library components](src/engineering_evidence/), [subsystem architecture](docs/ENGINEERING_SUBSYSTEM.md), [focused regression tests](tests/test_engineering_evidence.py) |
| Observability | [monitoring dashboard](src/monitoring_dashboard/) |
| Runnable demo and regressions | [portfolio_demo](src/portfolio_demo/), [tests](tests/) |

## Privacy and publication

The public edition uses synthetic employer IDs, fictional input records and sample policy configuration. Integration credentials and private resource IDs are replaced with environment-variable placeholders; the private employer registry, live records, prompts, credentials, deployment topology, host-only service and native release authorization are not included. Public employer endpoint code is retained as representative adapter engineering; it is not a copy of the private employer configuration.

The demo is the supported entry point. The retained source illustrates native operational mechanisms but is **not** a drop-in deployment of the private system. See [sanitization and scope](docs/SANITIZATION.md) and [regression verification](docs/TESTING.md).
