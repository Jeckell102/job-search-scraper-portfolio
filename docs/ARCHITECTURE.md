# Architecture

The private system separates the collection, persistence, AI review, repair and monitoring domains. The portfolio imports their representative Python implementation from a verified source snapshot; it does not copy production state or install host services.

![Architecture diagram](media/architecture.svg)

## Collect and normalize

`ats.fetch_inventory` resolves the employer/provider relationship and dispatches a provider-specific implementation. An official posting ID plus employer and provider establishes identity; a carefully canonicalized URL is a fallback. Providers can report complete, partial, blocked, failed or unsupported rather than treating every empty response as an empty career board.

`Engine.resume_parallel` separates fetch workers from the coordinating writer. The durable `InventoryInbox` saves inventory bytes before another worker assignment; a bounded assignment window prevents unbounded memory growth. The writer stages/commits rows and advances checkpoints. `LocalPipeline` additionally supports durable local processing, separate publication and recovery ownership.

## Store, reconcile and publish

`State` stores cycles and review checkpoint data. `SQLiteRepository` implements the job/workbook schema together with identity indexes, baseline, dirty fields, conflict, event, delivery-attempt and revision tables. SQLite WAL permits readers to observe bounded projections without taking the writer's application lock.

`SheetsSynchronizer` merges field-level changes against baseline, local and remote state. A local commit and remote acknowledgement are different facts. Conflicting or stale changes remain visibly held. Remote reread plus exact identity guards handle ambiguous responses and protect human choices. Core schema definitions are executable in `sqlite_repository.py`, `engine.py`, `inbox.py`, `review_runtime.py` and the repair queue modules.

## AI review

`scrape_first_pass.py` is the independent scrape-to-review orchestration controller. It waits for the collection and publication gates before managed review. `review_queue.py` constructs versioned task/evidence snapshots; `review_runtime.py` persists owner-specific runs, claims, leases, input versions and decisions. Its final-pass work has a bounded context size. `review_controls.py` refreshes manual choices before new work. `review_writeback.py` validates accepted decisions and saves intended changes; `review_publication.py` sends only scoped review changes, checks readback and records receipts. An empty task batch is not terminal completion: the finish check requires no outstanding work, pending delivery, active upstream stage or conflicting ownership.

The public demo uses deterministic assessments in place of model output. The production controller code remains representative; actual provider credentials, live AI prompt and production model service are excluded.

## Repair and qualification

A separate workflow observes collection failures, classifies typed evidence, creates durable repair work and enforces ownership and release qualification. It does not make a failed scan complete merely because a candidate adapter compiles. Representative intake, handoff, ordinary repair queue, validation, release binding and rollback mechanisms are retained. Private historical approvals, native release configurations, host execution service, hardware and live model account are excluded; no production release is claimed.

The independent development coordinator owns engineering tasks, isolated candidate work, and qualification evidence; Jetson supplies local inference. Eligible outcomes and lessons are captured in a separate experience library. See [Independent AI engineering and learning subsystem](ENGINEERING_SUBSYSTEM.md) for a dedicated diagram, responsibility boundaries and documented outcomes.

## Monitoring

The monitor reads independently bounded SQLite projections and normalizes source envelopes before rendering static HTML. It makes no model request or producer write. Freshness and coverage are explicit, and unknown counts are never fabricated. The demo reads the actual synthetic job database and renders through the same collector contract. Optional external observations are absent.

## Demo differences

| Boundary | Private operating system | Public demonstration |
| --- | --- | --- |
| Employer network | Admitted public ATS/provider collection | Injected fictional response transport |
| Durable storage | Persistent jobs/cycle/inbox/review databases | Same schema and implementations in fresh local output directory |
| Remote destination | Authorized Google Sheets repository | Synthetic in-memory repository, real synchronization and readback |
| Model | Managed AI evaluation workflow | Deterministic decisions through real claim/submit APIs |
| Repair host | Independent service and native release gates | Source-level mechanisms; host actions not executed |
| Monitoring | Private read-only operational observations | Same projections and renderer against synthetic DB |
