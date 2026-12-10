# Independent AI engineering and learning subsystem

The private application separates job discovery, job-fit review, and software engineering. The engineering subsystem maintains employer-specific integrations when collection reports a failure or incomplete inventory. NVIDIA Jetson provides local AI inference; the development coordinator, rather than the inference device, owns task state, source custody, validation and release decisions.

## System boundary

```mermaid
flowchart LR
    A[Job collection] --> B[Engineering request queue]
    B --> C[Independent development coordinator]
    C <--> D[NVIDIA Jetson / local AI inference]
    C --> E[Isolated candidate and validation]
    E --> F{Qualified release?}
    F -->|Yes| G[Controlled release]
    F -->|No| H[Held with evidence]
    G --> A
    E --> I[Experience and feedback library]
    H --> I
    G --> I
    I --> J[Future engineering reference]
    K[Read-only monitoring] -.-> B
    K -.-> E
    K -.-> G
```

The experience library retains engineering outcomes and lessons for future work. Inference, development, qualification and deployment are separate responsibilities. A model output is not a release approval. The ordinary scraper can continue without the engineering service, and failures remain explicitly incomplete rather than being treated as successful scans.

## Responsibilities

| Component | Production role | Public edition |
| --- | --- | --- |
| Collection and failure intake | Normalizes postings, preserves incomplete outcomes, and records eligible engineering requests | Representative production source |
| Development coordinator | Owns task lifecycle, evidence, isolated candidate work and engineering feedback | Evidence fingerprinting and assignment/state digests included; live host excluded |
| Jetson inference | Supplies bounded model inference for candidate development | Architectural description; model, endpoints and host settings excluded |
| Validation and release | Assesses candidate evidence, controls installation and retains rollback records | Representative scraper-side qualification and release source |
| Experience library | Captures eligible engineering outcomes and retained lessons for future work | Production-derived immutable evidence storage, closed-case history and human-directed case lookup; private records excluded |
| Monitoring | Reads bounded operational projections | Representative dashboard source and fixture-rendered UI |

## Documented production evidence

Historical internal verification recorded three model-authored integration releases that passed end-to-end live validation (19, 6 and 6 aggregate posting entries, respectively). A separate AI-authored candidate failed validation and was held rather than installed. These observations are evidence of distinct outcomes, not a guarantee of unattended success or a measurement of current throughput.

See the [sanitized outcome example](evidence/engineering-outcomes.json) for a fictional illustration of the evidence categories. The example is deliberately not a reproduction of private task records, and is not a live execution trace.

## Public demonstration boundary

The supported offline demonstration exercises the actual collection, storage, review, reconciliation and monitoring machinery with fictional inputs. It does not run the native development coordinator, local inference service or experience collection service. Those systems are documented here to accurately describe the larger project without disclosing operational access or private task records.

The public repository contains representative scraper-side repair intake and release-boundary code. See the [architecture overview](ARCHITECTURE.md) and [sanitization policy](SANITIZATION.md).

## Executable production-derived source excerpts

- [Coordinator evidence fingerprinting](../src/engineering_evidence/coordinator_evidence.py): extracted deterministic manifest hashing and normalization of successful receipt fingerprints from the private development coordinator. It does not execute tests or dispatch tasks.
- [Wrapper learning evidence storage](../src/engineering_evidence/wrapper_library.py): extracted identity normalization, content-addressed SQLite evidence, immutable case conflict handling, deduplication and closed-case records from the private experience library. The original implicit database location was removed; callers supply an explicit local database path. Live retrieval and worker integration are excluded.
- [Coordinator state identity](../src/engineering_evidence/coordinator_records.py): extracted task-state and reviewed assignment digest helpers, without native dispatch or execution.
- The learning library also includes a public-only, read-only case lookup adaptation that retrieves an explicitly requested case, checks artifact hashes, and does not select model context.
- [Focused regression tests](../tests/test_engineering_evidence.py): synthetic evidence verifies stable hashes, duplicate detection, conflicting case rejection and the distinction between recorded history and qualified work.

These are actual extracted algorithms with limited sanitization, not the full native coordinator or learning runtime. They have no model calls, website requests, source modification or deployment access.
