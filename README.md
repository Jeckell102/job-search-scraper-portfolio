# Job Search Scraper — Portfolio Demonstration

This repository is a small, public, self-contained demonstration of the engineering ideas behind a private job-discovery system built for high-volume startup and technical-role research. It shows how to collect listings from multiple sources, make records idempotent, fan work out across workers, recover from a transient source failure, and pass normalized records into an AI-review boundary.

## Why it exists

Job boards repeat listings, sources fail intermittently, and a useful search workflow needs durable identity instead of a spreadsheet full of duplicates. The demonstration keeps the hard parts visible while using only synthetic data and a local in-memory SQLite database.

## Architecture

```mermaid
flowchart LR
  F[synthetic source fixtures] --> D[parallel discovery workers]
  D --> R[retry and validation boundary]
  R --> S[(SQLite store)]
  S --> A[review workers]
  A --> O[fit labels and evidence]
```

## What is demonstrated

- Python package structure, typed dataclasses, a command-line entry point, and tests.
- Parallel collection with `ThreadPoolExecutor`.
- Stable source-plus-external-ID keys and SQLite upserts for deduplication.
- A bounded retry for a deterministic transient timeout.
- A small review adapter that returns a score, label, and reason; production model calls are intentionally not included.
- Synthetic listings that run without credentials, network access, browsers, databases, spreadsheets, or private services.

## Run it

Requires Python 3.11 or newer.

```bash
python -m venv .venv
. .venv/bin/activate
python -m pip install -e .
job-search-demo
python -m pytest -q
```

The demo prints:

```json
{"collected": 4, "inserted": 3, "reviews": 3, "sources": 2}
```

The four collected deliveries become three durable jobs because one listing is intentionally repeated. The transient source succeeds on its bounded retry.

## Design decisions

1. **Identity before enrichment.** A source name and external listing ID form a stable key, so retries and repeated feeds update a record instead of creating another one.
2. **Local durability before review.** Collection and persistence are separate from scoring; a review outage cannot erase collected evidence.
3. **Bounded recovery.** The fixture retries one known transient failure and then fails loudly. It does not hide repeated failures.
4. **Replaceable review boundary.** The demo's deterministic scorer has the same useful shape as a model adapter—input record, score, label, reason—without requiring an API key.
5. **Small public surface.** Production connectors, private records, credentials, deployment settings, and original Git history are excluded by design.

## Production scale, separately verified

The private production workflow has tracked **960+ companies**, collected **71,000+ job posting records**, and rated **490+ opportunities** as potential or strong fits through the broader screening workflow. Those figures describe the private system and its historical operating evidence; this repository contains only a synthetic four-delivery demonstration.

## Public versus private capabilities

| Public demonstration | Private production system |
| --- | --- |
| Synthetic JSON fixtures | Live employer and job-board sources |
| In-memory SQLite | Durable databases and guarded publication |
| Deterministic review adapter | Managed multi-pass AI screening |
| Three local worker threads | Larger, bounded worker pools and recovery controls |
| Local CLI and tests | Operational scheduling, monitoring, and deployment |

## Validation

The focused test suite covers stable-key deduplication, transient recovery, deterministic review output, and the end-to-end demo. No production services are started, no live sources are contacted, and no private data is needed.

## Source and privacy note

This portfolio version was created from the design patterns of the private `job-search-scraper` repository, with a clean Git history and a deliberately smaller implementation. It does not publish production databases, original commits, personal job-search records, spreadsheet identifiers, internal hosts, network addresses, credentials, private configurations, obsolete handoffs, or deployment paths.
