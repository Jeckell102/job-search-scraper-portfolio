# Metrics and provenance

## December 2026 private operating records

The following headline figures are drawn from December 2026 operating records of the private application. They reflect the broader private screening workflow, not the credential-free replay:

| Metric | Reported total | Interpretation |
| --- | ---: | --- |
| Companies tracked | 960+ | Employer inventory; not a count of successful scans |
| Job posting records collected | 71,000+ | Posting records, not necessarily distinct current vacancies |
| Qualified opportunities identified | 490+ | Output of the broader screening workflow; not hires, offers, or solely AI-accepted jobs |

These counts were verified against the private operating workbook, as confirmed by the owner during portfolio review. The underlying private records are not included or recomputed by the public edition. The counts are separate from the independently reproduced synthetic demo and dated historical checkpoint measurements below.

## Verified regression and processing evidence

- **513 local regression passes**: 512 in the isolated standard suite, plus the one optional browser test run separately.
- **Over 8× faster in controlled processing benchmarks**: 31.397 s → 3.635 s (8.64×) for the single-writer fixture; 18.893 s → 2.138 s (8.84×) for the local pipeline fixture. These are historical offline medians, not live production latency.

## Historical private operating observations

The following aggregates were transcribed from the dated, maintained private system architecture, monitoring reference and performance baseline records. They are provided with their original measurement boundaries. No private records, employers, workbook IDs, or individual jobs are published.

- **December 2, 2026:** a durable terminal cycle checkpoint reported scope 801, 429 complete, 268 partial, 103 blocked and one failed. The dashboard groups the latter two as 104 exceptions. The snapshot is historical, not a current service-health observation.
- **December 2, 2026:** a saved run-end report showed 47,053 locally processed posting entries and approximately 4,281 seconds last-run elapsed. It did not embed a cycle identity; processed entries are not distinct new jobs. No per-commit latency or current throughput is asserted.
- **December 2, 2026:** ten selected installed, corrected-company read-only dispatch checks produced complete positive inventories containing 2,201 aggregate listing entries. This does not measure all employers, unattended repair, unique new jobs or remote publication.

## Historical controlled offline benchmarks

These were synthetic in-memory API workloads, not live Google latency. Each version ran three times and the reported timings are medians.

| Workload | Before | After |
| --- | ---: | ---: |
| 600 existing plus 600 new identities; single writer, Sep 24, 2026 | 31.397 s | 3.635 s |
| Precommit identity / cell validation, same workload | 26.336 s | 0.202 s |
| Simulated write execution, same workload | 1.906 s | 1.921 s |
| 600 existing rows and 24 × 8 new jobs; local pipeline, Sep 24, 2026 | 18.893 s | 2.138 s |
| Simulated Sheets requests, local pipeline | 326 | 28 |

The private source records describe fixed timestamps and equivalent final identities, with pacing deliberately disabled in the fixtures only. No extrapolation to live throughput is justified.

## Reproducible portfolio demonstration

See [the generated demo aggregate](evidence/demo-results.json). Re-run with a fresh output directory to obtain local results. Two concurrent workers, three provider outcomes (one retry), two persisted/remote job records, two verified final decisions, and zero dirty cells were observed. The demo does not perform real inference, query live employers, write Google Sheets or measure private infrastructure throughput.
