# Verification

Use a clean environment and run:

```bash
python -m pip install -e '.[test]'
python -m pytest -q
job-scraper-demo --output ./demo-output/replay-1
```

The selected regression suite is production-derived, with fixture-only data. The portfolio-specific test executes the whole demonstrated path and checks the durable database schema, recovery, two-pass terminal state, verified publication receipts, dirty-cell queue and dashboard projection. Regression tests deny external socket connections. Optional browser regression may be enabled with `pip install -e '.[browser]'` and Playwright Chromium installation.

Scope includes provider normalization and completeness, discovery, bounded cooperative fetching, atomic persistence, duplicate/identity guards, lost response recovery, source and manual-choice versioning, two-pass review coordination and writeback, Sheets publication, SQLite migration and read-only dashboard contracts. Source-level production tests that depended on private employer registry/captures, old native deployment fixtures or obsolete three-pass behavior are excluded or adapted to the current two-pass contract. This is not an exhaustive production release qualification.

The no-absence-closure invariant has direct regression evidence in `tests/test_engine.py::test_partial_inventory_never_increments_absence` and `tests/test_engine.py::test_contradictory_complete_never_closes_or_claims_coverage`. They cover repeated partial inventories, contradictory complete evidence, and both serial and parallel collection.

To reproduce dashboard images after the demo:

```bash
pip install -e '.[browser]'
python -m playwright install chromium
python scripts/render_screenshots.py --demo-output demo-output/replay-1
```

The larger dashboard scenario is separately generated from a fictional aggregate fixture. It is not a result of running 120 employers.

## Verified review-edition results

- Clean isolated Python 3.11 environment: editable installation and its console entry point succeeded.
- Full packaged regression suite: **512 passed, one optional browser test skipped** in 58.94 seconds. The optional browser layout/reload/freshness test was then run separately against installed Chromium: **1 passed**.
- End-to-end replay: both review stages drained, two confirmed scoped review-writeback receipts, zero outstanding dirty cells; the dashboard was generated from the synthetic local database.
- Screenshots were captured from real rendered HTML at 1500×1000 and 430×900, including a separate illustrative aggregate scenario. No live dashboard, job records, or model service was accessed.


## Continuous integration

The [GitHub Actions CI workflow](../.github/workflows/ci.yml) installs Python 3.11 and dependencies, installs Chromium for the dashboard regression, runs the offline suite and demonstration, and scans the public repository for sensitive material. It uses read-only repository permissions and needs no private credentials. The README status badge reports the actual GitHub workflow result once it has run; no hosted CI result is claimed before that.

After the founder-facing README and CI revision, the full suite was rerun in one local invocation with Chromium available: **513 passed in 37.41 seconds**. The console demo and publication-tree audit also passed. Hosted GitHub CI has not yet run.

## Engineering evidence excerpts

Run `python -m pytest -q tests/test_engineering_evidence.py` in the supported environment. Six focused synthetic tests cover stable receipt fingerprints, immutable evidence storage, duplicate/conflict handling, closed-case history, task and assignment identity, and read-only case evidence integrity. The six passed on the local system Python 3.10 with the source directory on PYTHONPATH; this focused run is separate from the prior full Python 3.11 suite. They do not exercise live Jetson inference, task dispatch, or deployment.
