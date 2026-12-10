from demo_scraper.models import Job
from demo_scraper.pipeline import load_jobs, review, run_demo
from demo_scraper.storage import JobStore


def test_stable_key_deduplicates_repeated_delivery():
    store = JobStore()
    job = Job("Acme", "Engineer", "Remote", "fixture", "1", "python")
    assert store.upsert_jobs([job, job]) == 1
    assert store.count_jobs() == 1


def test_pipeline_retries_and_reviews_synthetic_data():
    result = run_demo("demo_data/jobs.json")
    assert result == {"sources": 2, "collected": 4, "inserted": 3, "reviews": 3}


def test_review_is_deterministic():
    job = load_jobs("demo_data/jobs.json")[0]
    assert review(job).label == "strong fit"
