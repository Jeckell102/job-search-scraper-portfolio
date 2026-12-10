import json
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from .models import Job, Review
from .storage import JobStore


def load_jobs(path: str | Path) -> list[Job]:
    raw = json.loads(Path(path).read_text())
    return [Job(**item) for item in raw]


def discover(source: str, jobs: list[Job], attempts: int = 2) -> list[Job]:
    """Collect from one fixture, retrying a deterministic transient failure once."""
    for attempt in range(attempts):
        try:
            if source == "synthetic-transient" and attempt == 0:
                raise TimeoutError("fixture timeout")
            return [job for job in jobs if job.source == source]
        except TimeoutError:
            if attempt + 1 == attempts:
                raise
    return []


def review(job: Job) -> Review:
    text = f"{job.title} {job.description}".lower()
    signals = sum(word in text for word in ("python", "automation", "distributed", "data"))
    score = min(100, 40 + signals * 15)
    label = "strong fit" if score >= 80 else "potential fit" if score >= 55 else "review"
    return Review(job.stable_key, score, label, f"matched {signals} relevant engineering signals")


def run_demo(data_path: str | Path) -> dict[str, int]:
    jobs = load_jobs(data_path)
    sources = sorted({job.source for job in jobs})
    collected: list[Job] = []
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [pool.submit(discover, source, jobs) for source in sources]
        for future in as_completed(futures):
            collected.extend(future.result())
    store = JobStore()
    inserted = store.upsert_jobs(collected)
    reviews = [review(job) for job in collected]
    store.save_reviews(reviews)
    return {"sources": len(sources), "collected": len(collected), "inserted": inserted, "reviews": store.count_reviews()}
