import sqlite3
from pathlib import Path

from .models import Job, Review


class JobStore:
    """Tiny SQLite repository showing durable inserts and idempotent deduplication."""

    def __init__(self, path: str | Path = ":memory:") -> None:
        self.db = sqlite3.connect(path)
        self.db.execute(
            """CREATE TABLE IF NOT EXISTS jobs (
                stable_key TEXT PRIMARY KEY, company TEXT NOT NULL, title TEXT NOT NULL,
                location TEXT NOT NULL, source TEXT NOT NULL, description TEXT NOT NULL
            )"""
        )
        self.db.execute(
            """CREATE TABLE IF NOT EXISTS reviews (
                stable_key TEXT PRIMARY KEY, score INTEGER NOT NULL,
                label TEXT NOT NULL, reason TEXT NOT NULL
            )"""
        )
        self.db.commit()

    def upsert_jobs(self, jobs: list[Job]) -> int:
        before = self.count_jobs()
        self.db.executemany(
            """INSERT INTO jobs VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(stable_key) DO UPDATE SET
                 company=excluded.company, title=excluded.title,
                 location=excluded.location, description=excluded.description""",
            [(j.stable_key, j.company, j.title, j.location, j.source, j.description) for j in jobs],
        )
        self.db.commit()
        return self.count_jobs() - before

    def save_reviews(self, reviews: list[Review]) -> None:
        self.db.executemany("INSERT OR REPLACE INTO reviews VALUES (?, ?, ?, ?)", [tuple(r.__dict__.values()) for r in reviews])
        self.db.commit()

    def count_jobs(self) -> int:
        return self.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]

    def count_reviews(self) -> int:
        return self.db.execute("SELECT COUNT(*) FROM reviews").fetchone()[0]
