"""Fictional configurable policy for the public edition, not a candidate profile."""
import os


def _integer(name, default, low, high):
    value = os.environ.get(name, "").strip()
    try:
        result = int(value) if value else default
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if not low <= result <= high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return result


BASE_SALARY_FLOOR_USD = _integer("JOB_SEARCH_SAMPLE_BASE_FLOOR_USD", 125_000, 0, 10_000_000)
MAX_TRAVEL_PERCENT = _integer("JOB_SEARCH_SAMPLE_MAX_TRAVEL_PERCENT", 60, 0, 100)
