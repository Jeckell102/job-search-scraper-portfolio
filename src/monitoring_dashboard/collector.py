"""One bounded collection tick for the read-only static dashboard.

Only explicit input paths are used. Deployment confinement is provided by the
separate dashboard launcher; this process does not enable or control producers.
"""

import argparse
from datetime import datetime, timezone
import fcntl
import json
import multiprocessing
from pathlib import Path
import time

from .__main__ import publish, read_fixture
from .contract import SOURCE_DEFAULTS, normalize
from .render import render


def _now():
    return datetime.now(timezone.utc)


def _stamp(now):
    return now.isoformat().replace("+00:00", "Z")


def _age(value, now):
    try:
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return max(0, (now - stamp).total_seconds()) if stamp <= now else float("inf")
    except (AttributeError, TypeError, ValueError, OverflowError):
        return float("inf")


def _worker(sender, function, args, kwargs):
    try:
        sender.send((True, function(*args, **kwargs)))
    except Exception:
        # Raw producer exceptions can contain private values.
        sender.send((False, None))
    finally:
        sender.close()


def bounded(function, args=(), kwargs=None, timeout=2):
    """Run an adapter in an owned child with a wall deadline."""
    context = multiprocessing.get_context("fork")
    receiver, sender = context.Pipe(duplex=False)
    process = context.Process(target=_worker, args=(sender, function, args, kwargs or {}))
    process.start()
    sender.close()
    try:
        if not receiver.poll(max(0, timeout)):
            return None
        success, result = receiver.recv()
        return result if success else None
    except (EOFError, OSError):
        return None
    finally:
        receiver.close()
        process.join(0.05)
        if process.is_alive():
            process.terminate()
            process.join(0.15)
        if process.is_alive():
            process.kill()
            process.join()


class Snapshot:
    """Store only the sanitized last-good values and independent attempt times."""

    def __init__(self, raw, now):
        self.now = now
        self.sources = {}
        self.attempts = {}
        if isinstance(raw, dict) and type(raw.get("version")) is int and raw["version"] == 1 and isinstance(raw.get("sources"), dict):
            clean = normalize(raw, now)["sources"]
            for name, entry in clean.items():
                if entry["sampled_at"] is not None:
                    original = raw["sources"][name]
                    self.sources[name] = self._raw(entry, original.get("status") == "error")
            attempts = raw.get("attempts")
            if isinstance(attempts, dict):
                for name in SOURCE_DEFAULTS:
                    last = attempts.get(name)
                    if (_age(last, now) != float("inf")
                            and (name in self.sources or name not in raw.get("sources", {}))):
                        self.attempts[name] = last

    @staticmethod
    def _raw(entry, error=False):
        return {"sampled_at": entry["sampled_at"], "interval_seconds": entry["interval_seconds"],
                "status": "error" if error else "ok", "data": entry["data"]}

    def due(self, name):
        previous = self.sources.get(name, {})
        interval = SOURCE_DEFAULTS[name][1]
        if (previous.get("status") == "error"
                and name not in {"wrapper", "repair_queue", "wrapper_services", "health"}) or name not in self.sources:
            interval = max(interval, 300)
        return _age(self.attempts.get(name), self.now) >= interval

    def record(self, name, raw):
        self.attempts[name] = _stamp(self.now)
        entry = normalize({"version": 1, "sources": {name: raw}}, self.now)["sources"][name]
        if entry["status"] == "fresh" and isinstance(raw, dict) and raw.get("status") == "ok":
            self.sources[name] = self._raw(entry)
        elif name in self.sources:
            self.sources[name]["status"] = "error"

    def raw(self):
        return {"version": 1, "sources": self.sources, "attempts": self.attempts}


def collect(args, *, now=None, wall_budget=10):
    from .scraper_sources import collect_summaries, collect_job_volume, collect_events, collect_pending_dates
    from .optional_sources import collect_wrapper, collect_experience, collect_wrapper_services, collect_health

    now = now or _now()
    state = args.state_dir
    cache = state / "cache.json"
    end = time.monotonic() + wall_budget
    snapshot = Snapshot(read_fixture(cache), now)

    def run(names, function, parameters, *, kwargs=None, limit=2, multiple=False):
        if not any(snapshot.due(name) for name in names):
            return
        # Core first, with a separate publishing reserve.
        remaining = end - time.monotonic() - 1
        if remaining < 0.2:
            return
        result = bounded(function, parameters, kwargs, min(limit, remaining))
        for name in names:
            raw = result.get(name) if multiple and isinstance(result, dict) else result
            snapshot.record(name, raw)

    run(("companies", "cycles", "activity"), collect_summaries, (args.jobs_db, now), multiple=True)
    if args.performance:
        run(("job_volume",), collect_job_volume, (args.performance, now))
    if args.errors:
        def read_events(path, observed):
            records = collect_events(path, observed)
            return {"status": "ok", "sampled_at": _stamp(observed),
                    "interval_seconds": 60, "data": {"events": records}}
        run(("events",), read_events, (args.errors, now))
    run(("pending_dates",), collect_pending_dates, (args.jobs_db, now))
    if args.wrapper_db:
        run(("wrapper",), collect_wrapper, (args.wrapper_db, now))
    if args.library_db:
        run(("experience",), collect_experience, (args.library_db, now))
    if args.wrapper_services:
        run(("wrapper_services",), collect_wrapper_services, (now,))
    if args.probe_ollama:
        run(("health",), collect_health, (now,), kwargs={"probe_ollama": True}, limit=5)

    # The trusted launcher may supply independent sanitized host observations.
    # Keep their own observation times; no host control socket is mounted here.
    host_path = getattr(args, "host_observations", None)
    if host_path:
        host = read_fixture(host_path)
        if isinstance(host, dict):
            for name in ("wrapper_services", "health", "repair_queue"):
                if name in host and snapshot.due(name):
                    snapshot.record(name, host[name])
    raw = snapshot.raw()
    page = render(normalize(raw, now), fixture=False)
    # Preserve the last complete page if generation fails.
    publish(cache, json.dumps(raw, separators=(",", ":"), allow_nan=False))
    publish(state / "export" / "index.html", page)
    return normalize(raw, now)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--jobs-db", required=True, type=Path)
    parser.add_argument("--performance", type=Path)
    parser.add_argument("--errors", type=Path)
    parser.add_argument("--wrapper-db", type=Path)
    parser.add_argument("--library-db", type=Path)
    parser.add_argument("--host-observations", type=Path)
    parser.add_argument("--wrapper-services", action="store_true")
    parser.add_argument("--probe-ollama", action="store_true")
    args = parser.parse_args(argv)
    if not args.state_dir.is_dir() or not (args.state_dir / "export").is_dir():
        parser.error("Dashboard state and export directories must already exist")
    # This lock belongs exclusively to the dashboard.
    with (args.state_dir / "collector.lock").open("a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0
        collect(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
