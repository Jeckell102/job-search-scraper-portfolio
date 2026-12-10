"""Render one synthetic snapshot to a standalone HTML file."""

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import tempfile

from .contract import normalize
from .render import render

MAX_BYTES = 256 * 1024


def read_fixture(path: Path):
    try:
        with path.open("rb") as stream:
            payload = stream.read(MAX_BYTES + 1)
        if len(payload) > MAX_BYTES:
            return None
        return json.loads(payload)
    except (OSError, ValueError, UnicodeError, RecursionError):
        return None


def publish(path: Path, page: str):
    payload = page.encode("utf-8")
    if len(payload) > MAX_BYTES:
        raise ValueError("HTML exceeds output budget")
    if not path.parent.is_dir():
        raise ValueError("Output directory must already exist")
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=path.parent, prefix=".dashboard-", delete=False
        ) as stream:
            temporary = Path(stream.name)
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None and temporary.exists():
            temporary.unlink()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--now", help="Override clock with an ISO timestamp for fixtures")
    args = parser.parse_args(argv)
    if args.output.suffix.lower() != ".html":
        parser.error("Output must be an HTML file")
    if args.fixture.resolve() == args.output.resolve():
        parser.error("Fixture and output must differ")
    try:
        now = datetime.fromisoformat(args.now.replace("Z", "+00:00")) if args.now else None
        if now is not None and now.utcoffset() is None:
            raise ValueError("Clock override requires a timezone")
        publish(args.output, render(normalize(read_fixture(args.fixture), now=now)))
    except (OSError, ValueError) as exc:
        parser.exit(1, f"Dashboard generation failed: {exc}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
