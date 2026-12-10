import argparse
import json
from pathlib import Path

from .pipeline import run_demo


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the synthetic job-search pipeline")
    parser.add_argument("--data", default="demo_data/jobs.json", help="path to synthetic JSON data")
    args = parser.parse_args()
    print(json.dumps(run_demo(Path(args.data)), indent=2, sort_keys=True))
