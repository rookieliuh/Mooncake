"""Compare the original/new scorer with identical data and compiler options.

Only the scorer source differs between executables. This is not a Mooncake
service benchmark. Keep machine load constant and retain every raw sample.
"""

import argparse
import csv
import io
import json
import statistics
import subprocess
from pathlib import Path


def sample(executable, indexed):
    result = subprocess.run(
        [str(executable), "--benchmark" if indexed else "--benchmark-unindexed"],
        check=True,
        capture_output=True,
        text=True,
        timeout=300,
    )
    return [
        {k: int(v) for k, v in row.items()}
        for row in csv.DictReader(io.StringIO(result.stdout))
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old", required=True, type=Path)
    parser.add_argument("--new", required=True, type=Path)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    raw = {"old": [], "new": []}
    for run in range(args.runs):
        # Alternate order to reduce temperature/background-load ordering bias.
        order = ["old", "new"] if run % 2 == 0 else ["new", "old"]
        for version in order:
            raw[version].append(
                sample(getattr(args, version).resolve(), version == "new")
            )
        print(f"Completed pair {run + 1}/{args.runs}", flush=True)
    summary = []
    for key_count in [1000, 10000, 100000]:
        row = {"keys": key_count}
        for version in ["old", "new"]:
            values = [r for run in raw[version] for r in run if r["keys"] == key_count]
            row[f"{version}_median_total_us"] = statistics.median(
                v["build_index_us"] + v["plan_us"] for v in values
            )
        summary.append(row)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps({"raw": raw, "summary": summary}, indent=2) + "\n"
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
