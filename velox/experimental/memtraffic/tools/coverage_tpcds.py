#!/usr/bin/env python3
"""Run one fake, detached execution per statement in isolated processes."""
import argparse
import csv
import json
import subprocess
from pathlib import Path


def select(spec):
    selected = []
    for token in spec.split(","):
        bounds = token.split("-")
        first, _, stmt = bounds[0].partition(".")
        start, end = int(first), int(bounds[-1]) if len(bounds) > 1 else int(first)
        if (len(bounds) > 2 or not 1 <= start <= end <= 99
                or ("." in token and (not stmt or "-" in token))):
            raise ValueError(token)
        for q in range(start, end + 1):
            count = 2 if q in (14, 23, 24, 39) else 1
            for n in [int(stmt)] if stmt else range(1, count + 1):
                key = f"{q:02}.{n}"
                if not 1 <= n <= count or key in selected:
                    raise ValueError(token)
                selected.append(key)
    return selected


def probe(args, key):
    log = args.output / (key + ".jsonl")
    root = args.root
    with (args.reference / (key + ".json")).open() as stream:
        expected = json.load(stream)["count"]
    row = dict(statement=key, source="builder", supported=False,
               reason="execution_error", velox_rows=None, reference_rows=expected,
               inner_ms=None, operators=None, fingerprint=None)
    cmd = [str(args.binary.resolve()), "--gtest_filter=MemoryTrafficTpcdsTest.cell",
           "--memory_traffic_tpcds", "--memory_traffic_cpu=2", "--memory_traffic_node=0"]
    options = dict(data=root / "velox-sf1", manifest=root / "velox-sf1.sha256",
                   sql=root / "sql", reference_dir=args.reference,
                   row_counts=root / "ds.jsonl", queries=key, output=log,
                   source="fake", arms="A", warmup_runs=0, repeats=1, idle_ms=0)
    cmd.extend(f"--memory_traffic_tpcds_{k}={v}" for k, v in options.items())
    with log.with_suffix(".txt").open("w") as trace:
        try:
            proc = subprocess.run(cmd, stdout=trace, stderr=subprocess.STDOUT,
                                  timeout=args.timeout)
        except subprocess.TimeoutExpired:
            row["reason"] = "timeout"
            return row
    if log.exists():
        with log.open() as stream:
            for line in stream:
                try:
                    r = json.loads(line)
                except json.JSONDecodeError:
                    row["reason"] = "partial_log"
                    break
                if r["record"] == "run":
                    row.update(velox_rows=r["result_rows"],
                               inner_ms=round(r["inner_wall_ns"] / 1e6, 3),
                               operators=len(r["operators"]),
                               fingerprint=r["plan_fingerprint"])
                elif r["record"] == "failure":
                    row["reason"] = r["code"]
                    if r["code"] == "no_plan":
                        row["source"] = "none"
                elif (r["record"] == "summary" and r["complete"]
                      and proc.returncode == 0 and row["velox_rows"] == expected):
                    row.update(supported=True, reason="ok")
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--queries", default="1-99")
    parser.add_argument("--root", type=Path, default=Path("/tmp/bm-ds17"))
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--timeout", type=float, default=120)
    args = parser.parse_args()
    keys = select(args.queries)
    args.output.mkdir()
    with (args.output / "coverage.jsonl").open("w") as raw, \
            (args.output / "coverage.csv").open("w", newline="") as csvfile, \
            (args.output / "coverage.md").open("w") as md:
        for i, key in enumerate(keys):
            row = probe(args, key)
            if i == 0:
                writer = csv.DictWriter(csvfile, fieldnames=list(row))
                writer.writeheader()
                print(" | ".join(row), file=md)
                print(" | ".join(["---"] * len(row)), file=md)
            writer.writerow(row)
            print(json.dumps(row), file=raw, flush=True)
            print(" | ".join(str(v) if v is not None else "" for v in row.values()),
                  file=md)


if __name__ == "__main__":
    main()
