#!/usr/bin/env python3
"""Summarize one raw TPC-DS cell. Keep all arms, including short ones."""
import collections
import json
import statistics
import sys


FAMILIES = ("imc", "b2cmi")
DIRECTIONS = ("read", "write", "total")


def ratio(a, b):
    return a / b if b else None


def quantity(run, family, direction):
    if direction == "total":
        return sum(quantity(run, family, d) for d in ("read", "write"))
    if family == "estimate":
        # Convert line equivalents back to events before applying 1/p.
        return run["policy"]["one_in"] * (run[f"selected_{direction}_bytes"] // 64)
    return run[family][direction + "_count"]


def paired_summary(records, summary):
    """Per-block sums over K executions. Quantities are 64-byte events."""
    ok = (summary.get("complete") and summary["call_records_complete"]
          and summary["d_seeds_all_distinct"] and not summary["failed_pairs"])
    header = records["header"][0]
    print("statement", header["statement_id"], "source", header["source"],
          "boundary order", header["boundary_order"])
    for cost in records["sample_cost"]:
        print("snapshot cost", cost)
    if (len(records["idle"]) != 2 * len(records["arm"])
            or any(not r[f]["valid"] for r in records["idle"] for f in FAMILIES)
            or len(records["run"]) != summary.get("executions")
            or len(records["arm"]) != summary.get("arms")):
        print("invalid idle window or incomplete records")
        ok = False
    pairs = {}
    for row in records["pair"]:
        key = row["block"], row["repeat"]
        if not row["valid"] or key in pairs:
            print("failed pair", *key, row["reason"])
            ok = False
        pairs[key] = row["valid"]
    if set(pairs) != {(-1, 0)} | {(b, k) for b in range(12) for k in range(12)}:
        print("incomplete pair records")
        ok = False
    groups = collections.defaultdict(list)
    for r in records["run"]:
        if r["mode"] in ("D", "I") and (
                r["sample_family"] != ("imc" if r["mode"] == "I" else "b2cmi")
                or r["policy"]["one_in"] != 64 or r["policy"]["certain_first"]
                or r["selected_calls"] != r["valid_samples"]
                or r["selected_calls"] != r["call_records"]
                or r["records_dropped"] or r["dropped_calls"]):
            print("incomplete sampling", r["execution"])
            ok = False
        if not (r["valid"] and r["reference_check"] == "match"
                and all(r[f]["valid"] for f in FAMILIES)):
            print("invalid run", r["execution"], r["stop_reason"])
            ok = False
        if r["phase"] == "primary":
            groups[r["block"], r["mode"]].append(r)
    for arm in records["arm"]:
        if arm["phase"] == "primary" and not arm["reached_target"]:
            print("short arm", arm["block"], arm["mode"], arm["inner_wall_ns"])
    contrasts = collections.defaultdict(list)
    for block in range(12):
        runs = {m: groups[block, m] for m in "ABDI"}
        if any(len(rs) != 12 or {r["repeat"] for r in rs} != set(range(12))
               for rs in runs.values()):
            print("incomplete block", block, {m: len(rs) for m, rs in runs.items()})
            ok = False
            continue
        wall = {m: sum(r["primary_wall_ns"] for r in rs) for m, rs in runs.items()}
        print("block", block, "pairs_ok", all(pairs.get((block, k)) for k in range(12)),
              "primary_ns", wall, "D-I", wall["D"] - wall["I"],
              "D/I", ratio(wall["D"], wall["I"]))
        contrasts["primary_ns_D-I"].append(wall["D"] - wall["I"])
        for direction in DIRECTIONS:
            raw = {(m, f): sum(quantity(r, f, direction) for r in rs)
                   for m, rs in runs.items() for f in FAMILIES}
            for m in runs:
                print(direction, m, "count delta_vs_B ratio_vs_B",
                      *[(f, raw[m, f], raw[m, f] - raw["B", f],
                         ratio(raw[m, f], raw["B", f])) for f in FAMILIES])
            errors = {}
            for m, f in (("D", "b2cmi"), ("I", "imc")):
                estimate = sum(quantity(r, "estimate", direction) for r in runs[m])
                signed = estimate - raw[m, f]
                errors[m] = abs(signed)
                print(direction, m, f, "weighted signed absolute estimate/boundary",
                      estimate, signed, abs(signed), ratio(estimate, raw[m, f]))
            print(direction, "absolute_error_D-I", errors["D"] - errors["I"])
            contrasts[direction + "_absolute_error_D-I"].append(errors["D"] - errors["I"])
    for label, values in contrasts.items():
        print("across blocks", label, "n", len(values), "median", statistics.median(values))
    coverage = collections.defaultdict(collections.Counter)
    for s in records["stratum"]:
        if s["phase"] != "primary":
            continue
        for method in (s["method"], "*"):
            key = (s["mode"], s["pipeline"], s["operator"], s["plan_node"],
                   s["operator_type"], method)
            coverage[key].update(eligible=s["eligible"], selected=s["selected"],
                                 valid=s["valid"], unknown_strata=int(s["unsampled"]))
    for key, counts in sorted(coverage.items()):
        print("coverage", *key, dict(counts),
              ratio(counts["valid"], counts["eligible"]) if counts["valid"] else "unknown")
    print("rows", summary.get("result_rows"), "K", summary.get("repeats"),
          "call records dropped", summary.get("call_records_dropped"))
    return bool(ok)


def summarize(path):
    records = collections.defaultdict(list)
    with open(path) as stream:
        for line in stream:
            row = json.loads(line)
            if row["record"] in {"header", "arm", "summary", "run", "failure", "pair",
                                 "stratum", "idle", "sample_cost"}:
                records[row["record"]].append(row)
    summary = (records["summary"] or [{}])[-1]
    print(path, "complete", summary.get("complete", False))
    for failure in records["failure"]:
        print(failure)
    if records["header"] and records["header"][0]["schema"] == 4:
        return paired_summary(records, summary)
    ok = (summary.get("complete") and summary["call_records_complete"]
          and summary["d_seeds_all_distinct"])
    print("phase mode executions median_ms raw_read_bytes raw_write_bytes")
    groups = collections.defaultdict(list)
    for run in records["run"]:
        groups[run["phase"], run["mode"]].append(run)
        ok = ok and run["valid"] and run["reference_check"] == "match"
    for key, runs in groups.items():
        print(*key, len(runs),
              round(statistics.median(r["inner_wall_ns"] for r in runs) / 1e6, 3),
              sum(r["read_bytes"] for r in runs),
              sum(r["write_bytes"] for r in runs))
    for arm in records["arm"]:
        if arm["phase"] == "primary" and not arm["reached_target"]:
            print("short arm", arm["block"], arm["mode"], arm["inner_wall_ns"])
            ok = False
    print("rows", summary.get("result_rows"), "K", summary.get("repeats"),
          "call records dropped", summary.get("call_records_dropped"))
    return bool(ok and groups)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: summarize_tpcds.py CELL.jsonl")
    sys.exit(0 if summarize(sys.argv[1]) else 1)
