#!/usr/bin/env python3
# Copyright (c) Facebook, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""First reading of one output file of MemoryTrafficCalibrationTest.cell.

Usage: summarize_calibration.py <output.jsonl>

Standard library only. Every number printed is raw: nothing is subtracted for
idle or background traffic and no correction is applied. Differences between
treatments are printed as differences of raw values and named as such. Arms
and sets that fail a gate are printed and labelled, never left out; the
contrasts are printed once over all blocks and once over the blocks whose set
is labelled matched.
"""
import collections
import json
import statistics
import sys

CONTRASTS = [
    ("real", "busy_sham"),
    ("busy_sham", "boundary"),
    ("real", "boundary"),
]


def med(values):
    return statistics.median(values) if values else None


def fmt(value):
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:,.1f}"
    return f"{value:,}"


def spread(values):
    if not values:
        return "n=0"
    return f"median {fmt(med(values))} [min {fmt(min(values))}, max {fmt(max(values))}] n={len(values)}"


def group_value(arm, key, group, direction):
    groups = arm.get(key)
    if not groups:
        return None
    return groups[group][direction]


def main():
    path = sys.argv[1]
    records = collections.defaultdict(list)
    with open(path) as file:
        for line in file:
            record = json.loads(line)
            records[record["record"]].append(record)
    if not records["header"]:
        print(f"file: {path}")
        print("The cell stopped before it wrote a header.")
        for failure in records["failure"]:
            print(f"FAILURE: {failure['reason']}")
        return
    header = records["header"][0]
    summary = records["summary"][-1] if records["summary"] else {}
    print(f"file: {path}")
    print(
        f"condition {header['condition']}  cadence {header['cadence']}  "
        f"period_ns {header['period_ns']}  chunk_bytes {header['chunk_bytes']}  "
        f"windows {header['windows']}  blocks {header['blocks']}"
    )
    print(
        f"source {header.get('source')}  measured_cpu {header.get('measured_cpu')}  "
        f"box_cpu {header.get('box_cpu')}  node {header.get('node')}  "
        f"counters {header.get('num_counters')}  imcs {header.get('num_imcs')}"
    )
    print(
        f"order_seed {header['order_seed']}  buffer_seed {header['buffer_seed']}  "
        f"buffer_nodes {header['buffer_nodes']}"
    )
    print(f"complete: {summary.get('complete')}  failure: {summary.get('failure')!r}")
    for failure in records["failure"]:
        print(f"FAILURE: {failure['reason']}")
    print("RAW ONLY: nothing below is corrected for idle or background traffic.")

    print("\n== groups of memory controllers ==")
    print(f"given (--memory_traffic_imc_groups): {header.get('imc_groups')}")
    imc_map = header.get("imc_map")
    if imc_map:
        print(
            f"measured input controllers: {imc_map.get('measured_input_imcs')}  "
            f"others: {imc_map.get('measured_other_imcs')}"
        )
        print(
            f"mismatch: {imc_map.get('mismatch')}  gate_imc_map: {imc_map.get('gate_imc_map')}"
            "  (a mismatch fails only the checks of the groups; the sums always use the given groups)"
        )
    else:
        print("no measured map (not over the host's counters)")

    for cost in records["sample_cost"]:
        print(
            f"\n== cost of one sample of the source, tight loop ==\n"
            f"median {cost['median_ns']} ns  p99 {cost['p99_ns']} ns  max {cost['max_ns']} ns  "
            f"(this binary only; not the cost of any other build)"
        )

    arms = records["arm"]
    primary = [arm for arm in arms if arm["phase"] == "primary"]
    sets = records["set"]
    print("\n== gates (logged checks; nothing is dropped) ==")
    for key in ("gate_missed_slots", "gate_median_spacing", "gate_burst", "gate_final_endpoint"):
        counts = collections.Counter(str(arm.get(key)) for arm in arms)
        print(f"arms {key}: {dict(counts)}")
    print(f"arms valid: {dict(collections.Counter(arm['valid'] for arm in arms))}")
    print(f"sets label: {dict(collections.Counter(s['label'] for s in sets))}")
    for s in sets:
        if s.get("matched") is False:
            print(
                f"  UNMATCHED block {s['block']} body {s['body']}: span {s['gate_matched_span']} "
                f"schedules {s['gate_schedules']} ratio {s['span_ratio_max_over_min']:.4f}"
            )
    matched = {(s["block"], s["body"]): s.get("matched") for s in sets}
    sham = summary.get("busy_sham_enter_exit_ns")
    if sham:
        print(f"busy sham waits per body, entry and exit ns (median of the warm-up arm of real): {sham}")

    bodies = header["bodies"]
    treatments = []
    for arm in arms:
        if arm["treatment"] not in treatments:
            treatments.append(arm["treatment"])
    nodes = header["buffer_nodes"]

    print("\n== arms: raw bytes of the whole arm, median over arms [min, max] ==")
    for body in bodies:
        for node in nodes:
            for phase in ("primary", "diagnostic"):
                for treatment in treatments:
                    chosen = [
                        arm
                        for arm in arms
                        if arm["body"] == body
                        and arm["buffer_node"] == node
                        and arm["phase"] == phase
                        and arm["treatment"] == treatment
                    ]
                    if not chosen:
                        continue
                    print(f"{body} node {node} {phase} {treatment}:")
                    print(f"  read_bytes   {spread([arm['read_bytes'] for arm in chosen])}")
                    print(f"  write_bytes  {spread([arm['write_bytes'] for arm in chosen])}")
                    print(
                        f"  interval_ns  {spread([arm['counter_interval_ns'] for arm in chosen])}"
                        f"  span_ns median {fmt(med([arm['span_ns'] for arm in chosen]))}"
                        f"  thread_cpu_ns median {fmt(med([arm['thread_cpu_ns'] for arm in chosen]))}"
                    )
                    expected_read = chosen[0]["expected_read_bytes"]
                    expected_write = chosen[0]["expected_write_bytes"]
                    if expected_read:
                        print(
                            f"  measured/expected read (raw arm / known payload {fmt(expected_read)}): "
                            f"{spread([arm['read_bytes'] / expected_read for arm in chosen])}"
                        )
                    if expected_write:
                        print(
                            f"  measured/expected write (raw arm / known payload {fmt(expected_write)}): "
                            f"{spread([arm['write_bytes'] / expected_write for arm in chosen])}"
                        )
                    if chosen[0].get("group_bytes"):
                        for group in ("G0", "G1"):
                            for direction in ("read", "write"):
                                values = [group_value(arm, "group_bytes", group, direction) for arm in chosen]
                                rates = [
                                    value * 1e9 / arm["counter_interval_ns"]
                                    for value, arm in zip(values, chosen)
                                    if arm["counter_interval_ns"]
                                ]
                                print(
                                    f"  {group} {direction}: bytes {spread(values)}; "
                                    f"bytes/s median {fmt(med(rates))}"
                                )
                    if treatment == "real":
                        print(
                            f"  windows (selected) read sum  {spread([arm['windows_read_bytes_sum'] for arm in chosen])}"
                        )
                        print(
                            f"  windows (selected) write sum {spread([arm['windows_write_bytes_sum'] for arm in chosen])}"
                        )
                        print(
                            f"  per window median: read {fmt(med([arm['window_read_bytes']['median'] for arm in chosen]))}"
                            f"  write {fmt(med([arm['window_write_bytes']['median'] for arm in chosen]))}"
                            f"  window_ns {fmt(med([arm['window_ns']['median'] for arm in chosen]))}"
                            f"  enter_sampling_ns {fmt(med([arm['enter_sampling_ns']['median'] for arm in chosen]))}"
                            f"  exit_sampling_ns {fmt(med([arm['exit_sampling_ns']['median'] for arm in chosen]))}"
                        )
                        if expected_read:
                            print(
                                f"  windows read sum / known payload: "
                                f"{spread([arm['windows_read_bytes_sum'] / expected_read for arm in chosen])}"
                            )
                        if expected_write:
                            print(
                                f"  windows write sum / known payload: "
                                f"{spread([arm['windows_write_bytes_sum'] / expected_write for arm in chosen])}"
                            )
                        if chosen[0].get("windows_group_bytes"):
                            for group in ("G0", "G1"):
                                for direction in ("read", "write"):
                                    values = [
                                        group_value(arm, "windows_group_bytes", group, direction) for arm in chosen
                                    ]
                                    print(f"  windows {group} {direction}: {spread(values)}")

    print("\n== contrasts within a block: difference of raw arm bytes, same body, node and block ==")
    print("(each is printed separately; none is used to correct another)")
    for body in bodies:
        for node in nodes:
            by_block = collections.defaultdict(dict)
            for arm in primary:
                if arm["body"] == body and arm["buffer_node"] == node:
                    by_block[arm["block"]][arm["treatment"]] = arm
            for high, low in CONTRASTS:
                for label, only_matched in (("all blocks", False), ("matched blocks only", True)):
                    reads, writes, windows = [], [], []
                    for block, pair in sorted(by_block.items()):
                        if high not in pair or low not in pair:
                            continue
                        if only_matched and matched.get((block, body)) is not True:
                            continue
                        reads.append(pair[high]["read_bytes"] - pair[low]["read_bytes"])
                        writes.append(pair[high]["write_bytes"] - pair[low]["write_bytes"])
                        windows.append(pair[high]["windows"])
                    if not reads:
                        continue
                    per_window_read = med([r / w for r, w in zip(reads, windows)])
                    per_window_write = med([r / w for r, w in zip(writes, windows)])
                    print(f"{body} node {node} {high} - {low} ({label}):")
                    print(f"  read  {spread(reads)}; per window median {fmt(per_window_read)}")
                    print(f"  write {spread(writes)}; per window median {fmt(per_window_write)}")
            # The sham without a wait is a diagnostic outside of the blocks.
            real = [a for a in primary if a["body"] == body and a["buffer_node"] == node and a["treatment"] == "real"]
            sham_arms = [
                a
                for a in arms
                if a["body"] == body and a["phase"] == "diagnostic" and a["treatment"] == "sham"
            ]
            if real and sham_arms and node == nodes[0]:
                print(
                    f"{body} node {node} real - sham (DIAGNOSTIC, not paired: median of real arms minus "
                    f"median of {len(sham_arms)} sham arms): "
                    f"read {fmt(med([a['read_bytes'] for a in real]) - med([a['read_bytes'] for a in sham_arms]))}"
                    f"  write {fmt(med([a['write_bytes'] for a in real]) - med([a['write_bytes'] for a in sham_arms]))}"
                )

    counters = records["counter"]
    if counters and "direction" in counters[0] and primary:
        print("\n== per controller and scheduler: raw bytes summed over the primary arms of each treatment ==")
        for treatment in treatments:
            chosen = [arm for arm in primary if arm["treatment"] == treatment]
            if not chosen:
                continue
            sums = collections.defaultdict(int)
            for arm in chosen:
                for counter, count in zip(counters, arm["counts"]):
                    key = (counter["pmu"], counter.get("scheduler"), counter["direction"])
                    sums[key] += count * counter["bytes_per_count"]
            print(f"{treatment} ({len(chosen)} arms):")
            for (pmu, scheduler, direction), value in sorted(sums.items(), key=lambda item: str(item[0])):
                print(f"  {pmu} sch{scheduler} {direction}: {fmt(value)}")

    idle = records["idle"]
    if idle:
        print("\n== idle windows: raw bytes (reported, never subtracted) ==")
        keys = collections.defaultdict(list)
        for record in idle:
            keys[(record.get("when"), record.get("idle_ms"))].append(record)
        for (when, millis), chosen in sorted(keys.items(), key=lambda item: str(item[0])):
            read_rates = [r["read_bytes"] * 1e9 / r["counter_interval_ns"] for r in chosen if r["counter_interval_ns"]]
            write_rates = [r["write_bytes"] * 1e9 / r["counter_interval_ns"] for r in chosen if r["counter_interval_ns"]]
            print(
                f"{when} {millis} ms: read {spread([r['read_bytes'] for r in chosen])}; "
                f"bytes/s median {fmt(med(read_rates))}"
            )
            print(
                f"{' ' * len(str(when))} {millis} ms: write {spread([r['write_bytes'] for r in chosen])}; "
                f"bytes/s median {fmt(med(write_rates))}"
            )
            if chosen[0].get("group_bytes"):
                for group in ("G0", "G1"):
                    for direction in ("read", "write"):
                        rates = [
                            r["group_bytes"][group][direction] * 1e9 / r["counter_interval_ns"]
                            for r in chosen
                            if r["counter_interval_ns"]
                        ]
                        print(f"    {group} {direction} bytes/s median {fmt(med(rates))}")

    if records["group_check"]:
        print("\n== check of the groups against the node that carried the payload (secondary only) ==")
        for check in records["group_check"]:
            print(
                f"{check['body']} ({check['direction']}): pass {check['pass']}  pairs {check['gate_pairs']} "
                f"(G0 arms {check['arms_g0']}, G1 arms {check['arms_g1']})  "
                f"each controller higher {check['gate_each_imc_higher']}  "
                f"share {check['gate_assigned_share']} (median {check.get('median_assigned_share')})  "
                f"signed recovery {check['gate_signed_recovery']} (median {check.get('median_signed_recovery')})  "
                f"size {check['gate_transfer_size']} ({fmt(check['bytes_per_arm'])} per arm, LLC {fmt(check['llc_bytes'])})"
            )
    if records["group_balance"]:
        print("\n== balance of the groups in real arms: (G0 - G1) / (G0 + G1) (secondary only) ==")
        for balance in records["group_balance"]:
            print(f"{balance['body']} period_ns {balance['period_ns']}:")
            for key in ("selected_read", "selected_write", "boundary_read", "boundary_write"):
                item = balance[key]
                print(
                    f"  {key}: gate {item['gate']}  median {item['median']}  interval {item['interval']}  "
                    f"arms {item['arms']}"
                )
    if records["group_check"] or records["group_balance"]:
        print("A failed check of the groups invalidates only inferences from the two groups.")


if __name__ == "__main__":
    main()
