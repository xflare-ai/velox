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
"""First reading of one output file of MemoryTrafficStageTest.cell.

Usage: summarize_stage.py <output.jsonl>

Standard library only. Every number printed is raw: nothing is subtracted for
idle or background traffic and no correction is applied. The script prints
what each stage was given to do, what the counters showed for the run, and
what the sampled calls of each stage add up to. It names no winner and
applies no rule for one. Runs and blocks that fail a gate are printed and
labelled, never left out.
"""
import collections
import json
import statistics
import sys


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


def main():
    path = sys.argv[1]
    records = collections.defaultdict(list)
    with open(path) as file:
        for line in file:
            record = json.loads(line)
            records[record["record"]].append(record)
    print(f"file: {path}")
    if not records["header"]:
        print("The cell stopped before it wrote a header.")
        for failure in records["failure"]:
            print(f"FAILURE: {failure['reason']}")
        return
    header = records["header"][0]
    summary = records["summary"][-1] if records["summary"] else {}
    direction = header["direction"]
    key = f"{direction}_bytes"
    print(
        f"direction {direction}  batches {header['batches']}  chunk_bytes {header['chunk_bytes']}  "
        f"payload_bytes {fmt(header['payload_bytes'])}  llc_bytes {fmt(header['llc_bytes'])}  "
        f"gate_payload_size (payload >= 8 x LLC) {header['gate_payload_size']}"
    )
    print(
        f"blocks {header['blocks']}  modes {header['modes']}  one in {header['sample_one_in']}  "
        f"seed {header['seed']}  order_seed {header['order_seed']}"
    )
    print(
        f"compute steps per call {fmt(header['compute_iterations'])} ({header['compute_iterations_from']}); "
        f"timed transfer {fmt(header['timed_transfer_ns_per_call'])} ns per call"
    )
    print(f"groups given: {header.get('imc_groups')}")
    imc_map = header.get("imc_map")
    if imc_map:
        print(f"measured map mismatch: {imc_map.get('mismatch')}  gate_imc_map: {imc_map.get('gate_imc_map')}")
    print(f"complete: {summary.get('complete')}  failure: {summary.get('failure')!r}")
    for failure in records["failure"]:
        print(f"FAILURE: {failure['reason']}")
    print("RAW ONLY: nothing below is corrected for idle or background traffic.")

    runs = [run for run in records["run"] if run["phase"] == "primary"]
    print("\n== gates (logged checks; nothing is dropped) ==")
    print(f"runs valid: {dict(collections.Counter(run['valid'] for run in records['run']))}")
    for gate in ("gate_distinct_stages", "gate_g1_no_payload"):
        counts = collections.Counter(str(run.get(gate)) for run in runs)
        print(f"runs {gate}: {dict(counts)}")
    for block in records["block"]:
        print(
            f"block {block['block']}: leads {block.get('leads')}  gate_matched_draws {block['gate_matched_draws']}  "
            f"draw_seed {block['draw_seed']}  D runs {block['d_runs']}"
        )

    idle = records["idle"]
    idle_rate = None
    if idle:
        rates = [r[key] * 1e9 / r["counter_interval_ns"] for r in idle if r["counter_interval_ns"]]
        idle_rate = med(rates)
        print(
            f"\n== idle windows (reported, never subtracted) ==\n"
            f"{direction} bytes/s: {spread(rates)}"
        )

    variants = ["xt", "yt", "eq", "kk"]
    print(f"\n== runs: raw {direction} bytes of the whole run, and what the stages were given ==")
    for variant in variants:
        for mode in ("A", "D"):
            chosen = [run for run in runs if run["variant"] == variant and run["mode"] == mode]
            if not chosen:
                continue
            first = chosen[0]
            print(f"{variant} {mode}:")
            print(
                f"  X {first['stages']['X']['role']} ({fmt(first['stages']['X']['expected_bytes'])} bytes), "
                f"Y {first['stages']['Y']['role']} ({fmt(first['stages']['Y']['expected_bytes'])} bytes)"
            )
            print(f"  run {key}: {spread([run[key] for run in chosen])}")
            print(
                f"  wall_ns median {fmt(med([run['wall_ns'] for run in chosen]))}  "
                f"work_wall_ns X median {fmt(med([run['stages']['X']['work_wall_ns'] for run in chosen]))}  "
                f"Y median {fmt(med([run['stages']['Y']['work_wall_ns'] for run in chosen]))}"
            )
            if first.get("group_bytes"):
                for group in ("G0", "G1"):
                    print(
                        f"  {group} {direction}: "
                        f"{spread([run['group_bytes'][group][direction] for run in chosen])}"
                    )
            if mode != "D":
                continue
            estimated = f"estimated_{direction}_bytes"
            selected = f"selected_{direction}_bytes"
            for stage in ("X", "Y"):
                print(
                    f"  {stage} sampled calls: estimated {direction} bytes "
                    f"{spread([run['stages'][stage][estimated] for run in chosen])}"
                )
                print(
                    f"  {stage}   selected raw bytes median {fmt(med([run['stages'][stage][selected] for run in chosen]))}"
                    f"  selected calls median {fmt(med([run['stages'][stage]['selected_calls'] for run in chosen]))}"
                    f"  summed window ns of selected calls median "
                    f"{fmt(med([run['stages'][stage]['selected_window_ns'] for run in chosen]))}"
                    f"  estimated window ns median "
                    f"{fmt(med([run['stages'][stage]['estimated_window_ns'] for run in chosen]))}"
                )
            differences = []
            for run in sorted(chosen, key=lambda run: run["block"]):
                x = run["stages"]["X"]
                y = run["stages"]["Y"]
                difference = x[estimated] - y[estimated]
                window_difference = x["estimated_window_ns"] - y["estimated_window_ns"]
                differences.append(difference)
                line = (
                    f"  block {run['block']}: X - Y estimated {direction} bytes {fmt(difference)}"
                    f"  ({'X > Y' if difference > 0 else 'Y > X' if difference < 0 else 'equal'})"
                    f"  X - Y estimated window ns {fmt(window_difference)}"
                )
                if variant in ("kk", "eq") and idle_rate is not None:
                    line += (
                        f"  idle rate x window difference "
                        f"{fmt(idle_rate * window_difference / 1e9)} (for comparison only)"
                    )
                print(line)
            print(
                f"  X > Y in {sum(d > 0 for d in differences)} blocks, Y > X in {sum(d < 0 for d in differences)}, "
                f"of {len(differences)}"
            )

    isolated = [run for run in runs if run["mode"] == "isolated"]
    if isolated:
        print(f"\n== isolated: the work of one stage alone, outside of Velox, raw {direction} bytes ==")
        for variant in variants:
            for stage in ("X", "Y"):
                chosen = [run for run in isolated if run["variant"] == variant and run["isolated_stage"] == stage]
                if not chosen:
                    continue
                print(
                    f"{variant} {stage} alone ({chosen[0]['stages'][stage]['role']}, "
                    f"{fmt(chosen[0]['stages'][stage]['expected_bytes'])} bytes given): "
                    f"{spread([run[key] for run in chosen])}; wall_ns median {fmt(med([run['wall_ns'] for run in chosen]))}"
                )
    print("\nNo winner is named here. The rule for one is not part of this script.")


if __name__ == "__main__":
    main()
