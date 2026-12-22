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
"""Exports of the raw logs of MemoryTrafficStudyTest.cell.

Usage:
  export_study.py features --role anchor|holdout --study <study.json>
      <features.jsonl> <export.jsonl>
  export_study.py outcomes <outcomes.jsonl> <export.jsonl>
  export_study.py secondary <features.jsonl> <export.jsonl>

Standard library only. Every number is raw: nothing is subtracted for idle
or background traffic and no correction is applied. Runs that fail a check
are exported and labelled, never left out.

features   One line per feature run of the ids of one role, and one line per
           id. Totals of the run only: no stratum, operator, file name,
           seed, checksum or outcome. The study file is read for the role
           of an id and, for an anchor, its label; nothing else of it is
           used or written.
outcomes   One line per triple, the checks of the helper and the sentinels
           before and after, and whether the series allows inference.
secondary  Per feature run the id, the replicate and one signed integer:
           read plus write bytes of the selected calls in group G0 minus
           those in group G1, before any weighting. Null where the log has
           no groups.
"""
import argparse
import json
import sys

FEATURE_KEYS = (
    "inclusion_probability",
    "eligible_calls",
    "selected_calls",
    "valid_samples",
    "selected_read_bytes",
    "selected_write_bytes",
    "estimated_read_bytes",
    "estimated_write_bytes",
    "wall_ns",
    "valid",
    "all_calls_eligible",
    "overlapped_calls",
    "missing_draw",
)

NUM_REPLICATES = 6


def read_records(path):
    records = []
    with open(path) as file:
        for number, line in enumerate(file, 1):
            line = line.strip()
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except ValueError:
                sys.exit(f"{path}: line {number} is not JSON")
    return records


def write_lines(path, lines):
    with open(path, "w") as file:
        for line in lines:
            file.write(json.dumps(line, sort_keys=True) + "\n")


def series_state(records, mode):
    """Whether the log is a whole series of 'mode'."""
    headers = [r for r in records if r.get("record") == "header"]
    summaries = [r for r in records if r.get("record") == "summary"]
    if not headers or headers[0].get("mode") != mode:
        sys.exit(f"The log is not of a series of {mode}")
    return bool(summaries) and summaries[-1].get("complete") is True


def export_features(arguments):
    with open(arguments.study) as file:
        study = json.load(file)
    roles = {entry["id"]: entry["role"] for entry in study["ids"]}
    labels = {
        entry["id"]: entry.get("label", "")
        for entry in study["ids"]
        if entry["role"] == "anchor"
    }
    records = read_records(arguments.log)
    complete = series_state(records, "features")
    lines = [
        {
            "record": "export",
            "export": "features",
            "role": arguments.role,
            "schema": 1,
            "series_complete": complete,
            "idle_subtracted": False,
            "score": "(estimated_read_bytes + estimated_write_bytes) / "
            "(wall_ns / 1e9)",
        }
    ]
    runs = {}
    for record in records:
        if record.get("record") != "feature":
            continue
        if roles.get(record["id"]) != arguments.role:
            continue
        runs.setdefault(record["id"], []).append(record)
    for run_id in sorted(runs):
        sampled = []
        replicates = set()
        for record in sorted(runs[run_id], key=lambda r: r["replicate"]):
            line = {"record": "feature", "id": run_id}
            line["replicate"] = record["replicate"]
            line["duplicate"] = record["replicate"] in replicates
            replicates.add(record["replicate"])
            for key in FEATURE_KEYS:
                line[key] = record.get(key)
            wall = record.get("wall_ns")
            estimate = (record.get("estimated_read_bytes") or 0) + (
                record.get("estimated_write_bytes") or 0
            )
            line["score_bytes_per_s"] = estimate * 1e9 / wall if wall else None
            if arguments.role == "anchor":
                line["label"] = labels[run_id]
            sampled.append(record.get("payload_stages_sampled") is True)
            lines.append(line)
        summary = {
            "record": "id",
            "id": run_id,
            "runs": len(runs[run_id]),
            "all_replicates_present": replicates == set(range(NUM_REPLICATES)),
            "payload_stages_sampled_in_all_replicates": len(sampled)
            >= NUM_REPLICATES
            and all(sampled),
        }
        if arguments.role == "anchor":
            summary["label"] = labels[run_id]
        lines.append(summary)
    write_lines(arguments.export, lines)


def gates_of(record):
    return {
        key: value for key, value in record.items() if key.startswith("gate_")
    }


def export_outcomes(arguments):
    records = read_records(arguments.log)
    complete = series_state(records, "outcomes")
    summary = [r for r in records if r.get("record") == "summary"]
    inference = summary[-1].get("inference") if summary else "inconclusive"
    lines = [
        {
            "record": "export",
            "export": "outcomes",
            "schema": 1,
            "series_complete": complete,
            "inference": inference if complete else "inconclusive",
            "failed_gates": summary[-1].get("failed_gates") if summary else None,
            "idle_subtracted": False,
        }
    ]
    for record in records:
        if record.get("record") == "helper_check":
            line = {"record": "helper_check", "when": record["when"]}
            line.update(gates_of(record))
            for name, window in sorted(record.get("windows", {}).items()):
                line[f"read_bytes_per_s_{name}"] = window.get(
                    "read_bytes_per_s"
                )
                line[f"write_bytes_per_s_{name}"] = window.get(
                    "write_bytes_per_s"
                )
            line["logical_over_reference"] = record.get(
                "logical_over_reference"
            )
            lines.append(line)
        elif record.get("record") == "sentinel_gate":
            line = {
                key: value
                for key, value in record.items()
                if key == "when"
                or key.startswith("gate_")
                or key.endswith(("_over_q", "_over_p"))
            }
            line["record"] = "sentinel_gate"
            lines.append(line)
    runs = {}
    for record in records:
        if record.get("record") == "outcome":
            key = (record["id"], record["replicate"])
            runs.setdefault(key, []).append(record)
    triples = {}
    for record in records:
        if record.get("record") == "triple":
            key = (record["id"], record["replicate"])
            triples.setdefault(key, []).append(record)
    for key in sorted(runs):
        line = {"record": "triple", "id": key[0], "replicate": key[1]}
        line["runs"] = len(runs[key])
        line["duplicate"] = len(runs[key]) != 3
        for record in runs[key]:
            condition = record["condition"].lower()
            line["triple_order"] = record.get("triple_order")
            line[f"wall_ns_{condition}"] = record.get("wall_ns")
            line[f"valid_{condition}"] = record.get("valid")
            pressure = record.get("pressure")
            if pressure:
                for gate, value in gates_of(pressure).items():
                    line[f"{gate}_{condition}"] = value
                line[f"mean_busy_fraction_{condition}"] = pressure.get(
                    "mean_busy_fraction"
                )
                line[f"in_run_rate_change_{condition}"] = pressure.get(
                    "in_run_rate_change"
                )
        for triple in triples.get(key, [])[-1:]:
            for name in ("m_over_q", "m_over_p", "p_over_q"):
                line[name] = triple.get(name)
            line.update(gates_of(triple))
        lines.append(line)
    write_lines(arguments.export, lines)


def export_secondary(arguments):
    records = read_records(arguments.log)
    series_state(records, "features")
    lines = []
    for record in records:
        if record.get("record") != "feature":
            continue
        groups = record.get("selected_group_bytes")
        difference = None
        if groups:
            difference = (
                groups["G0"]["read"]
                + groups["G0"]["write"]
                - groups["G1"]["read"]
                - groups["G1"]["write"]
            )
        lines.append(
            {
                "id": record["id"],
                "replicate": record["replicate"],
                "g0_minus_g1_selected_bytes": difference,
            }
        )
    lines.sort(key=lambda line: (line["id"], line["replicate"]))
    write_lines(arguments.export, lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    features = commands.add_parser("features")
    features.add_argument("--role", required=True, choices=("anchor", "holdout"))
    features.add_argument("--study", required=True)
    features.add_argument("log")
    features.add_argument("export")
    features.set_defaults(run=export_features)
    outcomes = commands.add_parser("outcomes")
    outcomes.add_argument("log")
    outcomes.add_argument("export")
    outcomes.set_defaults(run=export_outcomes)
    secondary = commands.add_parser("secondary")
    secondary.add_argument("log")
    secondary.add_argument("export")
    secondary.set_defaults(run=export_secondary)
    arguments = parser.parse_args()
    arguments.run(arguments)


if __name__ == "__main__":
    main()
