#!/bin/bash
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

# Checks export_study.py on logs written here: what each export holds, and
# that nothing of the study file but the role and an anchor's label, and
# nothing of a log but its totals, reaches an export.
#
# Usage: export_study_test.sh <path to export_study.py>

set -u
EXPORT=$1
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

python3 - "$WORK" <<'PY' || exit 1
import json, sys
work = sys.argv[1]
ids = [("a1", "anchor", "streaming"), ("a2", "anchor", "cpu")] + [
    (f"h{i}", "holdout", "") for i in range(1, 5)
]
study = {"schema": 1, "ids": [], "feature_order": [], "outcome_order": []}
for index, (name, role, label) in enumerate(ids):
    entry = {
        "id": name,
        "role": role,
        "config": {"kind": "SECRETKIND", "rows": 77700 + index},
        "buffer_seed": 990000 + index,
        "d_seed": 880000 + index,
        "triple_orders": ["QMP", "QPM", "MQP", "MPQ", "PQM", "PMQ"],
    }
    if label:
        entry["label"] = label
    study["ids"].append(entry)
json.dump(study, open(f"{work}/study.json", "w"))

def write(path, records):
    with open(path, "w") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")

features = [{"record": "header", "mode": "features", "study_file_digest": "SECRETDIGEST"}]
for name, role, label in ids:
    for replicate in range(6):
        if name == "h4" and replicate == 5:
            continue
        features.append({
            "record": "feature", "id": name, "replicate": replicate,
            "draw_seed": "660000", "result_checksum": "550000",
            "inclusion_probability": 1 / 64, "eligible_calls": 6400,
            "selected_calls": 100, "valid_samples": 99,
            "selected_read_bytes": 1000, "selected_write_bytes": 24,
            "estimated_read_bytes": 64000, "estimated_write_bytes": 1536,
            "wall_ns": 2_000_000_000, "valid": not (name == "h2" and replicate == 1),
            "all_calls_eligible": True, "overlapped_calls": 0,
            "missing_draw": False,
            "payload_stages_sampled": not (name == "h3" and replicate == 2),
            "selected_group_bytes": None if name == "h1" else {
                "G0": {"read": 700, "write": 4}, "G1": {"read": 300, "write": 20}},
        })
        features.append({"record": "stratum", "id": name, "operator_id": 440000,
                         "selected_digest": "SECRETSTRATUM"})
features.append({"record": "summary", "complete": True})
write(f"{work}/features.jsonl", features)

outcomes = [{"record": "header", "mode": "outcomes"},
            {"record": "helper_check", "when": "pre", "gate_reference_rate": "PASS",
             "gate_read_vs_cpu": "PASS", "gate_read_vs_quiet": "PASS",
             "gate_cpu_traffic": "FAIL", "logical_over_reference": 0.97,
             "windows": {"memory": {"read_bytes_per_s": 9e9, "write_bytes_per_s": 1e6},
                         "cpu": {"read_bytes_per_s": 1e6, "write_bytes_per_s": 1e6},
                         "quiet": {"read_bytes_per_s": 1e6, "write_bytes_per_s": 1e6}}},
            {"record": "sentinel_gate", "when": "pre", "gate_stream": "PASS",
             "gate_register": "PASS", "stream_m_over_q": 1.3, "stream_m_over_p": 1.3,
             "register_m_over_p": 1.0, "cache_m_over_q": 1.1, "cache_m_over_p": 1.1,
             "rule": "..."}]
for condition, wall in (("M", 300), ("Q", 100), ("P", 110)):
    outcomes.append({
        "record": "outcome", "id": "h1", "replicate": 0, "condition": condition,
        "triple_order": "MQP", "wall_ns": wall, "valid": True,
        "result_checksum": "550000",
        "pressure": None if condition == "Q" else {
            "gate_coverage": "PASS", "gate_busy": "PASS", "gate_placement": "PASS",
            "mean_busy_fraction": 0.99, "in_run_rate_change": False}})
outcomes.append({"record": "triple", "id": "h1", "replicate": 0, "m_over_q": 3.0,
                 "m_over_p": 300 / 110, "p_over_q": 1.1, "gate_busy_match": "PASS"})
outcomes.append({"record": "summary", "complete": True, "inference": "inconclusive",
                 "failed_gates": ["gate_cpu_traffic pre"]})
write(f"{work}/outcomes.jsonl", outcomes)
PY

python3 "$EXPORT" features --role holdout --study "$WORK/study.json" \
  "$WORK/features.jsonl" "$WORK/holdout.jsonl" || exit 1
python3 "$EXPORT" features --role anchor --study "$WORK/study.json" \
  "$WORK/features.jsonl" "$WORK/anchor.jsonl" || exit 1
python3 "$EXPORT" outcomes "$WORK/outcomes.jsonl" "$WORK/outcomes_export.jsonl" \
  || exit 1
python3 "$EXPORT" secondary "$WORK/features.jsonl" "$WORK/secondary.jsonl" \
  || exit 1
if python3 "$EXPORT" secondary "$WORK/outcomes.jsonl" "$WORK/wrong.jsonl" \
  2>/dev/null; then
  echo "FAILED: a log of outcomes was taken for one of features"
  exit 1
fi

python3 - "$WORK" <<'PY' || exit 1
import json, sys
work = sys.argv[1]

def load(name):
    return [json.loads(line) for line in open(f"{work}/{name}")]

def check(condition, what):
    if not condition:
        sys.exit(f"FAILED: {what}")

feature_keys = {
    "record", "id", "replicate", "duplicate", "inclusion_probability",
    "eligible_calls", "selected_calls", "valid_samples",
    "selected_read_bytes", "selected_write_bytes", "estimated_read_bytes",
    "estimated_write_bytes", "wall_ns", "valid", "all_calls_eligible",
    "overlapped_calls", "missing_draw", "score_bytes_per_s",
}
holdout = load("holdout.jsonl")
runs = [line for line in holdout if line["record"] == "feature"]
check(len(runs) == 23, "23 holdout runs")
check(all(set(run) == feature_keys for run in runs), "keys of a holdout run")
check({run["id"] for run in runs} == {"h1", "h2", "h3", "h4"}, "holdout ids")
check(runs[0]["score_bytes_per_s"] == 32768.0, "score")
check([run["valid"] for run in runs if run["id"] == "h2"].count(False) == 1,
      "the invalid run is kept and labelled")
per_id = {line["id"]: line for line in holdout if line["record"] == "id"}
check(set(per_id["h1"]) == {"record", "id", "runs", "all_replicates_present",
                            "payload_stages_sampled_in_all_replicates"},
      "keys of a holdout id")
check(per_id["h1"]["payload_stages_sampled_in_all_replicates"] is True, "h1")
check(per_id["h3"]["payload_stages_sampled_in_all_replicates"] is False, "h3")
check(per_id["h4"]["all_replicates_present"] is False, "h4 misses a run")
check(per_id["h4"]["payload_stages_sampled_in_all_replicates"] is False, "h4")

anchor = load("anchor.jsonl")
check({line.get("label") for line in anchor if line["record"] != "export"}
      == {"streaming", "cpu"}, "labels of the anchors")
check(sum(line["record"] == "feature" for line in anchor) == 12, "anchor runs")

secondary = load("secondary.jsonl")
check(len(secondary) == 35, "secondary lines")
check(all(set(line) == {"id", "replicate", "g0_minus_g1_selected_bytes"}
          for line in secondary), "keys of a secondary line")
check(secondary[0]["g0_minus_g1_selected_bytes"] == 384, "signed difference")
check(all(line["g0_minus_g1_selected_bytes"] is None
          for line in secondary if line["id"] == "h1"), "no groups is null")

outcomes = load("outcomes_export.jsonl")
check(outcomes[0]["inference"] == "inconclusive", "inference")
check(outcomes[0]["failed_gates"] == ["gate_cpu_traffic pre"], "failed gates")
triple = [line for line in outcomes if line["record"] == "triple"][0]
check(triple["wall_ns_m"] == 300 and triple["wall_ns_q"] == 100, "wall times")
check(triple["gate_busy_match"] == "PASS", "gate of the triple")
check(triple["gate_coverage_m"] == "PASS", "gate of a run")
check(triple["m_over_q"] == 3.0, "ratio")
helper = [line for line in outcomes if line["record"] == "helper_check"][0]
check(helper["gate_cpu_traffic"] == "FAIL", "gate of the helper")
check(helper["read_bytes_per_s_memory"] == 9e9, "rate of the helper")

# Nothing that tells a plan or a seed reaches an export.
for name in ("holdout.jsonl", "anchor.jsonl", "secondary.jsonl",
             "outcomes_export.jsonl"):
    text = open(f"{work}/{name}").read()
    for clue in ("SECRET", "777", "9900", "8800", "660000", "550000",
                 "440000", "config", "seed", "checksum", "digest", ".json"):
        check(clue not in text, f"{clue} in {name}")
for name in ("holdout.jsonl", "secondary.jsonl"):
    text = open(f"{work}/{name}").read()
    check("streaming" not in text and "label" not in text, f"label in {name}")
for name in ("holdout.jsonl", "anchor.jsonl", "secondary.jsonl"):
    text = open(f"{work}/{name}").read()
    check("over_q" not in text and "condition" not in text,
          f"an outcome in {name}")
PY
echo PASSED
