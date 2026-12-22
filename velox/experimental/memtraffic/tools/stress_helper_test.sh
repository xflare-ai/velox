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

# Checks velox_memtraffic_stress_helper: both modes run on two CPUs, log
# their progress and stop when told to or when their time is up, and the
# helper refuses CPUs it must not use.
#
#   stress_helper_test.sh <path to velox_memtraffic_stress_helper>

set -u
HELPER=$1
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
FAILED=0

fail() {
  echo "FAILED: $1"
  FAILED=1
}

# Two CPUs this process may use, on different cores, and a third to forbid.
read -r FIRST SECOND THIRD <<<"$(python3 - <<'PY'
import os
cpus = sorted(os.sched_getaffinity(0))
cores = {}
for cpu in cpus:
    try:
        with open(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list") as file:
            cores.setdefault(file.read().strip(), cpu)
    except OSError:
        pass
print(" ".join(str(cpu) for cpu in list(cores.values())[:3]))
PY
)"
if [ -z "${THIRD:-}" ]; then
  echo "SKIPPED: needs three cores this process may use."
  exit 0
fi

field() {
  python3 -c "import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])" "$1" "$2"
}

# The harness starts the helper with the mask of its CPUs. A mask that holds
# a forbidden CPU is refused, which the last case checks.
START="taskset -c $FIRST,$SECOND"

# cpu mode, stopped by its time limit.
$START "$HELPER" --mode=cpu --cpus="$FIRST,$SECOND" --forbid-cpus="$THIRD" --warm-ms=50 \
  --max-seconds=1 --ready-file="$WORK/cpu.ready" --output="$WORK/cpu.json" \
  || fail "cpu mode did not exit with 0"
[ -s "$WORK/cpu.ready" ] || fail "cpu mode wrote no ready file"
python3 - "$WORK/cpu.json" "$FIRST" "$SECOND" <<'PY' || fail "cpu mode output"
import json, sys
record = json.load(open(sys.argv[1]))
assert record["started"] is True, record["refusal"]
assert record["stop_cause"] == "max_seconds", record["stop_cause"]
assert record["cpus"] == [int(sys.argv[2]), int(sys.argv[3])]
assert record["ready_ns"] > 0 and record["stop_ns"] > record["ready_ns"]
assert len(record["workers"]) == 2
for worker in record["workers"]:
    log = worker["log"]
    assert worker["error"] == "" and worker["stray_cpu"] == -1
    assert len(log) == worker["entries"] and len(log) > 50, len(log)
    # Time, iterations and CPU time advance; no bytes in cpu mode.
    assert all(b[0] > a[0] for a, b in zip(log, log[1:]))
    assert log[-1][2] > log[0][2] and log[-1][1] == 0
    assert all(entry[4] == worker["cpu"] for entry in log)
    busy = (log[-1][3] - log[0][3]) / (log[-1][0] - log[0][0])
    assert busy > 0.5, busy
PY

# memory mode at half duty, stopped by a signal.
$START "$HELPER" --mode=memory --cpus="$FIRST,$SECOND" --buffer-kib=8192 --duty-percent=50 \
  --warm-ms=50 --max-seconds=20 --ready-file="$WORK/memory.ready" \
  --output="$WORK/memory.json" &
PID=$!
for _ in $(seq 200); do
  [ -s "$WORK/memory.ready" ] && break
  sleep 0.05
done
[ -s "$WORK/memory.ready" ] || fail "memory mode never became ready"
sleep 0.3
kill -TERM $PID
wait $PID || fail "memory mode did not exit with 0 after SIGTERM"
python3 - "$WORK/memory.json" <<'PY' || fail "memory mode output"
import json, sys
record = json.load(open(sys.argv[1]))
assert record["started"] is True, record["refusal"]
assert record["stop_cause"] == "signal", record["stop_cause"]
assert record["buffer_kib"] == 8192 and record["duty_percent"] == 50
for worker in record["workers"]:
    log = worker["log"]
    assert log[-1][1] > log[0][1], "no bytes read"
    assert log[-1][1] % 8 == 0
    # Busy in its duty share and out of it.
    busy = (log[-1][3] - log[0][3]) / (log[-1][0] - log[0][0])
    assert busy > 0.5, busy
PY

refused() {
  local name=$1 expected=$2
  shift 2
  taskset -c "$FIRST" "$HELPER" "$@" --max-seconds=1 --output="$WORK/$name.json" \
    2>"$WORK/$name.err"
  [ $? -eq 2 ] || fail "$name: expected exit status 2"
  [ "$(field "$WORK/$name.json" started)" = "False" ] || fail "$name: started"
  case "$(field "$WORK/$name.json" refusal)" in
    "$expected"*) ;;
    *) fail "$name: refusal was '$(field "$WORK/$name.json" refusal)'" ;;
  esac
}

refused forbidden "A CPU of the helper is forbidden: $SECOND" \
  --mode=cpu --cpus="$FIRST,$SECOND" --forbid-cpus="$SECOND"
refused same "Two CPUs of the helper are the same or share a core: $FIRST" \
  --mode=cpu --cpus="$FIRST,$FIRST"
refused mode "--mode must be memory or cpu: stream" --mode=stream --cpus="$FIRST"
refused parent "The parent is gone" --mode=cpu --cpus="$FIRST" --parent-pid=1

# A made-up topology: the second CPU shares a core with the first, the third
# with a forbidden one, and CPU 4000 is not online.
SYS="$WORK/sys/devices/system/cpu"
mkdir -p "$SYS/cpu$FIRST/topology" "$SYS/cpu$SECOND/topology" "$SYS/cpu$THIRD/topology"
echo "0-3999" > "$SYS/online"
echo "$FIRST,$SECOND" > "$SYS/cpu$FIRST/topology/thread_siblings_list"
echo "$FIRST,$SECOND" > "$SYS/cpu$SECOND/topology/thread_siblings_list"
echo "$THIRD,3999" > "$SYS/cpu$THIRD/topology/thread_siblings_list"
refused core "Two CPUs of the helper are the same or share a core: $SECOND" \
  --mode=cpu --cpus="$FIRST,$SECOND" --sysfs-root="$WORK/sys"
refused sibling "A CPU of the helper shares a core with a forbidden CPU: $THIRD with 3999" \
  --mode=cpu --cpus="$THIRD" --forbid-cpus=3999 --sysfs-root="$WORK/sys"
refused offline "A CPU of the helper is not online: 4000" \
  --mode=cpu --cpus=4000 --sysfs-root="$WORK/sys"

# Started with a mask that holds a forbidden CPU.
taskset -c "$FIRST,$THIRD" "$HELPER" --mode=cpu --cpus="$FIRST" --forbid-cpus="$THIRD" \
  --max-seconds=1 --output="$WORK/mask.json" 2>/dev/null
[ $? -eq 2 ] || fail "mask: expected exit status 2"
case "$(field "$WORK/mask.json" refusal)" in
  "The mask the helper was started with holds a forbidden CPU: $THIRD") ;;
  *) fail "mask: refusal was '$(field "$WORK/mask.json" refusal)'" ;;
esac

if [ $FAILED -eq 0 ]; then
  echo "PASSED"
fi
exit $FAILED
