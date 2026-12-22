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

# Checks imc_read_bench without hardware counters: sysfs discovery against
# two fixture trees shaped like a two-socket server with 8 IMC boxes per
# socket (legacy event names, and per-scheduler names), and the layouts,
# windows and validity checks against the built-in fake of perf.
#
# Usage: imc_read_bench_test.sh <path to imc_read_bench>

set -u

bench=$1
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
num_failed=0

# Fails unless file $1 has exactly $2 lines matching the pattern $3.
expect_count() {
  local count
  count=$(grep -cE -- "$3" "$1")
  if [ "$count" != "$2" ]; then
    echo "FAILED: expected $2 lines matching '$3' in $1, found $count"
    num_failed=$((num_failed + 1))
  fi
}

# Fails unless $1 equals $2.
expect_status() {
  if [ "$1" != "$2" ]; then
    echo "FAILED: expected exit status $2, got $1 ($3)"
    num_failed=$((num_failed + 1))
  fi
}

# Makes a sysfs tree in $1 with event names of kind $2: legacy or sched.
make_sysfs() {
  local root=$1 kind=$2 cpu dir node box sched direction name
  for cpu in 0 1 2 3 64 65; do
    dir=$root/devices/system/cpu/cpu$cpu
    mkdir -p "$dir/topology" "$dir/cache/index3"
    echo $((cpu >= 64 ? 1 : 0)) >"$dir/topology/physical_package_id"
    echo "$cpu" >"$dir/topology/thread_siblings_list"
    echo 3 >"$dir/cache/index3/level"
    echo 2048K >"$dir/cache/index3/size"
  done
  for node in 0 1 2; do
    dir=$root/devices/system/node/node$node
    mkdir -p "$dir"
    echo "Node $node MemTotal:       1024 kB" >"$dir/meminfo"
  done
  echo 0-3 >"$root/devices/system/node/node0/cpulist"
  echo 64-65 >"$root/devices/system/node/node1/cpulist"
  # A node of memory only.
  echo "" >"$root/devices/system/node/node2/cpulist"
  for box in 0 1 2 3 4 5 6 7; do
    dir=$root/bus/event_source/devices/uncore_imc_$box
    mkdir -p "$dir/events" "$dir/format"
    echo $((90 + box)) >"$dir/type"
    echo 0,64 >"$dir/cpumask"
    echo config:0-7 >"$dir/format/event"
    echo config:8-15 >"$dir/format/umask"
    for direction in read write; do
      local umask=0xcf
      [ $direction = write ] && umask=0xf0
      if [ "$kind" = legacy ]; then
        name=cas_count_$direction
        echo "event=0x05,umask=$umask" >"$dir/events/$name"
        echo 6.103515625e-5 >"$dir/events/$name.scale"
        echo MiB >"$dir/events/$name.unit"
      else
        for sched in 0 1; do
          name=cas_count_${direction}_sch$sched
          echo "event=0x0$((5 + sched)),umask=$umask" >"$dir/events/$name"
          echo 6.103515625e-5 >"$dir/events/$name.scale"
          echo MiB >"$dir/events/$name.unit"
        done
      fi
    done
  done
  # Must not be taken for a box.
  mkdir -p "$root/bus/event_source/devices/uncore_imc_free_running_0/events"
  echo x >"$root/bus/event_source/devices/uncore_imc_free_running_0/events/dclk"
}

make_sysfs "$work/legacy" legacy
make_sysfs "$work/sched" sched
# Like legacy, with a write alias that is not the encoding SCH1 is derived
# from.
make_sysfs "$work/odd" legacy
for box in 0 1 2 3 4 5 6 7; do
  echo "event=0x05,umask=0xf1" \
    >"$work/odd/bus/event_source/devices/uncore_imc_$box/events/cas_count_write"
done
printf 'cpu family\t: 6\nmodel\t\t: 173\nmodel name\t: Granite Rapids fixture\n' \
  >"$work/cpuinfo_gnr"
printf 'cpu family\t: 6\nmodel\t\t: 143\nmodel name\t: Sapphire Rapids fixture\n' \
  >"$work/cpuinfo_spr"
gnr="--cpuinfo $work/cpuinfo_gnr"

# Discovery.
"$bench" --package 0 --sysfs-root "$work/legacy" $gnr --cases topology >"$work/legacy.log"
expect_status $? 0 "topology, legacy"
expect_count "$work/legacy.log" 1 '^INFO num_boxes_on_package: 8$'
expect_count "$work/legacy.log" 8 '^PMU uncore_imc_[0-7] type=9[0-7] cpumask=0,64 cpumask_packages=0,1 cpu_for_package_0=0$'
expect_count "$work/legacy.log" 1 '^INFO other_packages_in_cpumask: 1 '
expect_count "$work/legacy.log" 1 '^ENC rd0 name=cas_count_read terms=event=0x05,umask=0xcf type_config=0xcf05 .*bytes_per_count=64 boxes=0-7$'
expect_count "$work/legacy.log" 1 '^ENC wr0 name=cas_count_write terms=event=0x05,umask=0xf0 type_config=0xf005 .*bytes_per_count=64 boxes=0-7$'
expect_count "$work/legacy.log" 1 '^ENC rd1 name=raw terms=event=0x06,umask=0xcf type_config=0xcf06 .*scale assumed from SCH0. boxes=0-7$'
expect_count "$work/legacy.log" 1 '^ENC wr1 name=raw terms=event=0x06,umask=0xf0 type_config=0xf006 .*scale assumed from SCH0. boxes=0-7$'
expect_count "$work/legacy.log" 1 '^INFO B11_free_running_pmu: uncore_imc_free_running_0 events: dclk$'
expect_count "$work/legacy.log" 1 '^NODE node2 .*memory only'
expect_count "$work/legacy.log" 0 'DISCOVERY_PROBLEM|ENC WARNING'

"$bench" --package 1 --sysfs-root "$work/sched" --cases topology >"$work/sched.log"
expect_status $? 0 "topology, sched"
expect_count "$work/sched.log" 1 '^INFO pmu_cpumask_cpu: 64$'
expect_count "$work/sched.log" 1 '^INFO package_cpus: 64-65$'
expect_count "$work/sched.log" 1 '^ENC rd1 name=cas_count_read_sch1 terms=event=0x06,umask=0xcf type_config=0xcf06 .*bytes_per_count=64 boxes=0-7$'
expect_count "$work/sched.log" 1 '^ENC wr1 name=cas_count_write_sch1 terms=event=0x06,umask=0xf0 type_config=0xf006 '
expect_count "$work/sched.log" 0 'DISCOVERY_PROBLEM|ENC WARNING|scale assumed'

# The raw SCH1 event is refused on a CPU that is not Granite Rapids and for
# an alias that is not exactly the expected encoding. The SCH0 layouts still
# run; the kernel's own _sch1 names need neither condition.
"$bench" --package 0 --sysfs-root "$work/legacy" --cpuinfo "$work/cpuinfo_spr" \
  --fake-perf ok --iters 10 --reps 1 --cases l16,g2,l32,g4 >"$work/spr.log"
expect_status $? 3 "raw SCH1 on SPR"
expect_count "$work/spr.log" 16 '^INFO DISCOVERY_PROBLEM: uncore_imc_[0-7] (rd|wr)1: raw SCH1 event refused: .* family 6, model 143$'
expect_count "$work/spr.log" 2 '^CHECK case=(l16|g2) layout=(l16|g2) PASS '
expect_count "$work/spr.log" 2 '^CHECK case=(l32|g4) layout=(l32|g4) FAIL INVALID opened=16/32 '
"$bench" --package 0 --sysfs-root "$work/odd" $gnr --cases topology >"$work/odd.log"
expect_count "$work/odd.log" 8 "^INFO DISCOVERY_PROBLEM: uncore_imc_[0-7] wr1: raw SCH1 event refused: cas_count_write is 'event=0x05,umask=0xf1', must be exactly 'event=0x05,umask=0xf0'\$"
expect_count "$work/odd.log" 1 '^ENC rd1 name=raw terms=event=0x06,umask=0xcf '
"$bench" --package 0 --sysfs-root "$work/sched" --cpuinfo "$work/cpuinfo_spr" \
  --fake-perf ok --iters 10 --reps 1 --cases g4 >"$work/sched_spr.log"
expect_status $? 0 "kernel SCH1 names need no CPU model"

# Every case against the fake: all layouts valid, the known transfers read
# 50% per scheduler and, after the idle windows are subtracted, 100% in sum.
# The fake adds one count per read as background.
# CPU 0 is in every fixture and on every host; the second CPU only has to
# exist in the fixture, because the fake opens no real event.
small="--iters 200 --reps 2 --pairs 1 --buffer-mib 8 --caller-cpu 0 --other-cpu 1"
# shellcheck disable=SC2086
"$bench" --package 0 --sysfs-root "$work/legacy" $gnr --fake-perf ok $small \
  --csv "$work/ok.csv" >"$work/ok.log"
expect_status $? 0 "fake ok"
expect_count "$work/ok.log" 0 'INVALID|SKIPPED'
expect_count "$work/ok.log" 1 '^CHECK case=l16 layout=l16 PASS opened=16/16 boxes=8/8 '
expect_count "$work/ok.log" 1 '^CHECK case=l32 layout=l32 PASS opened=32/32 boxes=8/8 times: multiplexed=0 not_running=0 of 32$'
expect_count "$work/ok.log" 1 '^CHECK case=g2 layout=g2 PASS opened=16/16 boxes=8/8 '
expect_count "$work/ok.log" 1 '^CHECK case=g4 layout=g4 PASS opened=32/32 boxes=8/8 '
expect_count "$work/ok.log" 1 '^INFO GROUP_OF_FOUR_TEST: PASS'
expect_count "$work/ok.log" 8 '^COUNTER case=g4 layout=g4 pmu=uncore_imc_[0-7] box=[0-7] rd0 event=cas_count_read type=9[0-7] config=0xcf05 cpu=0 group=[0-7] role=leader pinned=1 read_format=GROUP.ID.ENABLED.RUNNING bytes_per_count=64 '
expect_count "$work/ok.log" 8 '^COUNTER case=g4 layout=g4 .* wr1 event=raw type=9[0-7] config=0xf006 cpu=0 group=[0-7] role=sibling pinned=0 read_format=ID bytes_per_count=64 '
expect_count "$work/ok.log" 32 '^COUNTER case=l32 layout=l32 .* group=-1 role=single pinned=1 read_format=ENABLED.RUNNING bytes_per_count=64 '
expect_count "$work/ok.log" 1 '^TIME case=g4 name=g4 VALID .* mean_ns=.* reads_per_iter=8 .* iteration_p99_ns=.* warmup_iters_dropped=200 '
expect_count "$work/ok.log" 1 '^TIME case=l32 name=l32 VALID .* reads_per_iter=32 '
expect_count "$work/ok.log" 6 '^TIME case=count name=n(1|2|4|8|16|32) VALID '
expect_count "$work/ok.log" 4 '^KNOWN .* work=read VALID .* read_ratio_sch0=0.500[0-9] read_ratio_sch1=0.500[0-9] .* read_ratio_sum_minus_idle=(1.000|0.999)[0-9] .* write_ratio_sum=0.000[0-9] .* checksum_ok=1$'
expect_count "$work/ok.log" 4 '^KNOWN .* work=ntstore VALID .* read_ratio_sum=0.000[0-9] .* write_ratio_sch0=0.500[0-9] write_ratio_sch1=0.500[0-9] .* write_ratio_sum_minus_idle=(1.000|0.999)[0-9] '
expect_count "$work/ok.log" 4 '^KNOWN .* work=store VALID .* read_ratio_sum_minus_idle=(1.000|0.999)[0-9] .* write_ratio_sum_minus_idle=(1.000|0.999)[0-9] '
expect_count "$work/ok.log" 1 '^INFO store_kinds: .*MOVNTI.*volatile.*CLFLUSH'
# Every window carries the raw counts of every box and scheduler.
expect_count "$work/ok.log" 384 '^BOX trial=[0-3] .* window=(idle_before|work|idle_after) box=[0-7] pmu=uncore_imc_[0-7] raw_rd0=[0-9]+ raw_wr0=[0-9]+ raw_rd1=[0-9]+ raw_wr1=[0-9]+ '
expect_count "$work/ok.log" 4 '^KNOWN .* work=copy VALID .* read_ratio_sum_minus_idle=(1.000|0.999)[0-9] .* write_ratio_sum_minus_idle=(1.000|0.999)[0-9] '
expect_count "$work/ok.log" 1 '^INFO pair_order: A=l32 B=g4 seed=42 order=(AB BA|BA AB)$'
expect_count "$work/ok.log" 1 '^RESULT OK '
# 4 trials x 4 transfers x 3 windows x 32 events.
expect_count "$work/ok.csv" 1536 '^event,pairs,'
expect_count "$work/ok.csv" 48 '^window,pairs,'
expect_count "$work/ok.csv" 1 '^record,case,trial,pair,position,layout,work,window,rep,pmu,box,'

# The fourth event of a group does not open: recorded with its errno, the
# group layout is INVALID, the others still run.
# shellcheck disable=SC2086
"$bench" --package 0 --sysfs-root "$work/legacy" $gnr --fake-perf fail4 $small \
  --works read --cases single,g2,g4,l32,pairs >"$work/fail4.log"
expect_status $? 3 "fake fail4"
expect_count "$work/fail4.log" 1 '^CHECK case=g4 layout=g4 FAIL INVALID opened=24/32 .* wr1 .0xf006, event 4 of its group. on CPU 0: EINVAL'
expect_count "$work/fail4.log" 1 '^CHECK case=g2 layout=g2 PASS '
expect_count "$work/fail4.log" 1 '^CHECK case=l32 layout=l32 PASS '
expect_count "$work/fail4.log" 2 '^KNOWN .* layout=g4 work=read INVALID '
expect_count "$work/fail4.log" 2 '^KNOWN .* layout=l32 work=read VALID '
expect_count "$work/fail4.log" 1 '^RESULT INVALID '

# Multiplexed events and a pinned group in error state are INVALID.
# shellcheck disable=SC2086
"$bench" --package 0 --sysfs-root "$work/legacy" $gnr --fake-perf mux $small \
  --works read --cases l16,l32,g4,pairs >"$work/mux.log"
expect_status $? 3 "fake mux"
expect_count "$work/mux.log" 1 '^CHECK case=l32 layout=l32 FAIL INVALID .* multiplexed=32 not_running=0 of 32'
expect_count "$work/mux.log" 1 '^CHECK case=g4 layout=g4 FAIL INVALID .* multiplexed=32 '
expect_count "$work/mux.log" 4 '^KNOWN .* INVALID '
# shellcheck disable=SC2086
"$bench" --package 0 --sysfs-root "$work/legacy" $gnr --fake-perf errstate $small \
  --works read --cases g2,g4,l32 >"$work/errstate.log"
expect_status $? 3 "fake errstate"
expect_count "$work/errstate.log" 2 '^CHECK case=g[24] layout=g[24] FAIL INVALID .*end of file'
expect_count "$work/errstate.log" 1 '^CHECK case=l32 layout=l32 PASS '

# Wrong number of boxes, and the command line.
"$bench" --package 0 --sysfs-root "$work/legacy" $gnr --fake-perf ok --iters 10 \
  --reps 1 --expect-boxes 12 --cases g4 >"$work/boxes.log"
expect_status $? 3 "expect-boxes"
expect_count "$work/boxes.log" 1 '^CHECK case=g4 layout=g4 FAIL INVALID .*events on 8 boxes, expected 12'
"$bench" >/dev/null 2>&1
expect_status $? 2 "no --package"
"$bench" --package 0 --cases nosuch >/dev/null 2>&1
expect_status $? 2 "unknown case"
"$bench" --help | grep -q -- '--caller-cpu'
expect_status $? 0 "--help"

if [ "$num_failed" != 0 ]; then
  echo "$num_failed checks failed. Logs:"
  tail -n 5 "$work"/*.log
  exit 1
fi
echo "All checks passed."
