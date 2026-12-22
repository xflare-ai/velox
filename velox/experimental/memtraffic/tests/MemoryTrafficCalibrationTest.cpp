/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Measures what sampling the memory controller counters itself costs and
// moves, without a query in the way. One process measures one condition: a
// start-to-start period and a transfer size.
//
// A window is one sampled call: the listener's onEnter(), a body, its
// onExit(). An arm is a run of windows that start at fixed times. A body is
//
//   empty       nothing between the two samples
//   poll        one call that does no work, as isBlocked() mostly is
//   spin<N>     a wait of N microseconds in registers
//   cold_read   reads one chunk that was evicted before the arm
//   nt_write    writes one chunk with non-temporal stores
//   store_flush writes one chunk with ordinary stores and flushes it
//
// and a treatment is
//
//   boundary    no listener: only the two samples around the arm
//   real        SelectiveTrafficListener over the counters
//   sham        the same listener over the same reader of the counters,
//               whose read system calls return at once without entering
//               the kernel
//   busy_sham   as sham, and each read waits in registers as long as a
//               read of the counters took in the warm-up arm of real
//
// So real, sham and busy_sham run the same listener, reader, selection and
// record writes, and differ in the object that reads. The counters stay open
// in every arm, and the cell samples them around every arm itself, whatever
// the treatment, at the same planned times. A block runs the primary
// treatments of each body once, in an order that changes from block to
// block. With two buffer nodes every treatment also runs once per node,
// which shows which memory controllers serve which node. Every arm has an
// idle window before and after it, and the same checks as a matched run.
// The cell subtracts nothing and corrects nothing: it writes what the
// counters showed, what the body is known to have moved, and whether each
// arm kept its schedule.
//
// MemoryTrafficCalibrationTest.cell runs the condition the flags describe and
// is skipped without --memory_traffic_calibration. The other cases run small
// cells over fake sources.

#include <algorithm>
#include <filesystem>
#include <random>

#include <emmintrin.h>
#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <immintrin.h>
#include <sys/mman.h>

#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/exec/OperatorCallListener.h"
#include "velox/experimental/memtraffic/LinuxImcTrafficSource.h"
#include "velox/experimental/memtraffic/SelectiveTrafficListener.h"
#include "velox/experimental/memtraffic/tests/FakeMemoryTrafficSource.h"
#include "velox/experimental/memtraffic/tests/TrafficCell.h"

DECLARE_int32(memory_traffic_package_id);
DECLARE_int32(memory_traffic_cpu);
DECLARE_int32(memory_traffic_node);
DECLARE_bool(memory_traffic_second_scheduler);
DECLARE_string(memory_traffic_layout);
DECLARE_int32(memory_traffic_expect_imcs);
DEFINE_bool(
    memory_traffic_calibration,
    false,
    "Runs MemoryTrafficCalibrationTest.cell, which is skipped otherwise.");
DEFINE_string(
    memory_traffic_calibration_source,
    "imc",
    "Counters of the cell: 'imc' for the memory controllers of the host, "
    "'fake' for a source that counts its own samples.");
DEFINE_string(
    memory_traffic_calibration_condition,
    "calibration",
    "What the condition is for, copied into every record: 'calibration', "
    "'validation', 'optional' or 'retry_2x'.");
DEFINE_int64(
    memory_traffic_calibration_period_us,
    384,
    "Time from the start of one window to the start of the next. Zero runs "
    "the windows back to back.");
DEFINE_int32(
    memory_traffic_calibration_period_scale,
    1,
    "Multiplies the period, or the gaps of a trace. Two is the one slower "
    "retry of a set that missed its schedule.");
DEFINE_int32(
    memory_traffic_calibration_chunk_kib,
    64,
    "Size of the chunk a reading or writing body moves per window.");
DEFINE_int32(
    memory_traffic_calibration_windows,
    256,
    "Number of windows per arm.");
DEFINE_int32(
    memory_traffic_calibration_blocks,
    6,
    "Number of blocks. Each runs the primary treatments of every body once.");
DEFINE_uint64(
    memory_traffic_calibration_order_seed,
    6'901,
    "Seed of the order of the treatments and of the bodies in each block.");
DEFINE_uint64(
    memory_traffic_calibration_buffer_seed,
    0,
    "Seed of the content of the buffers and of the order of the chunks. Zero "
    "picks a fresh one, which the header record logs.");
DEFINE_string(
    memory_traffic_calibration_bodies,
    "empty,cold_read,nt_write",
    "Comma-separated bodies: empty, poll, spin<microseconds>, cold_read, "
    "nt_write, store_flush.");
DEFINE_string(
    memory_traffic_calibration_treatments,
    "boundary,busy_sham,real",
    "Comma-separated treatments each block runs for every body, of "
    "boundary, sham, busy_sham and real.");
DEFINE_string(
    memory_traffic_calibration_buffer_nodes,
    "",
    "Comma-separated NUMA nodes the buffers of the bodies are bound to. "
    "Every block runs every treatment once per node. Empty: the node of "
    "--memory_traffic_node. A node other than that one is the reversed "
    "placement control and its buffers are checked to be there.");
DEFINE_string(
    memory_traffic_imc_groups,
    "",
    "The two groups of memory controllers of every per-group sum, as "
    "G0:2,3,6,7;G1:0,1,4,5: G0 those of the node of --memory_traffic_node, "
    "G1 the others. The cell measures which controllers serve its node only "
    "to compare, and logs a mismatch.");
DEFINE_bool(
    memory_traffic_calibration_idle_ladder,
    false,
    "Before the arms, counts idle windows of 50, 200 and 800 ms.");
DEFINE_string(
    memory_traffic_calibration_diagnostics,
    "sham",
    "Comma-separated treatments run after the blocks as diagnostics, of "
    "boundary, sham, busy_sham and real.");
DEFINE_int32(
    memory_traffic_calibration_diagnostic_blocks,
    2,
    "Number of arms of each diagnostic treatment per body.");
DEFINE_int32(
    memory_traffic_calibration_warm_windows,
    8,
    "Windows each arm runs before its counter window, through a listener of "
    "its own.");
DEFINE_string(
    memory_traffic_calibration_trace,
    "",
    "File of call records of a matched run of mode D. The windows then start "
    "when the sampled calls of the trace did, and the period is not used.");
DEFINE_int32(
    memory_traffic_calibration_trace_run,
    -1,
    "run_index of the run of the trace to replay. Negative: its first "
    "primary run.");
DEFINE_int64(
    memory_traffic_calibration_trace_first,
    0,
    "First sampled call of the run of the trace to replay.");
DEFINE_double(
    memory_traffic_calibration_burst_gap_factor,
    4,
    "A window of a trace begins a burst if the gap before it is at least "
    "this many times the median gap.");
DEFINE_int32(
    memory_traffic_calibration_idle_ms,
    200,
    "Length of the idle window before and after every arm.");
DEFINE_string(
    memory_traffic_calibration_output,
    "",
    "File the records are written to. The windows go to its name plus "
    "'.windows.jsonl'.");
DEFINE_int32(
    memory_traffic_calibration_sample_cost_iterations,
    20'000,
    "Number of samples timed back to back before the first arm.");

namespace facebook::velox::memtraffic::test {
namespace {

using exec::OperatorMethod;
using Selection = SelectiveTrafficListener::Selection;
using SelectionKind = SelectiveTrafficListener::SelectionKind;

constexpr uint64_t kLineBytes{kCacheLineBytes};

// The bodies. Not inlined, so that every arm calls the same code.

// Writes the same with ordinary stores, then flushes every line.
__attribute__((noinline, target("clflushopt"))) void storeAndFlushWords(
    uint64_t* words,
    uint64_t numWords,
    uint64_t first,
    bool flushOpt) {
  for (uint64_t i = 0; i < numWords; ++i) {
    words[i] = first + i;
  }
  auto* bytes = reinterpret_cast<char*>(words);
  for (uint64_t offset = 0; offset < numWords * 8; offset += kLineBytes) {
    if (flushOpt) {
      _mm_clflushopt(bytes + offset);
    } else {
      _mm_clflush(bytes + offset);
    }
  }
  _mm_sfence();
}

__attribute__((noinline)) int32_t notBlocked() {
  return 0;
}

// Called through a pointer the compiler cannot see through, as an operator's
// isBlocked() is.
int32_t (*volatile pollFunction)() = notBlocked;

enum class Body { kEmpty, kPoll, kSpin, kColdRead, kNtWrite, kStoreFlush };

// A body by its name and, for spin<N>, how long it waits.
struct BodySpec {
  std::string name;
  Body kind{Body::kEmpty};
  uint64_t spinNanos{0};
};

std::optional<BodySpec> bodyFromName(const std::string& name) {
  if (name == "empty") {
    return BodySpec{name, Body::kEmpty, 0};
  }
  if (name == "poll") {
    return BodySpec{name, Body::kPoll, 0};
  }
  if (name == "cold_read") {
    return BodySpec{name, Body::kColdRead, 0};
  }
  if (name == "nt_write") {
    return BodySpec{name, Body::kNtWrite, 0};
  }
  if (name == "store_flush") {
    return BodySpec{name, Body::kStoreFlush, 0};
  }
  if (name.starts_with("spin") && name.size() > 4 &&
      name.find_first_not_of("0123456789", 4) == std::string::npos &&
      name.size() < 12) {
    return BodySpec{name, Body::kSpin, std::stoull(name.substr(4)) * 1'000};
  }
  return std::nullopt;
}

const char* storeKind(Body body) {
  switch (body) {
    case Body::kNtWrite:
      return "non_temporal_movnti_sfence";
    case Body::kStoreFlush:
      return "ordinary_mov_then_clflushopt_sfence";
    default:
      return "none";
  }
}

enum class Treatment { kBoundary, kSham, kBusySham, kReal };

const char* treatmentName(Treatment treatment) {
  switch (treatment) {
    case Treatment::kBoundary:
      return "boundary";
    case Treatment::kSham:
      return "sham";
    case Treatment::kBusySham:
      return "busy_sham";
    case Treatment::kReal:
      return "real";
  }
  return "";
}

std::optional<Treatment> treatmentFromName(const std::string& name) {
  for (const auto treatment :
       {Treatment::kBoundary,
        Treatment::kSham,
        Treatment::kBusySham,
        Treatment::kReal}) {
    if (name == treatmentName(treatment)) {
      return treatment;
    }
  }
  return std::nullopt;
}

// Sets how long the samples of the sham source wait: 'enterNanos' for a
// sample on entry and 'exitNanos' for one on exit, and for the first sample
// after the call, which a listener takes in startRun(). Zero and zero is the
// sham that does not wait.
using ShamControl =
    std::function<void(uint64_t enterNanos, uint64_t exitNanos)>;

// A sham source for cells that are not over the host's counters, where
// there is no read system call to replace: a sample waits for a set time and
// returns zeros with the real begin and end of the wait. After reset() the
// first sample, which a listener takes in startRun(), and every second one
// after it wait as long as a sample on exit, the others as long as one on
// entry.
class DelayTrafficSource final : public MemoryTrafficSource {
 public:
  explicit DelayTrafficSource(int32_t numCounters)
      : numCounters_{numCounters} {}

  void reset(uint64_t enterNanos, uint64_t exitNanos) {
    enterNanos_ = enterNanos;
    exitNanos_ = exitNanos;
    numSamples_ = 0;
  }

  bool available() const noexcept override {
    return true;
  }

  const std::string& unavailableReason() const noexcept override {
    return reason_;
  }

  MemoryTrafficSample sample() noexcept override {
    return sampleCounters(nullptr);
  }

  int32_t numCounters() const noexcept override {
    return numCounters_;
  }

  MemoryTrafficSample sampleCounters(uint64_t* counts) noexcept override {
    MemoryTrafficSample sample;
    sample.beginNanos = nowNanos();
    const auto delay = (numSamples_++ & 1) ? enterNanos_ : exitNanos_;
    if (counts != nullptr) {
      for (auto i = 0; i < numCounters_; ++i) {
        counts[i] = 0;
      }
    }
    sample.monotonicNanos = spinUntil(sample.beginNanos + delay);
    sample.bytesValid = true;
    sample.timeValid = true;
    return sample;
  }

 private:
  const int32_t numCounters_;
  const std::string reason_;
  uint64_t enterNanos_{0};
  uint64_t exitNanos_{0};
  uint64_t numSamples_{0};
};

// Perf system calls that open nothing and whose reads return counts that do
// not move and times that advance, without entering the kernel and without
// allocating. Over them LinuxImcTrafficSource runs the code of a sample
// except the read itself. A read returns at once or after a set wait.
class StubPerfEventSyscalls final : public PerfEventSyscalls {
 public:
  static constexpr int kFirstFd{1'000};
  static constexpr int kMaxEvents{64};
  static constexpr uint64_t kFirstId{9'000};

  int open(const PerfEventConfig& event, int32_t cpu) noexcept override {
    return openInGroup(event, cpu, -1);
  }

  int openInGroup(
      const PerfEventConfig& event,
      int32_t /* cpu */,
      int groupFd) noexcept override {
    if (numEvents_ == kMaxEvents) {
      return -EMFILE;
    }
    const int index = numEvents_++;
    auto& opened = events_[index];
    opened.readFormat = event.readFormat;
    opened.numMembers = 0;
    auto& leader = events_[groupFd >= 0 ? groupFd - kFirstFd : index];
    leader.members[leader.numMembers++] = index;
    return kFirstFd + index;
  }

  int enableGroup(int /* leaderFd */) noexcept override {
    return 0;
  }

  uint64_t eventId(int fd) noexcept override {
    return kFirstId + fd;
  }

  // Makes the reads of a sample wait 'enterNanos' together if the sample is
  // one on entry and 'exitNanos' if it is one on exit. The first
  // 'readsPerSample' reads after the call are the sample of startRun(),
  // which waits as one on exit; then entry and exit take turns.
  void
  setDelays(uint64_t enterNanos, uint64_t exitNanos, int32_t readsPerSample) {
    readsPerSample_ = std::max(1, readsPerSample);
    enterReadNanos_ = enterNanos / readsPerSample_;
    exitReadNanos_ = exitNanos / readsPerSample_;
    numReads_ = 0;
  }

  ssize_t read(int fd, void* buffer, size_t size) noexcept override {
    const auto delay = ((numReads_++ / readsPerSample_) & 1) ? enterReadNanos_
                                                             : exitReadNanos_;
    if (delay > 0) {
      spinUntil(nowNanos() + delay);
    }
    auto& event = events_[fd - kFirstFd];
    event.enabledNanos += 1'000;
    uint64_t words[3 + 2 * 8];
    size_t numWords{0};
    if (event.readFormat & PerfReadFormat::kGroup) {
      words[numWords++] = event.numMembers;
      words[numWords++] = event.enabledNanos;
      words[numWords++] = event.enabledNanos;
      for (auto i = 0; i < event.numMembers; ++i) {
        words[numWords++] = 0;
        words[numWords++] = kFirstId + kFirstFd + event.members[i];
      }
    } else {
      words[numWords++] = 0;
      if (event.readFormat != 0) {
        words[numWords++] = event.enabledNanos;
        words[numWords++] = event.enabledNanos;
      }
    }
    if (size < numWords * sizeof(uint64_t)) {
      return -ENOSPC;
    }
    std::memcpy(buffer, words, numWords * sizeof(uint64_t));
    return numWords * sizeof(uint64_t);
  }

  void close(int /* fd */) noexcept override {}

 private:
  struct Event {
    uint64_t readFormat{0};
    uint64_t enabledNanos{0};
    int32_t numMembers{0};
    int32_t members[8]{};
  };

  Event events_[kMaxEvents];
  int32_t numEvents_{0};
  int32_t readsPerSample_{1};
  uint64_t enterReadNanos_{0};
  uint64_t exitReadNanos_{0};
  uint64_t numReads_{0};
};

// When the windows of an arm are to start, and what became of the plan.
//
// A regular schedule starts a window every 'period'. A trace schedule starts
// them at the offsets of a trace. A window is late if it starts more than a
// tenth of the gap before it after its planned start, and it overruns if it
// ends after the planned start of the next. After either the later windows
// are planned from where the arm actually is, keeping their gaps: nothing is
// dropped, shortened or caught up. A tight schedule (period zero) plans
// nothing: every window starts when the one before it ended.
class WindowSchedule {
 public:
  struct Window {
    // Start by the plan made before the arm, which never changes.
    uint64_t originalTargetNanos{0};
    // Start by the plan as it stood when the window began.
    uint64_t plannedStartNanos{0};
    uint64_t actualStartNanos{0};
    uint64_t actualEndNanos{0};
    bool late{false};
    bool overrun{false};
    // True if the plan of this window was moved for an earlier one.
    bool rebased{false};
  };

  // A regular schedule of 'numWindows' windows, or a tight one if 'period'
  // is zero.
  WindowSchedule(uint64_t periodNanos, int32_t numWindows)
      : tight_{periodNanos == 0}, tailGapNanos_{periodNanos} {
    offsets_.reserve(numWindows);
    for (auto i = 0; i < numWindows; ++i) {
      offsets_.push_back(i * periodNanos);
    }
    windows_.resize(numWindows);
  }

  // A schedule whose windows start at 'offsets' from the first, which must
  // not decrease. The arm lasts 'tailGapNanos' past the last start.
  WindowSchedule(std::vector<uint64_t> offsets, uint64_t tailGapNanos)
      : tight_{false},
        tailGapNanos_{tailGapNanos},
        offsets_{std::move(offsets)} {
    windows_.resize(offsets_.size());
  }

  bool tight() const {
    return tight_;
  }

  int32_t numWindows() const {
    return offsets_.size();
  }

  // Sets the start of the first window. Call before the first window.
  void begin(uint64_t firstStartNanos) {
    originNanos_ = firstStartNanos;
    shiftNanos_ = 0;
    rebaseNext_ = false;
  }

  // Returns when window 'index' is to start by the plan as it stands. Zero
  // in a tight schedule, whose windows start at once.
  uint64_t plannedStart(int32_t index) const {
    return tight_ ? 0 : originNanos_ + offsets_[index] + shiftNanos_;
  }

  // Returns the gap of the plan before window 'index': to the window before
  // it, or after the last window for the first.
  uint64_t gapBefore(int32_t index) const {
    return index == 0 ? tailGapNanos_ : offsets_[index] - offsets_[index - 1];
  }

  // Notes that window 'index' ran from 'start' to 'end', and moves the plan
  // of the later windows if it was late or overran.
  void finish(int32_t index, uint64_t start, uint64_t end) {
    auto& window = windows_[index];
    window.actualStartNanos = start;
    window.actualEndNanos = end;
    window.rebased = rebaseNext_;
    rebaseNext_ = false;
    if (tight_) {
      window.originalTargetNanos = start;
      window.plannedStartNanos = start;
      return;
    }
    window.originalTargetNanos = originNanos_ + offsets_[index];
    window.plannedStartNanos = plannedStart(index);
    const auto lateness = start - window.plannedStartNanos;
    window.late = lateness > gapBefore(index) / 10;
    const auto next = window.plannedStartNanos +
        (index + 1 < numWindows() ? offsets_[index + 1] - offsets_[index]
                                  : tailGapNanos_);
    window.overrun = end > next;
    if (window.overrun) {
      shiftNanos_ += end - next;
      rebaseNext_ = true;
    } else if (window.late) {
      shiftNanos_ += lateness;
      rebaseNext_ = true;
    }
  }

  // When the arm ends by the plan made before it: the tail gap after the
  // last start.
  uint64_t originalEnd() const {
    return originNanos_ + offsets_.back() + tailGapNanos_;
  }

  const std::vector<Window>& windows() const {
    return windows_;
  }

  const std::vector<uint64_t>& offsets() const {
    return offsets_;
  }

 private:
  const bool tight_;
  const uint64_t tailGapNanos_;
  std::vector<uint64_t> offsets_;
  std::vector<Window> windows_;
  uint64_t originNanos_{0};
  // How far the plan has moved from the original.
  uint64_t shiftNanos_{0};
  bool rebaseNext_{false};
};

uint64_t medianOf(std::vector<uint64_t> values) {
  if (values.empty()) {
    return 0;
  }
  std::sort(values.begin(), values.end());
  return values[values.size() / 2];
}

folly::dynamic quantiles(std::vector<uint64_t> values) {
  if (values.empty()) {
    return nullptr;
  }
  std::sort(values.begin(), values.end());
  const auto at = [&](double quantile) {
    return number(
        values[std::min<size_t>(values.size() - 1, quantile * values.size())]);
  };
  folly::dynamic result = folly::dynamic::object;
  result["min"] = number(values.front());
  result["median"] = at(0.5);
  result["p90"] = at(0.9);
  result["p99"] = at(0.99);
  result["max"] = number(values.back());
  return result;
}

const char* gate(bool pass) {
  return pass ? "PASS" : "FAIL";
}

// What a condition measures. See the flags.
struct CalibrationConfig : TrafficCellConfig {
  std::string condition{"calibration"};
  uint64_t periodNanos{200'000};
  int32_t periodScale{1};
  uint64_t chunkBytes{4'096};
  int32_t numWindows{16};
  int32_t numBlocks{6};
  uint64_t orderSeed{6'901};
  // Zero picks a fresh one.
  uint64_t bufferSeed{0};
  std::vector<std::string> bodies{"empty", "cold_read", "nt_write"};
  std::vector<std::string> treatments{"boundary", "busy_sham", "real"};
  std::vector<std::string> diagnostics{"sham"};
  // Nodes the buffers of the bodies are bound to. Empty: the node of the
  // cell.
  std::vector<int32_t> bufferNodes;
  int32_t numDiagnosticBlocks{2};
  int32_t numWarmWindows{2};
  bool idleLadder{false};
  std::string tracePath;
  int32_t traceRun{-1};
  int64_t traceFirst{0};
  double burstGapFactor{4};
};

// The orders of 'treatments', one per block: all of their permutations in a
// random order, again for every further such number of blocks.
std::vector<std::vector<Treatment>> treatmentOrders(
    std::vector<Treatment> treatments,
    int32_t numBlocks,
    uint64_t seed) {
  std::sort(treatments.begin(), treatments.end());
  std::vector<std::vector<Treatment>> permutations;
  do {
    permutations.push_back(treatments);
  } while (std::next_permutation(treatments.begin(), treatments.end()));
  std::vector<std::vector<Treatment>> result;
  uint64_t state{seed};
  while (static_cast<int32_t>(result.size()) < numBlocks) {
    auto shuffled = permutations;
    for (auto i = shuffled.size() - 1; i > 0; --i) {
      state += 0x9e3779b97f4a7c15ULL;
      std::swap(shuffled[i], shuffled[mix(state) % (i + 1)]);
    }
    for (auto& each : shuffled) {
      if (static_cast<int32_t>(result.size()) < numBlocks) {
        result.push_back(std::move(each));
      }
    }
  }
  return result;
}

// One arm of a condition whose buffers are on two nodes: which group of
// memory controllers was to carry its payload, how much that was, and what
// each controller counted in the direction of the payload.
struct PlacementArm {
  // 0 or 1.
  int32_t assignedGroup{0};
  uint64_t expectedBytes{0};
  std::vector<uint64_t> imcBytes;
};

double medianOf(std::vector<double> values) {
  std::sort(values.begin(), values.end());
  const auto size = values.size();
  return size % 2 == 1 ? values[size / 2]
                       : (values[size / 2 - 1] + values[size / 2]) / 2;
}

// Checks that the given groups are the controllers of the two nodes, from
// arms that moved a known payload on one node or the other. 'imcGroup' is
// the group of each controller, negative for none.
//   - Each controller counts more, in median, when its own group carries the
//     payload.
//   - The assigned group's share of what both groups counted is at least 90%
//     in median.
//   - The assigned group's count minus the other's is 90% to 110% of the
//     payload in median.
folly::dynamic placementCheck(
    const std::vector<PlacementArm>& arms,
    const std::vector<int32_t>& imcGroup) {
  folly::dynamic result = folly::dynamic::object;
  int32_t numArms[2]{};
  std::vector<double> shares;
  std::vector<double> recoveries;
  for (const auto& arm : arms) {
    ++numArms[arm.assignedGroup];
    uint64_t sums[2]{};
    for (size_t i = 0; i < imcGroup.size(); ++i) {
      if (imcGroup[i] >= 0) {
        sums[imcGroup[i]] += arm.imcBytes[i];
      }
    }
    const auto assigned = sums[arm.assignedGroup];
    const auto other = sums[1 - arm.assignedGroup];
    shares.push_back(
        assigned + other == 0
            ? 0.0
            : static_cast<double>(assigned) / (assigned + other));
    recoveries.push_back(
        arm.expectedBytes == 0
            ? 0.0
            : (static_cast<double>(assigned) - static_cast<double>(other)) /
                arm.expectedBytes);
  }
  result["arms_g0"] = numArms[0];
  result["arms_g1"] = numArms[1];
  const bool enough = numArms[0] >= 3 && numArms[1] >= 3;
  result["gate_pairs"] = gate(enough);
  if (numArms[0] == 0 || numArms[1] == 0) {
    result["gate_each_imc_higher"] = gate(false);
    result["gate_assigned_share"] = gate(false);
    result["gate_signed_recovery"] = gate(false);
    result["pass"] = false;
    return result;
  }
  bool eachHigher{true};
  folly::dynamic perImc = folly::dynamic::array;
  for (size_t i = 0; i < imcGroup.size(); ++i) {
    if (imcGroup[i] < 0) {
      continue;
    }
    std::vector<double> own;
    std::vector<double> foreign;
    for (const auto& arm : arms) {
      (arm.assignedGroup == imcGroup[i] ? own : foreign)
          .push_back(arm.imcBytes[i]);
    }
    folly::dynamic entry = folly::dynamic::object;
    entry["imc_index"] = i;
    entry["group"] = imcGroup[i] == 0 ? "G0" : "G1";
    entry["median_bytes_own_group_loaded"] = medianOf(own);
    entry["median_bytes_other_group_loaded"] = medianOf(foreign);
    const bool higher = medianOf(own) > medianOf(foreign);
    entry["higher"] = higher;
    eachHigher &= higher;
    perImc.push_back(entry);
  }
  result["per_imc"] = perImc;
  const auto share = medianOf(shares);
  const auto recovery = medianOf(recoveries);
  result["assigned_share"] =
      folly::dynamic::array(shares.begin(), shares.end());
  result["median_assigned_share"] = share;
  result["signed_recovery"] =
      folly::dynamic::array(recoveries.begin(), recoveries.end());
  result["median_signed_recovery"] = recovery;
  result["gate_each_imc_higher"] = gate(eachHigher);
  result["gate_assigned_share"] = gate(share >= 0.9);
  result["gate_signed_recovery"] = gate(recovery >= 0.9 && recovery <= 1.1);
  result["pass"] = enough && eachHigher && share >= 0.9 && recovery >= 0.9 &&
      recovery <= 1.1;
  return result;
}

// Whether two groups counted alike: (G0 - G1) / (G0 + G1) of each pair. The
// least and the greatest of n values cover their median with probability
// 1 - 2^(1 - n), 96.9% for six, so they stand for its 95% interval. PASS if
// there are at least six values and both are within a tenth of zero.
folly::dynamic balanceCheck(
    const std::vector<std::pair<uint64_t, uint64_t>>& pairs) {
  folly::dynamic result = folly::dynamic::object;
  std::vector<double> values;
  for (const auto& [g0, g1] : pairs) {
    if (g0 + g1 > 0) {
      values.push_back(
          (static_cast<double>(g0) - static_cast<double>(g1)) / (g0 + g1));
    }
  }
  result["arms"] = pairs.size();
  result["values"] = folly::dynamic::array(values.begin(), values.end());
  if (values.size() != pairs.size() || values.empty()) {
    result["median"] = nullptr;
    result["interval"] = nullptr;
    result["interval_coverage"] = nullptr;
    result["gate"] = gate(false);
    result["note"] = "an arm counted nothing in both groups";
    return result;
  }
  const auto [least, greatest] =
      std::minmax_element(values.begin(), values.end());
  result["median"] = medianOf(values);
  result["interval"] = folly::dynamic::array(*least, *greatest);
  result["interval_coverage"] = 1.0 - std::pow(2.0, 1.0 - values.size());
  result["gate"] =
      gate(values.size() >= 6 && *least >= -0.1 && *greatest <= 0.1);
  return result;
}

// Runs one condition. See the comment at the top of the file.
class CalibrationCell : public TrafficCell {
 public:
  // 'shamSource' is the source of the sham treatments, whose waits
  // 'shamControl' sets. Null if there is none.
  CalibrationCell(
      const CalibrationConfig& config,
      std::shared_ptr<MemoryTrafficSource> source,
      std::shared_ptr<MemoryTrafficSource> shamSource,
      ShamControl shamControl)
      : TrafficCell(config, std::move(source)),
        config_{config},
        shamSource_{std::move(shamSource)},
        shamControl_{std::move(shamControl)} {}

  ~CalibrationCell() {
    for (const auto& [address, numBytes] : mappings_) {
      munmap(address, numBytes);
    }
  }

  // Runs the cell and writes its records. Returns false if it stopped, with
  // the cause in failure().
  bool run() {
    if (config_.outputPath.empty() || !openOutput()) {
      failure_ = "Cannot write the output file: " + config_.outputPath;
      return false;
    }
    windowsPath_ = config_.outputPath + ".windows.jsonl";
    try {
      setUp();
      runAll();
    } catch (const CellStop& stop) {
      failure_ = stop.what();
    } catch (const std::exception& e) {
      failure_ = fmt::format("Unexpected error: {}", e.what());
    }
    // The windows are written once, after the last arm: a write between
    // arms leaves pages for the kernel to write back during later arms.
    {
      std::ofstream windowsFile(windowsPath_, std::ios::trunc);
      for (const auto& line : windowLines_) {
        windowsFile << line << '\n';
      }
      if (!windowsFile && failure_.empty()) {
        failure_ = "Cannot write the file of windows: " + windowsPath_;
      }
    }
    if (!failure_.empty()) {
      folly::dynamic record = folly::dynamic::object;
      record["record"] = "failure";
      record["reason"] = failure_;
      record["num_arms_written"] = numArms_;
      write(record);
    }
    writeSummary();
    return failure_.empty();
  }

  const std::string& failure() const {
    return failure_;
  }

 private:
  struct ArmSpec {
    // "warmup", "primary" or "diagnostic".
    std::string phase;
    int32_t block{-1};
    int32_t position{-1};
    std::string order;
    BodySpec body;
    Treatment treatment{Treatment::kBoundary};
    int32_t bufferNode{-1};
  };

  // What an arm showed that its set and the checks of the cell need.
  struct ArmResult {
    int32_t runIndex{0};
    std::string body;
    std::string treatment;
    int32_t bufferNode{-1};
    uint64_t spanNanos{0};
    bool scheduleOk{true};
    uint64_t expectedReadBytes{0};
    uint64_t expectedWriteBytes{0};
    // Raw delta of every counter over the arm, and summed over the windows
    // of a real arm.
    std::vector<uint64_t> counts;
    std::vector<uint64_t> selectedCounts;
  };

  struct NodeBuffers {
    uint64_t* read{nullptr};
    uint64_t* write{nullptr};
  };

  void* map(uint64_t numBytes) {
    void* address = mmap(
        nullptr,
        numBytes,
        PROT_READ | PROT_WRITE,
        MAP_PRIVATE | MAP_ANONYMOUS,
        -1,
        0);
    if (address == MAP_FAILED) {
      stop(fmt::format("Cannot map {} bytes", numBytes));
    }
    mappings_.emplace_back(address, numBytes);
    return address;
  }

  // Binds mapped and untouched memory to 'node', whatever the policy of the
  // process.
  void bind(void* address, uint64_t numBytes, int32_t node) {
    constexpr int kBind{2};
    unsigned long mask[16]{};
    mask[node / (8 * sizeof(unsigned long))] |= 1UL
        << (node % (8 * sizeof(unsigned long)));
    if (syscall(
            SYS_mbind, address, numBytes, kBind, mask, 8 * sizeof(mask), 0) !=
        0) {
      stop(
          fmt::format(
              "Cannot bind a buffer to node {}: {}",
              node,
              folly::errnoStr(errno)));
    }
  }

  std::string cadence() const {
    if (!config_.tracePath.empty()) {
      return "trace";
    }
    return config_.periodNanos == 0 ? "tight" : "synthetic";
  }

  bool usesSham() const {
    for (const auto treatment : allTreatments_) {
      if (treatment == Treatment::kSham || treatment == Treatment::kBusySham) {
        return true;
      }
    }
    return false;
  }

  void setUp() {
    if (config_.numWindows <= 1 || config_.numBlocks <= 0 ||
        config_.chunkBytes == 0 || config_.chunkBytes % kLineBytes != 0 ||
        config_.periodScale <= 0 || config_.numWarmWindows < 0 ||
        config_.numDiagnosticBlocks < 0 || config_.idleMillis < 0 ||
        config_.burstGapFactor <= 1 || config_.numSampleCostIterations <= 0) {
      stop("A count, size or length of the configuration is out of range");
    }
    if (config_.bodies.empty() || config_.treatments.empty()) {
      stop("The condition needs at least one body and one treatment");
    }
    for (const auto& name : config_.bodies) {
      const auto body = bodyFromName(name);
      if (!body.has_value()) {
        stop("Unknown body: " + name);
      }
      bodies_.push_back(*body);
    }
    for (const auto* names : {&config_.treatments, &config_.diagnostics}) {
      for (const auto& name : *names) {
        const auto treatment = treatmentFromName(name);
        if (!treatment.has_value()) {
          stop("Unknown treatment: " + name);
        }
        (names == &config_.treatments ? treatments_ : diagnostics_)
            .push_back(*treatment);
        if (std::find(
                allTreatments_.begin(), allTreatments_.end(), *treatment) ==
            allTreatments_.end()) {
          allTreatments_.push_back(*treatment);
        }
      }
    }
    if (std::set<Treatment>(treatments_.begin(), treatments_.end()).size() !=
        treatments_.size()) {
      stop("A treatment is listed twice");
    }
    // Counters that are unavailable stop the cell later, after the records
    // that say why.
    if (usesSham() && source_->available() &&
        (shamSource_ == nullptr || !shamSource_->available() ||
         shamControl_ == nullptr)) {
      stop("The sham treatments have no source");
    }
    const bool live = config_.sourceName == "imc";
    if (live &&
        (config_.cpu < 0 || config_.node < 0 || config_.packageId < 0)) {
      stop(
          "A cell over the counters of the host must name its CPU, NUMA node "
          "and package: --memory_traffic_cpu, --memory_traffic_node, "
          "--memory_traffic_package_id");
    }
    bufferNodes_ = config_.bufferNodes;
    if (bufferNodes_.empty()) {
      bufferNodes_.push_back(config_.node);
    }
    if (std::set<int32_t>(bufferNodes_.begin(), bufferNodes_.end()).size() !=
        bufferNodes_.size()) {
      stop("A buffer node is listed twice");
    }
    for (const auto node : bufferNodes_) {
      if (node != config_.node && node < 0) {
        stop("A buffer node other than the node of the cell must be named");
      }
    }
    parseImcGroups();
    bufferSeed_ = config_.bufferSeed;
    if (bufferSeed_ == 0) {
      std::random_device device;
      bufferSeed_ =
          (static_cast<uint64_t>(device()) << 32) ^ device() ^ nowNanos();
      if (bufferSeed_ == 0) {
        bufferSeed_ = 1;
      }
    }
    if (!config_.tracePath.empty()) {
      loadTrace();
    }
    orders_ =
        treatmentOrders(treatments_, config_.numBlocks, config_.orderSeed);

    describeCounters();
    place();

    // One chunk per window to read and the same to write, on every buffer
    // node, and one chunk the warm windows use.
    sliceBytes_ = config_.chunkBytes * config_.numWindows;
    const auto memory = checkMemory(
        2 * sliceBytes_ * bufferNodes_.size() + config_.chunkBytes +
        (imc_ != nullptr ? config_.imcMapBytes : 0));
    makeBuffers();
    const auto imcMap = measureImcMap();
    uint64_t llcBytes{0};
    if (config_.cpu >= 0) {
      const auto text = readText(sysfs(
          fmt::format(
              "devices/system/cpu/cpu{}/cache/index3/size", config_.cpu)));
      if (text.has_value()) {
        // "33792K".
        llcBytes = std::strtoull(text->c_str(), nullptr, 10) * 1'024;
      }
    }
    llcBytes_ = llcBytes;

    folly::dynamic header = folly::dynamic::object;
    header["record"] = "header";
    header["kind"] = "calibration";
    header["schema"] = 1;
    header["condition"] = config_.condition;
    header["cadence"] = cadence();
    header["period_ns"] = number(config_.periodNanos * config_.periodScale);
    header["period_scale"] = config_.periodScale;
    header["chunk_bytes"] = number(config_.chunkBytes);
    header["windows"] = config_.numWindows;
    header["blocks"] = config_.numBlocks;
    header["order_seed"] = folly::to<std::string>(config_.orderSeed);
    header["buffer_seed"] = folly::to<std::string>(bufferSeed_);
    header["bodies"] =
        folly::dynamic::array(config_.bodies.begin(), config_.bodies.end());
    header["primary_treatments"] = folly::dynamic::array(
        config_.treatments.begin(), config_.treatments.end());
    header["diagnostics"] = folly::dynamic::array(
        config_.diagnostics.begin(), config_.diagnostics.end());
    header["diagnostic_blocks"] = config_.numDiagnosticBlocks;
    header["warm_windows"] = config_.numWarmWindows;
    header["buffer_nodes"] = numbers(bufferNodes_);
    {
      folly::dynamic orders = folly::dynamic::array;
      for (const auto& order : orders_) {
        orders.push_back(orderName(order));
      }
      header["treatment_orders"] = orders;
    }
    header["windows_file"] = windowsPath_;
    header["slice_bytes"] = number(sliceBytes_);
    header["llc_bytes"] =
        llcBytes == 0 ? folly::dynamic(nullptr) : number(llcBytes);
    header["memory"] = memory;
    header["imc_map"] = imcMap;
    header["imc_groups"] = config_.imcGroups.empty()
        ? folly::dynamic(nullptr)
        : folly::dynamic(config_.imcGroups);
    header["flush"] = hasFlushOpt() ? "clflushopt" : "clflush";
    header["read_checksum"] = number(readChecksum_);
    header["trace_file"] =
        config_.tracePath.empty() ? folly::dynamic(nullptr) : config_.tracePath;
    header["trace_run"] = traceRun_;
    header["trace_first"] = config_.traceFirst;
    header["trace_median_gap_ns"] = number(traceMedianGap_);
    header["burst_gap_factor"] = config_.burstGapFactor;
    {
      const auto thp =
          readText(sysfs("kernel/mm/transparent_hugepage/enabled"));
      header["transparent_hugepage"] = thp.has_value()
          ? folly::dynamic(folly::trimWhitespace(*thp).str())
          : folly::dynamic(nullptr);
    }
    addPlacement(header);
    header["raw_note"] =
        "Every value is as measured. Nothing is subtracted for idle or "
        "background traffic and no correction is applied. The gates are "
        "checks that are logged; no arm, window or block is left out for "
        "failing one.";
    {
      folly::dynamic treatments = folly::dynamic::object;
      treatments["boundary"] =
          "No listener. The body runs in every window. Only the two samples "
          "the cell takes around the arm.";
      treatments["real"] =
          "SelectiveTrafficListener selecting every call, with call "
          "records, over the counters: two samples per window.";
      treatments["sham"] =
          "As real, over the same reader of the counters with read system "
          "calls that return at once without entering the kernel.";
      treatments["busy_sham"] =
          "As sham, and the reads of a sample together wait, in registers, "
          "busy_sham_enter_ns or busy_sham_exit_ns: the median time of the "
          "sample on entry and on exit in the warm-up arm of real of the "
          "same body.";
      header["treatments"] = treatments;
    }
    header["schedule_note"] =
        "Windows start at absolute times of CLOCK_MONOTONIC, waited for "
        "without sleeping. late: started more than a tenth of the gap "
        "before it after planned_start_ns. overrun: ended after the "
        "planned start of the next window. After either the later windows "
        "are planned from the actual time (rebased) and keep their gaps. "
        "drift_ns is actual_start_ns minus original_target_ns, the plan "
        "made before the arm. Every arm waits for its original end before "
        "the closing sample.";
    header["cold_read_note"] =
        "A reading body's known bytes are those of its chunk. The counters "
        "of one window can differ from them by about a page: the "
        "prefetchers read past the end of a chunk into a neighbour, which "
        "another window then finds in the cache.";
    write(header);
    writeCounters();
    checkCounters();
    measureSampleCost();
    if (config_.idleLadder) {
      idleLadder();
    }
  }

  static std::string orderName(const std::vector<Treatment>& order) {
    std::vector<std::string> names;
    for (const auto treatment : order) {
      names.push_back(treatmentName(treatment));
    }
    return folly::join(",", names);
  }

  // Reads the sampled calls of one run of a file of call records.
  void loadTrace() {
    std::ifstream file(config_.tracePath);
    if (!file) {
      stop("Cannot read the trace: " + config_.tracePath);
    }
    struct Call {
      uint64_t beginNanos;
      uint64_t endNanos;
      int32_t pipelineId;
      int32_t operatorId;
      OperatorMethod method;
      uint64_t ordinal;
    };
    std::vector<Call> calls;
    std::string line;
    traceRun_ = config_.traceRun;
    while (std::getline(file, line)) {
      folly::dynamic record;
      try {
        record = folly::parseJson(line);
      } catch (const std::exception&) {
        stop("The trace has a line that is not JSON: " + config_.tracePath);
      }
      if (record.getDefault("record", "") != "call") {
        continue;
      }
      const auto runIndex = record["run_index"].asInt();
      if (traceRun_ < 0 && record["phase"] == "primary") {
        traceRun_ = runIndex;
      }
      if (runIndex != traceRun_) {
        continue;
      }
      OperatorMethod method{OperatorMethod::kGetOutput};
      for (auto i = 0; i < exec::kNumOperatorMethods; ++i) {
        if (record["method"] ==
            exec::operatorMethodName(static_cast<OperatorMethod>(i))) {
          method = static_cast<OperatorMethod>(i);
        }
      }
      calls.push_back(
          {static_cast<uint64_t>(record["enter_begin_ns"].asInt()),
           static_cast<uint64_t>(record["exit_end_ns"].asInt()),
           static_cast<int32_t>(record["pipeline"].asInt()),
           static_cast<int32_t>(record["operator"].asInt()),
           method,
           static_cast<uint64_t>(record["ordinal"].asInt())});
    }
    std::stable_sort(calls.begin(), calls.end(), [](auto& left, auto& right) {
      return left.beginNanos < right.beginNanos;
    });
    const auto first =
        static_cast<size_t>(std::max<int64_t>(0, config_.traceFirst));
    if (calls.size() < first + config_.numWindows) {
      stop(
          fmt::format(
              "The trace has too few sampled calls: run {} has {}, the arm "
              "needs {} from call {}",
              traceRun_,
              calls.size(),
              config_.numWindows,
              first));
    }
    std::vector<uint64_t> gaps;
    for (auto i = 0; i < config_.numWindows; ++i) {
      const auto& call = calls[first + i];
      traceOffsets_.push_back(
          (call.beginNanos - calls[first].beginNanos) * config_.periodScale);
      traceCalls_.push_back(
          {call.pipelineId, call.operatorId, call.method, call.ordinal});
      traceCallNanos_.push_back(call.endNanos - call.beginNanos);
      if (i > 0) {
        gaps.push_back(traceOffsets_[i] - traceOffsets_[i - 1]);
      }
    }
    traceMedianGap_ = medianOf(gaps);
    if (traceMedianGap_ == 0) {
      stop("The median gap of the trace is zero");
    }
  }

  // Maps and fills the buffers on this thread, so that their pages are first
  // touched where the thread is pinned, and checks their node. The buffers
  // of a node other than that of the cell are bound to it first.
  void makeBuffers() {
    const auto numWords = sliceBytes_ / 8;
    for (const auto node : bufferNodes_) {
      NodeBuffers buffers;
      buffers.read = static_cast<uint64_t*>(map(sliceBytes_));
      buffers.write = static_cast<uint64_t*>(map(sliceBytes_));
      if (node != config_.node) {
        bind(buffers.read, sliceBytes_, node);
        bind(buffers.write, sliceBytes_, node);
      }
      uint64_t checksum{0};
      for (uint64_t i = 0; i < numWords; ++i) {
        buffers.read[i] = mix(bufferSeed_ + i);
        checksum += buffers.read[i];
        buffers.write[i] = 0;
      }
      readChecksum_ = checksum;
      checkOnNode(buffers.read, sliceBytes_, node, "a buffer that is read");
      checkOnNode(buffers.write, sliceBytes_, node, "a buffer that is written");
      if (node == config_.node) {
        checkedPages_.push_back(buffers.read);
        checkedPages_.push_back(buffers.write);
      }
      buffers_[node] = buffers;
    }
    warmBuffer_ = static_cast<uint64_t*>(map(config_.chunkBytes));
    for (uint64_t i = 0; i < config_.chunkBytes / 8; ++i) {
      warmBuffer_[i] = i;
    }
    checkOnNode(
        warmBuffer_, config_.chunkBytes, config_.node, "the warm buffer");
    checkedPages_.push_back(warmBuffer_);
  }

  // The order in which the windows of a block take the chunks.
  std::vector<uint32_t> chunkOrder(int32_t block) const {
    std::vector<uint32_t> order(config_.numWindows);
    for (auto i = 0; i < config_.numWindows; ++i) {
      order[i] = i;
    }
    uint64_t state{mix(bufferSeed_ ^ (0x51ULL + block))};
    for (auto i = config_.numWindows - 1; i > 0; --i) {
      state += 0x9e3779b97f4a7c15ULL;
      std::swap(order[i], order[mix(state) % (i + 1)]);
    }
    return order;
  }

  void runAll() {
    // Each treatment in use once per body, the real one first: it gives the
    // times the busy sham waits.
    std::vector<Treatment> warmups;
    const auto uses = [&](Treatment treatment) {
      return std::find(
                 allTreatments_.begin(), allTreatments_.end(), treatment) !=
          allTreatments_.end();
    };
    for (const auto treatment :
         {Treatment::kReal,
          Treatment::kSham,
          Treatment::kBusySham,
          Treatment::kBoundary}) {
      if (uses(treatment) ||
          (treatment == Treatment::kReal && uses(Treatment::kBusySham))) {
        warmups.push_back(treatment);
      }
    }
    for (const auto& body : bodies_) {
      for (const auto treatment : warmups) {
        ArmSpec spec;
        spec.phase = "warmup";
        spec.body = body;
        spec.treatment = treatment;
        spec.bufferNode = bufferNodes_.front();
        runArm(spec);
      }
    }
    uint64_t state{config_.orderSeed ^ 0xb0d1e5ULL};
    const auto shuffle = [&](auto& values) {
      for (auto i = values.size() - 1; i > 0; --i) {
        state += 0x9e3779b97f4a7c15ULL;
        std::swap(values[i], values[mix(state) % (i + 1)]);
      }
    };
    for (auto block = 0; block < config_.numBlocks; ++block) {
      auto bodies = bodies_;
      shuffle(bodies);
      auto nodes = bufferNodes_;
      shuffle(nodes);
      for (const auto& body : bodies) {
        std::vector<ArmResult> results;
        int32_t position{0};
        for (const auto node : nodes) {
          for (const auto treatment : orders_[block]) {
            ArmSpec spec;
            spec.phase = "primary";
            spec.block = block;
            spec.position = position++;
            spec.order = orderName(orders_[block]);
            spec.body = body;
            spec.treatment = treatment;
            spec.bufferNode = node;
            results.push_back(runArm(spec));
            primaryArms_.push_back(results.back());
          }
        }
        writeSet(block, body.name, results);
      }
    }
    for (auto i = 0; i < config_.numDiagnosticBlocks; ++i) {
      for (const auto& body : bodies_) {
        for (const auto treatment : diagnostics_) {
          ArmSpec spec;
          spec.phase = "diagnostic";
          spec.block = i;
          spec.body = body;
          spec.treatment = treatment;
          spec.bufferNode = bufferNodes_.front();
          runArm(spec);
        }
      }
    }
    writeGroupChecks();
    completed_ = true;
  }

  // The verdict on the arms of one body in one block: whether each kept its
  // schedule and whether they took the same time.
  void writeSet(
      int32_t block,
      const std::string& bodyName,
      const std::vector<ArmResult>& results) {
    folly::dynamic record = folly::dynamic::object;
    record["record"] = "set";
    record["condition"] = config_.condition;
    record["cadence"] = cadence();
    record["block"] = block;
    record["body"] = bodyName;
    folly::dynamic arms = folly::dynamic::array;
    uint64_t shortest{~0ULL};
    uint64_t longest{0};
    bool schedulesOk{true};
    for (const auto& result : results) {
      folly::dynamic arm = folly::dynamic::object;
      arm["run_index"] = result.runIndex;
      arm["treatment"] = result.treatment;
      arm["buffer_node"] = result.bufferNode;
      arm["span_ns"] = number(result.spanNanos);
      arm["schedule_ok"] = result.scheduleOk;
      arms.push_back(arm);
      shortest = std::min(shortest, result.spanNanos);
      longest = std::max(longest, result.spanNanos);
      schedulesOk &= result.scheduleOk;
    }
    record["arms"] = arms;
    const auto ratio =
        shortest == 0 ? 0.0 : static_cast<double>(longest) / shortest;
    record["span_ratio_max_over_min"] = ratio;
    const bool tight = cadence() == "tight";
    // Back to back windows have no schedule to keep or to match.
    const bool spansOk = shortest > 0 && ratio <= 1.05;
    const bool matched = spansOk && schedulesOk;
    if (tight) {
      record["gate_matched_span"] = nullptr;
      record["gate_schedules"] = nullptr;
      record["matched"] = nullptr;
      record["label"] = "no cadence verdict";
    } else {
      record["gate_matched_span"] = gate(spansOk);
      record["gate_schedules"] = gate(schedulesOk);
      record["matched"] = matched;
      record["label"] = matched ? "matched" : "unmatched_diagnostic";
    }
    write(record);
    ++numSets_;
    if (!tight && !matched) {
      ++numUnmatchedSets_;
    }
  }

  // Bytes each memory controller counted in one direction.
  std::vector<uint64_t> imcBytes(
      const std::vector<uint64_t>& counts,
      bool isWrite) const {
    std::vector<uint64_t> result(imcNames_.size(), 0);
    const auto& attempts = imc_->openAttempts();
    for (size_t i = 0; i < counts.size() && i < counterImc_.size(); ++i) {
      if (attempts[i].isWrite == isWrite) {
        result[counterImc_[i]] += counts[i] * attempts[i].bytesPerCount;
      }
    }
    return result;
  }

  // What the primary arms say about the given groups of memory controllers.
  // With buffers on two nodes: whether each group carries the payload of
  // its node. For every body with real arms: whether the two groups counted
  // alike, over the arms and over their windows.
  void writeGroupChecks() {
    if (imc_ == nullptr || counterGroup_.empty()) {
      return;
    }
    std::vector<int32_t> imcGroup(imcNames_.size(), -1);
    for (size_t i = 0; i < counterGroup_.size(); ++i) {
      imcGroup[counterImc_[i]] = counterGroup_[i];
    }
    if (bufferNodes_.size() == 2) {
      for (const auto& body : bodies_) {
        const bool reads = body.kind == Body::kColdRead;
        const bool writes =
            body.kind == Body::kNtWrite || body.kind == Body::kStoreFlush;
        if (!reads && !writes) {
          continue;
        }
        std::vector<PlacementArm> arms;
        for (const auto& arm : primaryArms_) {
          if (arm.body != body.name) {
            continue;
          }
          arms.push_back(
              {arm.bufferNode == config_.node ? 0 : 1,
               reads ? arm.expectedReadBytes : arm.expectedWriteBytes,
               imcBytes(arm.counts, writes)});
        }
        auto record = placementCheck(arms, imcGroup);
        record["record"] = "group_check";
        record["condition"] = config_.condition;
        record["body"] = body.name;
        record["direction"] = writes ? "write" : "read";
        record["imc_groups"] = config_.imcGroups;
        record["bytes_per_arm"] = number(sliceBytes_);
        record["llc_bytes"] =
            llcBytes_ == 0 ? folly::dynamic(nullptr) : number(llcBytes_);
        const bool sizeOk = llcBytes_ > 0 && sliceBytes_ >= 2 * llcBytes_;
        record["gate_transfer_size"] = gate(sizeOk);
        record["pass"] = record["pass"].asBool() && sizeOk;
        record["scope"] =
            "A failed check invalidates only inferences from the two "
            "groups. It changes nothing else.";
        write(record);
      }
    }
    for (const auto& body : bodies_) {
      std::vector<std::pair<uint64_t, uint64_t>> sums[2][2];
      for (const auto& arm : primaryArms_) {
        if (arm.body != body.name || arm.treatment != "real" ||
            arm.bufferNode != config_.node) {
          continue;
        }
        for (auto selected = 0; selected < 2; ++selected) {
          const auto& counts = selected ? arm.selectedCounts : arm.counts;
          for (auto isWrite = 0; isWrite < 2; ++isWrite) {
            const auto bytes = imcBytes(counts, isWrite);
            uint64_t groups[2]{};
            for (size_t i = 0; i < bytes.size(); ++i) {
              if (imcGroup[i] >= 0) {
                groups[imcGroup[i]] += bytes[i];
              }
            }
            sums[selected][isWrite].emplace_back(groups[0], groups[1]);
          }
        }
      }
      if (sums[0][0].empty()) {
        continue;
      }
      folly::dynamic record = folly::dynamic::object;
      record["record"] = "group_balance";
      record["condition"] = config_.condition;
      record["cadence"] = cadence();
      record["period_ns"] = number(config_.periodNanos * config_.periodScale);
      record["body"] = body.name;
      record["treatment"] = "real";
      record["imc_groups"] = config_.imcGroups;
      record["value"] = "(G0 - G1) / (G0 + G1) of each real arm";
      record["boundary_read"] = balanceCheck(sums[0][0]);
      record["boundary_write"] = balanceCheck(sums[0][1]);
      record["selected_read"] = balanceCheck(sums[1][0]);
      record["selected_write"] = balanceCheck(sums[1][1]);
      record["scope"] =
          "A failed check invalidates only inferences from the two groups. "
          "It changes nothing else.";
      write(record);
    }
  }

  exec::OperatorCallInfo callInfo(const ArmSpec& spec, int32_t window) const {
    exec::OperatorCallInfo info{};
    info.taskId = "calibration";
    info.planNodeId = "calibration";
    info.operatorType = "Calibration";
    if (!traceCalls_.empty()) {
      const auto& call = traceCalls_[window];
      info.pipelineId = call.pipelineId;
      info.operatorId = call.operatorId;
      info.method = call.method;
      return info;
    }
    const bool moves = spec.body.kind == Body::kColdRead ||
        spec.body.kind == Body::kNtWrite || spec.body.kind == Body::kStoreFlush;
    info.method =
        moves ? OperatorMethod::kGetOutput : OperatorMethod::kIsBlocked;
    return info;
  }

  std::shared_ptr<SelectiveTrafficListener> makeListener(
      Treatment treatment,
      int32_t numRecords) {
    if (treatment == Treatment::kBoundary) {
      return nullptr;
    }
    SelectiveTrafficListener::Options options;
    options.selection.kind = SelectionKind::kAll;
    options.maxCallRecords = numRecords;
    return std::make_shared<SelectiveTrafficListener>(
        treatment == Treatment::kReal ? source_ : shamSource_, options);
  }

  // Runs the body of one window. Returns what a reading body summed.
  inline uint64_t runBody(
      const BodySpec& body,
      const NodeBuffers& buffers,
      uint64_t chunk,
      uint64_t writeFirst) {
    const auto numWords = config_.chunkBytes / 8;
    switch (body.kind) {
      case Body::kEmpty:
        return 0;
      case Body::kPoll:
        return pollFunction();
      case Body::kSpin:
        spinUntil(nowNanos() + body.spinNanos);
        return 0;
      case Body::kColdRead:
        return readWords(buffers.read + chunk * numWords, numWords);
      case Body::kNtWrite:
        streamWords(buffers.write + chunk * numWords, numWords, writeFirst);
        return 0;
      case Body::kStoreFlush:
        storeAndFlushWords(
            buffers.write + chunk * numWords, numWords, writeFirst, flushOpt_);
        return 0;
    }
    return 0;
  }

  // Sets the waits of the sham source for an arm of 'spec'.
  void setSham(const ArmSpec& spec) {
    if (shamControl_ == nullptr) {
      return;
    }
    if (spec.treatment == Treatment::kBusySham) {
      const auto sham = shamNanos_[spec.body.name];
      shamControl_(sham.first, sham.second);
    } else {
      shamControl_(0, 0);
    }
  }

  ArmResult runArm(const ArmSpec& spec) {
    const auto runIndex = numArms_;
    const bool reads = spec.body.kind == Body::kColdRead;
    const bool writes =
        spec.body.kind == Body::kNtWrite || spec.body.kind == Body::kStoreFlush;
    const auto treatment = treatmentName(spec.treatment);
    const auto& buffers = buffers_.at(spec.bufferNode);
    folly::dynamic labels = folly::dynamic::object;
    labels["run_index"] = runIndex;
    labels["condition"] = config_.condition;
    labels["cadence"] = cadence();
    labels["phase"] = spec.phase;
    labels["block"] = spec.block;
    labels["position"] = spec.position;
    labels["body"] = spec.body.name;
    labels["treatment"] = treatment;
    labels["buffer_node"] = spec.bufferNode;

    // Evicted before the idle window, so that the window shows what the
    // eviction still moves.
    const auto evictStart = nowNanos();
    if (reads) {
      evict(buffers.read, sliceBytes_);
    } else if (writes) {
      evict(buffers.write, sliceBytes_);
    }
    const auto evictNanos = nowNanos() - evictStart;
    idleWindow(labels, "before");

    const auto numWindows = config_.numWindows;
    const auto chunks = chunkOrder(std::max(0, spec.block));
    const uint64_t writeSeed{mix(bufferSeed_ ^ (runIndex + 0x77ULL)) >> 8};
    std::vector<exec::OperatorCallInfo> infos;
    infos.reserve(numWindows);
    for (auto i = 0; i < numWindows; ++i) {
      infos.push_back(callInfo(spec, i));
    }
    auto schedule = traceOffsets_.empty()
        ? WindowSchedule(config_.periodNanos * config_.periodScale, numWindows)
        : WindowSchedule(traceOffsets_, traceMedianGap_);
    const auto sham = spec.treatment == Treatment::kBusySham
        ? shamNanos_[spec.body.name]
        : std::pair<uint64_t, uint64_t>{0, 0};
    if (spec.treatment == Treatment::kBusySham && sham.first == 0) {
      stop("The busy sham has no sample times to wait for");
    }

    // The path of the arm, run before its counter window through a listener
    // of its own over the warm chunk.
    {
      setSham(spec);
      auto warm = makeListener(spec.treatment, config_.numWarmWindows + 1);
      if (warm != nullptr) {
        warm->startRun();
      }
      const NodeBuffers warmBuffers{warmBuffer_, warmBuffer_};
      for (auto i = 0; i < config_.numWarmWindows; ++i) {
        uint64_t token{0};
        if (warm != nullptr) {
          token = warm->onEnter(infos[0]);
        }
        warmSink_ += runBody(spec.body, warmBuffers, 0, i);
        if (warm != nullptr) {
          warm->onExit(infos[0], token, false);
        }
      }
      if (warm != nullptr) {
        warm->finishRun();
      }
    }
    setSham(spec);
    auto listener = makeListener(spec.treatment, numWindows);
    auto* rawListener = listener.get();

    auto start = makeSnapshot();
    auto finish = makeSnapshot();
    const auto placementBefore = checkPlacement("before an arm");
    const auto activityBefore = readActivity();
    const auto failedBefore = imc_ != nullptr ? imc_->numFailedSamples() : 0;
    const bool tight = schedule.tight();
    const auto& body = spec.body;
    uint64_t checksum{0};

    const auto cpuStart = threadCpuNanos();
    take(start);
    if (rawListener != nullptr) {
      rawListener->startRun();
    }
    // The first window starts one gap after the opening samples.
    schedule.begin(nowNanos() + (tight ? 0 : schedule.gapBefore(0)));
    for (auto i = 0; i < numWindows; ++i) {
      const auto windowStart =
          tight ? nowNanos() : spinUntil(schedule.plannedStart(i));
      uint64_t token{0};
      if (rawListener != nullptr) {
        token = rawListener->onEnter(infos[i]);
      }
      checksum +=
          runBody(body, buffers, chunks[i], writeSeed + chunks[i] * 0x10000ULL);
      if (rawListener != nullptr) {
        rawListener->onExit(infos[i], token, false);
      }
      schedule.finish(i, windowStart, nowNanos());
    }
    // Every arm lasts until the end of the plan made before it, so that
    // every treatment is counted over the same time.
    const auto armEnd = tight ? nowNanos() : spinUntil(schedule.originalEnd());
    if (rawListener != nullptr) {
      rawListener->finishRun();
    }
    take(finish);
    const auto cpuEnd = threadCpuNanos();

    const auto activityAfter = readActivity();
    const auto placementAfter = checkPlacement("after an arm");

    // Everything below is outside of the arm.
    auto record = window(start, finish, "an arm");
    for (const auto& [key, value] : labels.items()) {
      record[key] = value;
    }
    record["record"] = "arm";
    record["order"] = spec.order;
    record["store_kind"] = storeKind(spec.body.kind);
    record["spin_ns"] = number(spec.body.spinNanos);
    record["assigned_group"] = counterGroup_.empty()
        ? folly::dynamic(nullptr)
        : folly::dynamic(spec.bufferNode == config_.node ? "G0" : "G1");
    record["group_bytes"] = groupBytes(record["counts"]);
    record["chunk_bytes"] = number(config_.chunkBytes);
    record["windows"] = numWindows;
    record["evict_ns"] = number(evictNanos);
    record["thread_cpu_ns"] = number(cpuEnd - cpuStart);
    record["placement_before"] = placementBefore;
    record["placement_after"] = placementAfter;
    record["cpu_activity"] = activityDelta(activityBefore, activityAfter);
    record["tight_loop_sampling_ns_median"] = number(tightLoopMedianNanos_);
    record["expected_read_bytes"] = number(reads ? sliceBytes_ : 0);
    record["expected_write_bytes"] = number(writes ? sliceBytes_ : 0);
    record["expected_note"] =
        "What the bodies moved by their own count. An ordinary store can "
        "also read the line it writes, which is not in expected_read_bytes.";
    record["busy_sham_enter_ns"] = number(sham.first);
    record["busy_sham_exit_ns"] = number(sham.second);

    ArmResult result;
    result.runIndex = runIndex;
    result.body = spec.body.name;
    result.treatment = treatment;
    result.bufferNode = spec.bufferNode;
    result.expectedReadBytes = reads ? sliceBytes_ : 0;
    result.expectedWriteBytes = writes ? sliceBytes_ : 0;
    for (const auto& count : record["counts"]) {
      result.counts.push_back(count.asInt());
    }

    std::string stopReason;
    record["checksum"] = number(checksum);
    if (reads) {
      record["expected_checksum"] = number(readChecksum_);
      if (checksum != readChecksum_) {
        stopReason = "The reading body summed a wrong checksum";
      }
    } else if (writes) {
      record["expected_checksum"] = nullptr;
    } else {
      record["expected_checksum"] = 0;
    }

    // The schedule.
    const auto& windows = schedule.windows();
    const auto& first = windows.front();
    const auto& last = windows.back();
    const auto span = last.actualEndNanos - first.actualStartNanos;
    record["span_ns"] = number(span);
    record["first_start_ns"] = number(first.actualStartNanos);
    record["last_end_ns"] = number(last.actualEndNanos);
    record["original_end_ns"] =
        tight ? folly::dynamic(nullptr) : number(schedule.originalEnd());
    record["arm_end_ns"] = number(armEnd);
    record["finished_late"] =
        !tight && last.actualEndNanos > schedule.originalEnd();
    uint64_t numLate{0};
    uint64_t numOverrun{0};
    uint64_t numMissed{0};
    uint64_t numRebased{0};
    std::vector<uint64_t> intervals;
    std::vector<uint64_t> targetGaps;
    std::vector<uint64_t> durations;
    for (auto i = 0; i < numWindows; ++i) {
      numLate += windows[i].late;
      numOverrun += windows[i].overrun;
      numMissed += windows[i].late || windows[i].overrun;
      numRebased += windows[i].rebased;
      durations.push_back(
          windows[i].actualEndNanos - windows[i].actualStartNanos);
      if (i > 0) {
        intervals.push_back(
            windows[i].actualStartNanos - windows[i - 1].actualStartNanos);
        targetGaps.push_back(schedule.gapBefore(i));
      }
    }
    record["late_windows"] = number(numLate);
    record["overrun_windows"] = number(numOverrun);
    record["missed_windows"] = number(numMissed);
    record["rebased_windows"] = number(numRebased);
    const auto missFraction = static_cast<double>(numMissed) / numWindows;
    record["miss_fraction"] = missFraction;
    const auto medianInterval = medianOf(intervals);
    record["median_interval_ns"] = number(medianInterval);
    record["actual_interval_ns"] = quantiles(intervals);
    record["target_gap_ns"] =
        tight ? folly::dynamic(nullptr) : quantiles(targetGaps);
    record["window_ns"] = quantiles(durations);
    const bool isTrace = !traceOffsets_.empty();
    const auto period = config_.periodNanos * config_.periodScale;
    record["target_period_ns"] =
        tight || isTrace ? folly::dynamic(nullptr) : number(period);
    bool scheduleOk{true};
    record["gate_missed_slots"] = nullptr;
    record["gate_median_spacing"] = nullptr;
    record["gate_burst"] = nullptr;
    record["burst_boundaries"] = nullptr;
    record["burst_failures"] = nullptr;
    record["final_drift_ns"] = nullptr;
    if (!tight && !isTrace) {
      const bool slotsOk = missFraction <= 0.01;
      const auto deviation = medianInterval > period ? medianInterval - period
                                                     : period - medianInterval;
      const bool spacingOk = deviation * 20 <= period;
      record["gate_missed_slots"] = gate(slotsOk);
      record["gate_median_spacing"] = gate(spacingOk);
      scheduleOk = slotsOk && spacingOk;
    } else if (isTrace) {
      // A burst begins after a long gap. There, and at the end of the arm,
      // the arm must be where the trace was, however often it was rebased.
      uint64_t numBoundaries{0};
      uint64_t numFailures{0};
      folly::dynamic boundaries = folly::dynamic::array;
      for (auto i = 1; i < numWindows; ++i) {
        const auto gap = schedule.gapBefore(i);
        if (gap < config_.burstGapFactor * traceMedianGap_) {
          continue;
        }
        ++numBoundaries;
        const auto drift =
            windows[i].actualStartNanos - windows[i].originalTargetNanos;
        const bool ok = drift * 10 <= gap;
        numFailures += !ok;
        folly::dynamic boundary = folly::dynamic::object;
        boundary["window"] = i;
        boundary["target_gap_ns"] = number(gap);
        boundary["target_cumulative_ns"] =
            number(windows[i].originalTargetNanos - first.originalTargetNanos);
        boundary["actual_cumulative_ns"] =
            number(windows[i].actualStartNanos - first.originalTargetNanos);
        boundary["drift_ns"] = number(drift);
        boundary["gate"] = gate(ok);
        boundaries.push_back(boundary);
      }
      const auto finalDrift = armEnd - schedule.originalEnd();
      const bool finalOk = finalDrift * 10 <= traceMedianGap_;
      numFailures += !finalOk;
      record["burst_boundaries"] = number(numBoundaries);
      record["burst_failures"] = number(numFailures);
      record["burst_checks"] = boundaries;
      record["final_drift_ns"] = number(finalDrift);
      record["gate_final_endpoint"] = gate(finalOk);
      record["gate_burst"] = gate(numFailures == 0);
      // Reported, and not part of the verdict on a trace.
      record["gate_missed_slots"] = gate(missFraction <= 0.01);
      scheduleOk = numFailures == 0;
    }
    record["schedule_ok"] =
        tight ? folly::dynamic(nullptr) : folly::dynamic(scheduleOk);

    // What the listener saw.
    std::vector<uint64_t> enterNanos;
    std::vector<uint64_t> exitNanos;
    std::vector<uint64_t> windowReads;
    std::vector<uint64_t> windowWrites;
    if (listener != nullptr) {
      const auto check = listener->check();
      record["listener_valid"] = check.valid;
      record["listener_invalid_reason"] = check.invalidReason;
      record["snapshots"] = number(listener->numSnapshots() + 2);
      record["call_records"] = number(listener->numCallRecords());
      record["records_dropped"] = number(listener->numCallRecordsDropped());
      if (!check.valid && stopReason.empty()) {
        stopReason = "The listener's arm is not valid: " + check.invalidReason;
      }
      if (listener->numCallRecords() != static_cast<uint64_t>(numWindows) &&
          stopReason.empty()) {
        stopReason = fmt::format(
            "The listener kept {} call records for {} windows",
            listener->numCallRecords(),
            numWindows);
      }
      uint64_t numValid{0};
      result.selectedCounts.assign(numCounters_, 0);
      for (uint64_t i = 0; i < listener->numCallRecords(); ++i) {
        const auto& call = listener->callRecord(i);
        enterNanos.push_back(call.enterEndNanos - call.enterBeginNanos);
        exitNanos.push_back(call.exitEndNanos - call.exitBeginNanos);
        numValid +=
            call.outcome == SelectiveTrafficListener::CallOutcome::kValid;
        if (spec.treatment == Treatment::kReal) {
          windowReads.push_back(call.readBytes);
          windowWrites.push_back(call.writeBytes);
          if (const auto* raw = listener->callRecordCounts(i)) {
            for (auto j = 0; j < numCounters_; ++j) {
              result.selectedCounts[j] += raw[j];
            }
          }
        }
      }
      record["valid_samples"] = number(numValid);
      record["enter_sampling_ns"] = quantiles(enterNanos);
      record["exit_sampling_ns"] = quantiles(exitNanos);
      record["enter_sampling_ns_histogram"] =
          numbers(trimmed(listener->enterSamplingHistogram()));
      record["exit_sampling_ns_histogram"] =
          numbers(trimmed(listener->exitSamplingHistogram()));
      if (spec.treatment == Treatment::kReal) {
        // Summaries of the windows file, whose lines hold every value.
        record["window_read_bytes"] = quantiles(windowReads);
        record["window_write_bytes"] = quantiles(windowWrites);
        uint64_t sumReads{0};
        uint64_t sumWrites{0};
        for (size_t i = 0; i < windowReads.size(); ++i) {
          sumReads += windowReads[i];
          sumWrites += windowWrites[i];
        }
        record["windows_read_bytes_sum"] = number(sumReads);
        record["windows_write_bytes_sum"] = number(sumWrites);
        record["windows_counts_sum"] = numbers(result.selectedCounts);
        record["windows_group_bytes"] =
            groupBytes(result.selectedCounts.data());
        if (spec.phase == "warmup" && !enterNanos.empty()) {
          shamNanos_[spec.body.name] = {
              medianOf(enterNanos), medianOf(exitNanos)};
          record["sets_busy_sham_ns"] = true;
        }
      }
      // The arrays the listener and the schedule wrote during the arm.
      if (listener->numCallRecords() > 0) {
        checkOnNode(
            &listener->callRecord(0),
            listener->numCallRecords() *
                sizeof(SelectiveTrafficListener::CallRecord),
            config_.node,
            "the call records");
        if (const auto* raw = listener->callRecordCounts(0)) {
          checkOnNode(
              raw,
              listener->numCallRecords() * numCounters_ * sizeof(uint64_t),
              config_.node,
              "the counts of the call records");
        }
      }
    } else {
      record["snapshots"] = 2;
    }
    checkOnNode(
        schedule.windows().data(),
        schedule.windows().size() * sizeof(WindowSchedule::Window),
        config_.node,
        "the log of the windows");
    record["record_pages_node"] = config_.skipPageCheck || config_.node < 0
        ? folly::dynamic(nullptr)
        : folly::dynamic(config_.node);

    if (imc_ != nullptr && imc_->numFailedSamples() > failedBefore &&
        stopReason.empty()) {
      stopReason = fmt::format(
          "{} samples of the counters failed, the last with {}",
          imc_->numFailedSamples() - failedBefore,
          readFailure());
    }
    record["valid"] = stopReason.empty();
    record["stop_reason"] = stopReason;
    write(record);
    keepWindows(labels, schedule, chunks, listener.get(), spec);
    ++numArms_;
    if (!stopReason.empty()) {
      stop(stopReason);
    }
    listener.reset();
    idleWindow(labels, "after");

    if (writes) {
      // Read back after the idle window, so that it shows the arm alone.
      const auto numWords = config_.chunkBytes / 8;
      for (auto i = 0; i < numWindows; ++i) {
        const auto* words = buffers.write + chunks[i] * numWords;
        const auto firstWord = writeSeed + chunks[i] * 0x10000ULL;
        if (words[0] != firstWord ||
            words[numWords - 1] != firstWord + numWords - 1) {
          stop("A writing body left a chunk with wrong content");
        }
      }
    }
    if (spec.bufferNode != config_.node) {
      checkOnNode(
          buffers.read, sliceBytes_, spec.bufferNode, "a buffer that is read");
      checkOnNode(
          buffers.write,
          sliceBytes_,
          spec.bufferNode,
          "a buffer that is written");
    }
    result.spanNanos = span;
    result.scheduleOk = scheduleOk;
    return result;
  }

  // Keeps one line per window of the arm that was just measured.
  void keepWindows(
      const folly::dynamic& labels,
      const WindowSchedule& schedule,
      const std::vector<uint32_t>& chunks,
      const SelectiveTrafficListener* listener,
      const ArmSpec& spec) {
    folly::json::serialization_opts options;
    options.sort_keys = true;
    const auto& windows = schedule.windows();
    const bool moves = spec.body.kind == Body::kColdRead ||
        spec.body.kind == Body::kNtWrite || spec.body.kind == Body::kStoreFlush;
    for (size_t i = 0; i < windows.size(); ++i) {
      const auto& window = windows[i];
      folly::dynamic entry = labels;
      entry["record"] = "window";
      entry["window"] = i;
      entry["chunk"] =
          moves ? folly::dynamic(chunks[i]) : folly::dynamic(nullptr);
      entry["chunk_bytes"] = number(moves ? config_.chunkBytes : 0);
      entry["original_target_ns"] = number(window.originalTargetNanos);
      entry["planned_start_ns"] = number(window.plannedStartNanos);
      entry["actual_start_ns"] = number(window.actualStartNanos);
      entry["actual_end_ns"] = number(window.actualEndNanos);
      entry["lateness_ns"] =
          number(window.actualStartNanos - window.plannedStartNanos);
      entry["drift_ns"] =
          number(window.actualStartNanos - window.originalTargetNanos);
      entry["late"] = window.late;
      entry["overrun"] = window.overrun;
      entry["missed"] = window.late || window.overrun;
      entry["rebased"] = window.rebased;
      entry["target_gap_ns"] = schedule.tight() || i == 0
          ? folly::dynamic(nullptr)
          : number(schedule.gapBefore(i));
      entry["actual_interval_ns"] = i == 0
          ? folly::dynamic(nullptr)
          : number(window.actualStartNanos - windows[i - 1].actualStartNanos);
      if (!traceCalls_.empty()) {
        entry["trace_ordinal"] = number(traceCalls_[i].ordinal);
        entry["trace_call_ns"] = number(traceCallNanos_[i]);
      }
      if (listener != nullptr && i < listener->numCallRecords()) {
        const auto& call = listener->callRecord(i);
        entry["pipeline"] = call.pipelineId;
        entry["operator"] = call.operatorId;
        entry["method"] = exec::operatorMethodName(call.method);
        entry["ordinal"] = number(call.ordinal);
        entry["outcome"] =
            SelectiveTrafficListener::callOutcomeName(call.outcome);
        entry["enter_begin_ns"] = number(call.enterBeginNanos);
        entry["enter_end_ns"] = number(call.enterEndNanos);
        entry["exit_begin_ns"] = number(call.exitBeginNanos);
        entry["exit_end_ns"] = number(call.exitEndNanos);
        if (spec.treatment == Treatment::kReal) {
          entry["read_bytes"] = number(call.readBytes);
          entry["write_bytes"] = number(call.writeBytes);
          folly::dynamic counts = folly::dynamic::array;
          if (const auto* raw = listener->callRecordCounts(i)) {
            for (auto j = 0; j < numCounters_; ++j) {
              counts.push_back(number(raw[j]));
            }
          }
          entry["counts"] = counts;
        }
      }
      windowLines_.push_back(folly::json::serialize(entry, options));
    }
  }

  void writeSummary() {
    folly::dynamic record = folly::dynamic::object;
    record["record"] = "summary";
    record["complete"] = completed_ && failure_.empty();
    record["failure"] = failure_;
    record["condition"] = config_.condition;
    record["cadence"] = cadence();
    record["arms"] = numArms_;
    record["sets"] = numSets_;
    record["unmatched_sets"] = numUnmatchedSets_;
    record["windows_written"] = windowLines_.size();
    folly::dynamic sham = folly::dynamic::object;
    for (const auto& [body, nanos] : shamNanos_) {
      sham[body] =
          folly::dynamic::array(number(nanos.first), number(nanos.second));
    }
    record["busy_sham_enter_exit_ns"] = sham;
    write(record);
  }

  struct TraceCall {
    int32_t pipelineId;
    int32_t operatorId;
    OperatorMethod method;
    uint64_t ordinal;
  };

  const CalibrationConfig config_;
  const std::shared_ptr<MemoryTrafficSource> shamSource_;
  const ShamControl shamControl_;
  std::vector<BodySpec> bodies_;
  std::vector<Treatment> treatments_;
  std::vector<Treatment> diagnostics_;
  // Every treatment the cell runs.
  std::vector<Treatment> allTreatments_;
  std::vector<int32_t> bufferNodes_;
  std::string windowsPath_;
  // The lines of the windows file, kept until the cell is done.
  std::vector<std::string> windowLines_;
  std::string failure_;
  bool completed_{false};
  const bool flushOpt_{hasFlushOpt()};
  uint64_t bufferSeed_{0};
  std::vector<std::vector<Treatment>> orders_;
  std::vector<std::pair<void*, uint64_t>> mappings_;
  // Bytes of the chunks of one arm.
  uint64_t sliceBytes_{0};
  uint64_t llcBytes_{0};
  std::map<int32_t, NodeBuffers> buffers_;
  uint64_t* warmBuffer_{nullptr};
  // Sum of all words of a buffer that is read.
  uint64_t readChecksum_{0};
  uint64_t warmSink_{0};
  // Per body, the median time of the sample on entry and on exit in its
  // warm-up arm of the real treatment.
  std::map<std::string, std::pair<uint64_t, uint64_t>> shamNanos_;
  std::vector<ArmResult> primaryArms_;
  int32_t traceRun_{-1};
  std::vector<uint64_t> traceOffsets_;
  std::vector<TraceCall> traceCalls_;
  std::vector<uint64_t> traceCallNanos_;
  uint64_t traceMedianGap_{0};
  int32_t numArms_{0};
  int32_t numSets_{0};
  int32_t numUnmatchedSets_{0};
};

class MemoryTrafficCalibrationTest : public testing::Test {
 protected:
  static constexpr int32_t kNumFakeCounters{8};

  static std::shared_ptr<FakeMemoryTrafficSource> makeSource() {
    return std::make_shared<FakeMemoryTrafficSource>(
        FakeMemoryTrafficSource::Steps{640, 64, 100, 10, kNumFakeCounters});
  }

  // Runs a cell and returns its records by kind, those of the windows file
  // included.
  std::map<std::string, std::vector<folly::dynamic>> runCell(
      CalibrationConfig config,
      const std::shared_ptr<MemoryTrafficSource>& source,
      bool withSham = true,
      bool expectComplete = true) {
    std::shared_ptr<DelayTrafficSource> sham;
    ShamControl control;
    if (withSham) {
      sham = std::make_shared<DelayTrafficSource>(source->numCounters());
      control = [sham](uint64_t enterNanos, uint64_t exitNanos) {
        sham->reset(enterNanos, exitNanos);
      };
    }
    return runCell(config, source, sham, control, expectComplete);
  }

  std::map<std::string, std::vector<folly::dynamic>> runCell(
      CalibrationConfig config,
      const std::shared_ptr<MemoryTrafficSource>& source,
      const std::shared_ptr<MemoryTrafficSource>& shamSource,
      const ShamControl& control,
      bool expectComplete) {
    auto directory = common::testutil::TempDirectoryPath::create();
    config.outputPath = directory->getPath() + "/cell.jsonl";
    bool complete;
    std::string failure;
    {
      CalibrationCell cell(config, source, shamSource, control);
      complete = cell.run();
      failure = cell.failure();
    }
    EXPECT_EQ(complete, expectComplete) << failure;
    std::map<std::string, std::vector<folly::dynamic>> records;
    for (const auto* suffix : {"", ".windows.jsonl"}) {
      std::ifstream file(config.outputPath + suffix);
      std::string line;
      while (std::getline(file, line)) {
        auto record = folly::parseJson(line);
        records[record["record"].asString()].push_back(std::move(record));
      }
    }
    return records;
  }

  static std::vector<folly::dynamic> select(
      const std::vector<folly::dynamic>& records,
      const std::string& key,
      const folly::dynamic& value) {
    std::vector<folly::dynamic> result;
    for (const auto& record : records) {
      if (record[key] == value) {
        result.push_back(record);
      }
    }
    return result;
  }
};

TEST_F(MemoryTrafficCalibrationTest, treatmentOrders) {
  const std::vector<Treatment> primary{
      Treatment::kBoundary, Treatment::kBusySham, Treatment::kReal};
  const auto orders = treatmentOrders(primary, 12, 6'901);
  ASSERT_EQ(orders.size(), 12);
  for (auto first : {0, 6}) {
    std::set<std::vector<Treatment>> distinct(
        orders.begin() + first, orders.begin() + first + 6);
    EXPECT_EQ(distinct.size(), 6);
  }
  for (const auto& order : orders) {
    EXPECT_THAT(
        order,
        testing::UnorderedElementsAre(
            Treatment::kBoundary, Treatment::kBusySham, Treatment::kReal));
  }
  EXPECT_EQ(treatmentOrders(primary, 12, 6'901), orders);
  EXPECT_NE(treatmentOrders(primary, 12, 6'902), orders);
  // Two treatments have two orders, each in every pair of blocks. Fewer
  // blocks than orders take the first of them.
  const auto pairs =
      treatmentOrders({Treatment::kReal, Treatment::kBusySham}, 5, 1);
  ASSERT_EQ(pairs.size(), 5);
  EXPECT_NE(pairs[0], pairs[1]);
  EXPECT_NE(pairs[2], pairs[3]);
  EXPECT_THAT(
      treatmentOrders({Treatment::kReal}, 2, 1),
      testing::ElementsAre(
          testing::ElementsAre(Treatment::kReal),
          testing::ElementsAre(Treatment::kReal)));
}

// The plan of a regular schedule, and what a late start and an overrun do to
// it.
TEST_F(MemoryTrafficCalibrationTest, regularSchedule) {
  WindowSchedule schedule(1'000, 6);
  schedule.begin(10'000);
  EXPECT_EQ(schedule.plannedStart(0), 10'000);
  EXPECT_EQ(schedule.originalEnd(), 16'000);
  // On time, and 100 late, which is the most that is not late.
  schedule.finish(0, 10'000, 10'400);
  schedule.finish(1, 11'100, 11'500);
  EXPECT_EQ(schedule.plannedStart(2), 12'000);
  // 101 late: the plan moves by 101.
  schedule.finish(2, 12'101, 12'500);
  EXPECT_EQ(schedule.plannedStart(3), 13'101);
  // On the moved plan, and ends 50 after the next planned start: the next
  // window starts when this one ended.
  schedule.finish(3, 13'101, 14'151);
  EXPECT_EQ(schedule.plannedStart(4), 14'151);
  schedule.finish(4, 14'151, 14'300);
  EXPECT_EQ(schedule.plannedStart(5), 15'151);
  schedule.finish(5, 15'151, 15'200);

  const auto& windows = schedule.windows();
  std::vector<bool> late;
  std::vector<bool> overrun;
  std::vector<bool> rebased;
  std::vector<uint64_t> original;
  std::vector<uint64_t> planned;
  for (const auto& window : windows) {
    late.push_back(window.late);
    overrun.push_back(window.overrun);
    rebased.push_back(window.rebased);
    original.push_back(window.originalTargetNanos);
    planned.push_back(window.plannedStartNanos);
  }
  EXPECT_THAT(
      late, testing::ElementsAre(false, false, true, false, false, false));
  EXPECT_THAT(
      overrun, testing::ElementsAre(false, false, false, true, false, false));
  EXPECT_THAT(
      rebased, testing::ElementsAre(false, false, false, true, true, false));
  EXPECT_THAT(
      original,
      testing::ElementsAre(10'000, 11'000, 12'000, 13'000, 14'000, 15'000));
  EXPECT_THAT(
      planned,
      testing::ElementsAre(10'000, 11'000, 12'000, 13'101, 14'151, 15'151));

  {
    // Back to back: nothing is planned, late or overrun.
    WindowSchedule tight(0, 2);
    EXPECT_TRUE(tight.tight());
    tight.begin(500);
    tight.finish(0, 500, 900);
    tight.finish(1, 900, 5'000);
    EXPECT_FALSE(tight.windows()[1].late);
    EXPECT_FALSE(tight.windows()[1].overrun);
    EXPECT_EQ(tight.windows()[1].plannedStartNanos, 900);
  }
}

// The gaps of a trace are kept when its plan moves.
TEST_F(MemoryTrafficCalibrationTest, traceSchedule) {
  WindowSchedule schedule({0, 100, 200, 5'200, 5'300}, 100);
  schedule.begin(1'000);
  EXPECT_EQ(schedule.gapBefore(0), 100);
  EXPECT_EQ(schedule.gapBefore(3), 5'000);
  EXPECT_EQ(schedule.originalEnd(), 6'400);
  schedule.finish(0, 1'000, 1'050);
  // Ends 30 after the next planned start.
  schedule.finish(1, 1'100, 1'230);
  EXPECT_EQ(schedule.plannedStart(2), 1'230);
  schedule.finish(2, 1'230, 1'260);
  // The long gap is kept, so the burst after it starts 30 late by the
  // original plan.
  EXPECT_EQ(schedule.plannedStart(3), 6'230);
  schedule.finish(3, 6'230, 6'260);
  // Late by more than a tenth of the gap of 100 before it.
  schedule.finish(4, 6'345, 6'360);
  const auto& windows = schedule.windows();
  EXPECT_TRUE(windows[1].overrun);
  EXPECT_FALSE(windows[3].late);
  EXPECT_TRUE(windows[3].rebased == false);
  EXPECT_TRUE(windows[2].rebased);
  EXPECT_TRUE(windows[4].late);
  EXPECT_EQ(windows[3].originalTargetNanos, 6'200);
  EXPECT_EQ(windows[3].actualStartNanos - windows[3].originalTargetNanos, 30);
}

TEST_F(MemoryTrafficCalibrationTest, delaySource) {
  DelayTrafficSource source(4);
  source.reset(30'000, 50'000);
  uint64_t counts[4]{9, 9, 9, 9};
  // The sample of startRun(), then entry and exit in turn.
  const auto runStart = source.sampleCounters(counts);
  const auto enter = source.sampleCounters(counts);
  const auto exit = source.sampleCounters(counts);
  EXPECT_TRUE(runStart.bytesValid);
  EXPECT_TRUE(runStart.timeValid);
  EXPECT_GE(runStart.monotonicNanos - runStart.beginNanos, 50'000);
  EXPECT_GE(enter.monotonicNanos - enter.beginNanos, 30'000);
  EXPECT_GE(exit.monotonicNanos - exit.beginNanos, 50'000);
  EXPECT_EQ(exit.readBytes, 0);
  EXPECT_THAT(counts, testing::ElementsAre(0, 0, 0, 0));
  EXPECT_GE(exit.beginNanos, enter.monotonicNanos);
}

// The reader of the counters works over the stub: every sample is valid and
// no counter moves. A cell over the reader, with counting system calls in
// place of the host's, runs every treatment over 32 counters in groups.
TEST_F(MemoryTrafficCalibrationTest, cellOverGroups) {
  const auto allowed = affinity();
  if (allowed.empty() || allowed.back() == 0) {
    GTEST_SKIP() << "Needs a CPU other than CPU 0 to run on.";
  }
  const auto cpu = allowed.back();
  auto root = common::testutil::TempDirectoryPath::create();
  const auto write = [&](const std::string& path, const std::string& content) {
    const auto full = root->getPath() + "/" + path;
    std::filesystem::create_directories(
        std::filesystem::path(full).parent_path());
    std::ofstream(full) << content << "\n";
  };
  for (auto i = 0; i < 8; ++i) {
    const auto pmu =
        fmt::format("sys/bus/event_source/devices/uncore_imc_{}/", i);
    write(pmu + "type", std::to_string(80 + i));
    write(pmu + "cpumask", "0");
    write(pmu + "format/event", "config:0-7");
    write(pmu + "format/umask", "config:8-15,32-55");
    write(pmu + "events/cas_count_read", "event=0x05,umask=0xcf");
    write(pmu + "events/cas_count_write", "event=0x05,umask=0xf0");
    for (const auto* event : {"cas_count_read", "cas_count_write"}) {
      write(pmu + fmt::format("events/{}.scale", event), "6.103515625e-5");
      write(pmu + fmt::format("events/{}.unit", event), "MiB");
    }
  }
  const auto packageCpus = fmt::format("0,{},1000", cpu);
  for (const auto each : {0, cpu, 1'000}) {
    const auto topology =
        fmt::format("sys/devices/system/cpu/cpu{}/topology/", each);
    write(topology + "physical_package_id", "0");
    write(topology + "core_siblings_list", packageCpus);
    write(
        topology + "thread_siblings_list",
        each == cpu ? std::to_string(cpu) : "0,1000");
  }
  write("sys/devices/system/node/node0/cpulist", packageCpus);
  write(
      "cpuinfo",
      "processor\t: 0\ncpu family\t: 6\nmodel\t\t: 173\nmodel name\t: Test");
  const auto makeImc = [&](std::shared_ptr<PerfEventSyscalls> syscalls) {
    LinuxImcTrafficSource::Options options;
    options.sysfsRoot = root->getPath() + "/sys";
    options.cpuinfoPath = root->getPath() + "/cpuinfo";
    options.syscalls = std::move(syscalls);
    options.packageId = 0;
    options.includeSecondScheduler = true;
    options.layout = LinuxImcTrafficSource::Layout::kGroupPerPmu;
    return std::make_shared<LinuxImcTrafficSource>(options);
  };

  const auto stubCalls = std::make_shared<StubPerfEventSyscalls>();
  const auto stub = makeImc(stubCalls);
  ASSERT_TRUE(stub->available()) << stub->unavailableReason();
  ASSERT_EQ(stub->numCounters(), 32);
  uint64_t counts[32];
  for (auto i = 0; i < 100; ++i) {
    std::fill(std::begin(counts), std::end(counts), 7);
    const auto sample = stub->sampleCounters(counts);
    ASSERT_TRUE(sample.bytesValid);
    ASSERT_TRUE(sample.timeValid);
    EXPECT_EQ(sample.readBytes, 0);
    EXPECT_EQ(sample.writeBytes, 0);
    EXPECT_THAT(counts, testing::Each(0));
  }
  EXPECT_EQ(stub->numFailedSamples(), 0);
  {
    // Eight reads make a sample. The first sample after the waits are set
    // and every second one after it wait as one on exit.
    stubCalls->setDelays(200'000, 600'000, 8);
    std::vector<uint64_t> nanos;
    for (auto i = 0; i < 3; ++i) {
      const auto sample = stub->sampleCounters(counts);
      ASSERT_TRUE(sample.bytesValid);
      nanos.push_back(sample.monotonicNanos - sample.beginNanos);
    }
    EXPECT_GE(nanos[0], 600'000);
    EXPECT_GE(nanos[1], 200'000);
    EXPECT_LT(nanos[1], 600'000);
    EXPECT_GE(nanos[2], 600'000);
    stubCalls->setDelays(0, 0, 8);
  }

  CalibrationConfig config;
  config.sourceName = "imc";
  config.cpu = cpu;
  config.node = 0;
  // The pages are wherever the host put them.
  config.skipPageCheck = true;
  config.packageId = 0;
  config.secondScheduler = true;
  config.layout = "group";
  config.expectImcs = 8;
  config.numBlocks = 1;
  config.bodies = {"empty"};
  config.sysfsRoot = root->getPath() + "/sys";
  config.procRoot = root->getPath() + "/proc";
  config.imcGroups = "G0:2,3,6,7;G1:0,1,4,5";
  config.imcMapBytes = 1 << 20;
  config.numBlocks = 6;
  config.idleLadder = true;
  const auto records = runCell(
      config,
      makeImc(std::make_shared<CountingPerfEventSyscalls>()),
      stub,
      [stubCalls](uint64_t enterNanos, uint64_t exitNanos) {
        stubCalls->setDelays(enterNanos, exitNanos, 8);
      },
      true);
  const auto& header = records.at("header")[0];
  EXPECT_EQ(header["imc_groups"], "G0:2,3,6,7;G1:0,1,4,5");
  EXPECT_EQ(header["imc_map"]["given_groups"], "G0:2,3,6,7;G1:0,1,4,5");
  // Counting calls show no controller that carries the cold reads.
  EXPECT_EQ(header["imc_map"]["mismatch"], true);
  EXPECT_EQ(header["imc_map"]["gate_imc_map"], "FAIL");
  EXPECT_EQ(select(records.at("idle"), "when", "ladder").size(), 3);
  EXPECT_EQ(header["num_imcs"], 8);
  EXPECT_EQ(header["num_counters"], 32);
  EXPECT_EQ(header["box_cpu"], 0);
  EXPECT_EQ(header["measured_cpu"], cpu);
  EXPECT_EQ(records.at("counter").size(), 32);
  const auto& arms = records.at("arm");
  ASSERT_EQ(arms.size(), 4 + 18 + 2);
  for (const auto& arm : arms) {
    EXPECT_EQ(arm["valid"], true);
    EXPECT_EQ(arm["assigned_group"], "G0");
    EXPECT_EQ(arm["buffer_node"], 0);
    ASSERT_TRUE(arm["group_bytes"].isObject());
    EXPECT_GT(arm["group_bytes"]["G0"]["read"].asInt(), 0);
    EXPECT_GT(arm["group_bytes"]["G1"]["write"].asInt(), 0);
    if (arm["treatment"] == "busy_sham") {
      // The reads of the sham wait as long as the samples of the warm-up
      // arm of real took.
      EXPECT_GT(arm["busy_sham_enter_ns"].asInt(), 0);
      EXPECT_GE(
          arm["enter_sampling_ns"]["min"].asInt(),
          arm["busy_sham_enter_ns"].asInt() * 7 / 8);
    }
    EXPECT_EQ(arm["counts"].size(), 32);
    EXPECT_EQ(arm["enabled_ns"].size(), 8);
    EXPECT_EQ(arm["placement_after"]["cpu"], cpu);
    // Every counter of the counting calls moves with each read of it: the
    // sample that closes the arm and, in a real arm, the listener's 34.
    EXPECT_EQ(arm["counts"][0], arm["treatment"] == "real" ? 35 : 1);
  }
  for (const auto& window : select(records.at("window"), "treatment", "real")) {
    ASSERT_EQ(window["counts"].size(), 32);
    EXPECT_EQ(window["counts"][0], 1);
    EXPECT_EQ(window["counts"][31], 32);
  }
  // One real arm per block, six in all, each with the same counts in both
  // groups up to the order of the counters.
  const auto& balance = records.at("group_balance");
  ASSERT_EQ(balance.size(), 1);
  EXPECT_EQ(balance[0]["body"], "empty");
  for (const auto* key :
       {"boundary_read", "boundary_write", "selected_read", "selected_write"}) {
    EXPECT_EQ(balance[0][key]["arms"], 6);
    EXPECT_EQ(balance[0][key]["values"].size(), 6);
    EXPECT_THAT(
        balance[0][key]["gate"].asString(), testing::AnyOf("PASS", "FAIL"));
    EXPECT_EQ(balance[0][key]["interval_coverage"], 1.0 - 1.0 / 32);
  }
  EXPECT_EQ(records.count("group_check"), 0);
}

// The check of the groups against arms that load one node or the other.
TEST_F(MemoryTrafficCalibrationTest, placementCheck) {
  // Controllers 0 and 1 are G1, 2 and 3 are G0.
  const std::vector<int32_t> imcGroup{1, 1, 0, 0};
  const auto arm = [](int32_t group, uint64_t own, uint64_t other) {
    PlacementArm result;
    result.assignedGroup = group;
    result.expectedBytes = 2'000;
    result.imcBytes = group == 0
        ? std::vector<uint64_t>{other, other, own, own}
        : std::vector<uint64_t>{own, own, other, other};
    return result;
  };
  {
    std::vector<PlacementArm> arms;
    for (auto i = 0; i < 3; ++i) {
      arms.push_back(arm(0, 1'040, 30));
      arms.push_back(arm(1, 1'040, 30));
    }
    const auto check = placementCheck(arms, imcGroup);
    EXPECT_EQ(check["pass"], true);
    EXPECT_EQ(check["gate_pairs"], "PASS");
    EXPECT_EQ(check["gate_each_imc_higher"], "PASS");
    EXPECT_EQ(check["gate_assigned_share"], "PASS");
    EXPECT_EQ(check["gate_signed_recovery"], "PASS");
    EXPECT_DOUBLE_EQ(
        check["median_assigned_share"].asDouble(), 2'080.0 / 2'140);
    EXPECT_DOUBLE_EQ(check["median_signed_recovery"].asDouble(), 1.01);
    EXPECT_EQ(check["per_imc"].size(), 4);
    EXPECT_EQ(check["per_imc"][0]["group"], "G1");

    // Two pairs are too few.
    arms.resize(4);
    const auto few = placementCheck(arms, imcGroup);
    EXPECT_EQ(few["gate_pairs"], "FAIL");
    EXPECT_EQ(few["gate_assigned_share"], "PASS");
    EXPECT_EQ(few["pass"], false);
  }
  {
    // The groups are the wrong way around.
    std::vector<PlacementArm> arms;
    for (auto i = 0; i < 3; ++i) {
      arms.push_back(arm(0, 30, 1'040));
      arms.push_back(arm(1, 30, 1'040));
    }
    const auto check = placementCheck(arms, imcGroup);
    EXPECT_EQ(check["gate_each_imc_higher"], "FAIL");
    EXPECT_EQ(check["gate_assigned_share"], "FAIL");
    EXPECT_EQ(check["gate_signed_recovery"], "FAIL");
    EXPECT_EQ(check["pass"], false);
  }
  {
    // The background is as large as the payload: the share fails, the
    // difference of the groups still recovers the payload.
    std::vector<PlacementArm> arms;
    for (auto i = 0; i < 3; ++i) {
      arms.push_back(arm(0, 2'000, 1'000));
      arms.push_back(arm(1, 2'000, 1'000));
    }
    const auto check = placementCheck(arms, imcGroup);
    EXPECT_EQ(check["gate_each_imc_higher"], "PASS");
    EXPECT_EQ(check["gate_assigned_share"], "FAIL");
    EXPECT_EQ(check["gate_signed_recovery"], "PASS");
    EXPECT_EQ(check["pass"], false);
  }
  {
    // One controller of G0 does not follow its group.
    std::vector<PlacementArm> arms;
    for (auto i = 0; i < 3; ++i) {
      arms.push_back(arm(0, 1'040, 30));
      arms.back().imcBytes[3] = 30;
      arms.back().imcBytes[2] = 2'050;
      arms.push_back(arm(1, 1'040, 30));
    }
    const auto check = placementCheck(arms, imcGroup);
    EXPECT_EQ(check["gate_each_imc_higher"], "FAIL");
    EXPECT_EQ(check["gate_signed_recovery"], "PASS");
    EXPECT_EQ(check["per_imc"][3]["higher"], false);
    EXPECT_EQ(check["pass"], false);
  }
}

TEST_F(MemoryTrafficCalibrationTest, balanceCheck) {
  {
    const auto check = balanceCheck(
        {{100, 100}, {105, 100}, {100, 110}, {98, 100}, {120, 100}, {100, 99}});
    EXPECT_EQ(check["arms"], 6);
    EXPECT_EQ(check["gate"], "PASS");
    EXPECT_DOUBLE_EQ(check["interval"][0].asDouble(), -10.0 / 210);
    EXPECT_DOUBLE_EQ(check["interval"][1].asDouble(), 20.0 / 220);
    EXPECT_DOUBLE_EQ(check["interval_coverage"].asDouble(), 0.96875);
  }
  {
    // One arm is 11% off.
    const auto check = balanceCheck(
        {{100, 100},
         {111, 89},
         {100, 100},
         {100, 100},
         {100, 100},
         {100, 100}});
    EXPECT_EQ(check["gate"], "FAIL");
  }
  {
    // Five arms are too few for the interval.
    const auto check = balanceCheck(
        {{100, 100}, {100, 100}, {100, 100}, {100, 100}, {100, 100}});
    EXPECT_EQ(check["gate"], "FAIL");
    EXPECT_EQ(check["median"], 0.0);
  }
  {
    const auto check = balanceCheck({{0, 0}, {1, 1}});
    EXPECT_EQ(check["gate"], "FAIL");
    EXPECT_TRUE(check["median"].isNull());
  }
}

// A whole condition over a fake source: the arms, their windows, the sets and
// what each treatment samples.
TEST_F(MemoryTrafficCalibrationTest, cellOverFakeSource) {
  CalibrationConfig config;
  config.bufferSeed = 3;
  const auto source = makeSource();
  const auto records = runCell(config, source);
  const auto& header = records.at("header")[0];
  EXPECT_EQ(header["kind"], "calibration");
  EXPECT_EQ(header["cadence"], "synthetic");
  EXPECT_EQ(header["period_ns"], 200'000);
  EXPECT_EQ(header["treatment_orders"].size(), 6);
  EXPECT_EQ(header["buffer_seed"], "3");
  EXPECT_EQ(header["num_counters"], kNumFakeCounters);
  EXPECT_EQ(header["memory"]["needed_bytes"], 2 * 16 * 4'096 + 4'096);
  EXPECT_EQ(records.at("counter").size(), kNumFakeCounters);
  EXPECT_EQ(records.at("summary")[0]["complete"], true);

  // Three bodies: four warm-up arms, six blocks of three and two diagnostic
  // arms each.
  const auto& arms = records.at("arm");
  ASSERT_EQ(arms.size(), 3 * (4 + 18 + 2));
  EXPECT_EQ(records.at("idle").size(), 2 * arms.size());
  EXPECT_EQ(records.at("window").size(), 16 * arms.size());
  EXPECT_EQ(select(arms, "phase", "warmup").size(), 12);
  EXPECT_EQ(select(arms, "phase", "diagnostic").size(), 6);
  const auto primary = select(arms, "phase", "primary");
  ASSERT_EQ(primary.size(), 54);
  std::set<std::string> orders;
  for (auto block = 0; block < 6; ++block) {
    const auto blockArms = select(primary, "block", block);
    ASSERT_EQ(blockArms.size(), 9);
    orders.insert(blockArms[0]["order"].asString());
    for (const auto* body : {"empty", "cold_read", "nt_write"}) {
      const auto setArms = select(blockArms, "body", body);
      ASSERT_EQ(setArms.size(), 3);
      // The arms of a set follow one another in the order of the block.
      std::vector<std::string> treatments;
      for (const auto& arm : setArms) {
        treatments.push_back(arm["treatment"].asString());
        EXPECT_EQ(arm["order"], blockArms[0]["order"]);
      }
      EXPECT_EQ(folly::join(",", treatments), blockArms[0]["order"].asString());
      EXPECT_EQ(
          setArms[2]["run_index"].asInt(), setArms[0]["run_index"].asInt() + 2);
    }
  }
  EXPECT_EQ(orders.size(), 6);

  for (const auto& arm : arms) {
    SCOPED_TRACE(
        fmt::format(
            "{} {} {}",
            arm["phase"].asString(),
            arm["body"].asString(),
            arm["treatment"].asString()));
    EXPECT_EQ(arm["valid"], true);
    EXPECT_EQ(arm["cadence"], "synthetic");
    EXPECT_EQ(arm["condition"], "calibration");
    EXPECT_EQ(arm["windows"], 16);
    EXPECT_EQ(arm["target_period_ns"], 200'000);
    EXPECT_THAT(
        arm["gate_missed_slots"].asString(), testing::AnyOf("PASS", "FAIL"));
    EXPECT_THAT(
        arm["gate_median_spacing"].asString(), testing::AnyOf("PASS", "FAIL"));
    EXPECT_TRUE(arm["gate_burst"].isNull());
    // A window may start a tenth of a period after its time.
    EXPECT_GE(arm["span_ns"].asInt(), 15 * 200'000 - 20'000);
    // The arm lasts to the end of its plan, 16 periods after its first
    // window, or to the end of its last window.
    EXPECT_GE(arm["arm_end_ns"].asInt(), arm["original_end_ns"].asInt());
    const auto body = arm["body"].asString();
    EXPECT_EQ(arm["expected_read_bytes"], body == "cold_read" ? 16 * 4'096 : 0);
    EXPECT_EQ(arm["expected_write_bytes"], body == "nt_write" ? 16 * 4'096 : 0);
    EXPECT_EQ(
        arm["store_kind"],
        body == "nt_write" ? "non_temporal_movnti_sfence" : "none");
    if (body == "cold_read") {
      EXPECT_EQ(arm["checksum"], header["read_checksum"]);
    }
    const auto treatment = arm["treatment"].asString();
    const auto windows =
        select(records.at("window"), "run_index", arm["run_index"]);
    ASSERT_EQ(windows.size(), 16);
    int64_t previousStart{0};
    std::set<int64_t> chunks;
    for (const auto& window : windows) {
      EXPECT_EQ(window["treatment"], treatment);
      EXPECT_GE(
          window["actual_start_ns"].asInt(),
          window["planned_start_ns"].asInt());
      EXPECT_GT(
          window["actual_end_ns"].asInt(), window["actual_start_ns"].asInt());
      EXPECT_GT(window["actual_start_ns"].asInt(), previousStart);
      previousStart = window["actual_start_ns"].asInt();
      EXPECT_EQ(
          window["lateness_ns"].asInt(),
          window["actual_start_ns"].asInt() -
              window["planned_start_ns"].asInt());
      EXPECT_EQ(
          window["missed"].asBool(),
          window["late"].asBool() || window["overrun"].asBool());
      if (body == "empty") {
        EXPECT_TRUE(window["chunk"].isNull());
      } else {
        chunks.insert(window["chunk"].asInt());
      }
      EXPECT_EQ(
          window.count("enter_begin_ns"), treatment == "boundary" ? 0 : 1);
      EXPECT_EQ(window.count("counts"), treatment == "real" ? 1 : 0);
      if (treatment == "real") {
        // One step of the fake source between the two samples.
        EXPECT_EQ(window["read_bytes"], 640);
        EXPECT_EQ(window["write_bytes"], 64);
        EXPECT_EQ(window["outcome"], "valid");
        EXPECT_EQ(
            window["method"], body == "empty" ? "isBlocked" : "getOutput");
      }
    }
    if (body != "empty") {
      EXPECT_EQ(chunks.size(), 16);
    }
    if (treatment == "boundary") {
      EXPECT_EQ(arm["snapshots"], 2);
      EXPECT_EQ(arm.count("listener_valid"), 0);
      // Only the two samples of the cell: one step.
      EXPECT_EQ(arm["read_bytes"], 640);
    } else {
      EXPECT_EQ(arm["listener_valid"], true);
      EXPECT_EQ(arm["call_records"], 16);
      EXPECT_EQ(arm["records_dropped"], 0);
      EXPECT_EQ(arm["snapshots"], 2 + 2 + 2 * 16);
    }
    if (treatment == "real") {
      // The listener's 34 samples lie between the two of the cell.
      EXPECT_EQ(arm["read_bytes"], 35 * 640);
      EXPECT_EQ(arm["windows_read_bytes_sum"], 16 * 640);
      EXPECT_EQ(arm["window_write_bytes"]["median"], 64);
    } else if (treatment == "busy_sham") {
      // The sham reads nothing.
      EXPECT_EQ(arm["read_bytes"], 640);
      EXPECT_EQ(arm.count("window_read_bytes"), 0);
      // It waits as long as the fake source says a sample took.
      EXPECT_EQ(arm["busy_sham_enter_ns"], 10);
      EXPECT_EQ(arm["busy_sham_exit_ns"], 10);
      EXPECT_GE(arm["enter_sampling_ns"]["min"].asInt(), 10);
    }
  }
  // The sham arms sampled the sham source, not the counters.
  const auto shamArms = select(arms, "treatment", "sham");
  EXPECT_EQ(shamArms.size(), 3 + 6);
  for (const auto& arm : shamArms) {
    EXPECT_EQ(arm["read_bytes"], 640);
    EXPECT_EQ(arm["busy_sham_enter_ns"], 0);
  }
  for (const auto& arm : arms) {
    EXPECT_EQ(arm["buffer_node"], -1);
    EXPECT_TRUE(arm["assigned_group"].isNull());
    EXPECT_TRUE(arm["group_bytes"].isNull());
  }
  EXPECT_EQ(records.count("group_balance"), 0);
  EXPECT_EQ(
      records.at("summary")[0]["busy_sham_enter_exit_ns"]["empty"],
      folly::dynamic::array(10, 10));

  const auto& sets = records.at("set");
  ASSERT_EQ(sets.size(), 18);
  for (const auto& set : sets) {
    ASSERT_EQ(set["arms"].size(), 3);
    EXPECT_THAT(
        set["gate_matched_span"].asString(), testing::AnyOf("PASS", "FAIL"));
    EXPECT_THAT(
        set["gate_schedules"].asString(), testing::AnyOf("PASS", "FAIL"));
    const bool matched =
        set["gate_matched_span"] == "PASS" && set["gate_schedules"] == "PASS";
    EXPECT_EQ(set["matched"], matched);
    EXPECT_EQ(set["label"], matched ? "matched" : "unmatched_diagnostic");
  }
  EXPECT_EQ(
      records.at("summary")[0]["unmatched_sets"].asInt(),
      select(sets, "matched", false).size());
}

// Back to back windows, with the other bodies.
TEST_F(MemoryTrafficCalibrationTest, tight) {
  CalibrationConfig config;
  config.periodNanos = 0;
  config.condition = "tight";
  config.numBlocks = 1;
  config.bodies = {"poll", "store_flush", "spin300"};
  config.diagnostics = {};
  const auto records = runCell(config, makeSource());
  EXPECT_EQ(records.at("header")[0]["cadence"], "tight");
  const auto& arms = records.at("arm");
  ASSERT_EQ(arms.size(), 3 * (3 + 3));
  EXPECT_EQ(select(arms, "treatment", "busy_sham").size(), 3 * 2);
  for (const auto& arm : arms) {
    EXPECT_EQ(arm["cadence"], "tight");
    EXPECT_EQ(arm["spin_ns"], arm["body"] == "spin300" ? 300'000 : 0);
    if (arm["body"] == "spin300") {
      EXPECT_GE(arm["window_ns"]["min"].asInt(), 300'000);
    }
    EXPECT_TRUE(arm["gate_missed_slots"].isNull());
    EXPECT_TRUE(arm["gate_median_spacing"].isNull());
    EXPECT_TRUE(arm["schedule_ok"].isNull());
    EXPECT_EQ(arm["missed_windows"], 0);
    if (arm["body"] == "store_flush") {
      EXPECT_EQ(arm["store_kind"], "ordinary_mov_then_clflushopt_sfence");
      EXPECT_EQ(arm["expected_write_bytes"], 16 * 4'096);
    } else {
      EXPECT_EQ(arm["expected_write_bytes"], 0);
    }
  }
  for (const auto& set : records.at("set")) {
    EXPECT_TRUE(set["matched"].isNull());
    EXPECT_TRUE(set["gate_matched_span"].isNull());
    EXPECT_EQ(set["label"], "no cadence verdict");
  }
  for (const auto& window : records.at("window")) {
    EXPECT_TRUE(window["target_gap_ns"].isNull());
  }
}

// The windows start when the sampled calls of a trace did.
TEST_F(MemoryTrafficCalibrationTest, trace) {
  auto directory = common::testutil::TempDirectoryPath::create();
  const auto tracePath = directory->getPath() + "/trace.calls.jsonl";
  {
    // Run 4 is a warm-up. Run 5 has three bursts of four calls 50 us apart,
    // with 2 ms between the bursts, in two strata.
    std::ofstream trace(tracePath);
    const auto call = [&](int32_t run,
                          const char* phase,
                          int64_t begin,
                          int32_t operatorId,
                          const char* method,
                          int64_t ordinal) {
      folly::dynamic record = folly::dynamic::object;
      record["record"] = "call";
      record["run_index"] = run;
      record["phase"] = phase;
      record["pipeline"] = 0;
      record["operator"] = operatorId;
      record["method"] = method;
      record["ordinal"] = ordinal;
      record["enter_begin_ns"] = begin;
      record["exit_end_ns"] = begin + 9'000;
      trace << folly::toJson(record) << "\n";
    };
    call(4, "warmup", 1, 0, "getOutput", 0);
    for (auto burst = 0; burst < 3; ++burst) {
      for (auto i = 0; i < 4; ++i) {
        call(
            5,
            "primary",
            1'000'000'000 + burst * 2'150'000 + i * 50'000,
            i % 2,
            i % 2 == 0 ? "getOutput" : "isBlocked",
            burst * 100 + i);
      }
    }
  }
  CalibrationConfig config;
  config.tracePath = tracePath;
  config.numWindows = 12;
  config.numBlocks = 1;
  config.bodies = {"empty"};
  config.diagnostics = {};
  const auto records = runCell(config, makeSource());
  const auto& header = records.at("header")[0];
  EXPECT_EQ(header["cadence"], "trace");
  EXPECT_EQ(header["trace_run"], 5);
  EXPECT_EQ(header["trace_median_gap_ns"], 50'000);
  for (const auto& arm : records.at("arm")) {
    EXPECT_EQ(arm["cadence"], "trace");
    EXPECT_TRUE(arm["target_period_ns"].isNull());
    EXPECT_TRUE(arm["gate_median_spacing"].isNull());
    // The second and the third burst.
    EXPECT_EQ(arm["burst_boundaries"], 2);
    ASSERT_EQ(arm["burst_checks"].size(), 2);
    EXPECT_EQ(arm["burst_checks"][0]["window"], 4);
    EXPECT_EQ(arm["burst_checks"][0]["target_gap_ns"], 2'000'000);
    EXPECT_EQ(arm["burst_checks"][0]["target_cumulative_ns"], 2'150'000);
    EXPECT_THAT(arm["gate_burst"].asString(), testing::AnyOf("PASS", "FAIL"));
    EXPECT_THAT(
        arm["gate_final_endpoint"].asString(), testing::AnyOf("PASS", "FAIL"));
    EXPECT_EQ(arm["target_gap_ns"]["median"], 50'000);
    EXPECT_GE(arm["span_ns"].asInt(), 2 * 2'150'000 + 3 * 50'000);
  }
  const auto windows = select(records.at("window"), "treatment", "real");
  ASSERT_GE(windows.size(), 12);
  for (auto i = 0; i < 12; ++i) {
    const auto& window = windows[i];
    EXPECT_EQ(window["trace_ordinal"], (i / 4) * 100 + i % 4);
    EXPECT_EQ(window["trace_call_ns"], 9'000);
    EXPECT_EQ(window["operator"], i % 2);
    EXPECT_EQ(window["method"], i % 2 == 0 ? "getOutput" : "isBlocked");
    EXPECT_EQ(
        window["drift_ns"].asInt(),
        window["actual_start_ns"].asInt() -
            window["original_target_ns"].asInt());
    if (i == 4) {
      EXPECT_EQ(window["target_gap_ns"], 2'000'000);
    }
  }

  {
    // The gaps scale with the period.
    config.periodScale = 2;
    const auto slow = runCell(config, makeSource());
    EXPECT_EQ(slow.at("header")[0]["trace_median_gap_ns"], 100'000);
  }
  {
    config.numWindows = 13;
    const auto stopped = runCell(config, makeSource(), true, false);
    EXPECT_EQ(
        stopped.at("failure")[0]["reason"],
        "The trace has too few sampled calls: run 5 has 12, the arm needs 13 "
        "from call 0");
  }
}

TEST_F(MemoryTrafficCalibrationTest, stops) {
  const auto reason = [&](const CalibrationConfig& config,
                          bool withSham = true) {
    const auto records = runCell(config, makeSource(), withSham, false);
    EXPECT_EQ(records.at("summary")[0]["complete"], false);
    return records.at("failure")[0]["reason"].asString();
  };
  {
    CalibrationConfig config;
    config.bodies = {"empty", "warm_read"};
    EXPECT_EQ(reason(config), "Unknown body: warm_read");
  }
  {
    CalibrationConfig config;
    EXPECT_EQ(reason(config, false), "The sham treatments have no source");
  }
  {
    // Only the sham treatments need the sham source.
    CalibrationConfig config;
    config.treatments = {"boundary", "real"};
    config.diagnostics = {};
    config.numBlocks = 1;
    config.bodies = {"empty"};
    const auto records = runCell(config, makeSource(), false);
    EXPECT_EQ(records.at("arm").size(), 2 + 2);
  }
  {
    CalibrationConfig config;
    config.treatments = {"boundary", "placebo"};
    EXPECT_EQ(reason(config), "Unknown treatment: placebo");
  }
  {
    CalibrationConfig config;
    config.treatments = {"real", "real"};
    EXPECT_EQ(reason(config), "A treatment is listed twice");
  }
  {
    CalibrationConfig config;
    config.bufferNodes = {0, 0};
    EXPECT_EQ(reason(config), "A buffer node is listed twice");
  }
  {
    CalibrationConfig config;
    config.imcGroups = "G0:2,3";
    EXPECT_EQ(
        reason(config),
        "The groups of memory controllers must be given as "
        "G0:<numbers>;G1:<numbers> without a number in both: G0:2,3");
  }
  {
    CalibrationConfig config;
    config.chunkBytes = 100;
    EXPECT_EQ(
        reason(config),
        "A count, size or length of the configuration is out of range");
  }
  {
    CalibrationConfig config;
    config.sourceName = "imc";
    EXPECT_THAT(
        reason(config),
        testing::StartsWith(
            "A cell over the counters of the host must name its CPU"));
  }
  {
    // Too little free memory on the node, by a made-up sysfs.
    auto root = common::testutil::TempDirectoryPath::create();
    const auto path = root->getPath() + "/devices/system/node/node0";
    std::filesystem::create_directories(path);
    std::ofstream(path + "/meminfo")
        << "Node 0 MemTotal:  1000000 kB\nNode 0 MemFree:  64 kB\n";
    CalibrationConfig config;
    config.node = 0;
    config.sysfsRoot = root->getPath();
    config.skipPageCheck = true;
    EXPECT_EQ(
        reason(config),
        "Not enough free memory on node 0: 141926 bytes needed with margin, "
        "65536 free");
  }
  {
    // A cgroup that leaves too little.
    auto root = common::testutil::TempDirectoryPath::create();
    std::filesystem::create_directories(root->getPath() + "/fs/cgroup/job/a");
    std::filesystem::create_directories(root->getPath() + "/self");
    std::ofstream(root->getPath() + "/self/cgroup") << "0::/job/a\n";
    std::ofstream(root->getPath() + "/fs/cgroup/job/a/memory.max") << "max\n";
    std::ofstream(root->getPath() + "/fs/cgroup/job/a/memory.current")
        << "5000\n";
    std::ofstream(root->getPath() + "/fs/cgroup/job/memory.max") << "50000\n";
    std::ofstream(root->getPath() + "/fs/cgroup/job/memory.current")
        << "20000\n";
    CalibrationConfig config;
    config.sysfsRoot = root->getPath();
    config.procRoot = root->getPath();
    EXPECT_EQ(
        reason(config),
        "Not enough memory left in the cgroup: 141926 bytes needed with "
        "margin, 30000 left");
  }
}

// Runs the condition the flags describe.
TEST_F(MemoryTrafficCalibrationTest, cell) {
  if (!FLAGS_memory_traffic_calibration) {
    GTEST_SKIP() << "Pass --memory_traffic_calibration to run.";
  }
  CalibrationConfig config;
  config.sourceName = FLAGS_memory_traffic_calibration_source;
  config.condition = FLAGS_memory_traffic_calibration_condition;
  config.periodNanos = FLAGS_memory_traffic_calibration_period_us * 1'000;
  config.periodScale = FLAGS_memory_traffic_calibration_period_scale;
  config.chunkBytes =
      static_cast<uint64_t>(FLAGS_memory_traffic_calibration_chunk_kib) * 1'024;
  config.numWindows = FLAGS_memory_traffic_calibration_windows;
  config.numBlocks = FLAGS_memory_traffic_calibration_blocks;
  config.orderSeed = FLAGS_memory_traffic_calibration_order_seed;
  config.bufferSeed = FLAGS_memory_traffic_calibration_buffer_seed;
  config.bodies.clear();
  folly::split(
      ',', FLAGS_memory_traffic_calibration_bodies, config.bodies, true);
  config.treatments.clear();
  folly::split(
      ',',
      FLAGS_memory_traffic_calibration_treatments,
      config.treatments,
      true);
  {
    std::vector<std::string> nodes;
    folly::split(
        ',', FLAGS_memory_traffic_calibration_buffer_nodes, nodes, true);
    for (const auto& node : nodes) {
      config.bufferNodes.push_back(folly::to<int32_t>(node));
    }
  }
  config.imcGroups = FLAGS_memory_traffic_imc_groups;
  config.idleLadder = FLAGS_memory_traffic_calibration_idle_ladder;
  config.diagnostics.clear();
  folly::split(
      ',',
      FLAGS_memory_traffic_calibration_diagnostics,
      config.diagnostics,
      true);
  config.numDiagnosticBlocks =
      FLAGS_memory_traffic_calibration_diagnostic_blocks;
  config.numWarmWindows = FLAGS_memory_traffic_calibration_warm_windows;
  config.tracePath = FLAGS_memory_traffic_calibration_trace;
  config.traceRun = FLAGS_memory_traffic_calibration_trace_run;
  config.traceFirst = FLAGS_memory_traffic_calibration_trace_first;
  config.burstGapFactor = FLAGS_memory_traffic_calibration_burst_gap_factor;
  config.cpu = FLAGS_memory_traffic_cpu;
  config.node = FLAGS_memory_traffic_node;
  config.packageId = FLAGS_memory_traffic_package_id;
  config.secondScheduler = FLAGS_memory_traffic_second_scheduler;
  config.layout = FLAGS_memory_traffic_layout;
  config.expectImcs = FLAGS_memory_traffic_expect_imcs;
  config.idleMillis = FLAGS_memory_traffic_calibration_idle_ms;
  config.outputPath = FLAGS_memory_traffic_calibration_output;
  config.numSampleCostIterations =
      FLAGS_memory_traffic_calibration_sample_cost_iterations;

  ASSERT_TRUE(config.layout == "single" || config.layout == "group")
      << "--memory_traffic_layout must be 'single' or 'group'.";
  std::shared_ptr<MemoryTrafficSource> source;
  std::shared_ptr<MemoryTrafficSource> shamSource;
  ShamControl control;
  if (config.sourceName == "fake") {
    source = makeSource();
    auto sham = std::make_shared<DelayTrafficSource>(source->numCounters());
    control = [sham](uint64_t enterNanos, uint64_t exitNanos) {
      sham->reset(enterNanos, exitNanos);
    };
    shamSource = sham;
  } else {
    ASSERT_EQ(config.sourceName, "imc")
        << "--memory_traffic_calibration_source must be 'imc' or 'fake'.";
    // The counters are opened once, before anything is measured, and stay
    // open until the cell is done. The sham finds the same events and opens
    // none of them: its reads are those of StubPerfEventSyscalls.
    LinuxImcTrafficSource::Options options;
    if (config.packageId >= 0) {
      options.packageId = config.packageId;
    }
    options.includeSecondScheduler = config.secondScheduler;
    options.layout = config.layout == "group"
        ? LinuxImcTrafficSource::Layout::kGroupPerPmu
        : LinuxImcTrafficSource::Layout::kSingle;
    source = std::make_shared<LinuxImcTrafficSource>(options);
    auto stubCalls = std::make_shared<StubPerfEventSyscalls>();
    options.syscalls = stubCalls;
    auto sham = std::make_shared<LinuxImcTrafficSource>(options);
    // One read per group of counters, or per counter if they are single.
    const auto readsPerSample = config.layout == "group"
        ? static_cast<int32_t>(sham->readEnabledNanos().size())
        : sham->numCounters();
    control = [stubCalls, readsPerSample](
                  uint64_t enterNanos, uint64_t exitNanos) {
      stubCalls->setDelays(enterNanos, exitNanos, readsPerSample);
    };
    shamSource = sham;
  }
  CalibrationCell cell(config, source, shamSource, control);
  ASSERT_TRUE(cell.run()) << "The cell stopped: " << cell.failure();
}

} // namespace
} // namespace facebook::velox::memtraffic::test
