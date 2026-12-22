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

#include "velox/experimental/memtraffic/MemoryTrafficListener.h"

#include "velox/common/base/Exceptions.h"
#include "velox/exec/Task.h"

namespace facebook::velox::memtraffic {
namespace {

// Token of a call that has no frame.
constexpr uint64_t kNoFrame{~0ULL};

void increment(std::atomic_uint64_t& counter, uint64_t value = 1) {
  counter.fetch_add(value, std::memory_order_relaxed);
}

// Sets 'difference' to 'total - attributed' and 'excess' to zero, or the other
// way around if 'attributed' is larger.
void subtract(
    uint64_t total,
    uint64_t attributed,
    uint64_t& difference,
    uint64_t& excess) {
  if (total >= attributed) {
    difference = total - attributed;
    excess = 0;
  } else {
    difference = 0;
    excess = attributed - total;
  }
}

} // namespace

MemoryTrafficListener::MemoryTrafficListener(
    std::shared_ptr<MemoryTrafficSource> source)
    : MemoryTrafficListener(std::move(source), Options{}) {}

MemoryTrafficListener::MemoryTrafficListener(
    std::shared_ptr<MemoryTrafficSource> source,
    const Options& options)
    : source_{std::move(source)},
      options_{options},
      available_{source_ != nullptr && source_->available()},
      numCellsPerShard_{
          static_cast<size_t>(options.maxPipelines) * options.maxOperators *
              exec::kNumOperatorMethods +
          1} {
  VELOX_CHECK_NOT_NULL(source_);
  VELOX_CHECK_GT(options_.numShards, 0);
  VELOX_CHECK_GT(options_.maxPipelines, 0);
  VELOX_CHECK_GT(options_.maxOperators, 0);
  VELOX_CHECK_GT(options_.numFrames, 0);
  shards_.reserve(options_.numShards);
  for (auto i = 0; i < options_.numShards; ++i) {
    shards_.push_back(std::make_unique<Cell[]>(numCellsPerShard_));
  }
  frames_ = std::make_unique<Frame[]>(options_.numFrames);
}

// static
bool MemoryTrafficListener::attach(
    const std::shared_ptr<MemoryTrafficListener>& listener,
    exec::Task& task,
    std::string& reason) {
  VELOX_CHECK_NOT_NULL(listener);
  if (!listener->available()) {
    reason = fmt::format("unavailable: {}", listener->unavailableReason());
    return false;
  }
  if (task.executionMode() != exec::Task::ExecutionMode::kSerial) {
    reason =
        "Memory traffic cannot be attributed to the operators of a task that "
        "is not in serial execution mode: the counters are shared by all "
        "threads";
    return false;
  }
  reason.clear();
  task.setOperatorCallListener(listener);
  return true;
}

const std::string& MemoryTrafficListener::unavailableReason() const noexcept {
  return source_->unavailableReason();
}

size_t MemoryTrafficListener::cellIndex(
    int32_t pipelineId,
    int32_t operatorId,
    exec::OperatorMethod method) const {
  if (pipelineId < 0 || pipelineId >= options_.maxPipelines || operatorId < 0 ||
      operatorId >= options_.maxOperators) {
    return numCellsPerShard_ - 1;
  }
  return (static_cast<size_t>(pipelineId) * options_.maxOperators +
          operatorId) *
      exec::kNumOperatorMethods +
      static_cast<size_t>(method);
}

uint64_t MemoryTrafficListener::onEnter(
    const exec::OperatorCallInfo& info) noexcept {
  if (!available_) {
    return kNoFrame;
  }
  // Read before the call is announced in 'numInFlight_', so that a call another
  // thread enters after this point changes the count this call compares
  // against on exit. These two counters use the default sequentially
  // consistent order because the detection depends on it.
  const auto numOverlapsOnEnter = numOverlaps_.load();
  const bool overlapped = numInFlight_.fetch_add(1) > 0;
  if (overlapped) {
    numOverlaps_.fetch_add(1);
  }

  const size_t numFrames = options_.numFrames;
  const size_t home =
      (static_cast<size_t>(info.pipelineId) * 31 + info.driverId) % numFrames;
  for (size_t i = 0; i < numFrames; ++i) {
    const auto index = (home + i) % numFrames;
    auto& frame = frames_[index];
    if (frame.inUse.exchange(true, std::memory_order_acquire)) {
      continue;
    }
    frame.overlappedOnEnter = overlapped;
    frame.inRunOnEnter =
        runState_.load(std::memory_order_relaxed) == RunState::kRunning;
    frame.numOverlapsOnEnter = numOverlapsOnEnter;
    // Sampled last, so that as little of this function as possible runs
    // between the sample and the operator.
    frame.enter = source_->sample();
    return index;
  }
  return kNoFrame;
}

void MemoryTrafficListener::onExit(
    const exec::OperatorCallInfo& info,
    uint64_t token,
    bool threw) noexcept {
  if (!available_) {
    return;
  }
  // Sampled first, for the same reason the entry is sampled last.
  const auto exit = source_->sample();
  const auto numOverlaps = numOverlaps_.load();
  numInFlight_.fetch_sub(1);

  auto& cell = shards_[info.driverId % shards_.size()][cellIndex(
      info.pipelineId, info.operatorId, info.method)];
  increment(cell.numCalls);
  if (threw) {
    increment(cell.numThrows);
  }
  const bool running =
      runState_.load(std::memory_order_relaxed) == RunState::kRunning;
  if (token == kNoFrame) {
    increment(cell.numDroppedCalls);
    return;
  }

  auto& frame = frames_[token];
  const auto enter = frame.enter;
  const bool overlapped =
      frame.overlappedOnEnter || frame.numOverlapsOnEnter != numOverlaps;
  const bool inRun = frame.inRunOnEnter && running;
  frame.inUse.store(false, std::memory_order_release);

  if (overlapped) {
    increment(cell.numOverlappedCalls);
  }
  if (!inRun) {
    increment(cell.numOutsideRunCalls);
    return;
  }
  if (!enter.bytesValid || !exit.bytesValid) {
    increment(cell.numFailedReads);
    return;
  }
  if (exit.readBytes < enter.readBytes || exit.writeBytes < enter.writeBytes) {
    increment(cell.numBackwardCounters);
    return;
  }
  if (!enter.timeValid || !exit.timeValid ||
      exit.monotonicNanos <= enter.monotonicNanos ||
      exit.beginNanos > exit.monotonicNanos ||
      exit.beginNanos < enter.monotonicNanos) {
    increment(cell.numInvalidTimes);
    return;
  }
  increment(cell.numSampledCalls);
  increment(cell.readBytes, exit.readBytes - enter.readBytes);
  increment(cell.writeBytes, exit.writeBytes - enter.writeBytes);
  increment(cell.nanos, exit.monotonicNanos - enter.monotonicNanos);
  increment(cell.samplingNanos, exit.monotonicNanos - exit.beginNanos);
}

void MemoryTrafficListener::startRun() {
  VELOX_CHECK(
      runState_.load() == RunState::kNotStarted,
      "startRun() must be called once: a listener measures one run");
  runStart_ = source_->sample();
  runState_.store(RunState::kRunning);
}

void MemoryTrafficListener::finishRun() {
  VELOX_CHECK(
      runState_.load() == RunState::kRunning,
      "finishRun() must be called once, after startRun()");
  // Ended before the sample, so that a call exiting on another thread while
  // the sample is taken, such as a close(), counts as outside of the run.
  runState_.store(RunState::kFinished);
  runFinish_ = source_->sample();
}

void MemoryTrafficListener::addCells(size_t index, Traffic& traffic) const {
  for (const auto& shard : shards_) {
    const auto& cell = shard[index];
    traffic.numCalls += cell.numCalls.load(std::memory_order_relaxed);
    traffic.numThrows += cell.numThrows.load(std::memory_order_relaxed);
    traffic.numSampledCalls +=
        cell.numSampledCalls.load(std::memory_order_relaxed);
    traffic.readBytes += cell.readBytes.load(std::memory_order_relaxed);
    traffic.writeBytes += cell.writeBytes.load(std::memory_order_relaxed);
    traffic.nanos += cell.nanos.load(std::memory_order_relaxed);
    traffic.samplingNanos += cell.samplingNanos.load(std::memory_order_relaxed);
    traffic.numDroppedCalls +=
        cell.numDroppedCalls.load(std::memory_order_relaxed);
    traffic.numOutsideRunCalls +=
        cell.numOutsideRunCalls.load(std::memory_order_relaxed);
    traffic.numFailedReads +=
        cell.numFailedReads.load(std::memory_order_relaxed);
    traffic.numBackwardCounters +=
        cell.numBackwardCounters.load(std::memory_order_relaxed);
    traffic.numInvalidTimes +=
        cell.numInvalidTimes.load(std::memory_order_relaxed);
    traffic.numOverlappedCalls +=
        cell.numOverlappedCalls.load(std::memory_order_relaxed);
  }
}

MemoryTrafficListener::Traffic MemoryTrafficListener::traffic(
    int32_t pipelineId,
    int32_t operatorId,
    exec::OperatorMethod method) const {
  Traffic traffic;
  const auto index = cellIndex(pipelineId, operatorId, method);
  if (index != numCellsPerShard_ - 1) {
    addCells(index, traffic);
  }
  return traffic;
}

MemoryTrafficListener::Traffic MemoryTrafficListener::operatorTraffic(
    int32_t pipelineId,
    int32_t operatorId) const {
  Traffic traffic;
  const auto first = cellIndex(pipelineId, operatorId, exec::OperatorMethod{0});
  if (first != numCellsPerShard_ - 1) {
    for (auto i = 0; i < exec::kNumOperatorMethods; ++i) {
      addCells(first + i, traffic);
    }
  }
  return traffic;
}

MemoryTrafficListener::Traffic MemoryTrafficListener::totals() const {
  Traffic traffic;
  for (size_t i = 0; i < numCellsPerShard_; ++i) {
    addCells(i, traffic);
  }
  return traffic;
}

MemoryTrafficListener::Reconciliation MemoryTrafficListener::reconcile() const {
  if (!available_) {
    Reconciliation result;
    result.invalidReason =
        fmt::format("unavailable: {}", source_->unavailableReason());
    return result;
  }
  if (runState_.load() != RunState::kFinished) {
    Reconciliation result;
    result.invalidReason =
        "startRun() and finishRun() must both be called before reconcile()";
    return result;
  }
  return reconcile(runStart_, runFinish_, totals());
}

// static
MemoryTrafficListener::Reconciliation MemoryTrafficListener::reconcile(
    const MemoryTrafficSample& start,
    const MemoryTrafficSample& finish,
    const Traffic& attributed) {
  Reconciliation result;
  if (!start.bytesValid) {
    result.invalidReason = "The counters could not be read at the run's start";
  } else if (!finish.bytesValid) {
    result.invalidReason = "The counters could not be read at the run's end";
  } else if (finish.readBytes < start.readBytes) {
    result.invalidReason = "The read counter went backwards over the run";
  } else if (finish.writeBytes < start.writeBytes) {
    result.invalidReason = "The write counter went backwards over the run";
  } else if (!start.timeValid) {
    result.invalidReason = "The clock could not be read at the run's start";
  } else if (!finish.timeValid) {
    result.invalidReason = "The clock could not be read at the run's end";
  } else if (finish.monotonicNanos <= start.monotonicNanos) {
    result.invalidReason = "The clock did not advance over the run";
  }
  if (!result.invalidReason.empty()) {
    return result;
  }

  result.valid = true;
  result.attributable = attributed.numOverlappedCalls == 0;
  result.totalReadBytes = finish.readBytes - start.readBytes;
  result.totalWriteBytes = finish.writeBytes - start.writeBytes;
  result.totalNanos = finish.monotonicNanos - start.monotonicNanos;
  result.attributedReadBytes = attributed.readBytes;
  result.attributedWriteBytes = attributed.writeBytes;
  subtract(
      result.totalReadBytes,
      result.attributedReadBytes,
      result.unattributedReadBytes,
      result.overAttributedReadBytes);
  subtract(
      result.totalWriteBytes,
      result.attributedWriteBytes,
      result.unattributedWriteBytes,
      result.overAttributedWriteBytes);
  return result;
}

} // namespace facebook::velox::memtraffic
