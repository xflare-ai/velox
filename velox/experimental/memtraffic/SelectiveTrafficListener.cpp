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

#include "velox/experimental/memtraffic/SelectiveTrafficListener.h"

#include <bit>

#include "velox/common/base/Exceptions.h"
#include "velox/exec/Task.h"

namespace facebook::velox::memtraffic {
namespace {

// Token of a call selected with certainty that found no free frame.
constexpr uint64_t kNoFrame{~0ULL};
// Token of a call that was not selected.
constexpr uint64_t kUnselected{~0ULL - 1};
// Token of a call selected by a draw that found no free frame. Tokens below
// this are frame indices.
constexpr uint64_t kNoFrameDrawn{~0ULL - 2};

// The listener serves one serial task, so a counter has one writer. A load
// and a store are cheaper than an atomic add and lose nothing.
void increment(std::atomic_uint64_t& counter, uint64_t value = 1) {
  counter.store(
      counter.load(std::memory_order_relaxed) + value,
      std::memory_order_relaxed);
}

uint64_t load(const std::atomic_uint64_t& counter) {
  return counter.load(std::memory_order_relaxed);
}

// The finalizer of splitmix64: every input bit changes every output bit with
// probability one half.
uint64_t mix(uint64_t value) {
  value ^= value >> 30;
  value *= 0xbf58476d1ce4e5b9ULL;
  value ^= value >> 27;
  value *= 0x94d049bb133111ebULL;
  value ^= value >> 31;
  return value;
}

// Returns the hash of a stratum's key: each field is mixed in before the
// next, so that no two fields can cancel or trade places.
uint64_t drawPrefix(
    uint64_t seed,
    int32_t pipelineId,
    int32_t operatorId,
    exec::OperatorMethod method) {
  auto hash = mix(seed);
  hash = mix(hash ^ static_cast<uint32_t>(pipelineId));
  hash = mix(hash ^ static_cast<uint32_t>(operatorId));
  return mix(hash ^ static_cast<uint64_t>(method));
}

std::vector<uint64_t> toVector(
    const std::unique_ptr<std::atomic_uint64_t[]>& values,
    int32_t size) {
  std::vector<uint64_t> result;
  result.reserve(size);
  for (auto i = 0; i < size; ++i) {
    result.push_back(load(values[i]));
  }
  return result;
}

} // namespace

SelectiveTrafficListener::SelectiveTrafficListener(
    std::shared_ptr<MemoryTrafficSource> source)
    : SelectiveTrafficListener(std::move(source), Options{}) {}

SelectiveTrafficListener::SelectiveTrafficListener(
    std::shared_ptr<MemoryTrafficSource> source,
    const Options& options)
    : source_{std::move(source)},
      options_{options},
      available_{source_ != nullptr && source_->available()},
      numCounters_{source_ != nullptr ? source_->numCounters() : 0},
      drawBound_{
          options.selection.oneIn > 1 ? ~0ULL / options.selection.oneIn + 1
                                      : 0},
      numCells_{
          static_cast<size_t>(options.maxPipelines) * options.maxOperators *
              exec::kNumOperatorMethods +
          1} {
  VELOX_CHECK_NOT_NULL(source_);
  VELOX_CHECK_GT(options_.maxPipelines, 0);
  VELOX_CHECK_GT(options_.maxOperators, 0);
  VELOX_CHECK_GT(options_.numFrames, 0);
  VELOX_CHECK_GE(options_.numKeptOrdinals, 0);
  VELOX_CHECK_GE(options_.maxCallRecords, 0);
  VELOX_CHECK_GT(options_.selection.oneIn, 0);
  VELOX_CHECK_LE(numCounters_, kMaxTrafficCounters);
  cells_ = std::make_unique<Cell[]>(numCells_);
  for (size_t i = 0; i < numCells_; ++i) {
    auto& cell = cells_[i];
    if (i + 1 < numCells_) {
      const auto operatorIndex = i / exec::kNumOperatorMethods;
      cell.drawPrefix = drawPrefix(
          options_.selection.seed,
          operatorIndex / options_.maxOperators,
          operatorIndex % options_.maxOperators,
          static_cast<exec::OperatorMethod>(i % exec::kNumOperatorMethods));
    }
    for (auto* sums : {&cell.certain, &cell.drawn}) {
      sums->counts = std::make_unique<std::atomic_uint64_t[]>(numCounters_);
      for (auto j = 0; j < numCounters_; ++j) {
        sums->counts[j] = 0;
      }
    }
    cell.firstSelectedOrdinals =
        std::make_unique<std::atomic_uint64_t[]>(options_.numKeptOrdinals);
    for (auto j = 0; j < options_.numKeptOrdinals; ++j) {
      cell.firstSelectedOrdinals[j] = 0;
    }
  }
  frames_ = std::make_unique<Frame[]>(options_.numFrames);
  enterSamplingHistogram_ =
      std::make_unique<std::atomic_uint64_t[]>(kNumTimeBuckets);
  exitSamplingHistogram_ =
      std::make_unique<std::atomic_uint64_t[]>(kNumTimeBuckets);
  for (auto i = 0; i < kNumTimeBuckets; ++i) {
    enterSamplingHistogram_[i] = 0;
    exitSamplingHistogram_[i] = 0;
  }
  runStartCounts_.resize(numCounters_);
  runFinishCounts_.resize(numCounters_);
  if (options_.maxCallRecords > 0) {
    // Value-initialized, which touches every page before the run.
    callRecords_ = std::make_unique<CallRecord[]>(options_.maxCallRecords);
    callRecordCounts_ =
        std::make_unique<uint64_t[]>(options_.maxCallRecords * numCounters_);
  }
}

// static
const char* SelectiveTrafficListener::callOutcomeName(CallOutcome outcome) {
  switch (outcome) {
    case CallOutcome::kValid:
      return "valid";
    case CallOutcome::kOutsideRun:
      return "outside_run";
    case CallOutcome::kFailedRead:
      return "failed_read";
    case CallOutcome::kBackwardCounters:
      return "backward_counters";
    case CallOutcome::kInvalidTime:
      return "invalid_time";
  }
  return "";
}

// static
bool SelectiveTrafficListener::producedOutput(
    const CallRecord& record,
    bool isLastOperator) {
  if (record.method != exec::OperatorMethod::kGetOutput || !record.hasNext) {
    return false;
  }
  const bool samePipeline = record.nextPipelineId == record.pipelineId;
  if (samePipeline && record.nextOperatorId == record.operatorId + 1 &&
      record.nextMethod == exec::OperatorMethod::kAddInput) {
    return true;
  }
  if (!isLastOperator) {
    return false;
  }
  return !(
      samePipeline && record.nextOperatorId == record.operatorId &&
      record.nextMethod == exec::OperatorMethod::kIsFinished);
}

// static
bool SelectiveTrafficListener::attach(
    const std::shared_ptr<SelectiveTrafficListener>& listener,
    exec::Task& task,
    std::string& reason) {
  VELOX_CHECK_NOT_NULL(listener);
  if (!listener->available()) {
    reason =
        fmt::format("unavailable: {}", listener->source_->unavailableReason());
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

// static
uint64_t SelectiveTrafficListener::drawValue(
    uint64_t seed,
    int32_t pipelineId,
    int32_t operatorId,
    exec::OperatorMethod method,
    uint64_t ordinal) {
  return mix(drawPrefix(seed, pipelineId, operatorId, method) ^ ordinal);
}

// static
bool SelectiveTrafficListener::draw(
    uint64_t seed,
    int32_t pipelineId,
    int32_t operatorId,
    exec::OperatorMethod method,
    uint64_t ordinal,
    uint32_t oneIn) {
  VELOX_CHECK_GT(oneIn, 0);
  if (oneIn == 1) {
    return true;
  }
  return drawValue(seed, pipelineId, operatorId, method, ordinal) <
      ~0ULL / oneIn + 1;
}

size_t SelectiveTrafficListener::cellIndex(
    int32_t pipelineId,
    int32_t operatorId,
    exec::OperatorMethod method) const {
  if (pipelineId < 0 || pipelineId >= options_.maxPipelines || operatorId < 0 ||
      operatorId >= options_.maxOperators) {
    return numCells_ - 1;
  }
  return (static_cast<size_t>(pipelineId) * options_.maxOperators +
          operatorId) *
      exec::kNumOperatorMethods +
      static_cast<size_t>(method);
}

MemoryTrafficSample SelectiveTrafficListener::sample(
    uint64_t* counts) noexcept {
  numSnapshots_.fetch_add(1, std::memory_order_relaxed);
  return numCounters_ > 0 ? source_->sampleCounters(counts) : source_->sample();
}

uint64_t SelectiveTrafficListener::onEnter(
    const exec::OperatorCallInfo& info) noexcept {
  if (!available_) {
    return kUnselected;
  }
  if (auto* previous = awaitingNext_.load(std::memory_order_relaxed)) {
    previous->nextPipelineId = info.pipelineId;
    previous->nextOperatorId = info.operatorId;
    previous->nextMethod = info.method;
    previous->hasNext = true;
    awaitingNext_.store(nullptr, std::memory_order_relaxed);
  }
  const auto index = cellIndex(info.pipelineId, info.operatorId, info.method);
  auto& cell = cells_[index];
  const auto ordinal = load(cell.numEnters);
  increment(cell.numEnters);

  // As in MemoryTrafficListener: read before the call is announced, in the
  // default sequentially consistent order the detection depends on.
  const auto numOverlapsOnEnter = numOverlaps_.load();
  const bool overlapped = numInFlight_.fetch_add(1) > 0;
  if (overlapped) {
    numOverlaps_.fetch_add(1);
    increment(cell.numOverlapped);
  }

  // The decision, made once and before any sample.
  const auto& selection = options_.selection;
  bool selected{false};
  bool certain{true};
  switch (selection.kind) {
    case SelectionKind::kNone:
      break;
    case SelectionKind::kAll:
      selected = true;
      break;
    case SelectionKind::kMethods:
      selected =
          (selection.methodMask >> static_cast<uint32_t>(info.method)) & 1;
      break;
    case SelectionKind::kRandom:
      if (selection.oneIn == 1 || ordinal < selection.certainFirst) {
        selected = true;
      } else {
        certain = false;
        // The overflow cell stands for many strata and has no prefix.
        const auto value = index + 1 < numCells_
            ? mix(cell.drawPrefix ^ ordinal)
            : drawValue(
                  selection.seed,
                  info.pipelineId,
                  info.operatorId,
                  info.method,
                  ordinal);
        selected = value < drawBound_;
      }
      break;
  }
  if (!selected) {
    return kUnselected;
  }

  const size_t numFrames = options_.numFrames;
  for (size_t frameIndex = 0; frameIndex < numFrames; ++frameIndex) {
    auto& frame = frames_[frameIndex];
    if (frame.inUse.exchange(true, std::memory_order_acquire)) {
      continue;
    }
    frame.overlappedOnEnter = overlapped;
    frame.inRunOnEnter =
        runState_.load(std::memory_order_relaxed) == RunState::kRunning;
    frame.certain = certain;
    frame.numOverlapsOnEnter = numOverlapsOnEnter;
    frame.ordinal = ordinal;
    // Sampled last, so that as little of this function as possible runs
    // between the sample and the operator.
    frame.enter = sample(frame.enterCounts);
    return frameIndex;
  }
  return certain ? kNoFrame : kNoFrameDrawn;
}

void SelectiveTrafficListener::onExit(
    const exec::OperatorCallInfo& info,
    uint64_t token,
    bool threw) noexcept {
  if (!available_) {
    return;
  }
  auto& cell = cells_[cellIndex(info.pipelineId, info.operatorId, info.method)];
  if (token == kUnselected) {
    numInFlight_.fetch_sub(1);
    increment(cell.numExits);
    increment(cell.numUnselected);
    if (options_.selection.kind == SelectionKind::kRandom) {
      // It lost a draw. The other policies exclude a call without one.
      increment(cell.drawn.numEligible);
    }
    if (threw) {
      increment(cell.numThrows);
    }
    return;
  }

  // Sampled first, for the same reason the entry is sampled last.
  uint64_t exitCounts[kMaxTrafficCounters];
  MemoryTrafficSample exit;
  const bool hasFrame = token < kNoFrameDrawn;
  if (hasFrame) {
    exit = sample(exitCounts);
  }
  const auto numOverlaps = numOverlaps_.load();
  numInFlight_.fetch_sub(1);
  increment(cell.numExits);
  increment(cell.numSelected);
  if (threw) {
    increment(cell.numThrows);
  }
  const bool certain = hasFrame ? frames_[token].certain : token == kNoFrame;
  auto& sums = certain ? cell.certain : cell.drawn;
  increment(sums.numEligible);
  increment(sums.numSelected);
  if (!hasFrame) {
    increment(cell.numDropped);
    return;
  }

  auto& frame = frames_[token];
  const auto& enter = frame.enter;
  const auto ordinal = frame.ordinal;
  if (enter.timeValid && enter.beginNanos <= enter.monotonicNanos) {
    increment(
        enterSamplingHistogram_[std::bit_width(
            enter.monotonicNanos - enter.beginNanos)]);
  }
  if (exit.timeValid && exit.beginNanos <= exit.monotonicNanos) {
    increment(
        exitSamplingHistogram_[std::bit_width(
            exit.monotonicNanos - exit.beginNanos)]);
  }
  const bool inRun = frame.inRunOnEnter &&
      runState_.load(std::memory_order_relaxed) == RunState::kRunning;
  if (!frame.overlappedOnEnter && frame.numOverlapsOnEnter != numOverlaps) {
    // Another call was entered during this one.
    increment(cell.numOverlapped);
  }

  const auto numSelected = load(cell.numSelected);
  if (numSelected <= static_cast<uint64_t>(options_.numKeptOrdinals)) {
    cell.firstSelectedOrdinals[numSelected - 1].store(
        ordinal, std::memory_order_relaxed);
  }
  cell.selectedDigest.store(
      mix(load(cell.selectedDigest) ^ mix(ordinal + 1)),
      std::memory_order_relaxed);

  bool backward =
      exit.readBytes < enter.readBytes || exit.writeBytes < enter.writeBytes;
  for (auto i = 0; i < numCounters_; ++i) {
    backward |= exitCounts[i] < frame.enterCounts[i];
  }
  CallOutcome outcome{CallOutcome::kValid};
  if (!inRun) {
    outcome = CallOutcome::kOutsideRun;
    increment(cell.numOutsideRun);
  } else if (!enter.bytesValid || !exit.bytesValid) {
    outcome = CallOutcome::kFailedRead;
    increment(cell.numFailedReads);
  } else if (backward) {
    outcome = CallOutcome::kBackwardCounters;
    increment(cell.numBackwardCounters);
  } else if (
      !enter.timeValid || !exit.timeValid ||
      exit.monotonicNanos <= enter.monotonicNanos ||
      exit.beginNanos > exit.monotonicNanos ||
      exit.beginNanos < enter.monotonicNanos ||
      enter.beginNanos > enter.monotonicNanos) {
    outcome = CallOutcome::kInvalidTime;
    increment(cell.numInvalidTimes);
  } else {
    increment(sums.numSamples);
    increment(sums.readBytes, exit.readBytes - enter.readBytes);
    increment(sums.writeBytes, exit.writeBytes - enter.writeBytes);
    increment(sums.nanos, exit.monotonicNanos - enter.monotonicNanos);
    increment(sums.enterSamplingNanos, enter.monotonicNanos - enter.beginNanos);
    increment(sums.exitSamplingNanos, exit.monotonicNanos - exit.beginNanos);
    for (auto i = 0; i < numCounters_; ++i) {
      increment(sums.counts[i], exitCounts[i] - frame.enterCounts[i]);
    }
  }

  if (callRecords_ != nullptr) {
    const auto recordIndex = load(numCallRecords_);
    if (recordIndex >= static_cast<uint64_t>(options_.maxCallRecords)) {
      increment(numCallRecordsDropped_);
    } else {
      auto& record = callRecords_[recordIndex];
      record.pipelineId = info.pipelineId;
      record.operatorId = info.operatorId;
      record.method = info.method;
      record.certain = certain;
      record.outcome = outcome;
      record.hasNext = false;
      record.ordinal = ordinal;
      record.selectedOrdinal = numSelected - 1;
      record.enterBeginNanos = enter.beginNanos;
      record.enterEndNanos = enter.monotonicNanos;
      record.exitBeginNanos = exit.beginNanos;
      record.exitEndNanos = exit.monotonicNanos;
      // Differences of counters are kept only where they mean something.
      const bool hasBytes = enter.bytesValid && exit.bytesValid && !backward;
      record.readBytes = hasBytes ? exit.readBytes - enter.readBytes : 0;
      record.writeBytes = hasBytes ? exit.writeBytes - enter.writeBytes : 0;
      auto* counts = callRecordCounts_.get() + recordIndex * numCounters_;
      for (auto i = 0; i < numCounters_; ++i) {
        counts[i] = hasBytes ? exitCounts[i] - frame.enterCounts[i] : 0;
      }
      increment(numCallRecords_);
      awaitingNext_.store(&record, std::memory_order_relaxed);
    }
  }
  frame.inUse.store(false, std::memory_order_release);
}

void SelectiveTrafficListener::startRun() {
  VELOX_CHECK(
      runState_.load() == RunState::kNotStarted,
      "startRun() must be called once: a listener measures one run");
  runStart_ = sample(runStartCounts_.data());
  runState_.store(RunState::kRunning);
}

void SelectiveTrafficListener::finishRun() {
  VELOX_CHECK(
      runState_.load() == RunState::kRunning,
      "finishRun() must be called once, after startRun()");
  runState_.store(RunState::kFinished);
  runFinish_ = sample(runFinishCounts_.data());
}

const SelectiveTrafficListener::CallRecord&
SelectiveTrafficListener::callRecord(uint64_t index) const {
  VELOX_CHECK_LT(index, numCallRecords());
  return callRecords_[index];
}

const uint64_t* SelectiveTrafficListener::callRecordCounts(
    uint64_t index) const {
  VELOX_CHECK_LT(index, numCallRecords());
  return numCounters_ > 0 ? callRecordCounts_.get() + index * numCounters_
                          : nullptr;
}

uint64_t SelectiveTrafficListener::callRecordsDigest() const {
  uint64_t digest{0};
  const auto add = [&](uint64_t value) {
    digest = mix(digest ^ mix(value + 1));
  };
  const auto numRecords = numCallRecords();
  for (uint64_t i = 0; i < numRecords; ++i) {
    const auto& record = callRecords_[i];
    add(static_cast<uint32_t>(record.pipelineId));
    add(static_cast<uint32_t>(record.operatorId));
    add(static_cast<uint64_t>(record.method));
    add(record.certain);
    add(static_cast<uint64_t>(record.outcome));
    add(record.ordinal);
    add(record.selectedOrdinal);
    add(record.enterBeginNanos);
    add(record.enterEndNanos);
    add(record.exitBeginNanos);
    add(record.exitEndNanos);
    add(record.readBytes);
    add(record.writeBytes);
    for (auto j = 0; j < numCounters_; ++j) {
      add(callRecordCounts_[i * numCounters_ + j]);
    }
  }
  return digest;
}

SelectiveTrafficListener::Sums SelectiveTrafficListener::toSums(
    const SumCells& cells) const {
  Sums sums;
  sums.numEligible = load(cells.numEligible);
  sums.numSelected = load(cells.numSelected);
  sums.numSamples = load(cells.numSamples);
  sums.readBytes = load(cells.readBytes);
  sums.writeBytes = load(cells.writeBytes);
  sums.nanos = load(cells.nanos);
  sums.enterSamplingNanos = load(cells.enterSamplingNanos);
  sums.exitSamplingNanos = load(cells.exitSamplingNanos);
  sums.counts.reserve(numCounters_);
  for (auto i = 0; i < numCounters_; ++i) {
    sums.counts.push_back(load(cells.counts[i]));
  }
  return sums;
}

std::vector<SelectiveTrafficListener::Stratum>
SelectiveTrafficListener::strata() const {
  const auto& selection = options_.selection;
  std::vector<Stratum> result;
  for (size_t index = 0; index < numCells_; ++index) {
    const auto& cell = cells_[index];
    if (load(cell.numEnters) == 0) {
      continue;
    }
    Stratum stratum;
    if (index == numCells_ - 1) {
      stratum.pipelineId = -1;
      stratum.operatorId = -1;
    } else {
      const auto methodIndex = index % exec::kNumOperatorMethods;
      const auto operatorIndex = index / exec::kNumOperatorMethods;
      stratum.method = static_cast<exec::OperatorMethod>(methodIndex);
      stratum.operatorId = operatorIndex % options_.maxOperators;
      stratum.pipelineId = operatorIndex / options_.maxOperators;
    }
    stratum.numEnters = load(cell.numEnters);
    stratum.numExits = load(cell.numExits);
    stratum.numThrows = load(cell.numThrows);
    stratum.numUnselected = load(cell.numUnselected);
    stratum.numSelected = load(cell.numSelected);
    stratum.numDropped = load(cell.numDropped);
    stratum.numOutsideRun = load(cell.numOutsideRun);
    stratum.numFailedReads = load(cell.numFailedReads);
    stratum.numBackwardCounters = load(cell.numBackwardCounters);
    stratum.numInvalidTimes = load(cell.numInvalidTimes);
    stratum.numOverlapped = load(cell.numOverlapped);
    stratum.selectedDigest = load(cell.selectedDigest);
    switch (selection.kind) {
      case SelectionKind::kNone:
        stratum.inclusionProbability = 0;
        break;
      case SelectionKind::kAll:
        stratum.inclusionProbability = 1;
        break;
      case SelectionKind::kMethods:
        stratum.inclusionProbability =
            (selection.methodMask >> static_cast<uint32_t>(stratum.method)) & 1;
        break;
      case SelectionKind::kRandom:
        stratum.inclusionProbability = 1.0 / selection.oneIn;
        break;
    }
    stratum.certain = toSums(cell.certain);
    stratum.drawn = toSums(cell.drawn);
    const auto numKept =
        std::min<uint64_t>(stratum.numSelected, options_.numKeptOrdinals);
    for (uint64_t i = 0; i < numKept; ++i) {
      stratum.firstSelectedOrdinals.push_back(
          load(cell.firstSelectedOrdinals[i]));
    }
    result.push_back(std::move(stratum));
  }
  return result;
}

std::vector<uint64_t> SelectiveTrafficListener::enterSamplingHistogram() const {
  return toVector(enterSamplingHistogram_, kNumTimeBuckets);
}

std::vector<uint64_t> SelectiveTrafficListener::exitSamplingHistogram() const {
  return toVector(exitSamplingHistogram_, kNumTimeBuckets);
}

SelectiveTrafficListener::RunCheck SelectiveTrafficListener::check() const {
  RunCheck result;
  if (!available_) {
    result.invalidReason =
        fmt::format("unavailable: {}", source_->unavailableReason());
    return result;
  }
  if (runState_.load() != RunState::kFinished) {
    result.invalidReason =
        "startRun() and finishRun() must both be called before check()";
    return result;
  }
  if (!runStart_.bytesValid) {
    result.invalidReason = "The counters could not be read at the run's start";
  } else if (!runFinish_.bytesValid) {
    result.invalidReason = "The counters could not be read at the run's end";
  } else if (
      runFinish_.readBytes < runStart_.readBytes ||
      runFinish_.writeBytes < runStart_.writeBytes) {
    result.invalidReason = "A counter went backwards over the run";
  } else if (
      !runStart_.timeValid || !runFinish_.timeValid ||
      runFinish_.monotonicNanos <= runStart_.monotonicNanos) {
    result.invalidReason = "The clock did not advance over the run";
  }
  for (auto i = 0; i < numCounters_ && result.invalidReason.empty(); ++i) {
    if (runFinishCounts_[i] < runStartCounts_[i]) {
      result.invalidReason =
          fmt::format("A counter went backwards over the run: counter {}", i);
    }
  }
  if (!result.invalidReason.empty()) {
    return result;
  }
  for (const auto& stratum : strata()) {
    const auto name = fmt::format(
        "pipeline {} operator {} {}",
        stratum.pipelineId,
        stratum.operatorId,
        exec::operatorMethodName(stratum.method));
    if (stratum.pipelineId < 0) {
      result.invalidReason = fmt::format(
          "Calls outside of the tracked pipelines and operators: {}",
          stratum.numEnters);
    } else if (stratum.numEnters != stratum.numExits) {
      result.invalidReason = fmt::format(
          "Unbalanced calls, {} entered and {} exited: {}",
          stratum.numEnters,
          stratum.numExits,
          name);
    } else if (stratum.numOverlapped > 0) {
      result.invalidReason = fmt::format(
          "Calls overlapped, so their traffic cannot be told apart: {} of {}",
          stratum.numOverlapped,
          name);
    } else if (stratum.numDropped > 0) {
      result.invalidReason = fmt::format(
          "Selected calls found no free frame: {} of {}",
          stratum.numDropped,
          name);
    } else if (stratum.numOutsideRun > 0) {
      result.invalidReason = fmt::format(
          "Selected calls ran outside of the run: {} of {}",
          stratum.numOutsideRun,
          name);
    }
    if (!result.invalidReason.empty()) {
      return result;
    }
  }
  result.valid = true;
  return result;
}

} // namespace facebook::velox::memtraffic
