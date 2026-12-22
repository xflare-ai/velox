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

#pragma once

#include <atomic>
#include <memory>
#include <string>
#include <vector>

#include "velox/exec/OperatorCallListener.h"
#include "velox/experimental/memtraffic/MemoryTrafficSource.h"

namespace facebook::velox::exec {
class Task;
}

namespace facebook::velox::memtraffic {

/// Samples a MemoryTrafficSource around some of the operator calls of a
/// serial task, chosen by a Selection, and keeps what it measured per
/// stratum: one (pipeline, operator, method).
///
/// A sample of the source costs microseconds, far more than most operator
/// calls. Sampling a known fraction of the calls of each stratum costs that
/// fraction and still gives an estimate of the stratum's traffic: the sum
/// over the sampled calls divided by the probability that a call is sampled.
///
/// The decision is made once, when the call is entered and before anything is
/// sampled, from the stratum, the number of earlier calls of the stratum (the
/// ordinal) and the seed. See draw(). The token returned from onEnter()
/// carries it, so onExit() samples exactly the calls whose entry was sampled.
/// A call that is not selected is counted and otherwise costs a few
/// instructions. It is not a dropped call, which is a selected call that
/// found no free frame.
///
/// A selected call contributes to the sums of its stratum only if it ran
/// inside the run and both of its samples are valid, with no counter going
/// backwards and the time advancing. Any other selected call is counted in
/// exactly one of 'numDropped', 'numOutsideRun', 'numFailedReads',
/// 'numBackwardCounters' and 'numInvalidTimes'. The estimate of a stratum
/// with such a call is incomplete: it is the sum over the valid samples and
/// is never scaled up to stand for the failed ones.
///
/// One listener measures one run, between startRun() and finishRun(), which
/// sample the source with the count of every counter. check() says whether
/// the run can be used.
///
/// With 'maxCallRecords' the listener also keeps one CallRecord per selected
/// call that had a frame, in arrays made and touched at construction: when
/// each of its two samples began and ended, what each counter moved and which
/// call the driver made next. The sums do not depend on the records.
///
/// Serial tasks only, like MemoryTrafficListener, and for the same reason:
/// the counters are shared by all threads. Calls that overlap are detected
/// and make the run invalid. The callbacks take no lock and do not allocate.
/// Read the results after the task's drivers have closed.
class SelectiveTrafficListener final : public exec::OperatorCallListener {
 public:
  /// Which calls are sampled.
  enum class SelectionKind {
    /// No call. Only startRun() and finishRun() sample.
    kNone,
    /// Every call.
    kAll,
    /// Each call with probability 1 / 'oneIn', independently.
    kRandom,
    /// Every call of the methods in 'methodMask', no call of the others.
    kMethods,
  };

  /// The policy of one run.
  struct Selection {
    SelectionKind kind{SelectionKind::kAll};
    /// Seed of the draws of kRandom.
    uint64_t seed{0};
    /// kRandom samples one call in this many. One samples every call, without
    /// drawing.
    uint32_t oneIn{64};
    /// kRandom samples the first this many calls of each stratum with
    /// certainty. The calls after them are drawn as without it.
    uint32_t certainFirst{0};
    /// kMethods: bit 1 << OperatorMethod of each method to sample.
    uint32_t methodMask{0};
  };

  /// Sizes of the arrays, which are fixed at construction, and the policy.
  struct Options {
    /// Calls with a pipeline id at or above this are counted in one overflow
    /// stratum, which makes the run invalid.
    int32_t maxPipelines{4};
    /// The same for operator ids.
    int32_t maxOperators{16};
    /// Maximum number of selected calls in flight at once. A serial task
    /// needs one per level of nesting.
    int32_t numFrames{8};
    /// Number of ordinals of selected calls kept per stratum.
    int32_t numKeptOrdinals{16};
    /// Number of selected calls a CallRecord is kept for. Selected calls past
    /// it are counted in numCallRecordsDropped() and enter the sums as the
    /// others do. Zero keeps no record.
    int64_t maxCallRecords{0};
    Selection selection;
  };

  /// What became of a selected call that had a frame. Exactly one applies,
  /// in the order the listener checks them.
  enum class CallOutcome : uint8_t {
    /// Both samples are valid: the call is in the sums of its stratum.
    kValid,
    /// Entered before startRun() or exited after finishRun().
    kOutsideRun,
    /// A sample had no valid counters.
    kFailedRead,
    /// A counter was lower on exit.
    kBackwardCounters,
    /// The clock was not valid or did not advance.
    kInvalidTime,
  };

  /// Returns "valid", "outside_run", "failed_read", "backward_counters" or
  /// "invalid_time".
  static const char* callOutcomeName(CallOutcome outcome);

  /// One selected call, as measured. Times are on the clock of the source.
  struct CallRecord {
    /// -1 for a call of the overflow stratum.
    int32_t pipelineId{0};
    /// -1 for a call of the overflow stratum.
    int32_t operatorId{0};
    exec::OperatorMethod method{exec::OperatorMethod::kInitialize};
    /// True if the call was selected with certainty, false if by a draw.
    bool certain{false};
    CallOutcome outcome{CallOutcome::kValid};
    /// False until another call was entered after this one. The three
    /// members below are meaningful only if true.
    bool hasNext{false};
    /// The call the driver entered next, selected or not. Tells whether a
    /// getOutput() returned a batch. See producedOutput().
    exec::OperatorMethod nextMethod{exec::OperatorMethod::kInitialize};
    int32_t nextPipelineId{0};
    int32_t nextOperatorId{0};
    /// Number of earlier calls of the stratum.
    uint64_t ordinal{0};
    /// Number of earlier selected calls of the stratum.
    uint64_t selectedOrdinal{0};
    /// Begin and end of the sample on entry. The operator runs from
    /// 'enterEndNanos' to 'exitBeginNanos'.
    uint64_t enterBeginNanos{0};
    uint64_t enterEndNanos{0};
    /// Begin and end of the sample on exit.
    uint64_t exitBeginNanos{0};
    uint64_t exitEndNanos{0};
    /// Bytes read from and written to memory between the two samples. Zero
    /// unless both samples have valid counters and none went backwards.
    uint64_t readBytes{0};
    uint64_t writeBytes{0};
  };

  /// Returns true if the call of 'record' is a getOutput() that returned a
  /// batch. This says that output was produced, not how much work the call
  /// did: a getOutput() can work and return nothing. The listener does not
  /// see the batch, so the answer comes from the call the driver made next.
  /// It follows a getOutput() that returned a batch with addInput() of the
  /// next operator, and one that returned none with isBlocked() of the same
  /// operator. For the last operator of a pipeline, 'isLastOperator', it
  /// follows a getOutput() that returned none with isFinished() of the same
  /// operator, and one that returned a batch with anything else. False for
  /// every other method and for a getOutput() that no call followed.
  static bool producedOutput(const CallRecord& record, bool isLastOperator);

  /// Sums over valid samples that share one weight.
  struct Sums {
    /// Calls that were decided in this way: with certainty, or by a draw
    /// whatever its outcome.
    uint64_t numEligible{0};
    /// Calls of 'numEligible' that were selected.
    uint64_t numSelected{0};
    /// Number of valid samples. Less than 'numSelected' if a sample failed.
    uint64_t numSamples{0};
    /// Bytes read from memory during the calls.
    uint64_t readBytes{0};
    /// Bytes written to memory during the calls.
    uint64_t writeBytes{0};
    /// Time from the end of the sample on entry to the end of the sample on
    /// exit: the call and the sample on exit.
    uint64_t nanos{0};
    /// Time the samples on entry took. Not part of 'nanos'.
    uint64_t enterSamplingNanos{0};
    /// Time the samples on exit took. Part of 'nanos'.
    uint64_t exitSamplingNanos{0};
    /// Count of each counter of the source over the calls, as read, before
    /// any conversion to bytes. Empty if the source has no per-counter view.
    std::vector<uint64_t> counts;
  };

  /// What was measured for one (pipeline, operator, method).
  struct Stratum {
    /// -1 for the overflow stratum.
    int32_t pipelineId{0};
    /// -1 for the overflow stratum.
    int32_t operatorId{0};
    exec::OperatorMethod method{exec::OperatorMethod::kInitialize};
    /// Calls entered. Each took the next ordinal, from zero.
    uint64_t numEnters{0};
    /// Calls exited. Differs from 'numEnters' only if the run is broken.
    uint64_t numExits{0};
    /// Calls that exited with an exception.
    uint64_t numThrows{0};
    /// Calls not selected: those that lost their draw, which are in
    /// 'drawn.numEligible', and those the policy excludes, which are in
    /// neither weight class. They were never going to be sampled, which is
    /// not a failure.
    uint64_t numUnselected{0};
    /// Calls selected: 'numEnters' minus 'numUnselected'.
    uint64_t numSelected{0};
    /// Selected calls left out because all frames were in use.
    uint64_t numDropped{0};
    /// Selected calls left out because they were entered before startRun()
    /// or exited after finishRun().
    uint64_t numOutsideRun{0};
    /// Selected calls left out because a sample had no valid counters.
    uint64_t numFailedReads{0};
    /// Selected calls left out because a counter was lower on exit.
    uint64_t numBackwardCounters{0};
    /// Selected calls left out because the clock was not valid or did not
    /// advance.
    uint64_t numInvalidTimes{0};
    /// Calls, selected or not, that ran while another call was in flight.
    uint64_t numOverlapped{0};
    /// Probability that a call past the first 'certainFirst' is selected:
    /// one, zero or 1 / 'oneIn'.
    double inclusionProbability{0};
    /// The valid samples of the calls selected with certainty. Each stands
    /// for itself.
    Sums certain;
    /// The valid samples of the calls selected by a draw. Each stands for
    /// 'oneIn' calls.
    Sums drawn;
    /// Ordinals of the first selected calls, at most 'numKeptOrdinals'.
    std::vector<uint64_t> firstSelectedOrdinals;
    /// Hash over the ordinals of all selected calls, in order. Equal for two
    /// runs that selected the same calls.
    uint64_t selectedDigest{0};

    /// Selected calls with a valid sample.
    uint64_t numValid() const {
      return certain.numSamples + drawn.numSamples;
    }

    /// Selected calls without a valid sample.
    uint64_t numInvalid() const {
      return numSelected - numValid();
    }

    /// True if no call was selected. The stratum then has no estimate,
    /// however many calls it had.
    bool unsampled() const {
      return numSelected == 0;
    }

    /// True if every selected call has a valid sample. If false the
    /// estimates below leave out the failed samples and are too low.
    bool complete() const {
      return numInvalid() == 0;
    }

    /// Estimate of the bytes read during all calls of the stratum: the
    /// certain samples plus 'oneIn' times the drawn samples.
    uint64_t estimatedReadBytes(uint32_t oneIn) const {
      return certain.readBytes + oneIn * drawn.readBytes;
    }

    /// The same for bytes written.
    uint64_t estimatedWriteBytes(uint32_t oneIn) const {
      return certain.writeBytes + oneIn * drawn.writeBytes;
    }

    /// The same for the time of the calls, samples on exit included.
    uint64_t estimatedNanos(uint32_t oneIn) const {
      return certain.nanos + oneIn * drawn.nanos;
    }
  };

  /// Whether the run can be used.
  struct RunCheck {
    bool valid{false};
    /// Why not. Empty if 'valid'.
    std::string invalidReason;
  };

  /// Uses the default Options: every call is sampled.
  explicit SelectiveTrafficListener(
      std::shared_ptr<MemoryTrafficSource> source);

  SelectiveTrafficListener(
      std::shared_ptr<MemoryTrafficSource> source,
      const Options& options);

  /// Sets 'listener' on 'task' and returns true, or returns false with the
  /// cause in 'reason' and leaves the task without a listener if the source
  /// is not available or the task is not in serial execution mode. Call
  /// before the task starts.
  static bool attach(
      const std::shared_ptr<SelectiveTrafficListener>& listener,
      exec::Task& task,
      std::string& reason);

  /// Returns the value the draw of a call is decided on: a 64-bit hash that
  /// takes in the seed, the pipeline, the operator, the method and the
  /// ordinal one after the other, with a mixing step after each. Two strata
  /// never share a sequence, and calls with consecutive ordinals get unrelated
  /// values, so a selection never falls into step with a periodic sequence of
  /// calls.
  static uint64_t drawValue(
      uint64_t seed,
      int32_t pipelineId,
      int32_t operatorId,
      exec::OperatorMethod method,
      uint64_t ordinal);

  /// Returns true if kRandom with 'oneIn' selects the call by its draw:
  /// drawValue() is below 2^64 / 'oneIn'.
  static bool draw(
      uint64_t seed,
      int32_t pipelineId,
      int32_t operatorId,
      exec::OperatorMethod method,
      uint64_t ordinal,
      uint32_t oneIn);

  /// Returns true if the source is available.
  bool available() const noexcept {
    return available_;
  }

  const Selection& selection() const {
    return options_.selection;
  }

  uint64_t onEnter(const exec::OperatorCallInfo& info) noexcept override;

  void onExit(
      const exec::OperatorCallInfo& info,
      uint64_t token,
      bool threw) noexcept override;

  /// Samples the source as the start of the run. Call once, before the task
  /// starts.
  void startRun();

  /// Ends the run and then samples the source. Call once, after the task's
  /// drivers have closed.
  void finishRun();

  /// Returns the sample startRun() took.
  const MemoryTrafficSample& runStart() const {
    return runStart_;
  }

  /// Returns the sample finishRun() took.
  const MemoryTrafficSample& runFinish() const {
    return runFinish_;
  }

  /// Returns the count of each counter at startRun(). Empty if the source has
  /// no per-counter view.
  const std::vector<uint64_t>& runStartCounts() const {
    return runStartCounts_;
  }

  /// Returns the count of each counter at finishRun().
  const std::vector<uint64_t>& runFinishCounts() const {
    return runFinishCounts_;
  }

  /// Returns every stratum that had a call, ordered by pipeline, operator and
  /// method, the overflow stratum last.
  std::vector<Stratum> strata() const;

  /// Returns the number of samples the listener took, those of startRun() and
  /// finishRun() included.
  uint64_t numSnapshots() const {
    return numSnapshots_.load(std::memory_order_relaxed);
  }

  /// Number of buckets of the histograms of sampling times.
  static constexpr int32_t kNumTimeBuckets{65};

  /// Returns how long the samples on entry of the selected calls took.
  /// Bucket 0 counts samples of zero nanoseconds and bucket b those of
  /// [2^(b-1), 2^b) nanoseconds. Every sample with a valid time is counted,
  /// whether or not its call entered the sums.
  std::vector<uint64_t> enterSamplingHistogram() const;

  /// The same for the samples on exit.
  std::vector<uint64_t> exitSamplingHistogram() const;

  /// Returns the number of call records kept, at most 'maxCallRecords'. They
  /// are in the order the calls exited.
  uint64_t numCallRecords() const {
    return numCallRecords_.load(std::memory_order_relaxed);
  }

  /// Returns the number of selected calls with a frame that found the
  /// records full.
  uint64_t numCallRecordsDropped() const {
    return numCallRecordsDropped_.load(std::memory_order_relaxed);
  }

  /// Returns record 'index', which is below numCallRecords(). Read after the
  /// task's drivers have closed.
  const CallRecord& callRecord(uint64_t index) const;

  /// Returns what each counter of the source moved during the call of record
  /// 'index', as read, before any conversion to bytes: numCounters() values
  /// of the source, all zero where the record's bytes are. Null if the
  /// source has no per-counter view.
  const uint64_t* callRecordCounts(uint64_t index) const;

  /// Returns a hash over every kept record and its counts, in order. Equal
  /// for two runs only if they measured the same in every call.
  uint64_t callRecordsDigest() const;

  /// Checks the run. It is not valid if the source is unavailable, if
  /// startRun() and finishRun() were not both called, if a sample of theirs
  /// is not valid or a counter went backwards between them, if a stratum has
  /// a different number of enters and exits, or if a call overlapped another,
  /// was dropped, ran outside of the run or fell into the overflow stratum.
  /// A selected call whose sample failed does not make the run invalid; it
  /// makes its stratum incomplete.
  RunCheck check() const;

 private:
  enum class RunState : int32_t {
    kNotStarted,
    kRunning,
    kFinished,
  };

  // The members mirror Sums.
  struct SumCells {
    std::atomic_uint64_t numEligible{0};
    std::atomic_uint64_t numSelected{0};
    std::atomic_uint64_t numSamples{0};
    std::atomic_uint64_t readBytes{0};
    std::atomic_uint64_t writeBytes{0};
    std::atomic_uint64_t nanos{0};
    std::atomic_uint64_t enterSamplingNanos{0};
    std::atomic_uint64_t exitSamplingNanos{0};
    // 'numCounters_' values.
    std::unique_ptr<std::atomic_uint64_t[]> counts;
  };

  // The members mirror Stratum.
  struct Cell {
    // The hash drawValue() computes for the stratum before the ordinal goes
    // in. Set at construction.
    uint64_t drawPrefix{0};
    std::atomic_uint64_t numEnters{0};
    std::atomic_uint64_t numExits{0};
    std::atomic_uint64_t numThrows{0};
    std::atomic_uint64_t numUnselected{0};
    std::atomic_uint64_t numSelected{0};
    std::atomic_uint64_t numDropped{0};
    std::atomic_uint64_t numOutsideRun{0};
    std::atomic_uint64_t numFailedReads{0};
    std::atomic_uint64_t numBackwardCounters{0};
    std::atomic_uint64_t numInvalidTimes{0};
    std::atomic_uint64_t numOverlapped{0};
    std::atomic_uint64_t selectedDigest{0};
    SumCells certain;
    SumCells drawn;
    // 'numKeptOrdinals' values.
    std::unique_ptr<std::atomic_uint64_t[]> firstSelectedOrdinals;
  };

  // State of one selected call in flight.
  struct alignas(64) Frame {
    std::atomic_bool inUse{false};
    bool overlappedOnEnter{false};
    bool inRunOnEnter{false};
    // True if the call was selected with certainty.
    bool certain{false};
    uint64_t numOverlapsOnEnter{0};
    uint64_t ordinal{0};
    MemoryTrafficSample enter;
    uint64_t enterCounts[kMaxTrafficCounters];
  };

  // Returns the index of the cell of the call, or 'numCells_ - 1', the
  // overflow cell, if the ids are outside of the tracked range.
  size_t cellIndex(
      int32_t pipelineId,
      int32_t operatorId,
      exec::OperatorMethod method) const;

  // Samples the source with its counts if it has a per-counter view.
  MemoryTrafficSample sample(uint64_t* counts) noexcept;

  Sums toSums(const SumCells& cells) const;

  const std::shared_ptr<MemoryTrafficSource> source_;
  const Options options_;
  const bool available_;
  // Number of counters of the source, zero if it has no per-counter view.
  const int32_t numCounters_;
  // 2^64 / oneIn, the bound a draw value must be below.
  const uint64_t drawBound_;
  const size_t numCells_;
  std::unique_ptr<Cell[]> cells_;
  std::unique_ptr<Frame[]> frames_;
  // kNumTimeBuckets values each.
  std::unique_ptr<std::atomic_uint64_t[]> enterSamplingHistogram_;
  std::unique_ptr<std::atomic_uint64_t[]> exitSamplingHistogram_;
  std::atomic_int32_t numInFlight_{0};
  std::atomic_uint64_t numOverlaps_{0};
  std::atomic_uint64_t numSnapshots_{0};
  // 'maxCallRecords' records, and 'numCounters_' counts for each.
  std::unique_ptr<CallRecord[]> callRecords_;
  std::unique_ptr<uint64_t[]> callRecordCounts_;
  std::atomic_uint64_t numCallRecords_{0};
  std::atomic_uint64_t numCallRecordsDropped_{0};
  // The record of the selected call that exited last, until the next call is
  // entered and noted in it. Null otherwise.
  std::atomic<CallRecord*> awaitingNext_{nullptr};
  std::atomic<RunState> runState_{RunState::kNotStarted};
  MemoryTrafficSample runStart_;
  MemoryTrafficSample runFinish_;
  std::vector<uint64_t> runStartCounts_;
  std::vector<uint64_t> runFinishCounts_;
};

} // namespace facebook::velox::memtraffic
