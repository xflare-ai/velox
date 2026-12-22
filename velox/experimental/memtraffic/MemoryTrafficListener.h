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

/// Attributes the memory traffic a MemoryTrafficSource reports to operator
/// calls: samples the source when an operator method is entered and when it
/// exits, and adds the difference in bytes and in time to the aggregate of the
/// (pipeline, operator, method).
///
/// The counters behind a source are shared by the whole host. A call is
/// charged with everything that reached memory while it ran, whoever caused
/// it, and is not charged with writebacks of its own data that happen later.
/// Nothing in this class measures that error. Judge it with the rate of the
/// counters while no query runs and with a workload whose traffic is known.
///
/// One listener measures one run, between startRun() and finishRun(). Calls
/// outside of the run are counted in 'numOutsideRunCalls' and contribute
/// nothing else. reconcile() compares the traffic of the run with the sum
/// attributed to its calls. In a serial run the calls and the gaps between
/// them tile the run, so the total is the attributed plus the unattributed
/// traffic by construction. The comparison checks the bookkeeping and gives
/// the share of traffic that fell between calls, which also holds the
/// traffic of every call left out of the sums.
///
/// Serial tasks only. Calls that run at the same time are each charged with
/// the traffic of all of them, so the per-operator numbers of a parallel task
/// mean nothing. attach() refuses a task that is not in serial execution
/// mode. A listener set on a task directly still detects calls that overlap,
/// counts them in 'numOverlappedCalls' and reports the run as not
/// attributable. A call nested in another on the same thread, as when an
/// operator runs a task inline, is recorded, with the outer call including
/// the inner, and counts as overlapped for the same reason.
///
/// Unavailable source: attach() refuses and gives the reason. If the listener
/// is set on a task anyway, the callbacks do nothing, the aggregates stay
/// empty and reconcile() reports the reason, so that an unavailable source is
/// never read as zero traffic.
///
/// A call contributes to 'readBytes', 'writeBytes', 'nanos' and
/// 'samplingNanos' only if it has a frame, ran inside the run, both of its
/// samples have valid counters, neither counter went backwards and the time
/// is valid and advanced. Any other call is counted in exactly one of
/// 'numDroppedCalls', 'numOutsideRunCalls', 'numFailedReads',
/// 'numBackwardCounters' and 'numInvalidTimes', the first that applies, and
/// left out of all sums. The sums therefore always cover the same calls and a
/// rate computed from them is sound.
///
/// Cost: each call pays two samples of the source. 'samplingNanos' reports
/// the part of that inside the measured time. The Driver runs the callbacks
/// inside the timers of OperatorStats for isBlocked, getOutput, addInput,
/// noMoreInput and isFinished, so the operator times of a task with this
/// listener include the samples and are inflated.
///
/// The callbacks take no lock, read no thread-local and do not allocate. The
/// sample taken on entry is kept in a frame claimed from a fixed array with
/// one atomic exchange. The aggregates are sharded by driver id like those of
/// CountingOperatorCallListener. Read them after
/// Task::allDriversClosedFuture() of the listened tasks.
class MemoryTrafficListener final : public exec::OperatorCallListener {
 public:
  /// Sizes of the arrays, which are fixed at construction.
  struct Options {
    /// Number of aggregate shards. Drivers whose ids are equal modulo this
    /// share a shard. One is enough for a serial task, and every shard is
    /// memory the listener itself touches.
    int32_t numShards{1};
    /// Calls with a pipeline id at or above this are aggregated only in
    /// totals().
    int32_t maxPipelines{16};
    /// Calls with an operator id at or above this are aggregated only in
    /// totals().
    int32_t maxOperators{16};
    /// Maximum number of calls in flight at once, over all threads and
    /// nesting levels. A call beyond it is counted in 'numDroppedCalls'.
    int32_t numFrames{64};
  };

  /// Aggregate of the calls of one operator method, of one operator or of the
  /// run.
  struct Traffic {
    /// Completed calls. The counts below each cover a subset of these.
    uint64_t numCalls{0};
    /// Calls that exited with an exception. Their traffic is recorded like
    /// that of any other call.
    uint64_t numThrows{0};
    /// Calls that contributed to the four sums below.
    uint64_t numSampledCalls{0};
    /// Bytes read from memory during the sampled calls.
    uint64_t readBytes{0};
    /// Bytes written to memory during the sampled calls.
    uint64_t writeBytes{0};
    /// Time from the end of the sample on entry to the end of the sample on
    /// exit, summed over the sampled calls.
    uint64_t nanos{0};
    /// Time the samples on exit took, summed over the sampled calls. Included
    /// in 'nanos'.
    uint64_t samplingNanos{0};
    /// Calls left out because all frames were in use.
    uint64_t numDroppedCalls{0};
    /// Calls left out because they were entered before startRun() or exited
    /// after finishRun().
    uint64_t numOutsideRunCalls{0};
    /// Calls left out because the counters could not be read on entry or on
    /// exit.
    uint64_t numFailedReads{0};
    /// Calls left out because the read or the write counter was lower on exit
    /// than on entry, as after a wrap or a reset.
    uint64_t numBackwardCounters{0};
    /// Calls left out because the clock could not be read, did not advance
    /// between entry and exit, or put the start of the sample on exit after
    /// its end or before the end of the sample on entry. The last keeps
    /// 'samplingNanos' within 'nanos'.
    uint64_t numInvalidTimes{0};
    /// Calls that ran while another call was in flight, on another thread or
    /// as its caller or callee. They are not left out, so their traffic is
    /// counted more than once.
    uint64_t numOverlappedCalls{0};

    bool operator==(const Traffic& other) const = default;
  };

  /// Compares the traffic of the run with the traffic attributed to its
  /// operator calls.
  struct Reconciliation {
    /// False if the run could not be measured, in which case every number
    /// below is zero and 'invalidReason' says why.
    bool valid{false};
    /// "unavailable: <reason>" if the source is not available, otherwise the
    /// reason the run could not be measured. Empty if 'valid'.
    std::string invalidReason;
    /// False if calls overlapped, in which case the attributed bytes count
    /// some traffic more than once and the per-operator numbers must not be
    /// used.
    bool attributable{false};
    /// Bytes read from memory between startRun() and finishRun().
    uint64_t totalReadBytes{0};
    /// Bytes written to memory between startRun() and finishRun().
    uint64_t totalWriteBytes{0};
    /// Time between startRun() and finishRun().
    uint64_t totalNanos{0};
    /// Sum of 'readBytes' over the sampled calls.
    uint64_t attributedReadBytes{0};
    /// Sum of 'writeBytes' over the sampled calls.
    uint64_t attributedWriteBytes{0};
    /// 'totalReadBytes' minus 'attributedReadBytes', or zero if that is
    /// negative: the traffic between calls plus the traffic of the calls left
    /// out of the sums.
    uint64_t unattributedReadBytes{0};
    /// 'totalWriteBytes' minus 'attributedWriteBytes', or zero if that is
    /// negative.
    uint64_t unattributedWriteBytes{0};
    /// 'attributedReadBytes' minus 'totalReadBytes', or zero if that is
    /// negative. Not zero only if calls overlapped.
    uint64_t overAttributedReadBytes{0};
    /// 'attributedWriteBytes' minus 'totalWriteBytes', or zero if that is
    /// negative.
    uint64_t overAttributedWriteBytes{0};
  };

  /// Uses the default Options.
  explicit MemoryTrafficListener(std::shared_ptr<MemoryTrafficSource> source);

  MemoryTrafficListener(
      std::shared_ptr<MemoryTrafficSource> source,
      const Options& options);

  /// Sets 'listener' on 'task' and returns true, or returns false with the
  /// cause in 'reason' and leaves the task without a listener if the source
  /// is not available or the task is not in serial execution mode. Call
  /// before the task starts.
  static bool attach(
      const std::shared_ptr<MemoryTrafficListener>& listener,
      exec::Task& task,
      std::string& reason);

  /// Returns true if the source is available.
  bool available() const noexcept {
    return available_;
  }

  /// Returns why the source is not available, or an empty string if it is.
  const std::string& unavailableReason() const noexcept;

  uint64_t onEnter(const exec::OperatorCallInfo& info) noexcept override;

  void onExit(
      const exec::OperatorCallInfo& info,
      uint64_t token,
      bool threw) noexcept override;

  /// Samples the source as the start of the run. Call once, before the tasks
  /// start. Throws if the run has already started.
  void startRun();

  /// Ends the run and then samples the source, so a call that exits while the
  /// sample is taken is outside of the run. Call once, after the tasks'
  /// drivers have closed. Throws if the run has not started or has already
  /// finished.
  void finishRun();

  /// Returns the aggregate of one operator method over all drivers and tasks,
  /// or zeros if the ids are outside of the tracked range.
  Traffic traffic(
      int32_t pipelineId,
      int32_t operatorId,
      exec::OperatorMethod method) const;

  /// Returns the aggregate of all methods of one operator.
  Traffic operatorTraffic(int32_t pipelineId, int32_t operatorId) const;

  /// Returns the aggregate of all calls, including the calls outside of the
  /// tracked range.
  Traffic totals() const;

  /// Reconciles the run with totals(). Not valid before finishRun().
  Reconciliation reconcile() const;

  /// Reconciles the difference between the samples 'start' and 'finish' with
  /// 'attributed'. The run is not valid if a sample has no valid counters or
  /// time, if a counter went backwards or if the clock did not advance.
  static Reconciliation reconcile(
      const MemoryTrafficSample& start,
      const MemoryTrafficSample& finish,
      const Traffic& attributed);

 private:
  // Where the listener is relative to its one run.
  enum class RunState : int32_t {
    kNotStarted,
    kRunning,
    kFinished,
  };

  // Aggregate of one (pipeline, operator, method) in one shard. The members
  // mirror Traffic.
  struct Cell {
    std::atomic_uint64_t numCalls{0};
    std::atomic_uint64_t numThrows{0};
    std::atomic_uint64_t numSampledCalls{0};
    std::atomic_uint64_t readBytes{0};
    std::atomic_uint64_t writeBytes{0};
    std::atomic_uint64_t nanos{0};
    std::atomic_uint64_t samplingNanos{0};
    std::atomic_uint64_t numDroppedCalls{0};
    std::atomic_uint64_t numOutsideRunCalls{0};
    std::atomic_uint64_t numFailedReads{0};
    std::atomic_uint64_t numBackwardCounters{0};
    std::atomic_uint64_t numInvalidTimes{0};
    std::atomic_uint64_t numOverlappedCalls{0};
  };

  // State of one call in flight. On its own cache line so that concurrent
  // calls do not share one.
  struct alignas(64) Frame {
    // True from the claim in onEnter() to the release in onExit().
    std::atomic_bool inUse{false};
    // True if another call was in flight when this one was entered.
    bool overlappedOnEnter{false};
    // True if the run was in progress when this call was entered.
    bool inRunOnEnter{false};
    // Value of 'numOverlaps_' when this call was entered. A different value
    // on exit means another call was entered during this one.
    uint64_t numOverlapsOnEnter{0};
    // Sample taken on entry.
    MemoryTrafficSample enter;
  };

  // Returns the index within a shard of the cell for the call, or
  // 'numCellsPerShard_ - 1', the shared overflow cell, if the ids are outside
  // of the tracked range.
  size_t cellIndex(
      int32_t pipelineId,
      int32_t operatorId,
      exec::OperatorMethod method) const;

  // Adds the cell at 'index' of every shard to 'traffic'.
  void addCells(size_t index, Traffic& traffic) const;

  const std::shared_ptr<MemoryTrafficSource> source_;
  const Options options_;
  // Copy of MemoryTrafficSource::available(), which the callbacks test first.
  const bool available_;
  // One cell per tracked (pipeline, operator, method) plus the overflow cell.
  const size_t numCellsPerShard_;
  // One separately allocated array per shard, to keep shards on different
  // cache lines.
  std::vector<std::unique_ptr<Cell[]>> shards_;
  // 'options_.numFrames' frames. A call claims the first free one starting
  // from a slot derived from its pipeline and driver, so the calls of a
  // serial task find theirs at the first try.
  std::unique_ptr<Frame[]> frames_;
  // Number of calls between onEnter() and onExit().
  std::atomic_int32_t numInFlight_{0};
  // Number of calls entered while another was in flight.
  std::atomic_uint64_t numOverlaps_{0};
  std::atomic<RunState> runState_{RunState::kNotStarted};
  // Samples taken by startRun() and finishRun().
  MemoryTrafficSample runStart_;
  MemoryTrafficSample runFinish_;
};

} // namespace facebook::velox::memtraffic
