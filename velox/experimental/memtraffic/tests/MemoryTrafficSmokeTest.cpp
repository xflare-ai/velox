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

// Opt-in smoke and overhead runs of MemoryTrafficListener on a serial task
// driven by Task::next(). Prints what the listener attributes to each operator
// of a filter, project and aggregate query, over a fake source and over the
// memory controller counters of the host when they can be opened. The numbers
// are for reading, not for asserting: only what must hold on any host is
// checked.
//
// The default input is 8 MiB, which fits in the cache of most hosts. After
// the warm-up query the measured one then moves little from memory, and what
// the live counters charge to its operators is mostly the traffic of the rest
// of the host, as the run_vs_idle line shows. Raise --memory_traffic_rows
// well above the cache size before reading the bytes as the query's.

#include <algorithm>
#include <chrono>
#include <cstring>
#include <fstream>
#include <iostream>
#include <optional>
#include <thread>

#include <fmt/ranges.h>
#include <folly/Benchmark.h>
#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/experimental/memtraffic/LinuxImcTrafficSource.h"
#include "velox/experimental/memtraffic/MemoryTrafficListener.h"
#include "velox/experimental/memtraffic/tests/FakeMemoryTrafficSource.h"
#include "velox/experimental/memtraffic/tests/LivePackage.h"

#ifdef __linux__
#include <sched.h>
#endif

// Defined in LinuxImcTrafficSourceTest.cpp, whose live probe it also enables.
DECLARE_bool(memory_traffic_smoke);
DECLARE_int32(memory_traffic_package_id);
DEFINE_int32(
    memory_traffic_batch_size,
    1'024,
    "Number of rows per input batch.");
DEFINE_int32(
    memory_traffic_samples,
    7,
    "Number of timed samples per listener mode in the overhead case.");
DEFINE_int32(
    memory_traffic_queries_per_sample,
    10,
    "Number of queries timed in one sample of the overhead case.");
DEFINE_int32(
    memory_traffic_sample_cost_iterations,
    200'000,
    "Number of source samples timed in the sample cost case.");
DEFINE_int32(
    memory_traffic_idle_millis,
    200,
    "Length of the window without a query over which the idle rate of the "
    "counters is measured.");
DEFINE_int32(
    memory_traffic_known_answer_mib,
    0,
    "Size of the buffer the known answer workload reads once. Zero picks 8 "
    "times the last-level cache of the host, or 512 MiB if the size of that "
    "cache cannot be read.");
DEFINE_int64(
    memory_traffic_rows,
    1'048'576,
    "Number of input rows of the query, 8 bytes each. Must be even and a "
    "multiple of --memory_traffic_batch_size. The default fits in the cache "
    "of most hosts, so the query then moves little from memory once warm; "
    "raise it well above the cache size to measure the query's own traffic.");

namespace facebook::velox::memtraffic::test {
namespace {

using exec::OperatorMethod;
using exec::Task;

constexpr uint64_t kFallbackKnownAnswerBytes{512ULL << 20};

int64_t numRows() {
  return FLAGS_memory_traffic_rows;
}

// Sum of c0 + 1 over the even c0 below numRows(), which is even: half of the
// rows pass the filter and their values average numRows() / 2.
int64_t expectedSum() {
  return (numRows() / 2) * (numRows() / 2);
}

// Returns the size of the level 3 cache of CPU 0 in bytes, which sysfs prints
// like "33792K", or nullopt if it cannot be read.
std::optional<uint64_t> lastLevelCacheBytes() {
  std::ifstream file("/sys/devices/system/cpu/cpu0/cache/index3/size");
  uint64_t size;
  if (!(file >> size) || size == 0) {
    return std::nullopt;
  }
  char unit{0};
  file >> unit;
  switch (unit) {
    case 'K':
      return size << 10;
    case 'M':
      return size << 20;
    case 'G':
      return size << 30;
    case 0:
      return size;
    default:
      return std::nullopt;
  }
}

// Reads 'buffer', whose bytes are all 1, once and checks the sum.
void readOnce(const std::vector<uint8_t>& buffer) {
  uint64_t sum{0};
  for (size_t i = 0; i + sizeof(uint64_t) <= buffer.size();
       i += sizeof(uint64_t)) {
    uint64_t word;
    memcpy(&word, buffer.data() + i, sizeof(word));
    sum += word;
  }
  folly::doNotOptimizeAway(sum);
  EXPECT_EQ(sum, (buffer.size() / 8) * 0x0101010101010101ULL);
}

// What one query did, for the report.
struct QueryRun {
  uint64_t nanos{0};
  exec::TaskStats stats;
};

// Rate of the counters while this process does nothing.
struct IdleBaseline {
  bool valid{false};
  uint64_t nanos{0};
  double readBytesPerSecond{0};
  double writeBytesPerSecond{0};
};

std::string ratio(double part, double total) {
  return total == 0 ? "n/a" : fmt::format("{:.4f}", part / total);
}

int32_t currentCpu() {
#ifdef __linux__
  return sched_getcpu();
#else
  return -1;
#endif
}

class MemoryTrafficSmokeTest : public exec::test::OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    if (!FLAGS_memory_traffic_smoke) {
      GTEST_SKIP() << "Pass --memory_traffic_smoke to run.";
    }
    const auto batchSize = FLAGS_memory_traffic_batch_size;
    ASSERT_GT(batchSize, 0);
    ASSERT_GT(numRows(), 0);
    ASSERT_EQ(numRows() % 2, 0);
    ASSERT_EQ(numRows() % batchSize, 0);
    std::vector<RowVectorPtr> batches;
    for (int64_t start = 0; start < numRows(); start += batchSize) {
      batches.push_back(makeRowVector({makeFlatVector<int64_t>(
          batchSize, [start](auto row) { return start + row; })}));
    }
    plan_ = exec::test::PlanBuilder()
                .values(batches)
                .filter("c0 % 2 = 0")
                .project({"c0 + 1 AS c1"})
                .partialAggregation({}, {"sum(c1)"})
                .planNode();
  }

  void TearDown() override {
    // Frees the input batches before the pool they come from.
    plan_.reset();
    OperatorTestBase::TearDown();
  }

  // Runs the query in a serial task driven by Task::next() and checks its
  // result. 'prepare' runs on the task before the timed region.
  QueryRun runQuery(const std::function<void(Task&)>& prepare) {
    static std::atomic_int32_t nextTaskId{0};
    auto task = Task::create(
        fmt::format("memory-traffic-smoke-{}", nextTaskId++),
        core::PlanFragment{plan_},
        0,
        core::QueryCtx::create(),
        Task::ExecutionMode::kSerial,
        exec::Consumer{});
    if (prepare != nullptr) {
      prepare(*task);
    }

    int64_t sum{0};
    const auto start = std::chrono::steady_clock::now();
    while (auto result = task->next()) {
      const auto* sums = result->childAt(0)->asFlatVector<int64_t>();
      for (auto row = 0; row < result->size(); ++row) {
        sum += sums->valueAt(row);
      }
    }
    const auto end = std::chrono::steady_clock::now();

    EXPECT_EQ(task->executionMode(), Task::ExecutionMode::kSerial);
    EXPECT_TRUE(task->isFinished()) << task->errorMessage();
    EXPECT_EQ(task->numTotalDrivers(), 1);
    EXPECT_TRUE(task->allDriversClosedFuture().isReady());
    EXPECT_EQ(sum, expectedSum());

    QueryRun run;
    run.nanos =
        std::chrono::duration_cast<std::chrono::nanoseconds>(end - start)
            .count();
    run.stats = task->taskStats();
    return run;
  }

  // The lines of the counters of the host also name the package counted on.
  static std::string prefix(const std::string& sourceName) {
    return fmt::format(
        "MEMORY_TRAFFIC source={}{} execution=serial batch_size={} "
        "input_rows={} cpu={}",
        sourceName,
        sourceName == "imc"
            ? fmt::format(
                  " package={}",
                  LivePackage::label(FLAGS_memory_traffic_package_id))
            : "",
        FLAGS_memory_traffic_batch_size,
        numRows(),
        currentCpu());
  }

  // Measures the rate of the counters over a window in which this process
  // sleeps, and prints it. What the counters show then is the traffic of the
  // rest of the host, which every operator call is also charged with.
  static IdleBaseline measureIdle(
      const std::string& sourceName,
      MemoryTrafficSource& source) {
    IdleBaseline idle;
    const auto start = source.sample();
    std::this_thread::sleep_for(
        std::chrono::milliseconds(FLAGS_memory_traffic_idle_millis));
    const auto finish = source.sample();
    // The same rules as for a run decide whether the window was measured.
    const auto window = MemoryTrafficListener::reconcile(start, finish, {});
    if (!window.valid) {
      std::cout << prefix(sourceName) << " idle " << window.invalidReason
                << std::endl;
      return idle;
    }
    idle.valid = true;
    idle.nanos = window.totalNanos;
    idle.readBytesPerSecond = window.totalReadBytes * 1e9 / window.totalNanos;
    idle.writeBytesPerSecond = window.totalWriteBytes * 1e9 / window.totalNanos;
    std::cout << prefix(sourceName)
              << fmt::format(
                     " idle window_nanos={} read_bytes={} write_bytes={} "
                     "read_bytes_per_second={:.0f} "
                     "write_bytes_per_second={:.0f}",
                     window.totalNanos,
                     window.totalReadBytes,
                     window.totalWriteBytes,
                     idle.readBytesPerSecond,
                     idle.writeBytesPerSecond)
              << std::endl;
    return idle;
  }

  // Runs one query with a listener over 'source' and prints what it
  // attributed, next to what the idle rate alone would account for over the
  // same time. Returns the listener.
  std::shared_ptr<MemoryTrafficListener> runAndPrint(
      const std::string& sourceName,
      const std::shared_ptr<MemoryTrafficSource>& source,
      const IdleBaseline& idle) {
    auto listener = std::make_shared<MemoryTrafficListener>(source);
    // One query without the listener, so that the measured one runs warm.
    runQuery(nullptr);

    listener->startRun();
    const auto run = runQuery([&](Task& task) {
      std::string reason;
      ASSERT_TRUE(MemoryTrafficListener::attach(listener, task, reason))
          << reason;
    });
    listener->finishRun();
    print(sourceName, *listener, run, idle);
    return listener;
  }

  static std::string perRow(uint64_t bytes, uint64_t numRows) {
    return ratio(bytes, numRows);
  }

  static void print(
      const std::string& sourceName,
      const MemoryTrafficListener& listener,
      const QueryRun& run,
      const IdleBaseline& idle) {
    const auto reconciliation = listener.reconcile();
    if (!reconciliation.valid) {
      // No byte is printed for a run that could not be measured.
      std::cout << prefix(sourceName) << " run " << reconciliation.invalidReason
                << std::endl;
      return;
    }

    const auto& operatorStats = run.stats.pipelineStats.at(0).operatorStats;
    for (auto id = 0; id < operatorStats.size(); ++id) {
      const auto traffic = listener.operatorTraffic(0, id);
      const auto numInputRows = operatorStats[id].inputPositions;
      std::cout << prefix(sourceName)
                << fmt::format(
                       " operator={} type={} operator_input_rows={} "
                       "operator_output_rows={} calls={} sampled_calls={} "
                       "threw={} read_bytes={} write_bytes={} nanos={} "
                       "sampling_nanos={} read_bytes_per_input_row={} "
                       "write_bytes_per_input_row={} dropped_calls={} "
                       "outside_run_calls={} failed_reads={} "
                       "backward_counters={} invalid_times={} "
                       "overlapped_calls={}",
                       id,
                       operatorStats[id].operatorType,
                       numInputRows,
                       operatorStats[id].outputPositions,
                       traffic.numCalls,
                       traffic.numSampledCalls,
                       traffic.numThrows,
                       traffic.readBytes,
                       traffic.writeBytes,
                       traffic.nanos,
                       traffic.samplingNanos,
                       perRow(traffic.readBytes, numInputRows),
                       perRow(traffic.writeBytes, numInputRows),
                       traffic.numDroppedCalls,
                       traffic.numOutsideRunCalls,
                       traffic.numFailedReads,
                       traffic.numBackwardCounters,
                       traffic.numInvalidTimes,
                       traffic.numOverlappedCalls)
                << std::endl;
      for (auto i = 0; i < exec::kNumOperatorMethods; ++i) {
        const auto method = static_cast<OperatorMethod>(i);
        const auto methodTraffic = listener.traffic(0, id, method);
        if (methodTraffic.numCalls == 0) {
          continue;
        }
        std::cout << prefix(sourceName)
                  << fmt::format(
                         " operator={} method={} calls={} sampled_calls={} "
                         "read_bytes={} write_bytes={} nanos={} "
                         "sampling_nanos={}",
                         id,
                         operatorMethodName(method),
                         methodTraffic.numCalls,
                         methodTraffic.numSampledCalls,
                         methodTraffic.readBytes,
                         methodTraffic.writeBytes,
                         methodTraffic.nanos,
                         methodTraffic.samplingNanos)
                  << std::endl;
      }
    }

    const auto totals = listener.totals();
    std::cout << prefix(sourceName)
              << fmt::format(
                     " run attributable={} total_read_bytes={} "
                     "total_write_bytes={} total_nanos={} "
                     "attributed_read_bytes={} attributed_write_bytes={} "
                     "unattributed_read_bytes={} unattributed_write_bytes={} "
                     "unattributed_read_share={} unattributed_write_share={} "
                     "over_attributed_read_bytes={} "
                     "over_attributed_write_bytes={} calls={} "
                     "sampled_calls={} call_nanos={} sampling_nanos={} "
                     "dropped_calls={} outside_run_calls={} failed_reads={} "
                     "backward_counters={} invalid_times={} "
                     "overlapped_calls={} total_read_bytes_per_input_row={} "
                     "total_write_bytes_per_input_row={}",
                     reconciliation.attributable,
                     reconciliation.totalReadBytes,
                     reconciliation.totalWriteBytes,
                     reconciliation.totalNanos,
                     reconciliation.attributedReadBytes,
                     reconciliation.attributedWriteBytes,
                     reconciliation.unattributedReadBytes,
                     reconciliation.unattributedWriteBytes,
                     ratio(
                         reconciliation.unattributedReadBytes,
                         reconciliation.totalReadBytes),
                     ratio(
                         reconciliation.unattributedWriteBytes,
                         reconciliation.totalWriteBytes),
                     reconciliation.overAttributedReadBytes,
                     reconciliation.overAttributedWriteBytes,
                     totals.numCalls,
                     totals.numSampledCalls,
                     totals.nanos,
                     totals.samplingNanos,
                     totals.numDroppedCalls,
                     totals.numOutsideRunCalls,
                     totals.numFailedReads,
                     totals.numBackwardCounters,
                     totals.numInvalidTimes,
                     totals.numOverlappedCalls,
                     perRow(reconciliation.totalReadBytes, numRows()),
                     perRow(reconciliation.totalWriteBytes, numRows()))
              << std::endl;

    if (!idle.valid) {
      std::cout << prefix(sourceName) << " run_vs_idle n/a: no idle baseline"
                << std::endl;
      return;
    }
    // What the rest of the host would have moved during the run at its idle
    // rate. A run whose total is not well above this says little about the
    // query.
    const auto idleReadBytes =
        idle.readBytesPerSecond * reconciliation.totalNanos / 1e9;
    const auto idleWriteBytes =
        idle.writeBytesPerSecond * reconciliation.totalNanos / 1e9;
    std::cout << prefix(sourceName)
              << fmt::format(
                     " run_vs_idle idle_read_bytes_over_run={:.0f} "
                     "idle_write_bytes_over_run={:.0f} "
                     "idle_share_of_total_read={} idle_share_of_total_write={}",
                     idleReadBytes,
                     idleWriteBytes,
                     ratio(idleReadBytes, reconciliation.totalReadBytes),
                     ratio(idleWriteBytes, reconciliation.totalWriteBytes))
              << std::endl;
  }

  // Charges one synthetic operator call with a workload whose traffic is
  // known: reading a buffer several times the size of the last-level cache
  // once, which must move about the size of the buffer from memory and write
  // close to nothing. Prints what the listener attributed next to that
  // expectation.
  static void runKnownAnswer(
      const std::string& sourceName,
      const std::shared_ptr<MemoryTrafficSource>& source,
      const IdleBaseline& idle) {
    const auto cacheBytes = lastLevelCacheBytes();
    const uint64_t numBytes = FLAGS_memory_traffic_known_answer_mib > 0
        ? static_cast<uint64_t>(FLAGS_memory_traffic_known_answer_mib) << 20
        : cacheBytes.has_value() ? 8 * *cacheBytes
                                 : kFallbackKnownAnswerBytes;
    // Twice the cache, or a quarter of the buffer if the cache is unknown.
    const uint64_t numFlushBytes =
        cacheBytes.has_value() ? 2 * *cacheBytes : numBytes / 4;

    // Both buffers are written here, before the run, so that their pages
    // exist and the measured read takes no page fault. The flush buffer goes
    // first: filling the larger buffer after it pushes its dirty lines out of
    // the cache.
    std::vector<uint8_t> flushBuffer(numFlushBytes, 1);
    std::vector<uint8_t> buffer(numBytes, 1);
    // The fill left the tail of the buffer dirty in the cache. Reading
    // something larger than the cache evicts those lines now, so that their
    // writeback is not charged to the measured read, and leaves only clean
    // lines behind.
    readOnce(flushBuffer);

    auto listener = std::make_shared<MemoryTrafficListener>(source);
    const exec::OperatorCallInfo call{
        "known-answer", 0, 0, 0, 0, "read", "Read", OperatorMethod::kGetOutput};
    listener->startRun();
    const auto token = listener->onEnter(call);
    readOnce(buffer);
    listener->onExit(call, token, false);
    listener->finishRun();

    const auto sizes = fmt::format(
        " known_answer workload=read_once last_level_cache_bytes={} "
        "buffer_bytes={} flush_buffer_bytes={}",
        cacheBytes.has_value() ? std::to_string(*cacheBytes) : "unknown",
        numBytes,
        numFlushBytes);
    const auto traffic = listener->traffic(0, 0, OperatorMethod::kGetOutput);
    if (traffic.numSampledCalls != 1) {
      std::cout << prefix(sourceName)
                << fmt::format(
                       "{} not measured: failed_reads={} "
                       "backward_counters={} invalid_times={}",
                       sizes,
                       traffic.numFailedReads,
                       traffic.numBackwardCounters,
                       traffic.numInvalidTimes)
                << std::endl;
      return;
    }
    const auto idleReadBytes =
        idle.valid ? idle.readBytesPerSecond * traffic.nanos / 1e9 : 0;
    std::cout << prefix(sourceName)
              << fmt::format(
                     "{} expected_read_bytes={} "
                     "expected_write_bytes=0 read_bytes={} write_bytes={} "
                     "nanos={} read_over_expected={} "
                     "idle_read_bytes_over_call={} "
                     "read_minus_idle_over_expected={}",
                     sizes,
                     numBytes,
                     traffic.readBytes,
                     traffic.writeBytes,
                     traffic.nanos,
                     ratio(traffic.readBytes, numBytes),
                     idle.valid ? fmt::format("{:.0f}", idleReadBytes) : "n/a",
                     idle.valid
                         ? ratio(traffic.readBytes - idleReadBytes, numBytes)
                         : "n/a")
              << std::endl;
  }

  core::PlanNodePtr plan_;
};

// The listener over the fake source, which charges one fixed step to every
// call, so the output shows the call counts and the arithmetic. The idle
// baseline and the known answer mean nothing for the fake and run only to
// exercise the code the live counters use.
TEST_F(MemoryTrafficSmokeTest, fakeSource) {
  auto source = std::make_shared<FakeMemoryTrafficSource>();
  const auto idle = measureIdle("fake", *source);
  EXPECT_TRUE(idle.valid);
  const auto listener = runAndPrint("fake", source, idle);
  runKnownAnswer("fake", std::make_shared<FakeMemoryTrafficSource>(), idle);

  const auto totals = listener->totals();
  const auto reconciliation = listener->reconcile();
  const auto& steps = source->steps();
  EXPECT_GT(totals.numCalls, 0);
  EXPECT_EQ(totals.numSampledCalls, totals.numCalls);
  EXPECT_EQ(totals.readBytes, totals.numCalls * steps.readBytes);
  EXPECT_EQ(totals.writeBytes, totals.numCalls * steps.writeBytes);
  EXPECT_TRUE(reconciliation.valid);
  EXPECT_TRUE(reconciliation.attributable);
  EXPECT_EQ(
      reconciliation.totalReadBytes,
      (2 * totals.numCalls + 1) * steps.readBytes);
  EXPECT_EQ(
      reconciliation.unattributedReadBytes,
      (totals.numCalls + 1) * steps.readBytes);
}

// The listener over the memory controller counters of this host. If they
// cannot be opened, prints the reason and every counter tried with its errno
// and is skipped, so that an unavailable host never looks like a measured
// one.
TEST_F(MemoryTrafficSmokeTest, liveImc) {
  auto source = std::make_shared<LinuxImcTrafficSource>(
      LivePackage::options(FLAGS_memory_traffic_package_id));
  if (!source->available()) {
    std::cout << prefix("imc")
              << " unavailable: " << source->unavailableReason() << std::endl;
    for (const auto& attempt : source->openAttempts()) {
      std::cout << prefix("imc")
                << fmt::format(
                       " open pmu={} event={} type={} config={:#x} cpu={} "
                       "bytes_per_count={} errno={} message={}",
                       attempt.pmu,
                       attempt.event,
                       attempt.config.type,
                       attempt.config.config,
                       attempt.cpu,
                       attempt.bytesPerCount,
                       attempt.error,
                       attempt.error == 0 ? "ok" : attempt.errorMessage)
                << std::endl;
    }
    GTEST_SKIP() << "unavailable: " << source->unavailableReason();
  }

  const auto idle = measureIdle("imc", *source);
  const auto listener = runAndPrint("imc", source, idle);
  runKnownAnswer("imc", source, idle);

  const auto totals = listener->totals();
  EXPECT_GT(totals.numCalls, 0);
  EXPECT_EQ(totals.numOverlappedCalls, 0);
  EXPECT_EQ(totals.numDroppedCalls, 0);
  EXPECT_EQ(totals.numOutsideRunCalls, 0);
  EXPECT_EQ(
      totals.numCalls,
      totals.numSampledCalls + totals.numFailedReads +
          totals.numBackwardCounters + totals.numInvalidTimes);
}

// Times the query without a listener, with the counting listener and with the
// memory traffic listener over the fake source, whose sample costs a few
// nanoseconds. The difference is the listener's own bookkeeping, without the
// cost of reading real counters. The modes alternate within each sample round
// so that a drift of the host affects them alike. Indicative only: pin the
// process to one CPU and expect noise from other load.
TEST_F(MemoryTrafficSmokeTest, overhead) {
  const std::vector<std::string> modes{"off", "counting", "traffic_fake"};
  auto counter = std::make_shared<exec::CountingOperatorCallListener>();
  auto trafficListener = std::make_shared<MemoryTrafficListener>(
      std::make_shared<FakeMemoryTrafficSource>());
  trafficListener->startRun();
  const auto prepare = [&](const std::string& mode) {
    return [&, mode](Task& task) {
      if (mode == "counting") {
        task.setOperatorCallListener(counter);
      } else if (mode == "traffic_fake") {
        std::string reason;
        ASSERT_TRUE(
            MemoryTrafficListener::attach(trafficListener, task, reason))
            << reason;
      }
    };
  };

  constexpr int32_t kNumWarmupQueries{3};
  for (const auto& mode : modes) {
    for (auto i = 0; i < kNumWarmupQueries; ++i) {
      runQuery(prepare(mode));
    }
  }
  const auto numWarmupCalls = counter->totals().numExits;
  const auto numCallsPerQuery = numWarmupCalls / kNumWarmupQueries;
  EXPECT_EQ(trafficListener->totals().numCalls, numWarmupCalls);

  const auto startCpu = currentCpu();
  std::vector<std::vector<uint64_t>> sampleNanos(modes.size());
  for (auto sample = 0; sample < FLAGS_memory_traffic_samples; ++sample) {
    for (auto i = 0; i < modes.size(); ++i) {
      uint64_t nanos{0};
      for (auto query = 0; query < FLAGS_memory_traffic_queries_per_sample;
           ++query) {
        nanos += runQuery(prepare(modes[i])).nanos;
      }
      sampleNanos[i].push_back(nanos);
    }
  }
  const auto endCpu = currentCpu();

  const auto numQueries = FLAGS_memory_traffic_queries_per_sample;
  std::vector<double> medianQueryNanos;
  for (auto i = 0; i < modes.size(); ++i) {
    auto sorted = sampleNanos[i];
    std::sort(sorted.begin(), sorted.end());
    medianQueryNanos.push_back(sorted[sorted.size() / 2] * 1.0 / numQueries);
    std::cout << fmt::format(
                     "MEMORY_TRAFFIC_OVERHEAD mode={} execution=serial "
                     "batch_size={} input_rows={} calls_per_query={} "
                     "samples={} queries_per_sample={} cpu_start={} cpu_end={} "
                     "min_query_nanos={:.0f} median_query_nanos={:.0f} "
                     "max_query_nanos={:.0f} "
                     "median_extra_nanos_per_call_vs_off={:.2f} "
                     "sample_nanos={}",
                     modes[i],
                     FLAGS_memory_traffic_batch_size,
                     numRows(),
                     numCallsPerQuery,
                     sorted.size(),
                     numQueries,
                     startCpu,
                     endCpu,
                     sorted.front() * 1.0 / numQueries,
                     medianQueryNanos[i],
                     sorted.back() * 1.0 / numQueries,
                     (medianQueryNanos[i] - medianQueryNanos[0]) /
                         numCallsPerQuery,
                     fmt::join(sampleNanos[i], ","))
              << std::endl;
  }
  trafficListener->finishRun();
  const auto totals = trafficListener->totals();
  EXPECT_EQ(totals.numSampledCalls, totals.numCalls);
  EXPECT_EQ(totals.numOverlappedCalls, 0);
}

// Times one sample of the memory controller counters, which every operator
// call pays twice, and of the fake source for comparison. Indicative only.
TEST_F(MemoryTrafficSmokeTest, sampleCost) {
  const auto numIterations = FLAGS_memory_traffic_sample_cost_iterations;
  const auto time = [&](MemoryTrafficSource& source) {
    uint64_t numValid{0};
    const auto start = std::chrono::steady_clock::now();
    for (auto i = 0; i < numIterations; ++i) {
      numValid += source.sample().bytesValid;
    }
    const auto nanos = std::chrono::duration_cast<std::chrono::nanoseconds>(
                           std::chrono::steady_clock::now() - start)
                           .count();
    EXPECT_EQ(numValid, numIterations);
    return nanos * 1.0 / numIterations;
  };

  FakeMemoryTrafficSource fake;
  std::cout << fmt::format(
                   "MEMORY_TRAFFIC_SAMPLE_COST source=fake iterations={} "
                   "cpu={} nanos_per_sample={:.1f}",
                   numIterations,
                   currentCpu(),
                   time(fake))
            << std::endl;

  const auto package = LivePackage::label(FLAGS_memory_traffic_package_id);
  LinuxImcTrafficSource imc(
      LivePackage::options(FLAGS_memory_traffic_package_id));
  if (!imc.available()) {
    std::cout << "MEMORY_TRAFFIC_SAMPLE_COST source=imc package=" << package
              << " unavailable: " << imc.unavailableReason() << std::endl;
    GTEST_SKIP() << "unavailable: " << imc.unavailableReason();
  }
  std::cout << fmt::format(
                   "MEMORY_TRAFFIC_SAMPLE_COST source=imc package={} "
                   "counters={} iterations={} cpu={} nanos_per_sample={:.1f}",
                   package,
                   imc.numCounters(),
                   numIterations,
                   currentCpu(),
                   time(imc))
            << std::endl;
}

} // namespace
} // namespace facebook::velox::memtraffic::test
