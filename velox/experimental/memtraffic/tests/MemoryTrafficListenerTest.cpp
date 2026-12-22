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

#include <functional>

#include <folly/executors/CPUThreadPoolExecutor.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/TaskMonitor.h"
#include "velox/experimental/memtraffic/tests/FakeMemoryTrafficSource.h"

namespace facebook::velox::memtraffic::test {
namespace {

using exec::OperatorMethod;
using exec::Task;
using Traffic = MemoryTrafficListener::Traffic;

constexpr int32_t kNumParallelDrivers{4};
constexpr int32_t kNumBatches{40};
constexpr int32_t kBatchSize{100};
constexpr std::chrono::seconds kTimeout{30};

// Operator ids of the plans of this test.
constexpr int32_t kValuesId{0};
constexpr int32_t kFilterProjectId{1};
constexpr int32_t kNumSerialOperators{3};

// Returns a call of 'method' on an operator of pipeline 0.
exec::OperatorCallInfo
makeCall(int32_t driverId, int32_t operatorId, OperatorMethod method) {
  return {"task", 0, 0, driverId, operatorId, "node", "Test", method};
}

MemoryTrafficSample makeSample(
    uint64_t readBytes,
    uint64_t writeBytes,
    uint64_t nanos,
    uint64_t samplingNanos = 0) {
  return FakeMemoryTrafficSource::makeSample(
      readBytes, writeBytes, nanos, samplingNanos);
}

// Returns a listener whose run has started and whose source returns 'script'
// for the calls and then advances by the default steps.
std::shared_ptr<MemoryTrafficListener> makeStartedListener(
    std::vector<MemoryTrafficSample> script,
    const MemoryTrafficListener::Options& options = {}) {
  // The sample startRun() takes.
  script.insert(script.begin(), makeSample(0, 0, 1));
  auto listener = std::make_shared<MemoryTrafficListener>(
      std::make_shared<FakeMemoryTrafficSource>(
          FakeMemoryTrafficSource::Steps{}, std::move(script)),
      options);
  listener->startRun();
  return listener;
}

// A source that runs 'hook' inside its sample with the given index, counted
// from zero, before reading the fake it wraps. Stands for something another
// thread does while that sample is taken.
class HookedMemoryTrafficSource final : public MemoryTrafficSource {
 public:
  HookedMemoryTrafficSource(uint64_t hookedSample, std::function<void()> hook)
      : hookedSample_{hookedSample}, hook_{std::move(hook)} {}

  bool available() const noexcept override {
    return true;
  }

  const std::string& unavailableReason() const noexcept override {
    return fake_.unavailableReason();
  }

  MemoryTrafficSample sample() noexcept override {
    // The hook samples too, so the index is taken first.
    if (numSamples_++ == hookedSample_) {
      hook_();
    }
    return fake_.sample();
  }

 private:
  const uint64_t hookedSample_;
  const std::function<void()> hook_;
  FakeMemoryTrafficSource fake_;
  uint64_t numSamples_{0};
};

// Makes one balanced call of getOutput on operator 1 of driver 0.
void callOnce(MemoryTrafficListener& listener, bool threw = false) {
  const auto call = makeCall(0, 1, OperatorMethod::kGetOutput);
  listener.onExit(call, listener.onEnter(call), threw);
}

class MemoryTrafficListenerTest : public exec::test::OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    executor_ =
        std::make_unique<folly::CPUThreadPoolExecutor>(kNumParallelDrivers);
  }

  void TearDown() override {
    exec::test::TaskMonitor::waitForAllTasksDeleted();
    executor_.reset();
    OperatorTestBase::TearDown();
  }

  // Makes a Values -> FilterProject -> Aggregation plan over kNumBatches
  // batches of consecutive integers. 'projection' computes the aggregated
  // column from c0. If 'parallel', every driver of the task reads all
  // batches.
  core::PlanNodePtr makePlan(
      bool parallel,
      const std::string& projection = "c0 + 1") {
    std::vector<RowVectorPtr> batches;
    for (auto i = 0; i < kNumBatches; ++i) {
      batches.push_back(
          makeRowVector({makeFlatVector<int64_t>(kBatchSize, [i](auto row) {
            return static_cast<int64_t>(i) * kBatchSize + row;
          })}));
    }
    return exec::test::PlanBuilder()
        .values(batches, parallel)
        .filter("c0 % 2 = 0")
        .project({fmt::format("{} AS c1", projection)})
        .partialAggregation({}, {"sum(c1)"})
        .planNode();
  }

  std::shared_ptr<Task> makeTask(
      Task::ExecutionMode mode,
      const core::PlanNodePtr& plan) {
    static std::atomic_int32_t nextTaskId{0};
    const auto taskId = fmt::format("memory-traffic-listener-{}", nextTaskId++);
    if (mode == Task::ExecutionMode::kSerial) {
      return Task::create(
          taskId,
          core::PlanFragment{plan},
          0,
          core::QueryCtx::create(),
          Task::ExecutionMode::kSerial,
          exec::Consumer{});
    }
    return Task::create(
        taskId,
        core::PlanFragment{plan},
        0,
        core::QueryCtx::create(executor_.get()),
        Task::ExecutionMode::kParallel,
        [](RowVectorPtr, bool /* drained */, ContinueFuture*) {
          return exec::BlockingReason::kNotBlocked;
        });
  }

  // Runs 'task' until all its drivers have closed and returns the message of
  // its error, or an empty string.
  static std::string finishTask(const std::shared_ptr<Task>& task) {
    try {
      if (task->executionMode() == Task::ExecutionMode::kSerial) {
        while (task->next() != nullptr) {
        }
      } else {
        task->start(kNumParallelDrivers);
      }
    } catch (const std::exception&) {
      // Read from the task below.
    }
    EXPECT_TRUE(task->allDriversClosedFuture().wait(kTimeout));
    if (task->error() == nullptr) {
      return "";
    }
    try {
      std::rethrow_exception(task->error());
    } catch (const VeloxException& e) {
      return e.message();
    } catch (const std::exception& e) {
      return e.what();
    }
  }

  // Runs 'plan' in a serial task with 'listener' set directly and returns the
  // task's error message.
  std::string runSerial(
      const core::PlanNodePtr& plan,
      const std::shared_ptr<exec::OperatorCallListener>& listener) {
    std::string error;
    {
      auto task = makeTask(Task::ExecutionMode::kSerial, plan);
      task->setOperatorCallListener(listener);
      error = finishTask(task);
      EXPECT_EQ(task->executionMode(), Task::ExecutionMode::kSerial);
      EXPECT_EQ(task->numTotalDrivers(), 1);
    }
    exec::test::TaskMonitor::waitForAllTasksDeleted();
    return error;
  }

  // Checks that 'listener' recorded the calls 'counter' counted when it
  // listened to the same serial plan, with one fake step charged to each.
  static void verifyAgainstCounter(
      const MemoryTrafficListener& listener,
      const exec::CountingOperatorCallListener& counter,
      const FakeMemoryTrafficSource& source) {
    const auto& steps = source.steps();
    for (auto operatorId = 0; operatorId < kNumSerialOperators; ++operatorId) {
      for (auto i = 0; i < exec::kNumOperatorMethods; ++i) {
        const auto method = static_cast<OperatorMethod>(i);
        SCOPED_TRACE(
            fmt::format(
                "operator {} {}", operatorId, operatorMethodName(method)));
        const auto counts = counter.counts(0, operatorId, method);
        EXPECT_EQ(counts.numEnters, counts.numExits);
        Traffic expected;
        expected.numCalls = counts.numExits;
        expected.numThrows = counts.numThrowingExits;
        expected.numSampledCalls = counts.numExits;
        expected.readBytes = counts.numExits * steps.readBytes;
        expected.writeBytes = counts.numExits * steps.writeBytes;
        expected.nanos = counts.numExits * steps.nanos;
        expected.samplingNanos = counts.numExits * steps.samplingNanos;
        EXPECT_EQ(listener.traffic(0, operatorId, method), expected);
      }
    }
    const auto totals = listener.totals();
    EXPECT_GT(totals.numCalls, 0);
    EXPECT_EQ(totals.numCalls, counter.totals().numExits);
    EXPECT_EQ(totals.numThrows, counter.totals().numThrowingExits);
    // Two samples per call, one for startRun() and one for finishRun().
    EXPECT_EQ(source.numSamples(), 2 * totals.numCalls + 2);
  }

  std::unique_ptr<folly::CPUThreadPoolExecutor> executor_;
};

TEST_F(MemoryTrafficListenerTest, unavailable) {
  auto source = FakeMemoryTrafficSource::makeUnavailable("no counters here");
  auto listener = std::make_shared<MemoryTrafficListener>(source);
  EXPECT_FALSE(listener->available());
  EXPECT_EQ(listener->unavailableReason(), "no counters here");

  // attach() refuses and leaves the task without a listener.
  const auto plan = makePlan(false);
  {
    auto task = makeTask(Task::ExecutionMode::kSerial, plan);
    std::string reason;
    EXPECT_FALSE(MemoryTrafficListener::attach(listener, *task, reason));
    EXPECT_EQ(reason, "unavailable: no counters here");
    EXPECT_EQ(task->operatorCallListener(), nullptr);
    EXPECT_EQ(finishTask(task), "");
  }

  // Set directly, the listener does nothing and still reports the reason
  // instead of zero traffic.
  listener->startRun();
  EXPECT_EQ(runSerial(plan, listener), "");
  listener->finishRun();
  EXPECT_EQ(listener->totals(), Traffic{});
  EXPECT_EQ(source->numSamples(), 0);
  const auto reconciliation = listener->reconcile();
  EXPECT_FALSE(reconciliation.valid);
  EXPECT_EQ(reconciliation.invalidReason, "unavailable: no counters here");
  EXPECT_EQ(reconciliation.totalReadBytes, 0);
}

TEST_F(MemoryTrafficListenerTest, deltas) {
  auto listener = makeStartedListener({
      makeSample(1'000, 500, 10),
      makeSample(1'640, 564, 110, 7),
      makeSample(5'000, 600, 200),
      makeSample(5'128, 600, 230, 5),
  });
  callOnce(*listener);
  callOnce(*listener, true);

  Traffic expected;
  expected.numCalls = 2;
  expected.numThrows = 1;
  expected.numSampledCalls = 2;
  expected.readBytes = 640 + 128;
  expected.writeBytes = 64;
  expected.nanos = 100 + 30;
  expected.samplingNanos = 7 + 5;
  EXPECT_EQ(listener->traffic(0, 1, OperatorMethod::kGetOutput), expected);
  EXPECT_EQ(listener->operatorTraffic(0, 1), expected);
  EXPECT_EQ(listener->totals(), expected);
  EXPECT_EQ(listener->traffic(0, 1, OperatorMethod::kAddInput), Traffic{});
  EXPECT_EQ(listener->operatorTraffic(0, 2), Traffic{});
}

TEST_F(MemoryTrafficListenerTest, outOfRange) {
  MemoryTrafficListener::Options options;
  options.maxOperators = 2;
  auto listener = makeStartedListener({}, options);
  const auto call = makeCall(0, 2, OperatorMethod::kGetOutput);
  listener->onExit(call, listener->onEnter(call), false);

  EXPECT_EQ(listener->traffic(0, 2, OperatorMethod::kGetOutput), Traffic{});
  EXPECT_EQ(listener->operatorTraffic(0, 2), Traffic{});
  EXPECT_EQ(listener->totals().numSampledCalls, 1);
  EXPECT_EQ(listener->totals().readBytes, 640);
}

TEST_F(MemoryTrafficListenerTest, nested) {
  auto listener = makeStartedListener({
      makeSample(0, 0, 10),
      makeSample(100, 10, 20),
      makeSample(400, 40, 50),
      makeSample(1'000, 100, 110),
  });
  // An operator of driver 0 runs another task inline, whose driver 0 makes a
  // call before the outer call returns.
  const auto outer = makeCall(0, 1, OperatorMethod::kGetOutput);
  const auto inner = makeCall(0, 2, OperatorMethod::kAddInput);
  const auto outerToken = listener->onEnter(outer);
  const auto innerToken = listener->onEnter(inner);
  EXPECT_NE(outerToken, innerToken);
  listener->onExit(inner, innerToken, false);
  listener->onExit(outer, outerToken, false);

  Traffic expectedInner;
  expectedInner.numCalls = 1;
  expectedInner.numSampledCalls = 1;
  expectedInner.readBytes = 300;
  expectedInner.writeBytes = 30;
  expectedInner.nanos = 30;
  expectedInner.numOverlappedCalls = 1;
  EXPECT_EQ(listener->traffic(0, 2, OperatorMethod::kAddInput), expectedInner);

  // The outer call includes the inner one.
  Traffic expectedOuter;
  expectedOuter.numCalls = 1;
  expectedOuter.numSampledCalls = 1;
  expectedOuter.readBytes = 1'000;
  expectedOuter.writeBytes = 100;
  expectedOuter.nanos = 100;
  expectedOuter.numOverlappedCalls = 1;
  EXPECT_EQ(listener->traffic(0, 1, OperatorMethod::kGetOutput), expectedOuter);

  // The frames are free again and a call on its own does not overlap.
  callOnce(*listener);
  EXPECT_EQ(listener->totals().numCalls, 3);
  EXPECT_EQ(listener->totals().numOverlappedCalls, 2);
  EXPECT_EQ(listener->totals().numDroppedCalls, 0);

  // More was attributed than the run saw, and the run says so.
  listener->finishRun();
  const auto reconciliation = listener->reconcile();
  EXPECT_TRUE(reconciliation.valid);
  EXPECT_FALSE(reconciliation.attributable);
}

TEST_F(MemoryTrafficListenerTest, backwardCounters) {
  auto listener = makeStartedListener({
      // The read counter wraps.
      makeSample(~0ULL - 10, 500, 10),
      makeSample(20, 564, 20),
      // The write counter is reset.
      makeSample(1'000, 1'000, 30),
      makeSample(2'000, 0, 40),
      // Both go backwards.
      makeSample(1'000, 1'000, 50),
      makeSample(999, 999, 60),
  });
  callOnce(*listener);
  callOnce(*listener, true);
  callOnce(*listener);

  // The bytes the other counter moved and the time are left out too.
  Traffic expected;
  expected.numCalls = 3;
  expected.numThrows = 1;
  expected.numBackwardCounters = 3;
  EXPECT_EQ(listener->totals(), expected);
}

TEST_F(MemoryTrafficListenerTest, failedReads) {
  MemoryTrafficSample failed;
  failed.beginNanos = 15;
  failed.monotonicNanos = 15;
  failed.timeValid = true;
  auto listener = makeStartedListener({
      // Fails on entry.
      failed,
      makeSample(1'000, 100, 20),
      // Fails on exit.
      makeSample(2'000, 200, 30),
      failed,
      // Fails on both, together with the clock.
      MemoryTrafficSample{},
      MemoryTrafficSample{},
  });
  callOnce(*listener);
  callOnce(*listener);
  callOnce(*listener, true);

  Traffic expected;
  expected.numCalls = 3;
  expected.numThrows = 1;
  expected.numFailedReads = 3;
  EXPECT_EQ(listener->totals(), expected);

  // The next call is sampled from the fake's steps.
  callOnce(*listener);
  expected.numCalls = 4;
  expected.numSampledCalls = 1;
  expected.readBytes = 640;
  expected.writeBytes = 64;
  expected.nanos = 100;
  expected.samplingNanos = 10;
  EXPECT_EQ(listener->totals(), expected);
}

TEST_F(MemoryTrafficListenerTest, invalidTimes) {
  auto noClock = makeSample(3'000, 300, 0);
  noClock.timeValid = false;
  auto noClockOnExit = makeSample(5'500, 550, 0);
  noClockOnExit.timeValid = false;
  // A sample that ends before it begins.
  auto reversed = makeSample(7'000, 700, 100);
  reversed.beginNanos = 101;
  auto listener = makeStartedListener({
      // The clock does not advance.
      makeSample(0, 0, 50),
      makeSample(640, 64, 50),
      // The clock goes backwards.
      makeSample(1'000, 100, 60),
      makeSample(2'000, 200, 59),
      // The clock cannot be read on entry.
      noClock,
      makeSample(4'000, 400, 70),
      // The clock cannot be read on exit.
      makeSample(5'000, 500, 80),
      noClockOnExit,
      // The sample on exit has no valid duration.
      makeSample(6'000, 600, 90),
      reversed,
      // The sample on exit claims to have started before the sample on entry
      // ended, which would make its duration, 95, exceed the call's, 50.
      makeSample(8'000, 800, 200),
      makeSample(9'000, 900, 250, 95),
  });
  for (auto i = 0; i < 6; ++i) {
    callOnce(*listener);
  }

  // The bytes of these calls are left out along with their time.
  Traffic expected;
  expected.numCalls = 6;
  expected.numInvalidTimes = 6;
  EXPECT_EQ(listener->totals(), expected);

  // A sample on exit that starts exactly when the sample on entry ended is
  // valid: the whole call was the sample.
  auto boundary = makeStartedListener({
      makeSample(0, 0, 200),
      makeSample(640, 64, 250, 50),
  });
  callOnce(*boundary);
  expected = Traffic{};
  expected.numCalls = 1;
  expected.numSampledCalls = 1;
  expected.readBytes = 640;
  expected.writeBytes = 64;
  expected.nanos = 50;
  expected.samplingNanos = 50;
  EXPECT_EQ(boundary->totals(), expected);
}

TEST_F(MemoryTrafficListenerTest, droppedCalls) {
  MemoryTrafficListener::Options options;
  options.numFrames = 1;
  auto listener = makeStartedListener({}, options);
  const auto outer = makeCall(0, 1, OperatorMethod::kGetOutput);
  const auto inner = makeCall(0, 2, OperatorMethod::kGetOutput);
  const auto outerToken = listener->onEnter(outer);
  const auto innerToken = listener->onEnter(inner);
  listener->onExit(inner, innerToken, true);
  listener->onExit(outer, outerToken, false);

  Traffic expectedInner;
  expectedInner.numCalls = 1;
  expectedInner.numThrows = 1;
  expectedInner.numDroppedCalls = 1;
  EXPECT_EQ(listener->operatorTraffic(0, 2), expectedInner);
  EXPECT_EQ(listener->operatorTraffic(0, 1).numSampledCalls, 1);
  EXPECT_EQ(listener->operatorTraffic(0, 1).numOverlappedCalls, 1);
}

// A listener measures one run and keeps the calls outside of it apart.
TEST_F(MemoryTrafficListenerTest, outsideRun) {
  auto source = std::make_shared<FakeMemoryTrafficSource>();
  auto listener = std::make_shared<MemoryTrafficListener>(source);
  VELOX_ASSERT_THROW(
      listener->finishRun(),
      "finishRun() must be called once, after startRun()");
  EXPECT_EQ(
      listener->reconcile().invalidReason,
      "startRun() and finishRun() must both be called before reconcile()");

  // Before the run.
  callOnce(*listener);
  // Entered before the run and exited in it.
  const auto early = makeCall(0, 2, OperatorMethod::kAddInput);
  const auto earlyToken = listener->onEnter(early);
  listener->startRun();
  listener->onExit(early, earlyToken, false);
  VELOX_ASSERT_THROW(
      listener->startRun(),
      "startRun() must be called once: a listener measures one run");
  EXPECT_FALSE(listener->reconcile().valid);

  // In the run.
  callOnce(*listener);

  // Entered in the run and exited after it.
  const auto late = makeCall(0, 2, OperatorMethod::kNoMoreInput);
  const auto lateToken = listener->onEnter(late);
  listener->finishRun();
  listener->onExit(late, lateToken, true);
  // After the run.
  callOnce(*listener);
  VELOX_ASSERT_THROW(
      listener->startRun(),
      "startRun() must be called once: a listener measures one run");
  VELOX_ASSERT_THROW(
      listener->finishRun(),
      "finishRun() must be called once, after startRun()");

  Traffic expected;
  expected.numCalls = 5;
  expected.numThrows = 1;
  expected.numOutsideRunCalls = 4;
  expected.numSampledCalls = 1;
  expected.readBytes = source->steps().readBytes;
  expected.writeBytes = source->steps().writeBytes;
  expected.nanos = source->steps().nanos;
  expected.samplingNanos = source->steps().samplingNanos;
  EXPECT_EQ(listener->totals(), expected);

  // Only the call inside the run is attributed. The run saw the samples of
  // the calls around it.
  const auto reconciliation = listener->reconcile();
  EXPECT_TRUE(reconciliation.valid);
  EXPECT_TRUE(reconciliation.attributable);
  EXPECT_EQ(reconciliation.attributedReadBytes, source->steps().readBytes);
  EXPECT_EQ(reconciliation.totalReadBytes, 5 * source->steps().readBytes);
  EXPECT_EQ(
      reconciliation.unattributedReadBytes, 4 * source->steps().readBytes);
}

// A call that exits while finishRun() takes its sample is outside of the run:
// the run ends before that sample, not after it.
TEST_F(MemoryTrafficListenerTest, exitDuringFinishRun) {
  const auto late = makeCall(0, 2, OperatorMethod::kClose);
  MemoryTrafficListener* listenerPtr{nullptr};
  uint64_t lateToken{0};
  // Samples: startRun(), the entry of the late call, then finishRun().
  auto source = std::make_shared<HookedMemoryTrafficSource>(
      2, [&]() { listenerPtr->onExit(late, lateToken, false); });
  auto listener = std::make_shared<MemoryTrafficListener>(source);
  listenerPtr = listener.get();

  listener->startRun();
  lateToken = listener->onEnter(late);
  listener->finishRun();

  Traffic expected;
  expected.numCalls = 1;
  expected.numOutsideRunCalls = 1;
  EXPECT_EQ(listener->totals(), expected);
  const auto reconciliation = listener->reconcile();
  EXPECT_TRUE(reconciliation.valid);
  EXPECT_EQ(reconciliation.attributedReadBytes, 0);
  // The run saw the entry sample and the exit sample of the late call.
  EXPECT_EQ(reconciliation.totalReadBytes, 3 * 640);
  EXPECT_EQ(reconciliation.unattributedReadBytes, 3 * 640);
}

TEST_F(MemoryTrafficListenerTest, reconcile) {
  Traffic attributed;
  attributed.readBytes = 600;
  attributed.writeBytes = 90;
  {
    const auto result = MemoryTrafficListener::reconcile(
        makeSample(1'000, 100, 10), makeSample(2'000, 200, 510), attributed);
    EXPECT_TRUE(result.valid);
    EXPECT_EQ(result.invalidReason, "");
    EXPECT_TRUE(result.attributable);
    EXPECT_EQ(result.totalReadBytes, 1'000);
    EXPECT_EQ(result.totalWriteBytes, 100);
    EXPECT_EQ(result.totalNanos, 500);
    EXPECT_EQ(result.attributedReadBytes, 600);
    EXPECT_EQ(result.attributedWriteBytes, 90);
    EXPECT_EQ(result.unattributedReadBytes, 400);
    EXPECT_EQ(result.unattributedWriteBytes, 10);
    EXPECT_EQ(result.overAttributedReadBytes, 0);
    EXPECT_EQ(result.overAttributedWriteBytes, 0);
  }
  {
    // Overlapped calls attribute more than the run saw.
    attributed.numOverlappedCalls = 2;
    const auto result = MemoryTrafficListener::reconcile(
        makeSample(1'000, 100, 10), makeSample(1'500, 150, 20), attributed);
    EXPECT_TRUE(result.valid);
    EXPECT_FALSE(result.attributable);
    EXPECT_EQ(result.unattributedReadBytes, 0);
    EXPECT_EQ(result.unattributedWriteBytes, 0);
    EXPECT_EQ(result.overAttributedReadBytes, 100);
    EXPECT_EQ(result.overAttributedWriteBytes, 40);
    attributed.numOverlappedCalls = 0;
  }

  // Runs that cannot be measured report why and no number.
  auto noClock = makeSample(2'000, 200, 20);
  noClock.timeValid = false;
  const auto start = makeSample(1'000, 100, 10);
  struct {
    MemoryTrafficSample start;
    MemoryTrafficSample finish;
    std::string reason;
  } invalidRuns[] = {
      {MemoryTrafficSample{},
       makeSample(2'000, 200, 20),
       "The counters could not be read at the run's start"},
      {start,
       MemoryTrafficSample{},
       "The counters could not be read at the run's end"},
      {start,
       makeSample(999, 200, 20),
       "The read counter went backwards over the run"},
      {start,
       makeSample(2'000, 99, 20),
       "The write counter went backwards over the run"},
      {noClock,
       makeSample(3'000, 300, 30),
       "The clock could not be read at the run's start"},
      {start, noClock, "The clock could not be read at the run's end"},
      {start,
       makeSample(2'000, 200, 10),
       "The clock did not advance over the run"},
      {start,
       makeSample(2'000, 200, 9),
       "The clock did not advance over the run"},
  };
  for (const auto& run : invalidRuns) {
    SCOPED_TRACE(run.reason);
    const auto result =
        MemoryTrafficListener::reconcile(run.start, run.finish, attributed);
    EXPECT_FALSE(result.valid);
    EXPECT_EQ(result.invalidReason, run.reason);
    EXPECT_FALSE(result.attributable);
    EXPECT_EQ(result.totalReadBytes, 0);
    EXPECT_EQ(result.totalWriteBytes, 0);
    EXPECT_EQ(result.totalNanos, 0);
    EXPECT_EQ(result.attributedReadBytes, 0);
    EXPECT_EQ(result.unattributedReadBytes, 0);
    EXPECT_EQ(result.overAttributedReadBytes, 0);
    EXPECT_EQ(result.overAttributedWriteBytes, 0);
  }
}

// The traffic of calls left out of the sums shows up as unattributed.
TEST_F(MemoryTrafficListenerTest, reconcileExcludedCalls) {
  auto listener = makeStartedListener({
      makeSample(100, 10, 10),
      makeSample(200, 20, 20),
      // A call whose exit sample fails.
      makeSample(300, 30, 30),
      MemoryTrafficSample{},
      // The sample finishRun() takes.
      makeSample(1'000, 100, 100),
  });
  callOnce(*listener);
  callOnce(*listener);
  listener->finishRun();

  EXPECT_EQ(listener->totals().numSampledCalls, 1);
  EXPECT_EQ(listener->totals().numFailedReads, 1);
  const auto reconciliation = listener->reconcile();
  EXPECT_TRUE(reconciliation.valid);
  EXPECT_TRUE(reconciliation.attributable);
  EXPECT_EQ(reconciliation.totalReadBytes, 1'000);
  EXPECT_EQ(reconciliation.attributedReadBytes, 100);
  EXPECT_EQ(reconciliation.unattributedReadBytes, 900);
  EXPECT_EQ(reconciliation.totalWriteBytes, 100);
  EXPECT_EQ(reconciliation.unattributedWriteBytes, 90);
  EXPECT_EQ(reconciliation.totalNanos, 99);
}

TEST_F(MemoryTrafficListenerTest, serial) {
  auto counter = std::make_shared<exec::CountingOperatorCallListener>();
  ASSERT_EQ(runSerial(makePlan(false), counter), "");

  auto source = std::make_shared<FakeMemoryTrafficSource>();
  auto listener = std::make_shared<MemoryTrafficListener>(source);
  const auto plan = makePlan(false);
  listener->startRun();
  {
    auto task = makeTask(Task::ExecutionMode::kSerial, plan);
    std::string reason;
    ASSERT_TRUE(MemoryTrafficListener::attach(listener, *task, reason));
    EXPECT_EQ(reason, "");
    EXPECT_EQ(task->operatorCallListener(), listener.get());
    EXPECT_EQ(finishTask(task), "");
    EXPECT_EQ(task->executionMode(), Task::ExecutionMode::kSerial);
    EXPECT_EQ(task->numTotalDrivers(), 1);
    EXPECT_EQ(
        task->taskStats()
            .pipelineStats.at(0)
            .operatorStats.at(kFilterProjectId)
            .outputPositions,
        kNumBatches * kBatchSize / 2);
  }
  listener->finishRun();
  exec::test::TaskMonitor::waitForAllTasksDeleted();

  // Values returns each batch from one getOutput().
  EXPECT_GE(
      listener->traffic(0, kValuesId, OperatorMethod::kGetOutput).numCalls,
      kNumBatches);
  verifyAgainstCounter(*listener, *counter, *source);

  // The fake advances once per sample, so the run saw 2 * numCalls + 1 steps
  // and each call was charged one.
  const auto numCalls = listener->totals().numCalls;
  const auto reconciliation = listener->reconcile();
  const auto& steps = source->steps();
  EXPECT_TRUE(reconciliation.valid);
  EXPECT_TRUE(reconciliation.attributable);
  EXPECT_EQ(
      reconciliation.totalReadBytes, (2 * numCalls + 1) * steps.readBytes);
  EXPECT_EQ(reconciliation.attributedReadBytes, numCalls * steps.readBytes);
  EXPECT_EQ(
      reconciliation.unattributedReadBytes, (numCalls + 1) * steps.readBytes);
  EXPECT_EQ(
      reconciliation.unattributedWriteBytes, (numCalls + 1) * steps.writeBytes);
  EXPECT_EQ(reconciliation.overAttributedReadBytes, 0);
  EXPECT_EQ(reconciliation.totalNanos, (2 * numCalls + 1) * steps.nanos);
}

TEST_F(MemoryTrafficListenerTest, serialThrow) {
  // The projection fails on the first batch.
  const std::string projection{"c0 / 0"};
  auto counter = std::make_shared<exec::CountingOperatorCallListener>();
  ASSERT_EQ(
      runSerial(makePlan(false, projection), counter), "division by zero");
  EXPECT_EQ(counter->totals().numThrowingExits, 1);

  auto source = std::make_shared<FakeMemoryTrafficSource>();
  auto listener = std::make_shared<MemoryTrafficListener>(source);
  listener->startRun();
  EXPECT_EQ(
      runSerial(makePlan(false, projection), listener), "division by zero");
  listener->finishRun();

  // The call that threw is recorded with its traffic like any other.
  const auto traffic =
      listener->traffic(0, kFilterProjectId, OperatorMethod::kGetOutput);
  EXPECT_EQ(traffic.numThrows, 1);
  EXPECT_GE(traffic.numCalls, 1);
  EXPECT_EQ(traffic.numSampledCalls, traffic.numCalls);
  EXPECT_EQ(traffic.readBytes, traffic.numCalls * source->steps().readBytes);
  EXPECT_EQ(listener->totals().numThrows, 1);
  verifyAgainstCounter(*listener, *counter, *source);
}

TEST_F(MemoryTrafficListenerTest, parallel) {
  auto source = std::make_shared<FakeMemoryTrafficSource>();
  auto listener = std::make_shared<MemoryTrafficListener>(source);
  const auto plan = makePlan(true);
  listener->startRun();

  // attach() refuses a parallel task.
  {
    auto task = makeTask(Task::ExecutionMode::kParallel, plan);
    std::string reason;
    EXPECT_FALSE(MemoryTrafficListener::attach(listener, *task, reason));
    EXPECT_EQ(
        reason,
        "Memory traffic cannot be attributed to the operators of a task that "
        "is not in serial execution mode: the counters are shared by all "
        "threads");
    EXPECT_EQ(task->operatorCallListener(), nullptr);
    EXPECT_EQ(finishTask(task), "");
  }
  exec::test::TaskMonitor::waitForAllTasksDeleted();
  EXPECT_EQ(listener->totals(), Traffic{});

  // Two drivers inside operator calls at once: both calls are labeled.
  {
    const auto first = makeCall(0, 1, OperatorMethod::kAddInput);
    const auto second = makeCall(1, 1, OperatorMethod::kAddInput);
    const auto firstToken = listener->onEnter(first);
    const auto secondToken = listener->onEnter(second);
    listener->onExit(first, firstToken, false);
    listener->onExit(second, secondToken, false);
    const auto traffic = listener->traffic(0, 1, OperatorMethod::kAddInput);
    EXPECT_EQ(traffic.numCalls, 2);
    EXPECT_EQ(traffic.numSampledCalls, 2);
    EXPECT_EQ(traffic.numOverlappedCalls, 2);
  }

  // Set directly on a parallel task, the listener stays balanced and
  // consistent under concurrent callbacks.
  {
    auto task = makeTask(Task::ExecutionMode::kParallel, plan);
    task->setOperatorCallListener(listener);
    EXPECT_EQ(finishTask(task), "");
    EXPECT_EQ(task->numTotalDrivers(), kNumParallelDrivers);
  }
  exec::test::TaskMonitor::waitForAllTasksDeleted();
  const auto totals = listener->totals();
  EXPECT_GT(totals.numCalls, 2 * kNumBatches);
  EXPECT_EQ(totals.numThrows, 0);
  EXPECT_EQ(totals.numDroppedCalls, 0);
  EXPECT_EQ(totals.numOutsideRunCalls, 0);
  EXPECT_EQ(totals.numFailedReads, 0);
  EXPECT_EQ(totals.numBackwardCounters, 0);
  // The fake's clock advances with every sample, so no call has invalid time.
  EXPECT_EQ(totals.numInvalidTimes, 0);
  EXPECT_EQ(totals.numSampledCalls, totals.numCalls);
  // Each call is charged at least its own step.
  EXPECT_GE(totals.readBytes, totals.numCalls * source->steps().readBytes);

  // All calls have exited: a call made now overlaps nothing.
  const auto numOverlappedCalls = totals.numOverlappedCalls;
  EXPECT_GE(numOverlappedCalls, 2);
  callOnce(*listener);
  EXPECT_EQ(listener->totals().numOverlappedCalls, numOverlappedCalls);

  // The run is measured and labeled as not attributable.
  listener->finishRun();
  EXPECT_EQ(source->numSamples(), 2 * listener->totals().numCalls + 2);
  const auto reconciliation = listener->reconcile();
  EXPECT_TRUE(reconciliation.valid);
  EXPECT_FALSE(reconciliation.attributable);
}

} // namespace
} // namespace facebook::velox::memtraffic::test
