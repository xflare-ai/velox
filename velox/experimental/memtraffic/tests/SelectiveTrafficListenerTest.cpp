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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/experimental/memtraffic/MemoryTrafficListener.h"
#include "velox/experimental/memtraffic/tests/FakeMemoryTrafficSource.h"

namespace facebook::velox::memtraffic::test {
namespace {

using exec::OperatorMethod;
using exec::Task;
using Kind = SelectiveTrafficListener::SelectionKind;
using Selection = SelectiveTrafficListener::Selection;
using Stratum = SelectiveTrafficListener::Stratum;

constexpr int32_t kNumCounters{4};
// What the fake source adds per sample.
constexpr uint64_t kReadStep{640};
constexpr uint64_t kWriteStep{64};
constexpr uint64_t kNanosStep{100};
constexpr uint64_t kSamplingNanos{10};

exec::OperatorCallInfo makeCall(int32_t operatorId, OperatorMethod method) {
  return {"task", 0, 0, 0, operatorId, "node", "Test", method};
}

std::shared_ptr<FakeMemoryTrafficSource> makeSource(
    std::vector<MemoryTrafficSample> script = {}) {
  return std::make_shared<FakeMemoryTrafficSource>(
      FakeMemoryTrafficSource::Steps{
          kReadStep, kWriteStep, kNanosStep, kSamplingNanos, kNumCounters},
      std::move(script));
}

std::shared_ptr<SelectiveTrafficListener> makeListener(
    const std::shared_ptr<FakeMemoryTrafficSource>& source,
    const Selection& selection) {
  SelectiveTrafficListener::Options options;
  options.selection = selection;
  return std::make_shared<SelectiveTrafficListener>(source, options);
}

// Makes 'numCalls' balanced calls.
void call(
    SelectiveTrafficListener& listener,
    int32_t operatorId,
    OperatorMethod method,
    int32_t numCalls = 1) {
  const auto info = makeCall(operatorId, method);
  for (auto i = 0; i < numCalls; ++i) {
    listener.onExit(info, listener.onEnter(info), false);
  }
}

// Returns the stratum of the operator method in pipeline 0, which must exist.
Stratum find(
    const SelectiveTrafficListener& listener,
    int32_t operatorId,
    OperatorMethod method) {
  for (auto& stratum : listener.strata()) {
    if (stratum.pipelineId == 0 && stratum.operatorId == operatorId &&
        stratum.method == method) {
      return stratum;
    }
  }
  ADD_FAILURE() << "No stratum for operator " << operatorId << " "
                << exec::operatorMethodName(method);
  return {};
}

// Returns the ordinals below 'numCalls' that kRandom selects by a draw.
std::vector<uint64_t> drawnOrdinals(
    const Selection& selection,
    int32_t operatorId,
    OperatorMethod method,
    uint64_t numCalls) {
  std::vector<uint64_t> ordinals;
  for (uint64_t ordinal = selection.certainFirst; ordinal < numCalls;
       ++ordinal) {
    if (SelectiveTrafficListener::draw(
            selection.seed, 0, operatorId, method, ordinal, selection.oneIn)) {
      ordinals.push_back(ordinal);
    }
  }
  return ordinals;
}

class SelectiveTrafficListenerTest : public exec::test::OperatorTestBase {};

// Every call is sampled, and the sums are those of MemoryTrafficListener over
// the same calls.
TEST_F(SelectiveTrafficListenerTest, all) {
  auto source = makeSource();
  auto listener = makeListener(source, {.kind = Kind::kAll});
  listener->startRun();
  call(*listener, 1, OperatorMethod::kGetOutput, 5);
  call(*listener, 2, OperatorMethod::kAddInput, 3);
  listener->finishRun();

  const auto check = listener->check();
  EXPECT_TRUE(check.valid) << check.invalidReason;
  // Two per call and the two of the run.
  EXPECT_EQ(source->numSamples(), 18);
  EXPECT_EQ(listener->numSnapshots(), 18);
  ASSERT_EQ(listener->strata().size(), 2);

  const auto getOutput = find(*listener, 1, OperatorMethod::kGetOutput);
  EXPECT_EQ(getOutput.numEnters, 5);
  EXPECT_EQ(getOutput.numExits, 5);
  EXPECT_EQ(getOutput.numSelected, 5);
  EXPECT_EQ(getOutput.numUnselected, 0);
  EXPECT_EQ(getOutput.numValid(), 5);
  EXPECT_EQ(getOutput.numInvalid(), 0);
  EXPECT_FALSE(getOutput.unsampled());
  EXPECT_TRUE(getOutput.complete());
  EXPECT_EQ(getOutput.inclusionProbability, 1);
  EXPECT_EQ(getOutput.certain.numSamples, 5);
  EXPECT_EQ(getOutput.certain.readBytes, 5 * kReadStep);
  EXPECT_EQ(getOutput.certain.writeBytes, 5 * kWriteStep);
  EXPECT_EQ(getOutput.certain.nanos, 5 * kNanosStep);
  EXPECT_EQ(getOutput.certain.enterSamplingNanos, 5 * kSamplingNanos);
  EXPECT_EQ(getOutput.certain.exitSamplingNanos, 5 * kSamplingNanos);
  // Counter i advances by i + 1 per sample.
  EXPECT_THAT(getOutput.certain.counts, testing::ElementsAre(5, 10, 15, 20));
  EXPECT_EQ(getOutput.certain.numEligible, 5);
  EXPECT_EQ(getOutput.certain.numSelected, 5);
  EXPECT_EQ(getOutput.drawn.numEligible, 0);
  EXPECT_EQ(getOutput.drawn.numSamples, 0);
  {
    // Each of the 16 samples around a call took 10 ns: bucket [8, 16).
    std::vector<uint64_t> expected(
        SelectiveTrafficListener::kNumTimeBuckets, 0);
    expected[4] = 8;
    EXPECT_EQ(listener->enterSamplingHistogram(), expected);
    EXPECT_EQ(listener->exitSamplingHistogram(), expected);
  }
  EXPECT_THAT(getOutput.drawn.counts, testing::ElementsAre(0, 0, 0, 0));
  EXPECT_THAT(
      getOutput.firstSelectedOrdinals, testing::ElementsAre(0, 1, 2, 3, 4));
  EXPECT_EQ(getOutput.estimatedReadBytes(1), 5 * kReadStep);

  const auto addInput = find(*listener, 2, OperatorMethod::kAddInput);
  EXPECT_EQ(addInput.certain.numSamples, 3);
  EXPECT_THAT(addInput.certain.counts, testing::ElementsAre(3, 6, 9, 12));

  // The samples of the run: index 0 and index 17.
  EXPECT_THAT(listener->runStartCounts(), testing::ElementsAre(0, 0, 0, 0));
  EXPECT_THAT(
      listener->runFinishCounts(), testing::ElementsAre(17, 34, 51, 68));
  EXPECT_EQ(
      listener->runFinish().readBytes - listener->runStart().readBytes,
      17 * kReadStep);

  // Today's listener over the same calls.
  MemoryTrafficListener full(makeSource());
  full.startRun();
  for (auto i = 0; i < 8; ++i) {
    const auto info = i < 5 ? makeCall(1, OperatorMethod::kGetOutput)
                            : makeCall(2, OperatorMethod::kAddInput);
    full.onExit(info, full.onEnter(info), false);
  }
  full.finishRun();
  const auto totals = full.totals();
  EXPECT_EQ(totals.numSampledCalls, 8);
  EXPECT_EQ(
      totals.readBytes,
      getOutput.certain.readBytes + addInput.certain.readBytes);
  EXPECT_EQ(
      totals.writeBytes,
      getOutput.certain.writeBytes + addInput.certain.writeBytes);
  EXPECT_EQ(totals.nanos, getOutput.certain.nanos + addInput.certain.nanos);
}

// No call is sampled: the run takes exactly its two samples.
TEST_F(SelectiveTrafficListenerTest, none) {
  auto source = makeSource();
  auto listener = makeListener(source, {.kind = Kind::kNone});
  listener->startRun();
  call(*listener, 1, OperatorMethod::kGetOutput, 100);
  call(*listener, 1, OperatorMethod::kIsBlocked, 100);
  listener->finishRun();

  EXPECT_EQ(source->numSamples(), 2);
  EXPECT_EQ(listener->numSnapshots(), 2);
  const auto check = listener->check();
  EXPECT_TRUE(check.valid) << check.invalidReason;
  const auto stratum = find(*listener, 1, OperatorMethod::kGetOutput);
  EXPECT_EQ(stratum.numEnters, 100);
  EXPECT_EQ(stratum.numExits, 100);
  EXPECT_EQ(stratum.numUnselected, 100);
  EXPECT_EQ(stratum.numSelected, 0);
  EXPECT_TRUE(stratum.unsampled());
  // Excluded by the policy: in neither weight class.
  EXPECT_EQ(stratum.certain.numEligible, 0);
  EXPECT_EQ(stratum.drawn.numEligible, 0);
  EXPECT_EQ(stratum.inclusionProbability, 0);
  // Not selected is not dropped.
  EXPECT_EQ(stratum.numDropped, 0);
  EXPECT_EQ(
      listener->runFinish().readBytes - listener->runStart().readBytes,
      kReadStep);
}

// Only the calls of the listed methods are sampled.
TEST_F(SelectiveTrafficListenerTest, methods) {
  auto source = makeSource();
  const uint32_t mask =
      (1u << static_cast<uint32_t>(OperatorMethod::kGetOutput)) |
      (1u << static_cast<uint32_t>(OperatorMethod::kAddInput));
  auto listener =
      makeListener(source, {.kind = Kind::kMethods, .methodMask = mask});
  listener->startRun();
  for (auto method = 0; method < exec::kNumOperatorMethods; ++method) {
    call(*listener, 1, static_cast<OperatorMethod>(method), 10);
  }
  listener->finishRun();

  EXPECT_TRUE(listener->check().valid);
  EXPECT_EQ(source->numSamples(), 2 + 2 * 20);
  for (const auto& stratum : listener->strata()) {
    SCOPED_TRACE(exec::operatorMethodName(stratum.method));
    const bool listed = stratum.method == OperatorMethod::kGetOutput ||
        stratum.method == OperatorMethod::kAddInput;
    EXPECT_EQ(stratum.numEnters, 10);
    EXPECT_EQ(stratum.numSelected, listed ? 10 : 0);
    EXPECT_EQ(stratum.numUnselected, listed ? 0 : 10);
    EXPECT_EQ(stratum.certain.numSamples, listed ? 10 : 0);
    EXPECT_EQ(stratum.inclusionProbability, listed ? 1 : 0);
    EXPECT_EQ(stratum.unsampled(), !listed);
  }
}

// A fixed share of the calls of each stratum, chosen by the seed, the stratum
// and the ordinal alone.
TEST_F(SelectiveTrafficListenerTest, random) {
  constexpr int32_t kNumCalls{2'000};
  const Selection selection{.kind = Kind::kRandom, .seed = 7, .oneIn = 4};
  const auto run = [&](const Selection& runSelection, bool interleaved) {
    auto source = makeSource();
    auto listener = makeListener(source, runSelection);
    listener->startRun();
    if (interleaved) {
      // The order of the calls of other strata does not change a draw.
      for (auto i = 0; i < kNumCalls; ++i) {
        call(*listener, 2, OperatorMethod::kAddInput);
        call(*listener, 1, OperatorMethod::kGetOutput);
        call(*listener, 1, OperatorMethod::kIsBlocked);
      }
    } else {
      call(*listener, 1, OperatorMethod::kGetOutput, kNumCalls);
      call(*listener, 2, OperatorMethod::kAddInput, kNumCalls);
    }
    listener->finishRun();
    EXPECT_TRUE(listener->check().valid);
    return std::make_pair(source, listener);
  };

  const auto [source, listener] = run(selection, false);
  uint64_t numSelected{0};
  for (const auto& [operatorId, method] :
       {std::pair{1, OperatorMethod::kGetOutput},
        std::pair{2, OperatorMethod::kAddInput}}) {
    SCOPED_TRACE(operatorId);
    const auto expected =
        drawnOrdinals(selection, operatorId, method, kNumCalls);
    // About one in four.
    EXPECT_GT(expected.size(), kNumCalls / 4 - 100);
    EXPECT_LT(expected.size(), kNumCalls / 4 + 100);
    const auto stratum = find(*listener, operatorId, method);
    // The counts are exact.
    EXPECT_EQ(stratum.numEnters, kNumCalls);
    EXPECT_EQ(stratum.numSelected, expected.size());
    EXPECT_EQ(stratum.numUnselected, kNumCalls - expected.size());
    EXPECT_EQ(stratum.drawn.numSamples, expected.size());
    EXPECT_EQ(stratum.drawn.numEligible, kNumCalls);
    EXPECT_EQ(stratum.drawn.numSelected, expected.size());
    EXPECT_EQ(stratum.certain.numEligible, 0);
    EXPECT_EQ(stratum.certain.numSamples, 0);
    EXPECT_EQ(stratum.inclusionProbability, 0.25);
    EXPECT_TRUE(stratum.complete());
    EXPECT_THAT(
        stratum.firstSelectedOrdinals,
        testing::ElementsAreArray(expected.begin(), expected.begin() + 16));
    // Each sampled call stands for four.
    EXPECT_EQ(stratum.drawn.readBytes, expected.size() * kReadStep);
    EXPECT_EQ(stratum.estimatedReadBytes(4), 4 * expected.size() * kReadStep);
    EXPECT_EQ(stratum.estimatedWriteBytes(4), 4 * expected.size() * kWriteStep);
    EXPECT_EQ(stratum.estimatedNanos(4), 4 * expected.size() * kNanosStep);
    EXPECT_EQ(stratum.drawn.counts[3], 4 * expected.size());
    numSelected += expected.size();
  }
  EXPECT_EQ(source->numSamples(), 2 + 2 * numSelected);

  {
    // The same seed selects the same calls, whatever runs in between.
    const auto [otherSource, other] = run(selection, true);
    for (const auto& [operatorId, method] :
         {std::pair{1, OperatorMethod::kGetOutput},
          std::pair{2, OperatorMethod::kAddInput}}) {
      const auto first = find(*listener, operatorId, method);
      const auto second = find(*other, operatorId, method);
      EXPECT_EQ(first.selectedDigest, second.selectedDigest);
      EXPECT_EQ(first.firstSelectedOrdinals, second.firstSelectedOrdinals);
      EXPECT_EQ(first.numSelected, second.numSelected);
    }
  }
  {
    // Another seed selects other calls.
    auto otherSelection = selection;
    otherSelection.seed = 8;
    const auto [otherSource, other] = run(otherSelection, false);
    EXPECT_NE(
        find(*listener, 1, OperatorMethod::kGetOutput).selectedDigest,
        find(*other, 1, OperatorMethod::kGetOutput).selectedDigest);
  }
  {
    // One in one samples every call, as kAll does, without a draw.
    auto everySelection = selection;
    everySelection.oneIn = 1;
    const auto [otherSource, other] = run(everySelection, false);
    const auto stratum = find(*other, 1, OperatorMethod::kGetOutput);
    EXPECT_EQ(stratum.numSelected, kNumCalls);
    EXPECT_EQ(stratum.certain.numSamples, kNumCalls);
    EXPECT_EQ(stratum.drawn.numSamples, 0);
    EXPECT_EQ(stratum.inclusionProbability, 1);
    EXPECT_EQ(otherSource->numSamples(), 2 + 2 * 2 * kNumCalls);
  }
}

// The first calls of a stratum with certainty, the rest drawn as without.
TEST_F(SelectiveTrafficListenerTest, certainFirst) {
  constexpr int32_t kNumCalls{1'000};
  const Selection selection{
      .kind = Kind::kRandom, .seed = 11, .oneIn = 4, .certainFirst = 8};
  auto listener = makeListener(makeSource(), selection);
  listener->startRun();
  call(*listener, 1, OperatorMethod::kGetOutput, kNumCalls);
  // A stratum with fewer calls than are certain.
  call(*listener, 1, OperatorMethod::kClose, 3);
  listener->finishRun();
  EXPECT_TRUE(listener->check().valid);

  const auto drawn =
      drawnOrdinals(selection, 1, OperatorMethod::kGetOutput, kNumCalls);
  {
    // The draws past the first eight are those of the plain selection.
    auto plain = selection;
    plain.certainFirst = 0;
    auto expected =
        drawnOrdinals(plain, 1, OperatorMethod::kGetOutput, kNumCalls);
    std::erase_if(expected, [](uint64_t ordinal) { return ordinal < 8; });
    EXPECT_EQ(drawn, expected);
  }
  const auto stratum = find(*listener, 1, OperatorMethod::kGetOutput);
  EXPECT_EQ(stratum.certain.numEligible, 8);
  EXPECT_EQ(stratum.certain.numSelected, 8);
  EXPECT_EQ(stratum.drawn.numEligible, kNumCalls - 8);
  EXPECT_EQ(stratum.drawn.numSelected, drawn.size());
  EXPECT_EQ(stratum.certain.numSamples, 8);
  EXPECT_EQ(stratum.drawn.numSamples, drawn.size());
  EXPECT_EQ(stratum.numSelected, 8 + drawn.size());
  EXPECT_THAT(
      std::vector<uint64_t>(
          stratum.firstSelectedOrdinals.begin(),
          stratum.firstSelectedOrdinals.begin() + 8),
      testing::ElementsAre(0, 1, 2, 3, 4, 5, 6, 7));
  // Weight one for the certain calls, four for the drawn.
  EXPECT_EQ(stratum.estimatedReadBytes(4), (8 + 4 * drawn.size()) * kReadStep);

  const auto close = find(*listener, 1, OperatorMethod::kClose);
  EXPECT_EQ(close.certain.numSamples, 3);
  EXPECT_EQ(close.drawn.numSamples, 0);
  EXPECT_EQ(close.estimatedReadBytes(4), 3 * kReadStep);
}

// The draw is uniform and does not fall into step with periodic calls.
TEST_F(SelectiveTrafficListenerTest, draw) {
  constexpr uint64_t kNumOrdinals{1 << 20};
  constexpr uint32_t kOneIn{64};
  uint64_t numSelected{0};
  // Selected ordinals by their remainder modulo 64 and modulo 3: a selection
  // by a modulo of the ordinal would put all of them into one class.
  std::vector<uint64_t> byRemainder64(64, 0);
  std::vector<uint64_t> byRemainder3(3, 0);
  for (uint64_t ordinal = 0; ordinal < kNumOrdinals; ++ordinal) {
    if (SelectiveTrafficListener::draw(
            42, 0, 1, OperatorMethod::kGetOutput, ordinal, kOneIn)) {
      ++numSelected;
      ++byRemainder64[ordinal % 64];
      ++byRemainder3[ordinal % 3];
    }
  }
  const double expected = static_cast<double>(kNumOrdinals) / kOneIn;
  EXPECT_NEAR(numSelected, expected, 0.03 * expected);
  for (const auto count : byRemainder64) {
    EXPECT_NEAR(count, expected / 64, 0.4 * expected / 64);
  }
  for (const auto count : byRemainder3) {
    EXPECT_NEAR(count, expected / 3, 0.05 * expected / 3);
  }

  // Seed, pipeline, operator and method each change the sequence.
  const auto sequence = [](uint64_t seed,
                           int32_t pipelineId,
                           int32_t operatorId,
                           OperatorMethod method) {
    std::vector<bool> selected;
    for (uint64_t ordinal = 0; ordinal < 4'096; ++ordinal) {
      selected.push_back(
          SelectiveTrafficListener::draw(
              seed, pipelineId, operatorId, method, ordinal, 4));
    }
    return selected;
  };
  const auto base = sequence(1, 0, 1, OperatorMethod::kGetOutput);
  EXPECT_EQ(base, sequence(1, 0, 1, OperatorMethod::kGetOutput));
  EXPECT_NE(base, sequence(2, 0, 1, OperatorMethod::kGetOutput));
  EXPECT_NE(base, sequence(1, 1, 1, OperatorMethod::kGetOutput));
  EXPECT_NE(base, sequence(1, 0, 2, OperatorMethod::kGetOutput));
  EXPECT_NE(base, sequence(1, 0, 1, OperatorMethod::kAddInput));
  // Strata whose ids trade places do not share a sequence.
  EXPECT_NE(
      sequence(1, 0, 1, static_cast<OperatorMethod>(2)),
      sequence(1, 0, 2, static_cast<OperatorMethod>(1)));
  EXPECT_NE(
      sequence(1, 1, 2, OperatorMethod::kGetOutput),
      sequence(1, 2, 1, OperatorMethod::kGetOutput));
  EXPECT_NE(
      sequence(1, 2, 0, OperatorMethod::kGetOutput),
      sequence(2, 1, 0, OperatorMethod::kGetOutput));

  // One in one is every call.
  for (uint64_t ordinal = 0; ordinal < 100; ++ordinal) {
    EXPECT_TRUE(
        SelectiveTrafficListener::draw(
            3, 0, 1, OperatorMethod::kGetOutput, ordinal, 1));
  }
}

// A selected call whose sample failed makes its stratum incomplete. It is
// kept apart from the calls that were not selected, and the run stays valid.
TEST_F(SelectiveTrafficListenerTest, failedSample) {
  const auto sample = [](uint64_t nanos) {
    return FakeMemoryTrafficSource::makeSample(0, 0, nanos, 1);
  };
  MemoryTrafficSample failed = sample(30);
  failed.bytesValid = false;
  // The run's start, one valid call, one call whose exit cannot be read.
  auto source =
      makeSource({sample(10), sample(20), sample(25), sample(28), failed});
  auto listener = makeListener(source, {.kind = Kind::kAll});
  listener->startRun();
  call(*listener, 1, OperatorMethod::kGetOutput, 2);
  listener->finishRun();

  const auto check = listener->check();
  EXPECT_TRUE(check.valid) << check.invalidReason;
  const auto stratum = find(*listener, 1, OperatorMethod::kGetOutput);
  EXPECT_EQ(stratum.numSelected, 2);
  EXPECT_EQ(stratum.numUnselected, 0);
  EXPECT_EQ(stratum.numValid(), 1);
  EXPECT_EQ(stratum.numInvalid(), 1);
  EXPECT_EQ(stratum.certain.numSelected, 2);
  EXPECT_EQ(stratum.certain.numSamples, 1);
  EXPECT_EQ(stratum.numFailedReads, 1);
  EXPECT_FALSE(stratum.complete());
  EXPECT_FALSE(stratum.unsampled());
  EXPECT_THAT(stratum.firstSelectedOrdinals, testing::ElementsAre(0, 1));
}

// Runs that cannot be used.
// A record per selected call: its place in the stratum, the four times of
// its two samples, what each counter moved and the call that came next.
TEST_F(SelectiveTrafficListenerTest, callRecords) {
  using Outcome = SelectiveTrafficListener::CallOutcome;
  const Selection selection{.kind = Kind::kRandom, .seed = 11, .oneIn = 4};
  auto source = makeSource();
  SelectiveTrafficListener::Options options;
  options.selection = selection;
  options.maxCallRecords = 8;
  SelectiveTrafficListener listener(source, options);
  listener.startRun();
  // Sample 0 is the start of the run.
  constexpr uint64_t kNumCalls{200};
  for (uint64_t i = 0; i < kNumCalls; ++i) {
    call(listener, 1, OperatorMethod::kGetOutput);
    call(listener, 2, OperatorMethod::kIsBlocked);
  }
  listener.finishRun();
  EXPECT_TRUE(listener.check().valid);

  // The selected calls in the order they ran.
  struct Expected {
    int32_t operatorId;
    OperatorMethod method;
    uint64_t ordinal;
  };
  std::vector<Expected> expected;
  for (uint64_t i = 0; i < kNumCalls; ++i) {
    if (SelectiveTrafficListener::draw(
            11, 0, 1, OperatorMethod::kGetOutput, i, 4)) {
      expected.push_back({1, OperatorMethod::kGetOutput, i});
    }
    if (SelectiveTrafficListener::draw(
            11, 0, 2, OperatorMethod::kIsBlocked, i, 4)) {
      expected.push_back({2, OperatorMethod::kIsBlocked, i});
    }
  }
  ASSERT_GT(expected.size(), 8);
  ASSERT_EQ(listener.numCallRecords(), 8);
  EXPECT_EQ(listener.numCallRecordsDropped(), expected.size() - 8);

  std::map<int32_t, uint64_t> numSelected;
  for (uint64_t i = 0; i < 8; ++i) {
    SCOPED_TRACE(i);
    const auto& record = listener.callRecord(i);
    EXPECT_EQ(record.pipelineId, 0);
    EXPECT_EQ(record.operatorId, expected[i].operatorId);
    EXPECT_EQ(record.method, expected[i].method);
    EXPECT_EQ(record.ordinal, expected[i].ordinal);
    EXPECT_EQ(record.selectedOrdinal, numSelected[record.operatorId]++);
    EXPECT_FALSE(record.certain);
    EXPECT_EQ(record.outcome, Outcome::kValid);
    // The samples of the call are number 2 * i + 1 and 2 * i + 2 of the
    // source. Sample n ends at (n + 1) steps and took kSamplingNanos.
    EXPECT_EQ(record.enterEndNanos, (2 * i + 2) * kNanosStep);
    EXPECT_EQ(record.enterBeginNanos, record.enterEndNanos - kSamplingNanos);
    EXPECT_EQ(record.exitEndNanos, (2 * i + 3) * kNanosStep);
    EXPECT_EQ(record.exitBeginNanos, record.exitEndNanos - kSamplingNanos);
    EXPECT_EQ(record.readBytes, kReadStep);
    EXPECT_EQ(record.writeBytes, kWriteStep);
    const auto* counts = listener.callRecordCounts(i);
    EXPECT_THAT(
        std::vector<uint64_t>(counts, counts + kNumCounters),
        testing::ElementsAre(1, 2, 3, 4));
    // Calls alternate between the two operators, and every call is entered,
    // selected or not.
    EXPECT_TRUE(record.hasNext);
    EXPECT_EQ(record.nextPipelineId, 0);
    EXPECT_EQ(record.nextOperatorId, record.operatorId == 1 ? 2 : 1);
    EXPECT_EQ(
        record.nextMethod,
        record.operatorId == 1 ? OperatorMethod::kIsBlocked
                               : OperatorMethod::kGetOutput);
  }
  // The sums count every selected call, with a record or without.
  const auto getOutput = find(listener, 1, OperatorMethod::kGetOutput);
  const auto isBlocked = find(listener, 2, OperatorMethod::kIsBlocked);
  EXPECT_EQ(
      getOutput.drawn.numSamples + isBlocked.drawn.numSamples, expected.size());

  {
    // The same calls give the same digest, other counters another.
    const auto digest = [&](uint64_t readStep) {
      auto other = std::make_shared<FakeMemoryTrafficSource>(
          FakeMemoryTrafficSource::Steps{
              readStep, kWriteStep, kNanosStep, kSamplingNanos, kNumCounters});
      SelectiveTrafficListener repeat(other, options);
      repeat.startRun();
      for (uint64_t i = 0; i < kNumCalls; ++i) {
        call(repeat, 1, OperatorMethod::kGetOutput);
        call(repeat, 2, OperatorMethod::kIsBlocked);
      }
      repeat.finishRun();
      return repeat.callRecordsDigest();
    };
    EXPECT_EQ(digest(kReadStep), listener.callRecordsDigest());
    EXPECT_NE(digest(kReadStep + 1), listener.callRecordsDigest());
    EXPECT_NE(listener.callRecordsDigest(), 0);
  }

  {
    // No record is kept unless asked for, and the last call has no next.
    auto plain = makeListener(makeSource(), {.kind = Kind::kAll});
    plain->startRun();
    call(*plain, 1, OperatorMethod::kGetOutput, 3);
    plain->finishRun();
    EXPECT_EQ(plain->numCallRecords(), 0);
    EXPECT_EQ(plain->numCallRecordsDropped(), 0);
    EXPECT_EQ(plain->callRecordsDigest(), 0);

    options.selection = {.kind = Kind::kAll};
    SelectiveTrafficListener last(makeSource(), options);
    last.startRun();
    call(last, 1, OperatorMethod::kGetOutput, 2);
    last.finishRun();
    ASSERT_EQ(last.numCallRecords(), 2);
    EXPECT_TRUE(last.callRecord(0).certain);
    EXPECT_TRUE(last.callRecord(0).hasNext);
    EXPECT_FALSE(last.callRecord(1).hasNext);
  }

  {
    // A call whose sample failed has a record without bytes.
    options.selection = {.kind = Kind::kAll};
    SelectiveTrafficListener failed(
        makeSource(
            {FakeMemoryTrafficSource::makeSample(0, 0, 100, 10),
             FakeMemoryTrafficSource::makeSample(1'000, 0, 200, 10),
             MemoryTrafficSample{2'000, 0, 290, 300, false, true}}),
        options);
    failed.startRun();
    call(failed, 1, OperatorMethod::kGetOutput);
    failed.finishRun();
    ASSERT_EQ(failed.numCallRecords(), 1);
    const auto& record = failed.callRecord(0);
    EXPECT_EQ(record.outcome, Outcome::kFailedRead);
    EXPECT_STREQ(
        SelectiveTrafficListener::callOutcomeName(record.outcome),
        "failed_read");
    EXPECT_EQ(record.readBytes, 0);
    EXPECT_EQ(record.exitEndNanos, 300);
    const auto* counts = failed.callRecordCounts(0);
    EXPECT_THAT(
        std::vector<uint64_t>(counts, counts + kNumCounters),
        testing::ElementsAre(0, 0, 0, 0));
  }
}

TEST_F(SelectiveTrafficListenerTest, invalidRuns) {
  const auto getOutput = makeCall(1, OperatorMethod::kGetOutput);
  {
    // An enter without its exit.
    auto listener = makeListener(makeSource(), {.kind = Kind::kNone});
    listener->startRun();
    listener->onEnter(getOutput);
    listener->finishRun();
    const auto check = listener->check();
    EXPECT_FALSE(check.valid);
    EXPECT_EQ(
        check.invalidReason,
        "Unbalanced calls, 1 entered and 0 exited: pipeline 0 operator 1 "
        "getOutput");
  }
  {
    // A call inside another, as from another thread.
    auto listener = makeListener(makeSource(), {.kind = Kind::kAll});
    listener->startRun();
    const auto outer = listener->onEnter(getOutput);
    call(*listener, 2, OperatorMethod::kAddInput);
    listener->onExit(getOutput, outer, false);
    listener->finishRun();
    const auto check = listener->check();
    EXPECT_FALSE(check.valid);
    EXPECT_EQ(
        check.invalidReason,
        "Calls overlapped, so their traffic cannot be told apart: 1 of "
        "pipeline 0 operator 1 getOutput");
    EXPECT_EQ(find(*listener, 2, OperatorMethod::kAddInput).numOverlapped, 1);
  }
  {
    // More selected calls in flight than frames: dropped, which is not the
    // same as not selected.
    SelectiveTrafficListener::Options options;
    options.numFrames = 1;
    options.selection.kind = Kind::kAll;
    SelectiveTrafficListener listener(makeSource(), options);
    listener.startRun();
    const auto outer = listener.onEnter(getOutput);
    const auto inner = listener.onEnter(getOutput);
    listener.onExit(getOutput, inner, false);
    listener.onExit(getOutput, outer, false);
    listener.finishRun();
    EXPECT_FALSE(listener.check().valid);
    const auto stratum = find(listener, 1, OperatorMethod::kGetOutput);
    EXPECT_EQ(stratum.numSelected, 2);
    EXPECT_EQ(stratum.numDropped, 1);
    EXPECT_EQ(stratum.numUnselected, 0);
    EXPECT_EQ(stratum.numValid(), 1);
  }
  {
    // A selected call before the run.
    auto listener = makeListener(makeSource(), {.kind = Kind::kAll});
    call(*listener, 1, OperatorMethod::kGetOutput);
    listener->startRun();
    listener->finishRun();
    const auto check = listener->check();
    EXPECT_FALSE(check.valid);
    EXPECT_EQ(
        check.invalidReason,
        "Selected calls ran outside of the run: 1 of pipeline 0 operator 1 "
        "getOutput");
  }
  {
    // An operator outside of the tracked range.
    auto listener = makeListener(makeSource(), {.kind = Kind::kAll});
    listener->startRun();
    call(*listener, 1'000, OperatorMethod::kGetOutput);
    listener->finishRun();
    const auto check = listener->check();
    EXPECT_FALSE(check.valid);
    EXPECT_EQ(
        check.invalidReason,
        "Calls outside of the tracked pipelines and operators: 1");
  }
  {
    // Not finished.
    auto listener = makeListener(makeSource(), {.kind = Kind::kAll});
    listener->startRun();
    EXPECT_EQ(
        listener->check().invalidReason,
        "startRun() and finishRun() must both be called before check()");
  }
  {
    // No counters.
    auto source = FakeMemoryTrafficSource::makeUnavailable("no PMU");
    SelectiveTrafficListener listener(source);
    listener.onExit(getOutput, listener.onEnter(getOutput), false);
    EXPECT_EQ(listener.check().invalidReason, "unavailable: no PMU");
    EXPECT_THAT(listener.strata(), testing::IsEmpty());
  }
}

// A serial task gives the same result under every selection, and the calls
// counted do not depend on which of them are sampled.
TEST_F(SelectiveTrafficListenerTest, serialTask) {
  std::vector<RowVectorPtr> batches;
  for (auto i = 0; i < 50; ++i) {
    batches.push_back(
        makeRowVector({"x"}, {makeFlatVector<int64_t>(100, [&](auto row) {
                        return i * 100 + row;
                      })}));
  }
  const auto plan = exec::test::PlanBuilder()
                        .values(batches)
                        .filter("x % 2 = 0")
                        .project({"x + 1 AS y"})
                        .singleAggregation({}, {"sum(y)"})
                        .planNode();
  struct Run {
    int64_t sum;
    std::vector<Stratum> strata;
    uint64_t numSamples;
  };
  int32_t nextTaskId{0};
  const auto run = [&](const Selection& selection) {
    auto source = makeSource();
    auto listener = makeListener(source, selection);
    auto task = Task::create(
        fmt::format("selective-{}", nextTaskId++),
        core::PlanFragment{plan},
        0,
        core::QueryCtx::create(),
        Task::ExecutionMode::kSerial,
        exec::Consumer{});
    std::string reason;
    EXPECT_TRUE(SelectiveTrafficListener::attach(listener, *task, reason))
        << reason;
    listener->startRun();
    Run result{};
    while (auto batch = task->next()) {
      result.sum += batch->childAt(0)->asFlatVector<int64_t>()->valueAt(0);
    }
    listener->finishRun();
    const auto check = listener->check();
    EXPECT_TRUE(check.valid) << check.invalidReason;
    result.strata = listener->strata();
    result.numSamples = source->numSamples();
    return result;
  };

  // The even numbers below 5'000, each plus one.
  constexpr int64_t kExpectedSum{2'500 * 2'500};
  const auto all = run({.kind = Kind::kAll});
  EXPECT_EQ(all.sum, kExpectedSum);
  uint64_t numCalls{0};
  for (const auto& stratum : all.strata) {
    EXPECT_EQ(stratum.numSelected, stratum.numEnters);
    EXPECT_EQ(stratum.numValid(), stratum.numEnters);
    numCalls += stratum.numEnters;
  }
  EXPECT_GT(numCalls, 150);
  EXPECT_EQ(all.numSamples, 2 + 2 * numCalls);

  const auto none = run({.kind = Kind::kNone});
  EXPECT_EQ(none.sum, kExpectedSum);
  EXPECT_EQ(none.numSamples, 2);

  const auto random = run({.kind = Kind::kRandom, .seed = 5, .oneIn = 4});
  EXPECT_EQ(random.sum, kExpectedSum);
  const auto methods = run(
      {.kind = Kind::kMethods,
       .methodMask = 1u << static_cast<uint32_t>(OperatorMethod::kGetOutput)});
  EXPECT_EQ(methods.sum, kExpectedSum);

  for (const auto* other : {&none, &random, &methods}) {
    ASSERT_EQ(other->strata.size(), all.strata.size());
    uint64_t numSelected{0};
    for (size_t i = 0; i < all.strata.size(); ++i) {
      EXPECT_EQ(other->strata[i].operatorId, all.strata[i].operatorId);
      EXPECT_EQ(other->strata[i].method, all.strata[i].method);
      EXPECT_EQ(other->strata[i].numEnters, all.strata[i].numEnters);
      EXPECT_EQ(
          other->strata[i].numSelected + other->strata[i].numUnselected,
          other->strata[i].numEnters);
      numSelected += other->strata[i].numSelected;
    }
    EXPECT_EQ(other->numSamples, 2 + 2 * numSelected);
  }

  {
    // An unavailable source is refused.
    auto listener = std::make_shared<SelectiveTrafficListener>(
        FakeMemoryTrafficSource::makeUnavailable("no PMU"));
    auto task = Task::create(
        "selective-unavailable",
        core::PlanFragment{plan},
        0,
        core::QueryCtx::create(),
        Task::ExecutionMode::kSerial,
        exec::Consumer{});
    std::string reason;
    EXPECT_FALSE(SelectiveTrafficListener::attach(listener, *task, reason));
    EXPECT_EQ(reason, "unavailable: no PMU");
    EXPECT_EQ(task->operatorCallListener(), nullptr);
    while (task->next()) {
    }
  }
}

// Whether a getOutput() returned a batch, from the call that followed it.
TEST_F(SelectiveTrafficListenerTest, producedOutput) {
  using Record = SelectiveTrafficListener::CallRecord;
  const auto record =
      [](OperatorMethod method,
         std::optional<std::pair<int32_t, OperatorMethod>> next) {
        Record result;
        result.operatorId = 1;
        result.method = method;
        if (next.has_value()) {
          result.hasNext = true;
          result.nextOperatorId = next->first;
          result.nextMethod = next->second;
        }
        return result;
      };
  const auto produced = SelectiveTrafficListener::producedOutput;
  // Followed by the next operator's addInput().
  EXPECT_TRUE(produced(
      record(OperatorMethod::kGetOutput, {{2, OperatorMethod::kAddInput}}),
      false));
  // Followed by a look at the operator itself.
  EXPECT_FALSE(produced(
      record(OperatorMethod::kGetOutput, {{1, OperatorMethod::kIsBlocked}}),
      false));
  // The last operator's batch leaves the driver.
  EXPECT_TRUE(produced(
      record(OperatorMethod::kGetOutput, {{1, OperatorMethod::kIsBlocked}}),
      true));
  EXPECT_FALSE(produced(
      record(OperatorMethod::kGetOutput, {{1, OperatorMethod::kIsFinished}}),
      true));
  EXPECT_FALSE(
      produced(record(OperatorMethod::kGetOutput, std::nullopt), true));
  // Only getOutput() returns a batch.
  EXPECT_FALSE(produced(
      record(OperatorMethod::kAddInput, {{2, OperatorMethod::kAddInput}}),
      false));
  {
    // The next call is in another pipeline.
    auto other =
        record(OperatorMethod::kGetOutput, {{2, OperatorMethod::kAddInput}});
    other.nextPipelineId = 1;
    EXPECT_FALSE(produced(other, false));
  }

  // A serial task whose filter drops every second batch whole: the filter's
  // getOutput() returns a batch for 25 of 50.
  std::vector<RowVectorPtr> batches;
  for (auto i = 0; i < 50; ++i) {
    batches.push_back(
        makeRowVector({"x"}, {makeFlatVector<int64_t>(100, [&](auto row) {
                        return i * 100 + row;
                      })}));
  }
  const auto plan = exec::test::PlanBuilder()
                        .values(batches)
                        .filter("x % 200 < 100")
                        .project({"x + 1 AS y"})
                        .singleAggregation({}, {"sum(y)"})
                        .planNode();
  SelectiveTrafficListener::Options options;
  options.selection = {.kind = Kind::kAll};
  options.maxCallRecords = 10'000;
  auto listener =
      std::make_shared<SelectiveTrafficListener>(makeSource(), options);
  auto task = Task::create(
      "selective-produced",
      core::PlanFragment{plan},
      0,
      core::QueryCtx::create(),
      Task::ExecutionMode::kSerial,
      exec::Consumer{});
  std::string reason;
  ASSERT_TRUE(SelectiveTrafficListener::attach(listener, *task, reason))
      << reason;
  listener->startRun();
  int64_t numResults{0};
  while (auto batch = task->next()) {
    ++numResults;
  }
  listener->finishRun();
  ASSERT_TRUE(listener->check().valid);
  ASSERT_EQ(listener->numCallRecordsDropped(), 0);
  EXPECT_EQ(numResults, 1);

  // Operators 0 to 2: Values, FilterProject and Aggregation, the last.
  std::map<int32_t, std::pair<int32_t, int32_t>> producedByOperator;
  uint64_t numRecords{0};
  for (uint64_t i = 0; i < listener->numCallRecords(); ++i) {
    const auto& call = listener->callRecord(i);
    ++numRecords;
    if (call.method != OperatorMethod::kGetOutput) {
      EXPECT_FALSE(produced(call, call.operatorId == 2));
      continue;
    }
    auto& counts = producedByOperator[call.operatorId];
    ++(produced(call, call.operatorId == 2) ? counts.first : counts.second);
  }
  uint64_t numCalls{0};
  for (const auto& stratum : listener->strata()) {
    numCalls += stratum.numEnters;
  }
  EXPECT_EQ(numRecords, numCalls);
  EXPECT_EQ(producedByOperator[0].first, 50);
  EXPECT_EQ(producedByOperator[1].first, 25);
  EXPECT_GE(producedByOperator[1].second, 25);
  EXPECT_EQ(producedByOperator[2].first, numResults);
  const auto stats = task->taskStats();
  EXPECT_EQ(stats.pipelineStats[0].operatorStats[1].outputVectors, 25);
}

} // namespace
} // namespace facebook::velox::memtraffic::test
