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

#include "velox/experimental/memtraffic/tests/TrafficCell.h"
#include "velox/expression/VectorFunction.h"

namespace facebook::velox::memtraffic::test {

/// What one stage of a query does in every call of a run, and what it did.
struct StageWork {
  /// The part of the payload the stage moves in its first call. Null if it
  /// moves nothing.
  uint64_t* words{nullptr};
  uint64_t wordsPerCall{0};
  /// Words from the part of one call to that of the next.
  uint64_t strideWords{0};
  bool write{false};
  /// First word the first call writes. Call n starts at this plus n * 2^20.
  uint64_t writeFirst{0};
  /// Steps of the register-only chain per call.
  uint64_t computeIterations{0};

  uint64_t numCalls{0};
  uint64_t bytes{0};
  /// Sum of the words read.
  uint64_t checksum{0};
  uint64_t computeSum{0};
  /// Time in the work, by two reads of the clock per call.
  uint64_t wallNanos{0};
};

/// A chain of multiplications that stays in registers.
__attribute__((noinline)) inline uint64_t computeChain(
    uint64_t numIterations,
    uint64_t seed) {
  uint64_t value{seed | 1};
  for (uint64_t i = 0; i < numIterations; ++i) {
    value = value * 6'364'136'223'846'793'005ULL + 1'442'695'040'888'963'407ULL;
    value ^= value >> 29;
  }
  return value;
}

/// Does the work of one call of a stage.
inline void runStage(StageWork& work) {
  const auto begin = nowNanos();
  if (work.wordsPerCall > 0) {
    auto* words = work.words + work.numCalls * work.strideWords;
    if (work.write) {
      streamWords(
          words, work.wordsPerCall, work.writeFirst + (work.numCalls << 20));
    } else {
      work.checksum += readWords(words, work.wordsPerCall);
    }
    work.bytes += work.wordsPerCall * 8;
  }
  if (work.computeIterations > 0) {
    work.computeSum += computeChain(work.computeIterations, work.numCalls);
  }
  ++work.numCalls;
  work.wallNanos += nowNanos() - begin;
}

/// The work of stage X and of stage Y in the run that is on. Null outside of
/// a run. A cell is serial and only one runs at a time.
inline StageWork* activeWork[2]{nullptr, nullptr};

/// Returns its argument after the work of its stage. Registered as not
/// deterministic, so that every batch calls it once whatever its input.
class StageFunction : public exec::VectorFunction {
 public:
  explicit StageFunction(int32_t stage) : stage_{stage} {}

  void apply(
      const SelectivityVector& rows,
      std::vector<VectorPtr>& args,
      const TypePtr& /*outputType*/,
      exec::EvalCtx& context,
      VectorPtr& result) const override {
    if (auto* work = activeWork[stage_]) {
      runStage(*work);
    }
    context.moveOrCopyResult(args[0], rows, result);
  }

 private:
  const int32_t stage_;
};

/// Registers memtraffic_stage_x and memtraffic_stage_y, once.
inline void registerStageFunctions() {
  static const bool registered = [] {
    for (auto stage = 0; stage < 2; ++stage) {
      exec::registerVectorFunction(
          stage == 0 ? "memtraffic_stage_x" : "memtraffic_stage_y",
          {exec::FunctionSignatureBuilder()
               .returnType("bigint")
               .argumentType("bigint")
               .build()},
          std::make_unique<StageFunction>(stage),
          exec::VectorFunctionMetadataBuilder().deterministic(false).build());
    }
    return true;
  }();
  (void)registered;
}

} // namespace facebook::velox::memtraffic::test
