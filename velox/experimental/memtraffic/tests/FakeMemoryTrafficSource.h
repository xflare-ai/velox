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

#include "velox/experimental/memtraffic/MemoryTrafficSource.h"

namespace facebook::velox::memtraffic::test {

/// MemoryTrafficSource for tests. Returns the samples of a script, then
/// samples whose counters and time advance by a fixed step per sample() call,
/// so the difference between two samples is the step times the number of
/// samples taken in between, whatever the thread or the wall time. Takes no
/// lock.
class FakeMemoryTrafficSource final : public MemoryTrafficSource {
 public:
  /// Advance of each value per sample() call once the script is used up, and
  /// the time each of those samples claims to have taken.
  struct Steps {
    uint64_t readBytes{640};
    uint64_t writeBytes{64};
    uint64_t nanos{100};
    uint64_t samplingNanos{10};
    /// Number of counters sampleCounters() reports. Counter i of the sample
    /// with index n, counted from zero over all samples, reads n * (i + 1).
    int32_t numCounters{0};
  };

  /// Makes an available source with default steps and no script.
  FakeMemoryTrafficSource() = default;

  /// Makes an available source that first returns 'script' one sample at a
  /// time, then advances by 'steps' from zero.
  explicit FakeMemoryTrafficSource(
      const Steps& steps,
      std::vector<MemoryTrafficSample> script = {})
      : steps_{steps}, script_{std::move(script)} {}

  /// Makes a source that is not available for 'reason'.
  static std::shared_ptr<FakeMemoryTrafficSource> makeUnavailable(
      std::string reason) {
    auto source = std::make_shared<FakeMemoryTrafficSource>();
    source->unavailableReason_ = std::move(reason);
    return source;
  }

  /// Returns a valid sample with the given values, for scripts, that took
  /// 'samplingNanos' to read and ended at 'nanos'.
  static MemoryTrafficSample makeSample(
      uint64_t readBytes,
      uint64_t writeBytes,
      uint64_t nanos,
      uint64_t samplingNanos = 0) {
    return {readBytes, writeBytes, nanos - samplingNanos, nanos, true, true};
  }

  bool available() const noexcept override {
    return unavailableReason_.empty();
  }

  const std::string& unavailableReason() const noexcept override {
    return unavailableReason_;
  }

  MemoryTrafficSample sample() noexcept override {
    return sampleCounters(nullptr);
  }

  int32_t numCounters() const noexcept override {
    return steps_.numCounters;
  }

  MemoryTrafficSample sampleCounters(uint64_t* counts) noexcept override {
    if (!available()) {
      return {};
    }
    const auto index = numSamples_.fetch_add(1, std::memory_order_relaxed);
    if (counts != nullptr) {
      for (auto i = 0; i < steps_.numCounters; ++i) {
        counts[i] = index * (i + 1);
      }
    }
    if (index < script_.size()) {
      return script_[index];
    }
    // The first sample ends at one step, so that it can have taken time.
    const auto step = index - script_.size();
    return makeSample(
        step * steps_.readBytes,
        step * steps_.writeBytes,
        (step + 1) * steps_.nanos,
        steps_.samplingNanos);
  }

  /// Number of sample() calls made on an available source.
  uint64_t numSamples() const {
    return numSamples_.load(std::memory_order_relaxed);
  }

  const Steps& steps() const {
    return steps_;
  }

 private:
  const Steps steps_;
  const std::vector<MemoryTrafficSample> script_;
  std::string unavailableReason_;
  std::atomic_uint64_t numSamples_{0};
};

} // namespace facebook::velox::memtraffic::test
