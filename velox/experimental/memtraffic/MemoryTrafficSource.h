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

#include <cstdint>
#include <string>

namespace facebook::velox::memtraffic {

/// One reading of a MemoryTrafficSource: cumulative bytes moved between the
/// memory controllers and DRAM, and the monotonic time around the reading. A
/// source that cannot read its counters or its clock clears the matching flag
/// instead of returning zeros, so a consumer never mistakes a failed reading
/// for no traffic.
struct MemoryTrafficSample {
  /// Bytes read from memory since an arbitrary origin. Meaningful only if
  /// 'bytesValid'.
  uint64_t readBytes{0};
  /// Bytes written to memory since the same origin. Meaningful only if
  /// 'bytesValid'.
  uint64_t writeBytes{0};
  /// Monotonic time right before the first counter was read, in nanoseconds
  /// since an arbitrary origin. Meaningful only if 'timeValid'.
  uint64_t beginNanos{0};
  /// Monotonic time right after the last counter was read, on the clock of
  /// 'beginNanos'. The difference of the two is the cost of the reading.
  /// Meaningful only if 'timeValid'.
  uint64_t monotonicNanos{0};
  /// False if any counter could not be read.
  bool bytesValid{false};
  /// False if the clock could not be read.
  bool timeValid{false};
};

/// The most counters a source reports one by one. A source with more has no
/// per-counter view.
inline constexpr int32_t kMaxTrafficCounters{64};

/// Reads counters of memory traffic that are shared by every thread of the
/// host, such as the counters of the integrated memory controllers. The
/// counters see all traffic, including that of other processes and delayed
/// cache writebacks, and they lag the instructions that caused it.
///
/// Implementations convert to bytes. sample() runs on the hot path of every
/// operator call when a MemoryTrafficListener uses the source, so it must be
/// thread-safe and must not allocate or block.
class MemoryTrafficSource {
 public:
  virtual ~MemoryTrafficSource() = default;

  /// Returns true if the counters could be opened. Does not change after
  /// construction. A reading can still fail later, which the sample reports.
  virtual bool available() const noexcept = 0;

  /// Returns why the source is not available, or an empty string if it is.
  virtual const std::string& unavailableReason() const noexcept = 0;

  /// Reads the counters and the clock. Returns a sample with both flags
  /// cleared if the source is not available.
  virtual MemoryTrafficSample sample() noexcept = 0;

  /// Returns the number of counters sampleCounters() reports one by one, at
  /// most kMaxTrafficCounters, or zero if the source has no per-counter view.
  /// Does not change after construction.
  virtual int32_t numCounters() const noexcept {
    return 0;
  }

  /// Like sample(), and also stores the count of each counter into 'counts',
  /// which has room for numCounters() values. The counts are as read, before
  /// any conversion to bytes, and are meaningful only if the sample has
  /// 'bytesValid' set. The sums of the sample are those of the same reading.
  virtual MemoryTrafficSample sampleCounters(uint64_t* /* counts */) noexcept {
    return sample();
  }
};

} // namespace facebook::velox::memtraffic
