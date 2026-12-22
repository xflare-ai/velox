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
#include <numeric>
#include "velox/experimental/memtraffic/tests/GnrGroups.h"
#include "velox/experimental/memtraffic/tests/TrafficCell.h"

namespace facebook::velox::memtraffic::test {

inline const std::vector<std::string> kPairedOrders{
    "BDAI",
    "DIBA",
    "IADB",
    "ABID",
    "BDAI",
    "IADB",
    "ABID",
    "DIBA",
    "DIBA",
    "IADB",
    "BDAI",
    "ABID"};

inline const char* familyName(int family) {
  return family ? "b2cmi" : "imc";
}

inline uint64_t midpoint(const GnrSnapshot& snap) {
  return std::midpoint(snap.sample.beginNanos, snap.sample.monotonicNanos);
}

inline folly::dynamic familyWindow(
    int family,
    const GnrSnapshot& a,
    const GnrSnapshot& b,
    bool compact = false) {
  folly::dynamic result = folly::dynamic::object;
  const bool valid = b.validSince(a);
  result["valid"] = valid;
  result["error"] = valid ? "" : "failed group, stale time or backward counter";
  const auto stamp = [](const GnrSnapshot& snap) {
    folly::dynamic t = folly::dynamic::object;
    t["begin_ns"] = number(snap.sample.beginNanos);
    t["end_ns"] = number(snap.sample.monotonicNanos);
    t["mid_ns"] = number(midpoint(snap));
    t["cost_ns"] = number(snap.sample.monotonicNanos - snap.sample.beginNanos);
    return t;
  };
  result["start"] = stamp(a);
  result["finish"] = stamp(b);
  folly::dynamic boxes = folly::dynamic::array;
  std::array<int64_t, 4> totals{};
  const auto quantities = [family, compact](
                              folly::dynamic& out, const auto& counts) {
    const auto reads = family ? counts[0] : counts[0] + counts[1];
    const auto writes = family ? counts[1] : counts[2] + counts[3];
    out["read_count"] = reads;
    out["write_count"] = writes;
    out["read_bytes"] = reads * 64;
    out["write_bytes"] = writes * 64;
    if (family && !compact) {
      out["full_count"] = counts[2];
      out["partial_count"] = counts[3];
      out["full_bytes"] = counts[2] * 64;
      out["partial_bytes"] = counts[3] * 64;
    }
    out["counts"] = folly::dynamic::array(
        counts.begin(), counts.begin() + (compact ? 2 : 4));
  };
  for (int i = 0; i < 8; ++i) {
    folly::dynamic box = folly::dynamic::object;
    box["group"] = family * 8 + i;
    box["start_errno"] = a.errors[i];
    box["finish_errno"] = b.errors[i];
    box["enabled_ns"] = static_cast<int64_t>(b.enabled[i] - a.enabled[i]);
    box["running_ns"] = static_cast<int64_t>(b.running[i] - a.running[i]);
    std::array<int64_t, 4> counts{};
    for (int j = 0; j < 4; ++j) {
      counts[j] =
          static_cast<int64_t>(b.counts[4 * i + j] - a.counts[4 * i + j]);
      totals[j] += counts[j];
    }
    quantities(box, counts);
    boxes.push_back(std::move(box));
  }
  quantities(result, totals);
  result["boxes"] = std::move(boxes);
  return result;
}

// Only the serial task thread calls this adapter. The listener sees just
// its own family's cumulative counts, including at startRun/finishRun.
// Retain both boundary snapshots and the selected calls until after drain.
class PairedTraffic final : public MemoryTrafficSource {
 public:
  explicit PairedTraffic(
      bool fake,
      GnrGroups::Scope scope = GnrGroups::Scope::Legacy)
      : groups(
            fake ? nullptr : PerfEventSyscalls::system(),
            "/sys",
            "/proc/cpuinfo",
            scope) {}

  bool available() const noexcept override {
    return groups.error.empty();
  }
  const std::string& unavailableReason() const noexcept override {
    return groups.error;
  }
  int32_t numCounters() const noexcept override {
    return 32;
  }
  MemoryTrafficSample sample() noexcept override {
    return sampleCounters(nullptr);
  }

  void prepare(int family, size_t capacity) {
    selected = family;
    next_ = 0;
    exit_ = false;
    inDrain = false;
    calls_.clear();
    calls_.reserve(2 * capacity);
    limit_ = 2 * capacity;
  }

  MemoryTrafficSample sampleCounters(uint64_t* counts) noexcept override {
    if (!available()) {
      return {};
    }
    GnrSnapshot snap;
    if (inDrain) {
      snap = groups.read(selected);
      if (exit_ && !snap.validSince(enter_)) {
        snap.sample.bytesValid = false;
      }
      if (!exit_) {
        enter_ = snap;
      }
      exit_ = !exit_;
      if (calls_.size() < limit_) {
        calls_.push_back(snap);
      }
    } else {
      auto& endpoint = endpoints_[next_++ % 2];
      endpoint[0] = groups.read(0);
      endpoint[1] = groups.read(1);
      snap = endpoint[selected];
    }
    if (counts) {
      std::copy(snap.counts.begin(), snap.counts.end(), counts);
    }
    return snap.sample;
  }

  folly::dynamic boundaries() const {
    folly::dynamic result = folly::dynamic::object;
    for (int f : {0, 1}) {
      result[familyName(f)] = familyWindow(
          f, endpoints_[0][f], endpoints_[1][f], groups.width(8 * f) == 2);
    }
    for (int i : {0, 1}) {
      result[i ? "finish_skew_ns" : "start_skew_ns"] =
          number(midpoint(endpoints_[i][1]) - midpoint(endpoints_[i][0]));
    }
    return result;
  }

  void addCall(folly::dynamic& entry, size_t index) const {
    entry["family"] = familyName(selected);
    entry["interval"] =
        familyWindow(selected, calls_.at(2 * index), calls_.at(2 * index + 1));
  }

  const std::vector<GnrSnapshot>& calls() const {
    return calls_;
  }

  GnrGroups groups;
  bool inDrain{false};
  int selected{0};

 private:
  size_t limit_{0};
  bool exit_{false};
  GnrSnapshot enter_;
  int next_{0};
  GnrSnapshot endpoints_[2][2];
  std::vector<GnrSnapshot> calls_;
};

struct PairedDraws {
  using Key = std::tuple<int32_t, int32_t, int32_t>;
  std::map<Key, uint64_t> eligible;
  std::map<Key, std::vector<uint64_t>> ordinals;
  uint64_t seed;
  std::string mode;
  bool valid;

  std::string mismatch(const PairedDraws& other) const {
    if (!valid || !other.valid) {
      return "invalid or truncated execution";
    }
    if (seed != other.seed || mode == other.mode) {
      return "seed or mode mismatch";
    }
    if (eligible != other.eligible) {
      return "eligible counts differ";
    }
    return ordinals == other.ordinals ? "" : "selected ordinals differ";
  }
};
} // namespace facebook::velox::memtraffic::test
