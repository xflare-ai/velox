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

#include <fmt/format.h>
#include <folly/Conv.h>
#include <folly/String.h>
#include <array>
#include <fstream>
#include <set>
#include "velox/common/time/Timer.h"
#include "velox/experimental/memtraffic/LinuxImcTrafficSource.h"

namespace facebook::velox::memtraffic::test {

// One serial reader. Global group IDs 0..7 are IMC and 8..15 are B2CMI.
struct GnrSnapshot {
  MemoryTrafficSample sample;
  std::array<uint64_t, 32> counts{};
  std::array<uint64_t, 8> enabled{};
  std::array<uint64_t, 8> running{};
  std::array<int, 8> errors{};

  bool validSince(const GnrSnapshot& first) const {
    if (!sample.timeValid || !first.sample.timeValid || !sample.bytesValid ||
        !first.sample.bytesValid ||
        sample.beginNanos < first.sample.monotonicNanos) {
      return false;
    }
    for (int i = 0; i < 8; ++i) {
      if (enabled[i] <= first.enabled[i] || running[i] <= first.running[i] ||
          enabled[i] - first.enabled[i] != running[i] - first.running[i]) {
        return false;
      }
    }
    for (int i = 0; i < 32; ++i) {
      if (counts[i] < first.counts[i]) {
        return false;
      }
    }
    return true;
  }
};

inline uint64_t rawTime(clockid_t id = CLOCK_MONOTONIC_RAW) noexcept {
  timespec t{};
  if (clock_gettime(id, &t)) {
    std::terminate();
  }
  return t.tv_sec * 1000000000ULL + t.tv_nsec;
}

struct GnrGroups {
  enum class Scope { Legacy, Screen, Fresh };
  const Scope scope;
  bool fake() const {
    return !calls_;
  }
  int width(int group) const {
    return scope != Scope::Legacy && group >= 8 ? 2 : 4;
  }
  uint64_t stamp() const {
    return scope == Scope::Legacy ? SteadyTime::now<std::chrono::nanoseconds>()
                                  : rawTime();
  }
  struct Box {
    uint64_t begin{}, end{}, reads{}, writes{}, enabled{}, running{};
    int error{};
  };

  Box acquire(int box) noexcept {
    Box b;
    const int i = 32 + 4 * box;
    uint64_t buf[7]{};
    b.begin = rawTime();
    if (!calls_) {
      // Simulate a finite acquisition without accessing any PMU.
      while (rawTime() - b.begin < 2400) {
      }
      b.enabled = b.running = b.begin;
      b.reads = b.begin / 100;
      b.writes = b.begin / 200;
      b.end = rawTime();
      return b;
    }
    const auto n = calls_->read(fds_[i], buf, sizeof(buf));
    b.end = rawTime();
    b.enabled = buf[1];
    b.running = buf[2];
    b.reads = buf[3];
    b.writes = buf[5];
    if (n != sizeof(buf) || buf[0] != 2 || buf[4] != ids[i] ||
        buf[6] != ids[i + 1] || !b.enabled || b.enabled != b.running) {
      b.error = n < 0 ? -n : EIO;
    }
    return b;
  }

  static constexpr uint64_t configs[2][4] = {
      {0xcf05, 0xcf06, 0xf005, 0xf006},
      {0x100000424, 0x100001025, 0x100000125, 0x100000225}};
  static std::string name(int i) {
    return fmt::format("uncore_{}_{}", i < 8 ? "imc" : "b2cmi", i % 8);
  }

  explicit GnrGroups(
      std::shared_ptr<PerfEventSyscalls> calls,
      const std::string& root = "/sys",
      const std::string& cpuinfo = "/proc/cpuinfo",
      Scope mode = Scope::Legacy)
      : scope(mode), calls_(std::move(calls)) {
    std::fill_n(fds_, 64, -1);
    if (!calls_) {
      return; // Synthetic samples for the fake cell.
    }
    try {
      discover(root, cpuinfo);
      open();
    } catch (const std::exception& e) {
      error = e.what();
    }
  }

  GnrGroups(const GnrGroups&) = delete;
  GnrGroups& operator=(const GnrGroups&) = delete;

  ~GnrGroups() {
    for (int i = 64; i > 0; --i) {
      if (fds_[i - 1] >= 0)
        calls_->close(fds_[i - 1]);
    }
  }

  GnrSnapshot read(int family) noexcept {
    GnrSnapshot result;
    auto& sample = result.sample;
    sample.beginNanos = stamp();
    sample.bytesValid = true;
    for (int box = 0; box < 8; ++box) {
      const int group = 8 * family + box;
      const int offset = 4 * group;
      auto& err = result.errors[box];
      auto* values = result.counts.data() + 4 * box;
      if (width(group) == 2) {
        auto b = acquire(box);
        result.enabled[box] = b.enabled;
        result.running[box] = b.running;
        values[0] = b.reads;
        values[1] = b.writes;
        err = b.error;
      } else if (!calls_) {
        const auto tick = ++ticks_[group];
        result.enabled[box] = result.running[box] = tick * 1000;
        for (int j = 0; j < 4; ++j) {
          values[j] = tick * (offset + j + 1);
        }
      } else {
        uint64_t buf[11];
        const auto n = calls_->read(fds_[offset], buf, sizeof(buf));
        if (n != sizeof(buf) || buf[0] != 4) {
          err = n < 0 ? -n : EIO;
        } else {
          result.enabled[box] = buf[1];
          result.running[box] = buf[2];
          if (!buf[1] || buf[1] != buf[2]) {
            err = EBUSY;
          }
          for (int j = 0; j < 4; ++j) {
            values[j] = buf[3 + 2 * j];
            if (buf[4 + 2 * j] != ids[offset + j]) {
              err = EIO;
            }
          }
        }
      }
      sample.bytesValid &= !err;
      sample.readBytes += 64 * (family ? values[0] : values[0] + values[1]);
      sample.writeBytes += 64 * (family ? values[1] : values[2] + values[3]);
    }
    sample.monotonicNanos = stamp();
    sample.timeValid = sample.monotonicNanos >= sample.beginNanos;
    return result;
  }

  // Preserve the kernel packet, including returned IDs, for offline replay.
  ssize_t readPacket(int group, uint64_t* words, size_t bytes) noexcept {
    if (calls_) {
      return calls_->read(fds_[4 * group], words, bytes);
    }
    const auto tick = ++ticks_[group];
    words[0] = width(group);
    words[1] = words[2] = tick * 1000;
    for (int j = 0; j < width(group); ++j) {
      words[3 + 2 * j] = tick * (group + j + 1);
      words[4 + 2 * j] = ids[4 * group + j];
    }
    return bytes;
  }

  std::string error;
  std::array<uint64_t, 64> ids{};
  std::array<uint32_t, 16> types{};

 private:
  void discover(const std::string& root, const std::string& cpuinfo) {
    std::ifstream info(cpuinfo);
    std::string line, family, model;
    while (std::getline(info, line)) {
      const auto colon = line.find(':');
      if (colon == std::string::npos) {
        continue;
      }
      const auto key =
          folly::trimWhitespace(folly::StringPiece(line).subpiece(0, colon));
      const auto value =
          folly::trimWhitespace(folly::StringPiece(line).subpiece(colon + 1));
      if (key == "cpu family") {
        family = value.str();
      } else if (key == "model") {
        model = value.str();
      }
      if (!family.empty() && !model.empty()) {
        break;
      }
    }
    if (family != "6" || model != "173") {
      throw std::runtime_error("Dual counters require family 6 model 173");
    }
    const auto field = [](const std::string& path) {
      std::ifstream file(path);
      std::string text;
      if (!std::getline(file, text)) {
        throw std::runtime_error("Cannot read " + path);
      }
      return folly::trimWhitespace(text).str();
    };
    if (field(root + "/devices/system/cpu/cpu0/topology/physical_package_id") !=
        "0") {
      throw std::runtime_error("Box CPU 0 must be on package 0");
    }
    std::set<uint32_t> seen;
    for (int i = 0; i < 16; ++i) {
      const auto path = root + "/bus/event_source/devices/" + name(i) + "/";
      types[i] = folly::to<uint32_t>(field(path + "type"));
      if (!types[i] || !seen.insert(types[i]).second ||
          field(path + "cpumask") != "0,64" ||
          field(path + "format/event") != "config:0-7" ||
          field(path + "format/umask") != "config:8-15,32-55") {
        throw std::runtime_error(
            "Unexpected type, cpumask, event or umask at " + path);
      }
    }
  }

  void open() {
    for (int i = 0; i < 64; ++i) {
      if (i % 4 >= width(i / 4) || (scope == Scope::Fresh && i < 32))
        continue;
      PerfEventConfig event;
      event.type = types[i / 4];
      event.config = configs[i / 32][i % 4];
      event.pinned = event.disabled = i % 4 == 0;
      event.readFormat = 15;
      const int fd =
          calls_->openInGroup(event, 0, i % 4 ? fds_[i - i % 4] : -1);
      if (fd < 0) {
        throw std::runtime_error(
            fmt::format(
                "{} config {:#x} read_format=15 open errno {}",
                name(i / 4),
                event.config,
                -fd));
      }
      fds_[i] = fd;
      ids[i] = calls_->eventId(fd);
      if (!ids[i]) {
        throw std::runtime_error("Cannot read event ID for " + name(i / 4));
      }
    }
    for (int i = 0; i < 16; ++i) {
      if (fds_[4 * i] < 0)
        continue;
      if (const int rc = calls_->enableGroup(fds_[4 * i])) {
        throw std::runtime_error(
            fmt::format("{} enable errno {}", name(i), -rc));
      }
    }
  }

  std::shared_ptr<PerfEventSyscalls> calls_;

  int fds_[64];
  uint64_t ticks_[16]{};
};
} // namespace facebook::velox::memtraffic::test
