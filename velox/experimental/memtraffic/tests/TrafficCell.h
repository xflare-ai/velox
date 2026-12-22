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

#include <chrono>
#include <cstring>
#include <fstream>
#include <iostream>
#include <map>
#include <optional>
#include <set>
#include <sstream>
#include <thread>

#include <folly/String.h>
#include <folly/json.h>

#include "velox/common/base/Exceptions.h"
#include "velox/common/time/Timer.h"
#include "velox/experimental/memtraffic/LinuxImcTrafficSource.h"

#ifdef __linux__
#include <cpuid.h>
#include <emmintrin.h>
#include <immintrin.h>
#include <sched.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace facebook::velox::memtraffic::test {

inline constexpr int32_t kNumCpuTimes{8};
inline const char* const kCpuTimeNames[kNumCpuTimes] = {
    "user",
    "nice",
    "system",
    "idle",
    "iowait",
    "irq",
    "softirq",
    "steal",
};

// The finalizer of splitmix64.
inline uint64_t mix(uint64_t value) {
  value ^= value >> 30;
  value *= 0xbf58476d1ce4e5b9ULL;
  value ^= value >> 27;
  value *= 0x94d049bb133111ebULL;
  value ^= value >> 31;
  return value;
}

// folly::dynamic has no unsigned 64-bit integer.
inline folly::dynamic number(uint64_t value) {
  return static_cast<int64_t>(value);
}

inline folly::dynamic numbers(const std::vector<uint64_t>& values) {
  folly::dynamic array = folly::dynamic::array;
  for (const auto value : values) {
    array.push_back(number(value));
  }
  return array;
}

inline folly::dynamic numbers(const std::vector<int32_t>& values) {
  folly::dynamic array = folly::dynamic::array;
  for (const auto value : values) {
    array.push_back(value);
  }
  return array;
}

inline uint64_t nowNanos() {
  return SteadyTime::now<std::chrono::nanoseconds>();
}

inline uint64_t threadCpuNanos() {
  timespec time;
  if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &time) != 0) {
    return 0;
  }
  return time.tv_sec * 1'000'000'000ULL + time.tv_nsec;
}

inline std::optional<std::string> readText(const std::string& path) {
  std::ifstream file(path);
  if (!file) {
    return std::nullopt;
  }
  std::stringstream content;
  content << file.rdbuf();
  return content.str();
}

// Parses a list like "0-3,8", as sysfs prints sets of CPUs.
inline bool parseCpuList(std::string_view text, std::vector<int32_t>& cpus) {
  cpus.clear();
  std::vector<std::string> ranges;
  folly::split(',', folly::trimWhitespace(text), ranges, true);
  for (const auto& range : ranges) {
    int32_t first;
    int32_t last;
    try {
      const auto dash = range.find('-');
      if (dash == std::string::npos) {
        first = last = folly::to<int32_t>(range);
      } else {
        first = folly::to<int32_t>(range.substr(0, dash));
        last = folly::to<int32_t>(range.substr(dash + 1));
      }
    } catch (const std::exception&) {
      return false;
    }
    if (first < 0 || last < first) {
      return false;
    }
    for (auto cpu = first; cpu <= last; ++cpu) {
      cpus.push_back(cpu);
    }
  }
  return true;
}

// The jiffies /proc/stat shows for one CPU, in the order of kCpuTimeNames.
using CpuTimes = std::array<uint64_t, kNumCpuTimes>;

inline std::map<int32_t, CpuTimes> readCpuTimes(const std::string& path) {
  std::map<int32_t, CpuTimes> result;
  std::ifstream file(path);
  std::string line;
  while (std::getline(file, line)) {
    if (!line.starts_with("cpu") || line.size() < 4 || !isdigit(line[3])) {
      continue;
    }
    std::istringstream stream(line.substr(3));
    int32_t cpu;
    CpuTimes times{};
    stream >> cpu;
    for (auto& time : times) {
      stream >> time;
    }
    if (stream) {
      result[cpu] = times;
    }
  }
  return result;
}

// Returns the number of function call interrupts 'cpu' has taken, from the
// CAL row of /proc/interrupts.
inline std::optional<uint64_t> readCallInterrupts(
    const std::string& path,
    int32_t cpu) {
  std::ifstream file(path);
  std::string line;
  if (!std::getline(file, line)) {
    return std::nullopt;
  }
  // The header names the CPU of each column. Offline CPUs have none.
  std::istringstream header(line);
  std::string name;
  int32_t column{-1};
  for (int32_t i = 0; header >> name; ++i) {
    if (name == fmt::format("CPU{}", cpu)) {
      column = i;
    }
  }
  if (column < 0) {
    return std::nullopt;
  }
  while (std::getline(file, line)) {
    std::istringstream row(line);
    row >> name;
    if (name != "CAL:") {
      continue;
    }
    uint64_t count{0};
    for (int32_t i = 0; i <= column; ++i) {
      if (!(row >> count)) {
        return std::nullopt;
      }
    }
    return count;
  }
  return std::nullopt;
}

inline int32_t currentCpu() {
#ifdef __linux__
  return sched_getcpu();
#else
  return -1;
#endif
}

// Returns the CPUs the thread may run on. Empty if they cannot be read.
inline std::vector<int32_t> affinity() {
  std::vector<int32_t> cpus;
#ifdef __linux__
  cpu_set_t set;
  CPU_ZERO(&set);
  if (sched_getaffinity(0, sizeof(set), &set) == 0) {
    for (auto cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
      if (CPU_ISSET(cpu, &set)) {
        cpus.push_back(cpu);
      }
    }
  }
#endif
  return cpus;
}

inline bool setAffinity(const std::vector<int32_t>& cpus) {
#ifdef __linux__
  cpu_set_t set;
  CPU_ZERO(&set);
  for (const auto cpu : cpus) {
    CPU_SET(cpu, &set);
  }
  return sched_setaffinity(0, sizeof(set), &set) == 0;
#else
  return false;
#endif
}

// Returns how many of 'pages' are on each NUMA node. A negative key is the
// negated errno of a page that has no node, such as one never touched. Empty
// if the kernel cannot be asked.
inline std::map<int32_t, uint64_t> pageNodes(std::vector<void*>& pages) {
  std::map<int32_t, uint64_t> result;
#ifdef __linux__
  constexpr size_t kChunk{4'096};
  std::vector<int> status(kChunk);
  for (size_t first = 0; first < pages.size(); first += kChunk) {
    const auto count = std::min(kChunk, pages.size() - first);
    // Without target nodes the call moves nothing and reports where each
    // page is.
    if (syscall(
            SYS_move_pages,
            0,
            count,
            pages.data() + first,
            nullptr,
            status.data(),
            0) != 0) {
      return {};
    }
    for (size_t i = 0; i < count; ++i) {
      ++result[status[i]];
    }
  }
#endif
  return result;
}

// Returns the bounds, in nanoseconds, of bucket 'bucket' of a histogram of
// SelectiveTrafficListener.
inline folly::dynamic bucketBounds(int32_t bucket) {
  if (bucket == 0) {
    return folly::dynamic::array(0, 0);
  }
  return folly::dynamic::array(
      number(1ULL << (bucket - 1)), number((1ULL << (bucket - 1)) * 2 - 1));
}

// Returns the bounds of the bucket the 'quantile' of 'histogram' falls into,
// or null if the histogram is empty.
inline folly::dynamic quantileBounds(
    const std::vector<uint64_t>& histogram,
    double quantile) {
  uint64_t total{0};
  for (const auto count : histogram) {
    total += count;
  }
  if (total == 0) {
    return nullptr;
  }
  const auto target =
      std::max<uint64_t>(1, static_cast<uint64_t>(std::ceil(quantile * total)));
  uint64_t seen{0};
  for (size_t bucket = 0; bucket < histogram.size(); ++bucket) {
    seen += histogram[bucket];
    if (seen >= target) {
      return bucketBounds(bucket);
    }
  }
  return nullptr;
}

inline std::vector<uint64_t> trimmed(std::vector<uint64_t> histogram) {
  while (!histogram.empty() && histogram.back() == 0) {
    histogram.pop_back();
  }
  return histogram;
}

inline constexpr uint64_t kCacheLineBytes{64};

/// Returns true if the CPU has CLFLUSHOPT.
inline bool hasFlushOpt() {
  unsigned int eax;
  unsigned int ebx;
  unsigned int ecx;
  unsigned int edx;
  return __get_cpuid_count(7, 0, &eax, &ebx, &ecx, &edx) != 0 &&
      (ebx & (1u << 23)) != 0;
}

/// Evicts 'numBytes' at 'start', which is aligned to a cache line, from every
/// cache.
__attribute__((target("clflushopt"))) inline void evict(
    void* start,
    uint64_t numBytes) {
  auto* bytes = static_cast<char*>(start);
  if (hasFlushOpt()) {
    for (uint64_t offset = 0; offset < numBytes; offset += kCacheLineBytes) {
      _mm_clflushopt(bytes + offset);
    }
  } else {
    for (uint64_t offset = 0; offset < numBytes; offset += kCacheLineBytes) {
      _mm_clflush(bytes + offset);
    }
  }
  _mm_mfence();
}

/// Returns the sum of 'numWords' words. Not inlined, so that every caller
/// runs the same loop.
__attribute__((noinline)) inline uint64_t readWords(
    const uint64_t* words,
    uint64_t numWords) {
  uint64_t sum{0};
  for (uint64_t i = 0; i < numWords; ++i) {
    sum += words[i];
  }
  return sum;
}

/// Writes 'first', 'first' + 1 and so on with stores that bypass the cache,
/// then waits for them to leave the write-combining buffers.
__attribute__((noinline)) inline void
streamWords(uint64_t* words, uint64_t numWords, uint64_t first) {
  for (uint64_t i = 0; i < numWords; ++i) {
    _mm_stream_si64(reinterpret_cast<long long*>(words + i), first + i);
  }
  _mm_sfence();
}

/// Waits, without sleeping, until the clock reads 'deadline' or more. Returns
/// what it read last.
inline uint64_t spinUntil(uint64_t deadline) {
  uint64_t now;
  while ((now = nowNanos()) < deadline) {
  }
  return now;
}

/// Where a cell runs, what it counts and where it writes.
struct TrafficCellConfig {
  /// "imc" or "fake".
  std::string sourceName{"fake"};
  /// Negative: the thread is not pinned and its CPU not checked.
  int32_t cpu{-1};
  /// Negative: the node of the checked pages is not checked.
  int32_t node{-1};
  /// Negative: every package.
  int32_t packageId{-1};
  bool secondScheduler{false};
  /// "single" or "group".
  std::string layout{"single"};
  int32_t expectImcs{0};
  int32_t idleMillis{1};
  /// Standard output if empty.
  std::string outputPath;
  int32_t numSampleCostIterations{100};
  /// CPU a fake source claims its counters are on. Negative: none.
  int32_t fakeBoxCpu{-1};
  /// Tests over a made-up sysfs only: the node of the pages, which is a fact
  /// of the real host, is not checked.
  bool skipPageCheck{false};
  std::string sysfsRoot{"/sys"};
  std::string procRoot{"/proc"};
  /// The two groups of memory controllers every per-group sum uses, as
  /// "G0:2,3,6,7;G1:0,1,4,5": G0 the controllers of the node of the cell,
  /// G1 the others, by the number in uncore_imc_<number>. A fixed input: the
  /// cell measures which controllers serve its node only to compare, and
  /// never groups by what it measured. Empty: no per-group sum.
  std::string imcGroups;
  /// Bytes the cell reads cold to find the controllers of its node.
  uint64_t imcMapBytes{64 << 20};
};

/// Raised to stop the cell. The message is the failure record's reason.
class CellStop : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

/// A broken main stream cannot accept a failure record either.
class CellOutputError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

/// One sample of the source with everything it returned.
struct Snapshot {
  MemoryTrafficSample sample;
  std::vector<uint64_t> counts;
  // LinuxImcTrafficSource::readEnabledNanos() right after the sample.
  std::vector<uint64_t> enabledNanos;
};

/// What every cell of measured runs shares: the records it writes, the place
/// of its thread and of its counters, and the checks of both. A cell writes
/// one JSON object per line and stops by throwing CellStop.
class TrafficCell {
 public:
  /// Samples the tight loop takes before it times any.
  static constexpr int32_t kNumUntimedSamples{16};

  TrafficCell(
      const TrafficCellConfig& config,
      std::shared_ptr<MemoryTrafficSource> source)
      : cell_{config},
        source_{std::move(source)},
        imc_{std::dynamic_pointer_cast<LinuxImcTrafficSource>(source_)} {}

  ~TrafficCell() {
    if (!initialAffinity_.empty()) {
      setAffinity(initialAffinity_);
    }
  }

 protected:
  [[noreturn]] static void stop(const std::string& reason) {
    throw CellStop(reason);
  }

  /// Opens the output file. Returns false if it cannot be written.
  bool openOutput() {
    if (cell_.outputPath.empty()) {
      return true;
    }
    file_.open(cell_.outputPath, std::ios::trunc);
    return static_cast<bool>(file_);
  }

  void write(const folly::dynamic& record) {
    folly::json::serialization_opts options;
    options.sort_keys = true;
    auto& out = checkedOutput_ ? *checkedOutput_
        : file_.is_open() ? static_cast<std::ostream&>(file_)
                          : std::cout;
    out << folly::json::serialize(record, options) << std::endl;
    if (checkedOutput_ && !out) {
      throw CellOutputError("Failed to flush main log " + cell_.outputPath);
    }
  }

  std::string sysfs(const std::string& path) const {
    return cell_.sysfsRoot + "/" + path;
  }

  /// Returns the CPUs a file of sysfs lists, or stops.
  std::vector<int32_t> cpuList(const std::string& path) const {
    std::vector<int32_t> cpus;
    const auto text = readText(sysfs(path));
    if (!text.has_value() || !parseCpuList(*text, cpus) || cpus.empty()) {
      stop("Cannot read the CPU list: " + sysfs(path));
    }
    return cpus;
  }

  /// Makes the counter records of the source, which was opened before the
  /// cell was made, and finds the CPU the counters are on.
  void describeCounters() {
    counters_ = folly::dynamic::array;
    if (imc_ != nullptr) {
      for (const auto& attempt : imc_->openAttempts()) {
        folly::dynamic counter = folly::dynamic::object;
        counter["record"] = "counter";
        counter["index"] = counters_.size();
        counter["pmu"] = attempt.pmu;
        counter["event"] = attempt.event;
        counter["scheduler"] = attempt.scheduler;
        counter["direction"] = attempt.isWrite ? "write" : "read";
        counter["config"] = fmt::format("{:#x}", attempt.config.config);
        counter["pmu_type"] = attempt.config.type;
        counter["cpu"] = attempt.cpu;
        counter["group"] = attempt.group;
        counter["group_leader"] = attempt.isLeader;
        counter["pinned"] = attempt.config.pinned;
        counter["raw_encoding"] = attempt.isRaw;
        counter["bytes_per_count"] = number(attempt.bytesPerCount);
        counter["scale_note"] = attempt.isRaw ? "scale assumed from SCH0"
                                              : "scale read from the event";
        counter["opened"] = attempt.error == 0;
        counter["error"] = attempt.errorMessage;
        counters_.push_back(counter);
        pmus_.insert(attempt.pmu);
        boxCpus_.insert(attempt.cpu);
        allOpened_ &= attempt.error == 0;
      }
    } else {
      for (auto i = 0; i < source_->numCounters(); ++i) {
        folly::dynamic counter = folly::dynamic::object;
        counter["record"] = "counter";
        counter["index"] = i;
        counter["pmu"] = "fake";
        counter["event"] = fmt::format("fake_{}", i);
        counter["opened"] = true;
        counters_.push_back(counter);
      }
      if (cell_.fakeBoxCpu >= 0) {
        boxCpus_.insert(cell_.fakeBoxCpu);
      }
    }
    numCounters_ = source_->numCounters();
    // The CPU the counters are on always comes from the PMU.
    boxCpu_ = boxCpus_.size() == 1 ? *boxCpus_.begin() : -1;
  }

  /// Pins the thread and checks where it and the counters are. Call after
  /// describeCounters() and before any page that is to be checked is
  /// touched.
  void place() {
    initialAffinity_ = affinity();
    if (cell_.cpu >= 0) {
      if (!setAffinity({cell_.cpu})) {
        stop(fmt::format("Cannot pin the thread to CPU {}", cell_.cpu));
      }
      std::this_thread::yield();
      checkPlacement("at start");
      measuredSiblings_ = cpuList(
          fmt::format(
              "devices/system/cpu/cpu{}/topology/thread_siblings_list",
              cell_.cpu));
      std::erase(measuredSiblings_, cell_.cpu);
      packageCpus_ = cpuList(
          fmt::format(
              "devices/system/cpu/cpu{}/topology/core_siblings_list",
              cell_.cpu));
      const auto package = readText(sysfs(
          fmt::format(
              "devices/system/cpu/cpu{}/topology/physical_package_id",
              cell_.cpu)));
      if (!package.has_value()) {
        stop(fmt::format("Cannot read the package of CPU {}", cell_.cpu));
      }
      measuredPackage_ = folly::to<int32_t>(folly::trimWhitespace(*package));
      if (cell_.packageId >= 0 && measuredPackage_ != cell_.packageId) {
        stop(
            fmt::format(
                "The measured CPU must be on the counted package: CPU {} is "
                "on package {}, counted is package {}",
                cell_.cpu,
                measuredPackage_,
                cell_.packageId));
      }
    }
    if (boxCpu_ >= 0) {
      boxSiblings_ = cpuList(
          fmt::format(
              "devices/system/cpu/cpu{}/topology/thread_siblings_list",
              boxCpu_));
      std::erase(boxSiblings_, boxCpu_);
      if (cell_.cpu == boxCpu_) {
        stop(
            fmt::format(
                "The measured thread must not run on the CPU the counters "
                "are read on: CPU {}",
                boxCpu_));
      }
      if (std::find(boxSiblings_.begin(), boxSiblings_.end(), cell_.cpu) !=
          boxSiblings_.end()) {
        stop(
            fmt::format(
                "The measured thread must not run on the hyper-thread "
                "sibling of the CPU the counters are read on: CPU {} is a "
                "sibling of CPU {}",
                cell_.cpu,
                boxCpu_));
      }
    }
    if (cell_.node >= 0 && cell_.cpu >= 0) {
      // A node whose memory another package's controllers serve, or a node
      // without CPUs, moves nothing through the counted controllers.
      std::vector<int32_t> nodeCpus;
      const auto text = readText(
          sysfs(fmt::format("devices/system/node/node{}/cpulist", cell_.node)));
      if (!text.has_value() || !parseCpuList(*text, nodeCpus)) {
        stop(fmt::format("Cannot read the CPUs of node {}", cell_.node));
      }
      const bool onPackage =
          std::any_of(nodeCpus.begin(), nodeCpus.end(), [&](int32_t cpu) {
            return std::find(packageCpus_.begin(), packageCpus_.end(), cpu) !=
                packageCpus_.end();
          });
      if (!onPackage) {
        stop(
            fmt::format(
                "The node of the input must have a CPU on the counted "
                "package: node {} has none on package {}",
                cell_.node,
                measuredPackage_));
      }
    }
  }

  /// Adds what describeCounters() and place() found to the header record.
  void addPlacement(folly::dynamic& header) const {
    header["source"] = cell_.sourceName;
    header["idle_ms"] = cell_.idleMillis;
    header["package"] = cell_.packageId;
    header["second_scheduler"] = cell_.secondScheduler;
    header["layout"] = cell_.layout;
    header["expect_imcs"] = cell_.expectImcs;
    header["num_imcs"] = pmus_.size();
    header["num_counters"] = numCounters_;
    header["measured_cpu"] = cell_.cpu;
    header["measured_cpu_package"] = measuredPackage_;
    header["measured_cpu_siblings"] = numbers(measuredSiblings_);
    header["box_cpu"] = boxCpu_;
    header["box_cpu_siblings"] = numbers(boxSiblings_);
    header["package_cpus"] = packageCpus_.size();
    header["initial_affinity"] = numbers(initialAffinity_);
    header["node"] = cell_.node;
  }

  void writeCounters() {
    for (const auto& counter : counters_) {
      write(counter);
    }
  }

  /// Stops unless every counter is open, on one CPU and as many as expected.
  /// Call after the header and the counter records are written, which the
  /// stops need to be understood.
  void checkCounters() {
    if (!source_->available()) {
      stop("The counters are unavailable: " + source_->unavailableReason());
    }
    if (!allOpened_) {
      stop("A counter could not be opened");
    }
    if (imc_ != nullptr) {
      if (boxCpus_.size() != 1) {
        stop(
            fmt::format(
                "The counters must be on one CPU: found {}", boxCpus_.size()));
      }
      if (numCounters_ == 0) {
        stop("The source reports no single counters");
      }
      if (cell_.expectImcs > 0) {
        const auto numExpected =
            cell_.expectImcs * (cell_.secondScheduler ? 4 : 2);
        if (static_cast<int32_t>(pmus_.size()) != cell_.expectImcs ||
            numCounters_ != numExpected) {
          stop(
              fmt::format(
                  "Partial coverage of the memory controllers: expected {} "
                  "PMUs and {} counters, found {} and {}",
                  cell_.expectImcs,
                  numExpected,
                  pmus_.size(),
                  numCounters_));
        }
      }
    }
  }

  void checkPageNodes(
      const std::map<int32_t, uint64_t>& nodes,
      uint64_t numPages,
      const std::string& when) const {
    if (nodes.empty()) {
      stop("Cannot read the NUMA node of the input pages " + when);
    }
    const auto it = nodes.find(cell_.node);
    const auto numOnNode = it == nodes.end() ? 0 : it->second;
    if (numOnNode != numPages) {
      std::vector<std::string> parts;
      for (const auto& [node, count] : nodes) {
        parts.push_back(fmt::format("{} on {}", count, node));
      }
      stop(
          fmt::format(
              "Input pages must all be on node {} {}: {} pages, {} "
              "(negative is an errno)",
              cell_.node,
              when,
              numPages,
              folly::join(", ", parts)));
    }
  }

  /// Checks the CPU and the mask of the thread and the pages of
  /// 'checkedPages_'. Returns what it saw.
  folly::dynamic checkPlacement(const std::string& when) {
    folly::dynamic result = folly::dynamic::object;
    const auto cpu = currentCpu();
    const auto mask = affinity();
    result["cpu"] = cpu;
    result["affinity"] = numbers(mask);
    if (cell_.cpu >= 0) {
      if (cpu != cell_.cpu) {
        stop(
            fmt::format(
                "The thread must run on CPU {} {}: it is on CPU {}",
                cell_.cpu,
                when,
                cpu));
      }
      if (mask != std::vector<int32_t>{cell_.cpu}) {
        stop(
            fmt::format(
                "The affinity mask must be CPU {} alone {}: {}",
                cell_.cpu,
                when,
                folly::join(",", mask)));
      }
    }
    if (cell_.node >= 0 && !checkedPages_.empty() && !cell_.skipPageCheck) {
      const auto nodes = pageNodes(checkedPages_);
      checkPageNodes(nodes, checkedPages_.size(), when);
      result["pages_checked"] = checkedPages_.size();
      result["pages_on_node"] = checkedPages_.size();
    }
    return result;
  }

  /// Samples the source into 'snapshot'.
  void take(Snapshot& snapshot) {
    snapshot.sample = source_->sampleCounters(snapshot.counts.data());
    if (imc_ != nullptr) {
      snapshot.enabledNanos = imc_->readEnabledNanos();
    }
  }

  Snapshot makeSnapshot() const {
    Snapshot snapshot;
    snapshot.counts.resize(numCounters_);
    snapshot.enabledNanos.reserve(64);
    return snapshot;
  }

  std::string readFailure() const {
    if (imc_ == nullptr) {
      return "the source returned an invalid sample";
    }
    const auto error = imc_->lastReadError();
    const char* meaning = "read error";
    switch (error) {
      case EBUSY:
        meaning = "an event shared its counter (running != enabled)";
        break;
      case ENODATA:
        meaning = "an event is in error state (end of file)";
        break;
      case ESTALE:
        meaning = "the enabled time is zero or did not advance";
        break;
      case EIO:
        meaning = "a short read or a group with unexpected content";
        break;
      default:
        break;
    }
    return fmt::format("errno {}: {}", error, meaning);
  }

  // Describes what the counters did between two snapshots, or stops if
  // either is not valid.
  folly::dynamic window(
      const Snapshot& start,
      const Snapshot& finish,
      const std::string& what) {
    if (!start.sample.bytesValid || !finish.sample.bytesValid) {
      stop(
          fmt::format(
              "A boundary sample of {} failed: {}", what, readFailure()));
    }
    if (!start.sample.timeValid || !finish.sample.timeValid ||
        finish.sample.monotonicNanos <= start.sample.monotonicNanos) {
      stop(fmt::format("The clock did not advance over {}", what));
    }
    if (finish.sample.readBytes < start.sample.readBytes ||
        finish.sample.writeBytes < start.sample.writeBytes) {
      stop(fmt::format("A counter went backwards over {}", what));
    }
    folly::dynamic result = folly::dynamic::object;
    result["start_begin_ns"] = number(start.sample.beginNanos);
    result["start_end_ns"] = number(start.sample.monotonicNanos);
    result["finish_begin_ns"] = number(finish.sample.beginNanos);
    result["finish_end_ns"] = number(finish.sample.monotonicNanos);
    const auto interval =
        finish.sample.monotonicNanos - start.sample.monotonicNanos;
    result["counter_interval_ns"] = number(interval);
    result["read_bytes"] =
        number(finish.sample.readBytes - start.sample.readBytes);
    result["write_bytes"] =
        number(finish.sample.writeBytes - start.sample.writeBytes);
    folly::dynamic counts = folly::dynamic::array;
    for (size_t i = 0; i < start.counts.size(); ++i) {
      if (finish.counts[i] < start.counts[i]) {
        stop(fmt::format("Counter {} went backwards over {}", i, what));
      }
      counts.push_back(number(finish.counts[i] - start.counts[i]));
    }
    result["counts"] = counts;
    // The time each read's events were enabled, and the rest of the
    // interval, in which they were stopped. The reads of one sample are
    // spread over the sample, so a stopped time within the length of a
    // sample is noise.
    folly::dynamic enabled = folly::dynamic::array;
    folly::dynamic stopped = folly::dynamic::array;
    if (start.enabledNanos.size() == finish.enabledNanos.size()) {
      for (size_t i = 0; i < start.enabledNanos.size(); ++i) {
        const auto delta = finish.enabledNanos[i] - start.enabledNanos[i];
        enabled.push_back(number(delta));
        stopped.push_back(
            static_cast<int64_t>(interval) - static_cast<int64_t>(delta));
      }
    }
    result["enabled_ns"] = enabled;
    result["stopped_ns"] = stopped;
    return result;
  }

  // What the CPUs around the thread and the counters did, read outside of
  // every measured window.
  struct Activity {
    std::map<int32_t, CpuTimes> cpuTimes;
    std::optional<uint64_t> boxCallInterrupts;
  };

  Activity readActivity() const {
    Activity activity;
    activity.cpuTimes = readCpuTimes(cell_.procRoot + "/stat");
    if (boxCpu_ >= 0) {
      activity.boxCallInterrupts =
          readCallInterrupts(cell_.procRoot + "/interrupts", boxCpu_);
    }
    return activity;
  }

  static folly::dynamic cpuDelta(
      const Activity& before,
      const Activity& after,
      const std::vector<int32_t>& cpus) {
    CpuTimes delta{};
    int32_t numFound{0};
    for (const auto cpu : cpus) {
      const auto first = before.cpuTimes.find(cpu);
      const auto second = after.cpuTimes.find(cpu);
      if (first == before.cpuTimes.end() || second == after.cpuTimes.end()) {
        continue;
      }
      ++numFound;
      for (auto i = 0; i < kNumCpuTimes; ++i) {
        delta[i] += second->second[i] - first->second[i];
      }
    }
    if (numFound == 0) {
      return nullptr;
    }
    folly::dynamic result = folly::dynamic::object;
    uint64_t busy{0};
    for (auto i = 0; i < kNumCpuTimes; ++i) {
      result[kCpuTimeNames[i]] = number(delta[i]);
      // Everything but idle and iowait.
      if (i != 3 && i != 4) {
        busy += delta[i];
      }
    }
    result["busy"] = number(busy);
    result["cpus"] = numFound;
    return result;
  }

  // Jiffies of /proc/stat between two readings, per group of CPUs.
  folly::dynamic activityDelta(const Activity& before, const Activity& after)
      const {
    folly::dynamic result = folly::dynamic::object;
    result["unit"] = "jiffies of /proc/stat";
    if (cell_.cpu >= 0) {
      result["measured_cpu"] = cpuDelta(before, after, {cell_.cpu});
      result["measured_cpu_sibling"] =
          cpuDelta(before, after, measuredSiblings_);
      result["package"] = cpuDelta(before, after, packageCpus_);
    }
    if (boxCpu_ >= 0) {
      result["box_cpu"] = cpuDelta(before, after, {boxCpu_});
      result["box_cpu_sibling"] = cpuDelta(before, after, boxSiblings_);
    }
    if (before.boxCallInterrupts.has_value() &&
        after.boxCallInterrupts.has_value()) {
      result["box_cpu_call_interrupts"] =
          number(*after.boxCallInterrupts - *before.boxCallInterrupts);
    } else {
      result["box_cpu_call_interrupts"] = nullptr;
    }
    return result;
  }

  // Times samples taken back to back, the cost a sample has when nothing
  // runs in between.
  void measureSampleCost() {
    const auto numIterations = cell_.numSampleCostIterations;
    std::vector<uint64_t> nanos;
    nanos.reserve(numIterations);
    std::vector<uint64_t> counts(numCounters_);
    // Not timed: the first samples after opening.
    for (auto i = 0; i < kNumUntimedSamples; ++i) {
      if (!source_->sampleCounters(counts.data()).bytesValid) {
        stop(
            fmt::format(
                "A sample of the tight loop failed: {}", readFailure()));
      }
    }
    const auto begin = nowNanos();
    for (auto i = 0; i < numIterations; ++i) {
      const auto sample = source_->sampleCounters(counts.data());
      if (!sample.bytesValid || !sample.timeValid) {
        stop(
            fmt::format(
                "A sample of the tight loop failed: {}", readFailure()));
      }
      nanos.push_back(sample.monotonicNanos - sample.beginNanos);
    }
    const auto end = nowNanos();
    std::sort(nanos.begin(), nanos.end());
    uint64_t sum{0};
    for (const auto value : nanos) {
      sum += value;
    }
    tightLoopMedianNanos_ = nanos[nanos.size() / 2];
    folly::dynamic record = folly::dynamic::object;
    record["record"] = "sample_cost";
    record["iterations"] = numIterations;
    record["min_ns"] = number(nanos.front());
    record["median_ns"] = number(tightLoopMedianNanos_);
    record["mean_ns"] = static_cast<double>(sum) / nanos.size();
    record["p99_ns"] = number(nanos[nanos.size() * 99 / 100]);
    record["max_ns"] = number(nanos.back());
    record["loop_ns_per_sample"] =
        static_cast<double>(end - begin) / numIterations;
    record["cpu"] = currentCpu();
    write(record);
  }

  /// Returns how much memory the cell may still take: 'node_free_bytes' of
  /// the node of the cell, and 'cgroup_headroom_bytes', the least of limit
  /// minus use over the memory cgroups the process is in. Null where the
  /// kernel does not say. Stops if either is below 'numBytes' plus a
  /// twentieth, which the cell is about to allocate.
  folly::dynamic checkMemory(uint64_t numBytes) const {
    folly::dynamic result = folly::dynamic::object;
    result["needed_bytes"] = number(numBytes);
    result["node_free_bytes"] = nullptr;
    result["cgroup_headroom_bytes"] = nullptr;
    const auto needed = numBytes + numBytes / 20;
    if (cell_.node >= 0) {
      const auto text = readText(
          sysfs(fmt::format("devices/system/node/node{}/meminfo", cell_.node)));
      if (text.has_value()) {
        std::istringstream lines(*text);
        std::string line;
        while (std::getline(lines, line)) {
          // "Node 0 MemFree:  1234 kB".
          const auto at = line.find("MemFree:");
          if (at != std::string::npos) {
            const auto free =
                std::strtoull(
                    line.c_str() + at + strlen("MemFree:"), nullptr, 10) *
                1'024;
            result["node_free_bytes"] = number(free);
            if (free < needed) {
              stop(
                  fmt::format(
                      "Not enough free memory on node {}: {} bytes needed "
                      "with margin, {} free",
                      cell_.node,
                      needed,
                      free));
            }
          }
        }
      }
    }
    const auto headroom = cgroupHeadroom();
    if (headroom.has_value()) {
      result["cgroup_headroom_bytes"] = number(*headroom);
      if (*headroom < needed) {
        stop(
            fmt::format(
                "Not enough memory left in the cgroup: {} bytes needed with "
                "margin, {} left",
                needed,
                *headroom));
      }
    }
    return result;
  }

  /// Returns the least of limit minus use over the memory cgroups of the
  /// process and their ancestors, version 2 or 1, or nothing if no limit can
  /// be read.
  std::optional<uint64_t> cgroupHeadroom() const {
    const auto groups = readText(cell_.procRoot + "/self/cgroup");
    if (!groups.has_value()) {
      return std::nullopt;
    }
    std::optional<uint64_t> least;
    std::istringstream lines(*groups);
    std::string line;
    while (std::getline(lines, line)) {
      // "0::/path" in version 2, "7:memory:/path" in version 1.
      std::vector<std::string> parts;
      folly::split(':', line, parts);
      if (parts.size() < 3) {
        continue;
      }
      std::string root;
      const char* limitName;
      const char* useName;
      if (parts[1].empty()) {
        root = sysfs("fs/cgroup");
        limitName = "memory.max";
        useName = "memory.current";
      } else if (parts[1].find("memory") != std::string::npos) {
        root = sysfs("fs/cgroup/memory");
        limitName = "memory.limit_in_bytes";
        useName = "memory.usage_in_bytes";
      } else {
        continue;
      }
      std::string path = parts[2];
      while (true) {
        const auto limit = readText(root + path + "/" + limitName);
        const auto use = readText(root + path + "/" + useName);
        if (limit.has_value() && use.has_value()) {
          const auto limitText = folly::trimWhitespace(*limit).str();
          if (limitText != "max") {
            const uint64_t limitBytes =
                std::strtoull(limitText.c_str(), nullptr, 10);
            const uint64_t useBytes = std::strtoull(use->c_str(), nullptr, 10);
            const uint64_t left =
                limitBytes > useBytes ? limitBytes - useBytes : 0;
            least = least.has_value() ? std::min(*least, left) : left;
          }
        }
        const auto slash = path.rfind('/');
        if (path.empty() || slash == std::string::npos) {
          break;
        }
        path = path.substr(0, slash);
      }
    }
    return least;
  }

  /// Stops unless every page of 'numBytes' at 'address' is on 'node'. Does
  /// nothing if the node is negative or pages are not checked.
  void checkOnNode(
      const void* address,
      uint64_t numBytes,
      int32_t node,
      const std::string& what) const {
    if (node < 0 || cell_.skipPageCheck || numBytes == 0) {
      return;
    }
    const auto pageSize = static_cast<uintptr_t>(sysconf(_SC_PAGESIZE));
    const auto first = reinterpret_cast<uintptr_t>(address) & ~(pageSize - 1);
    const auto end = reinterpret_cast<uintptr_t>(address) + numBytes;
    std::vector<void*> pages;
    for (auto page = first; page < end; page += pageSize) {
      pages.push_back(reinterpret_cast<void*>(page));
    }
    const auto nodes = pageNodes(pages);
    const auto it = nodes.find(node);
    if (it == nodes.end() || it->second != pages.size()) {
      std::vector<std::string> parts;
      for (const auto& [where, count] : nodes) {
        parts.push_back(fmt::format("{} on {}", count, where));
      }
      stop(
          fmt::format(
              "The pages of {} must all be on node {}: {} pages, {} "
              "(negative is an errno)",
              what,
              node,
              pages.size(),
              folly::join(", ", parts)));
    }
  }

  /// Measures which memory controllers serve the node of the cell, to
  /// compare with the given groups: reads a buffer of its own cold three
  /// times and waits, busy, as long, and calls a controller an input
  /// controller if its read counters moved more in the reads than in the
  /// wait by at least a quarter of an even share of the excess. Sets the
  /// group of every counter from the given groups alone. Returns the
  /// "imc_map" of the header, null if the source is not the host's counters
  /// or cannot be read. Call after place().
  folly::dynamic measureImcMap() {
    if (imc_ == nullptr || !source_->available() || !allOpened_ ||
        numCounters_ == 0) {
      return nullptr;
    }
    const auto& attempts = imc_->openAttempts();
    std::vector<std::string> names;
    std::vector<int32_t> counterImc;
    for (const auto& attempt : attempts) {
      auto it = std::find(names.begin(), names.end(), attempt.pmu);
      if (it == names.end()) {
        names.push_back(attempt.pmu);
        it = names.end() - 1;
      }
      counterImc.push_back(it - names.begin());
    }
    const auto numBytes = cell_.imcMapBytes & ~(kCacheLineBytes - 1);
    auto* buffer = static_cast<uint64_t*>(mmap(
        nullptr,
        numBytes,
        PROT_READ | PROT_WRITE,
        MAP_PRIVATE | MAP_ANONYMOUS,
        -1,
        0));
    if (buffer == MAP_FAILED) {
      stop("Cannot map the buffer the memory controllers are found with");
    }
    for (uint64_t i = 0; i < numBytes / 8; ++i) {
      buffer[i] = i;
    }
    checkOnNode(buffer, numBytes, cell_.node, "the buffer of the IMC map");
    std::vector<uint64_t> cold(names.size(), 0);
    std::vector<uint64_t> busy(names.size(), 0);
    auto first = makeSnapshot();
    auto second = makeSnapshot();
    auto third = makeSnapshot();
    uint64_t coldNanos{0};
    uint64_t sink{0};
    bool valid{true};
    for (auto pass = 0; pass < 3; ++pass) {
      evict(buffer, numBytes);
      take(first);
      sink += readWords(buffer, numBytes / 8);
      take(second);
      spinUntil(
          second.sample.monotonicNanos +
          (second.sample.monotonicNanos - first.sample.monotonicNanos));
      take(third);
      valid &= first.sample.bytesValid && second.sample.bytesValid &&
          third.sample.bytesValid;
      coldNanos += second.sample.monotonicNanos - first.sample.monotonicNanos;
      for (size_t i = 0; i < attempts.size(); ++i) {
        if (!attempts[i].isWrite) {
          cold[counterImc[i]] += second.counts[i] - first.counts[i];
          busy[counterImc[i]] += third.counts[i] - second.counts[i];
        }
      }
    }
    munmap(buffer, numBytes);
    imcNames_ = names;
    counterImc_ = counterImc;
    if (!valid || sink == 0) {
      return nullptr;
    }
    uint64_t totalExcess{0};
    for (size_t i = 0; i < names.size(); ++i) {
      totalExcess += cold[i] > busy[i] ? cold[i] - busy[i] : 0;
    }
    folly::dynamic result = folly::dynamic::object;
    folly::dynamic perImc = folly::dynamic::array;
    folly::dynamic measured = folly::dynamic::array;
    folly::dynamic others = folly::dynamic::array;
    std::vector<bool> isInput(names.size(), false);
    for (size_t i = 0; i < names.size(); ++i) {
      const auto excess = cold[i] > busy[i] ? cold[i] - busy[i] : 0;
      isInput[i] = totalExcess > 0 && excess * 4 * names.size() >= totalExcess;
      (isInput[i] ? measured : others).push_back(names[i]);
      folly::dynamic entry = folly::dynamic::object;
      entry["pmu"] = names[i];
      entry["cold_read_counts"] = number(cold[i]);
      entry["busy_wait_read_counts"] = number(busy[i]);
      entry["serves_input_node"] = isInput[i];
      perImc.push_back(entry);
    }
    result["bytes_per_pass"] = number(numBytes);
    result["passes"] = 3;
    result["cold_read_ns"] = number(coldNanos);
    result["per_imc"] = perImc;
    result["measured_input_imcs"] = measured;
    result["measured_other_imcs"] = others;
    result["rule"] =
        "A controller serves the input node if its read counts over three "
        "cold reads of a buffer on that node exceed those over busy waits "
        "of the same length by at least a quarter of an even share of the "
        "total excess.";
    result["given_groups"] = cell_.imcGroups.empty()
        ? folly::dynamic(nullptr)
        : folly::dynamic(cell_.imcGroups);
    result["given_g0_imcs"] = nullptr;
    result["given_g1_imcs"] = nullptr;
    result["mismatch"] = nullptr;
    result["gate_imc_map"] = nullptr;
    result["counter_groups"] = nullptr;
    counterGroup_.clear();
    if (!groupImcs_[0].empty() || !groupImcs_[1].empty()) {
      // -1: in neither group.
      std::vector<int32_t> imcGroup(names.size(), -1);
      bool mismatch{false};
      for (size_t i = 0; i < names.size(); ++i) {
        for (auto group = 0; group < 2; ++group) {
          for (const auto imc : groupImcs_[group]) {
            if (names[i] == fmt::format("uncore_imc_{}", imc)) {
              imcGroup[i] = group;
            }
          }
        }
        mismatch |= (imcGroup[i] == 0) != isInput[i];
      }
      folly::dynamic groups = folly::dynamic::array;
      for (size_t i = 0; i < attempts.size(); ++i) {
        const auto group = imcGroup[counterImc[i]];
        counterGroup_.push_back(group);
        groups.push_back(
            group < 0 ? folly::dynamic(nullptr)
                      : folly::dynamic(group == 0 ? "G0" : "G1"));
      }
      result["given_g0_imcs"] = numbers(groupImcs_[0]);
      result["given_g1_imcs"] = numbers(groupImcs_[1]);
      result["mismatch"] = mismatch;
      result["gate_imc_map"] = mismatch ? "FAIL" : "PASS";
      result["counter_groups"] = groups;
    }
    result["groups_note"] =
        "Per-group sums use the given groups only. The measured map is a "
        "check: a mismatch fails the secondary checks and changes no group.";
    imcNames_ = names;
    counterImc_ = counterImc;
    return result;
  }

  /// Parses 'imcGroups' of the configuration. Stops if it is malformed.
  /// Call before measureImcMap().
  void parseImcGroups() {
    if (cell_.imcGroups.empty()) {
      return;
    }
    std::vector<std::string> parts;
    folly::split(';', cell_.imcGroups, parts, true);
    bool ok = parts.size() == 2;
    for (size_t group = 0; ok && group < 2; ++group) {
      const auto prefix = group == 0 ? "G0:" : "G1:";
      if (!parts[group].starts_with(prefix)) {
        ok = false;
        break;
      }
      std::vector<std::string> imcs;
      folly::split(',', parts[group].substr(3), imcs, true);
      for (const auto& imc : imcs) {
        const auto value = folly::tryTo<int32_t>(imc);
        if (!value.hasValue() || *value < 0) {
          ok = false;
          break;
        }
        groupImcs_[group].push_back(*value);
      }
      ok &= !groupImcs_[group].empty();
    }
    for (const auto imc : groupImcs_[0]) {
      ok &= std::find(groupImcs_[1].begin(), groupImcs_[1].end(), imc) ==
          groupImcs_[1].end();
    }
    if (!ok) {
      stop(
          "The groups of memory controllers must be given as "
          "G0:<numbers>;G1:<numbers> without a number in both: " +
          cell_.imcGroups);
    }
  }

  /// Returns the bytes the counters of each given group moved, from the raw
  /// delta of every counter: {"G0": {"read", "write"}, "G1": {...}}. Null
  /// if no groups were given or the counters are not the host's.
  folly::dynamic groupBytes(const uint64_t* counts) const {
    if (counterGroup_.empty() || imc_ == nullptr) {
      return nullptr;
    }
    uint64_t bytes[2][2]{};
    const auto& attempts = imc_->openAttempts();
    for (size_t i = 0; i < counterGroup_.size(); ++i) {
      if (counterGroup_[i] >= 0) {
        bytes[counterGroup_[i]][attempts[i].isWrite] +=
            counts[i] * attempts[i].bytesPerCount;
      }
    }
    folly::dynamic result = folly::dynamic::object;
    for (auto group = 0; group < 2; ++group) {
      folly::dynamic entry = folly::dynamic::object;
      entry["read"] = number(bytes[group][0]);
      entry["write"] = number(bytes[group][1]);
      result[group == 0 ? "G0" : "G1"] = entry;
    }
    return result;
  }

  /// The same from the "counts" of a record.
  folly::dynamic groupBytes(const folly::dynamic& counts) const {
    std::vector<uint64_t> raw;
    for (const auto& count : counts) {
      raw.push_back(count.asInt());
    }
    return raw.size() == counterGroup_.size() ? groupBytes(raw.data())
                                              : folly::dynamic(nullptr);
  }

  /// Idle windows of 50, 200 and 800 ms, once per cell: whether the idle
  /// rate depends on how long the thread has slept.
  void idleLadder() {
    for (const auto millis : {50, 200, 800}) {
      auto start = makeSnapshot();
      auto finish = makeSnapshot();
      const auto before = readActivity();
      take(start);
      std::this_thread::sleep_for(std::chrono::milliseconds(millis));
      take(finish);
      const auto after = readActivity();
      auto record = window(start, finish, "an idle window of the ladder");
      record["record"] = "idle";
      record["when"] = "ladder";
      record["idle_ms"] = millis;
      record["group_bytes"] = groupBytes(record["counts"]);
      record["cpu_activity"] = activityDelta(before, after);
      write(record);
    }
  }

  /// An idle window: two samples with a sleep in between, written as an
  /// "idle" record with the fields of 'labels'.
  void idleWindow(const folly::dynamic& labels, const char* when) {
    auto start = makeSnapshot();
    auto finish = makeSnapshot();
    const auto before = readActivity();
    take(start);
    std::this_thread::sleep_for(std::chrono::milliseconds(cell_.idleMillis));
    take(finish);
    const auto after = readActivity();
    auto record =
        window(start, finish, fmt::format("the idle window {}", when));
    for (const auto& [key, value] : labels.items()) {
      record[key] = value;
    }
    record["record"] = "idle";
    record["when"] = when;
    record["idle_ms"] = cell_.idleMillis;
    record["group_bytes"] = groupBytes(record["counts"]);
    record["cpu_activity"] = activityDelta(before, after);
    write(record);
  }

  const TrafficCellConfig cell_;
  const std::shared_ptr<MemoryTrafficSource> source_;
  /// Null unless the source is the host's counters.
  const std::shared_ptr<LinuxImcTrafficSource> imc_;
  std::ofstream file_;
  std::ostream* checkedOutput_{nullptr};
  folly::dynamic counters_{folly::dynamic::array};
  std::set<std::string> pmus_;
  std::set<int32_t> boxCpus_;
  bool allOpened_{true};
  int32_t numCounters_{0};
  /// CPU the counters are read on, from the PMU. Negative if unknown.
  int32_t boxCpu_{-1};
  std::vector<int32_t> boxSiblings_;
  std::vector<int32_t> measuredSiblings_;
  std::vector<int32_t> packageCpus_;
  int32_t measuredPackage_{-1};
  std::vector<int32_t> initialAffinity_;
  /// Pages checkPlacement() looks up the node of.
  std::vector<void*> checkedPages_;
  /// Numbers of the memory controllers of the given groups G0 and G1.
  std::vector<int32_t> groupImcs_[2];
  /// Names of the memory controllers, the controller of every counter and
  /// its given group: 0, 1 or -1 for neither. 'counterGroup_' is empty if no
  /// groups were given or before measureImcMap().
  std::vector<std::string> imcNames_;
  std::vector<int32_t> counterImc_;
  std::vector<int32_t> counterGroup_;
  uint64_t tightLoopMedianNanos_{0};
};

/// The perf system calls of a host whose counters can be opened: every event
// counts its own index plus one per read of it, and the enabled time of a
// read advances by 1'000 with each. Not thread-safe beyond one caller.
class CountingPerfEventSyscalls final : public PerfEventSyscalls {
 public:
  static constexpr int kFirstFd{100};
  static constexpr uint64_t kFirstId{5'000};

  int open(const PerfEventConfig& event, int32_t cpu) noexcept override {
    return openInGroup(event, cpu, -1);
  }

  int openInGroup(
      const PerfEventConfig& event,
      int32_t /* cpu */,
      int groupFd) noexcept override {
    const int fd = kFirstFd + events_.size();
    events_.push_back({event.readFormat, 0, 0, {}});
    events_[(groupFd >= 0 ? groupFd : fd) - kFirstFd].members.push_back(fd);
    return fd;
  }

  int enableGroup(int /* leaderFd */) noexcept override {
    return 0;
  }

  uint64_t eventId(int fd) noexcept override {
    return kFirstId + fd;
  }

  ssize_t read(int fd, void* buffer, size_t size) noexcept override {
    auto& event = events_[fd - kFirstFd];
    event.enabledNanos += 1'000;
    ++numReads_;
    // From read 'sharedFromRead_' on, the events ran for less than they
    // were enabled.
    const bool shared = sharedFromRead_ > 0 && numReads_ >= sharedFromRead_ &&
        (sharedUntilRead_ == 0 || numReads_ <= sharedUntilRead_);
    const auto running = shared ? event.enabledNanos - 1 : event.enabledNanos;
    std::vector<uint64_t> words;
    if (event.readFormat & PerfReadFormat::kGroup) {
      words = {event.members.size(), event.enabledNanos, running};
      for (const auto member : event.members) {
        auto& count = events_[member - kFirstFd].count;
        count += member - kFirstFd + 1;
        words.push_back(count);
        words.push_back(kFirstId + member);
      }
    } else {
      event.count += fd - kFirstFd + 1;
      words = {event.count};
      if (event.readFormat != 0) {
        words.push_back(event.enabledNanos);
        words.push_back(running);
      }
    }
    if (size < words.size() * sizeof(uint64_t)) {
      return -ENOSPC;
    }
    std::memcpy(buffer, words.data(), words.size() * sizeof(uint64_t));
    return words.size() * sizeof(uint64_t);
  }

  void close(int /* fd */) noexcept override {}

  uint64_t numReads() const {
    return numReads_;
  }

  void shareFromRead(uint64_t numReads) {
    sharedFromRead_ = numReads;
  }

  // The last read that is shared. Zero: every read from the first on.
  void shareUntilRead(uint64_t numReads) {
    sharedUntilRead_ = numReads;
  }

 private:
  struct Event {
    uint64_t readFormat;
    uint64_t count;
    uint64_t enabledNanos;
    // The events a read of this one returns, if it leads a group.
    std::vector<int> members;
  };

  std::vector<Event> events_;
  uint64_t numReads_{0};
  uint64_t sharedFromRead_{0};
  uint64_t sharedUntilRead_{0};
};

} // namespace facebook::velox::memtraffic::test
