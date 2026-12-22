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

#include "velox/experimental/memtraffic/LinuxImcTrafficSource.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <mutex>

#include <fmt/format.h>
#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/experimental/memtraffic/tests/GnrGroups.h"
#include "velox/experimental/memtraffic/tests/AsyncTraffic.h"
#include "velox/experimental/memtraffic/tests/LivePackage.h"

DEFINE_bool(
    memory_traffic_smoke,
    false,
    "Runs the cases that open the counters of the host or print measurements, "
    "which are skipped otherwise.");
DEFINE_int32(
    memory_traffic_package_id,
    -1,
    "Physical package whose memory controller counters the cases that open "
    "the counters of the host count on. They open no counter on another "
    "package. Negative counts on every package.");

namespace facebook::velox::memtraffic::test {
namespace {

using OpenAttempt = LinuxImcTrafficSource::OpenAttempt;

// Scale the kernel prints for 64 bytes per count in MiB.
constexpr const char* kScale64{"6.103515625e-5"};
constexpr const char* kPermissionHint{
    ". Counting for every process needs kernel.perf_event_paranoid <= 0 or "
    "CAP_PERFMON"};

// In-memory perf_event_open: hands out descriptors, fails the opens and reads
// it is told to and returns the counts set per descriptor.
class FakePerfEventSyscalls final : public PerfEventSyscalls {
 public:
  struct Open {
    PerfEventConfig config;
    int32_t cpu;
    // The descriptor returned, or the negated errno.
    int result;
    // The leader the event was opened under, -1 if none.
    int groupFd{-1};
  };

  // Makes the open with this index, counted from zero over all opens, fail.
  void failOpen(size_t index, int error) {
    openErrors_[index] = error;
  }

  // Makes every open fail.
  void failAllOpens(int error) {
    allOpensError_ = error;
  }

  // Sets the value the counter opened by the open with this index returns.
  void setCount(size_t openIndex, uint64_t count) {
    std::lock_guard<std::mutex> l(mutex_);
    counts_[kFirstFd + openIndex] = count;
  }

  // Makes the next read of the counter opened by the open with this index
  // return 'result' instead of a value: a negated errno or a short count of
  // bytes.
  void failNextRead(size_t openIndex, ssize_t result) {
    std::lock_guard<std::mutex> l(mutex_);
    readResults_[kFirstFd + openIndex] = result;
  }

  int open(const PerfEventConfig& config, int32_t cpu) noexcept override {
    std::lock_guard<std::mutex> l(mutex_);
    const auto index = opens_.size();
    int result = kFirstFd + index;
    if (allOpensError_ != 0) {
      result = -allOpensError_;
    } else if (openErrors_.contains(index)) {
      result = -openErrors_[index];
    } else {
      openFds_.push_back(result);
    }
    opens_.push_back({config, cpu, result});
    return result;
  }

  std::atomic<bool> entered{false};
  std::atomic<bool>* pauseUntilStop{nullptr};

  ssize_t read(int fd, void* buffer, size_t size) noexcept override {
    if (pauseUntilStop) {
      entered = true;
      pilot::awaitReady([&] { return pauseUntilStop->load(); });
    }
    std::lock_guard<std::mutex> l(mutex_);
    ++numReads_;
    if (std::find(openFds_.begin(), openFds_.end(), fd) == openFds_.end()) {
      return -EBADF;
    }
    if (const auto it = readResults_.find(fd); it != readResults_.end()) {
      const auto result = it->second;
      readResults_.erase(it);
      return result;
    }
    if (const auto it = formats_.find(fd);
        it != formats_.end() && it->second != 0) {
      // A read with times: the enabled time advances by 1'000 with each
      // read.
      auto& enabled = enabledNanos_[fd];
      if (!frozen_[fd]) {
        enabled += 1'000;
      }
      const auto running = enabled - runningLags_[fd];
      std::vector<uint64_t> words;
      if (it->second & PerfReadFormat::kGroup) {
        words = {members_[fd].size(), enabled, running};
        for (const auto member : members_[fd]) {
          words.push_back(counts_[member]);
          words.push_back(
              reportedIds_.contains(member) ? reportedIds_[member]
                                            : kFirstId + member);
        }
      } else {
        words = {counts_[fd], enabled, running};
      }
      if (size < words.size() * sizeof(uint64_t)) {
        return -ENOSPC;
      }
      std::memcpy(buffer, words.data(), words.size() * sizeof(uint64_t));
      return words.size() * sizeof(uint64_t);
    }
    const uint64_t count = counts_[fd];
    if (size < sizeof(count)) {
      return -EINVAL;
    }
    std::memcpy(buffer, &count, sizeof(count));
    return sizeof(count);
  }

  void close(int fd) noexcept override {
    std::lock_guard<std::mutex> l(mutex_);
    std::erase(openFds_, fd);
    closedFds_.push_back(fd);
  }

  int openInGroup(
      const PerfEventConfig& config,
      int32_t cpu,
      int groupFd) noexcept override {
    const auto fd = open(config, cpu);
    std::lock_guard<std::mutex> l(mutex_);
    opens_.back().groupFd = groupFd;
    if (fd >= 0) {
      formats_[fd] = config.readFormat;
      members_[groupFd >= 0 ? groupFd : fd].push_back(fd);
    }
    return fd;
  }

  int enableGroup(int leaderFd) noexcept override {
    std::lock_guard<std::mutex> l(mutex_);
    enabledGroups_.push_back(leaderFd);
    return -enableError_;
  }

  uint64_t eventId(int fd) noexcept override {
    return kFirstId + fd;
  }

  // Makes every enableGroup() fail.
  void failEnable(int error) {
    enableError_ = error;
  }

  // Makes the reads of the event opened by the open with this index report a
  // running time that is 'lag' below the enabled time.
  void setRunningLag(size_t openIndex, uint64_t lag) {
    std::lock_guard<std::mutex> l(mutex_);
    runningLags_[kFirstFd + openIndex] = lag;
  }

  // Makes the enabled time of the event opened by the open with this index
  // stop advancing, or advance again.
  void freezeTime(size_t openIndex, bool frozen) {
    std::lock_guard<std::mutex> l(mutex_);
    frozen_[kFirstFd + openIndex] = frozen;
  }

  // Makes group reads report 'id' for the event opened by the open with this
  // index.
  void setReportedId(size_t openIndex, uint64_t id) {
    std::lock_guard<std::mutex> l(mutex_);
    reportedIds_[kFirstFd + openIndex] = id;
  }

  // Leaders passed to enableGroup(), in order.
  const std::vector<int>& enabledGroups() const {
    return enabledGroups_;
  }

  static constexpr uint64_t kFirstId{1'000};

  const std::vector<Open>& opens() const {
    return opens_;
  }

  // Descriptors that are open, in the order opened.
  const std::vector<int>& openFds() const {
    return openFds_;
  }

  // Descriptors that were closed, in the order closed.
  const std::vector<int>& closedFds() const {
    return closedFds_;
  }

  uint64_t numReads() const {
    return numReads_;
  }

  static constexpr int kFirstFd{100};

 private:
  std::mutex mutex_;
  std::map<size_t, int> openErrors_;
  int allOpensError_{0};
  std::vector<Open> opens_;
  std::vector<int> openFds_;
  std::vector<int> closedFds_;
  std::map<int, uint64_t> counts_;
  std::map<int, ssize_t> readResults_;
  uint64_t numReads_{0};
  // Read format of the descriptors opened with openInGroup().
  std::map<int, uint64_t> formats_;
  // Descriptors of each group by its leader, the leader first. An event
  // opened on its own is its own group.
  std::map<int, std::vector<int>> members_;
  std::vector<int> enabledGroups_;
  int enableError_{0};
  std::map<int, uint64_t> enabledNanos_;
  std::map<int, uint64_t> runningLags_;
  std::map<int, bool> frozen_;
  std::map<int, uint64_t> reportedIds_;
};

class LinuxImcTrafficSourceTest : public testing::Test {
 protected:
  void SetUp() override {
    root_ = common::testutil::TempDirectoryPath::create();
    syscalls_ = std::make_shared<FakePerfEventSyscalls>();
    std::filesystem::create_directories(devicesPath());
  }

  std::string devicesPath() const {
    return root_->getPath() + "/bus/event_source/devices";
  }

  // Writes 'content' and a newline, as sysfs does, to 'path' under the fake
  // sysfs root.
  void write(const std::string& path, const std::string& content) {
    const std::filesystem::path fullPath{root_->getPath() + "/" + path};
    std::filesystem::create_directories(fullPath.parent_path());
    std::ofstream file(fullPath);
    file << content << "\n";
    ASSERT_TRUE(file.good()) << fullPath;
  }

  void writePmu(
      const std::string& pmu,
      const std::string& path,
      const std::string& content) {
    write(fmt::format("bus/event_source/devices/{}/{}", pmu, path), content);
  }

  void remove(const std::string& path) {
    ASSERT_TRUE(std::filesystem::remove(root_->getPath() + "/" + path)) << path;
  }

  // Adds a PMU of a client processor, as on Raptor Lake.
  void addFreeRunningPmu(int32_t index, uint32_t type) {
    const auto pmu = fmt::format("uncore_imc_free_running_{}", index);
    writePmu(pmu, "type", std::to_string(type));
    writePmu(pmu, "cpumask", "0");
    writePmu(pmu, "format/event", "config:0-7");
    writePmu(pmu, "format/umask", "config:8-15");
    writePmu(pmu, "events/data_read", "event=0xff,umask=0x20");
    writePmu(pmu, "events/data_write", "event=0xff,umask=0x30");
    writePmu(pmu, "events/data_total", "event=0xff,umask=0x10");
    for (const auto* event : {"data_read", "data_write", "data_total"}) {
      writePmu(pmu, fmt::format("events/{}.scale", event), kScale64);
      writePmu(pmu, fmt::format("events/{}.unit", event), "MiB");
    }
  }

  // Adds the PMU of one memory channel of a server processor with two
  // packages, as on Sapphire Rapids and Granite Rapids, where CPU 0 is on
  // package 0 and CPU 56 on package 1.
  void addChannelPmu(int32_t index, uint32_t type) {
    const auto pmu = fmt::format("uncore_imc_{}", index);
    writePmu(pmu, "type", std::to_string(type));
    writePmu(pmu, "cpumask", "0,56");
    writePmu(pmu, "format/event", "config:0-7");
    writePmu(pmu, "format/umask", "config:8-15");
    writePmu(pmu, "format/edge", "config:18");
    writePmu(pmu, "format/inv", "config:23");
    writePmu(pmu, "format/thresh", "config:24-31");
    writePmu(pmu, "events/cas_count_read", "event=0x05,umask=0xcf");
    writePmu(pmu, "events/cas_count_write", "event=0x05,umask=0xf0");
    for (const auto* event : {"cas_count_read", "cas_count_write"}) {
      writePmu(pmu, fmt::format("events/{}.scale", event), kScale64);
      writePmu(pmu, fmt::format("events/{}.unit", event), "MiB");
    }
  }

  // Adds the topology of the server above, with one NUMA node per package.
  void addServerTopology() {
    for (const auto cpu : {0, 1, 56, 57}) {
      write(
          fmt::format(
              "devices/system/cpu/cpu{}/topology/physical_package_id", cpu),
          cpu < 56 ? "0" : "1");
    }
    write("devices/system/node/node0/cpulist", "0-1");
    write("devices/system/node/node1/cpulist", "56-57");
  }

  // Adds a memory controller PMU that has no events, as the uncore_imc PMUs
  // of a client processor.
  void addEventlessPmu(int32_t index, uint32_t type) {
    const auto pmu = fmt::format("uncore_imc_{}", index);
    writePmu(pmu, "type", std::to_string(type));
    writePmu(pmu, "cpumask", "0");
    writePmu(pmu, "format/event", "config:0-7");
    writePmu(pmu, "format/chmask", "config:8-11");
  }

  LinuxImcTrafficSource::Options options() const {
    LinuxImcTrafficSource::Options options;
    options.sysfsRoot = root_->getPath();
    options.syscalls = syscalls_;
    options.cpuinfoPath = root_->getPath() + "/cpuinfo";
    return options;
  }

  // Writes the lines of /proc/cpuinfo the source reads. Model 173 is Granite
  // Rapids, 143 Sapphire Rapids.
  void addCpuinfo(int32_t model) {
    write(
        "cpuinfo",
        fmt::format(
            "processor\t: 0\ncpu family\t: 6\nmodel\t\t: {}\n"
            "model name\t: Test",
            model));
  }

  // Replaces the events of a channel PMU by one pair per command scheduler,
  // as the kernel names them since the legacy events were split.
  void useSchedulerEvents(int32_t index) {
    const auto pmu = fmt::format("uncore_imc_{}", index);
    for (const std::string direction : {"read", "write"}) {
      const auto legacy = "cas_count_" + direction;
      for (const auto* suffix : {"", ".scale", ".unit"}) {
        remove(
            fmt::format(
                "bus/event_source/devices/{}/events/{}{}",
                pmu,
                legacy,
                suffix));
      }
      for (auto scheduler = 0; scheduler < 2; ++scheduler) {
        const auto event = fmt::format("{}_sch{}", legacy, scheduler);
        writePmu(
            pmu,
            "events/" + event,
            fmt::format(
                "event=0x0{},umask={}",
                5 + scheduler,
                direction == "read" ? "0xcf" : "0xf0"));
        writePmu(pmu, fmt::format("events/{}.scale", event), kScale64);
        writePmu(pmu, fmt::format("events/{}.unit", event), "MiB");
      }
    }
  }

  // Options that count both schedulers on package 0 in the given layout.
  LinuxImcTrafficSource::Options schedulerOptions(
      LinuxImcTrafficSource::Layout layout) const {
    auto result = options();
    result.packageId = 0;
    result.includeSecondScheduler = true;
    result.layout = layout;
    return result;
  }

  // Checks that a source over the fake sysfs is unavailable for 'reason',
  // which is followed by 'path' under the fake root, and that it opened
  // nothing.
  void verifyUnavailable(const std::string& reason, const std::string& path) {
    LinuxImcTrafficSource source(options());
    EXPECT_FALSE(source.available());
    EXPECT_EQ(
        source.unavailableReason(),
        path.empty()
            ? reason
            : fmt::format("{}: {}/{}", reason, root_->getPath(), path));
    EXPECT_THAT(source.openAttempts(), testing::IsEmpty());
    EXPECT_THAT(syscalls_->opens(), testing::IsEmpty());
    const auto sample = source.sample();
    EXPECT_FALSE(sample.bytesValid);
    EXPECT_FALSE(sample.timeValid);
    EXPECT_EQ(syscalls_->numReads(), 0);
  }

  std::shared_ptr<common::testutil::TempDirectoryPath> root_;
  std::shared_ptr<FakePerfEventSyscalls> syscalls_;
};

// The layout of a client processor: two free-running PMUs and two channel
// PMUs without events.
TEST_F(LinuxImcTrafficSourceTest, freeRunning) {
  addFreeRunningPmu(0, 31);
  addFreeRunningPmu(1, 32);
  addEventlessPmu(0, 29);
  addEventlessPmu(1, 30);

  LinuxImcTrafficSource source(options());
  ASSERT_TRUE(source.available()) << source.unavailableReason();
  EXPECT_EQ(source.unavailableReason(), "");
  EXPECT_EQ(source.numCounters(), 4);

  const auto& attempts = source.openAttempts();
  ASSERT_EQ(attempts.size(), 4);
  for (auto i = 0; i < 4; ++i) {
    SCOPED_TRACE(i);
    EXPECT_EQ(
        attempts[i].pmu, fmt::format("uncore_imc_free_running_{}", i / 2));
    EXPECT_EQ(attempts[i].isWrite, i % 2 == 1);
    EXPECT_EQ(attempts[i].event, i % 2 == 0 ? "data_read" : "data_write");
    EXPECT_EQ(
        attempts[i].config,
        (PerfEventConfig{
            i < 2 ? 31u : 32u, i % 2 == 0 ? 0x20ffu : 0x30ffu, 0, 0}));
    EXPECT_EQ(attempts[i].cpu, 0);
    EXPECT_EQ(attempts[i].bytesPerCount, 64);
    EXPECT_EQ(attempts[i].error, 0);
    EXPECT_EQ(attempts[i].errorMessage, "");
    // What reached the system call.
    EXPECT_EQ(syscalls_->opens()[i].config, attempts[i].config);
    EXPECT_TRUE(syscalls_->opens()[i].config.pinned);
    EXPECT_EQ(syscalls_->opens()[i].cpu, 0);
  }

  // Different counts per controller, summed and converted.
  syscalls_->setCount(0, 100);
  syscalls_->setCount(1, 10);
  syscalls_->setCount(2, 50);
  syscalls_->setCount(3, 7);
  const auto first = source.sample();
  EXPECT_TRUE(first.bytesValid);
  EXPECT_TRUE(first.timeValid);
  EXPECT_EQ(first.readBytes, 150 * 64);
  EXPECT_EQ(first.writeBytes, 17 * 64);
  EXPECT_LE(first.beginNanos, first.monotonicNanos);

  syscalls_->setCount(2, 1'050);
  syscalls_->setCount(1, 11);
  const auto second = source.sample();
  EXPECT_EQ(second.readBytes - first.readBytes, 1'000 * 64);
  EXPECT_EQ(second.writeBytes - first.writeBytes, 64);
  EXPECT_GE(second.beginNanos, first.monotonicNanos);
  EXPECT_GE(second.monotonicNanos, second.beginNanos);
  EXPECT_EQ(syscalls_->numReads(), 8);
  EXPECT_EQ(source.numFailedSamples(), 0);
  EXPECT_EQ(source.lastReadError(), 0);
}

// The layout of a server processor: one PMU per memory channel, counted on
// one CPU per package.
TEST_F(LinuxImcTrafficSourceTest, channels) {
  for (auto i = 0; i < 4; ++i) {
    addChannelPmu(i, 80 + i);
  }
  addServerTopology();

  {
    LinuxImcTrafficSource source(options());
    ASSERT_TRUE(source.available()) << source.unavailableReason();
    const auto& attempts = source.openAttempts();
    ASSERT_EQ(attempts.size(), 16);
    for (auto i = 0; i < 16; ++i) {
      SCOPED_TRACE(i);
      EXPECT_EQ(attempts[i].pmu, fmt::format("uncore_imc_{}", i / 4));
      EXPECT_EQ(attempts[i].cpu, i % 4 < 2 ? 0 : 56);
      EXPECT_EQ(
          attempts[i].event, i % 2 == 0 ? "cas_count_read" : "cas_count_write");
      EXPECT_EQ(
          attempts[i].config,
          (PerfEventConfig{80u + i / 4, i % 2 == 0 ? 0xcf05u : 0xf005u, 0, 0}));
      EXPECT_EQ(attempts[i].bytesPerCount, 64);
      syscalls_->setCount(i, i % 2 == 0 ? 1'000 + i : 10 + i);
    }
    const auto sample = source.sample();
    EXPECT_TRUE(sample.bytesValid);
    // 8 read counters of 1'000 + {0, 2, .., 14} and 8 write counters of 10 +
    // {1, 3, .., 15}.
    EXPECT_EQ(sample.readBytes, (8'000 + 56) * 64);
    EXPECT_EQ(sample.writeBytes, (80 + 64) * 64);
  }
  // The source closed its counters.
  EXPECT_THAT(syscalls_->openFds(), testing::IsEmpty());
  EXPECT_EQ(syscalls_->closedFds().size(), 16);

  // Only the controllers of package 1.
  for (const bool byNode : {false, true}) {
    SCOPED_TRACE(byNode);
    syscalls_ = std::make_shared<FakePerfEventSyscalls>();
    auto restricted = options();
    if (byNode) {
      restricted.numaNode = 1;
    } else {
      restricted.packageId = 1;
    }
    LinuxImcTrafficSource source(restricted);
    ASSERT_TRUE(source.available()) << source.unavailableReason();
    ASSERT_EQ(source.openAttempts().size(), 8);
    for (const auto& attempt : source.openAttempts()) {
      EXPECT_EQ(attempt.cpu, 56);
    }
  }

  // The package of --memory_traffic_package_id, as the cases that open the
  // counters of the host apply it: no counter of package 1 is opened.
  {
    syscalls_ = std::make_shared<FakePerfEventSyscalls>();
    EXPECT_EQ(LivePackage::label(0), "0");
    EXPECT_EQ(LivePackage::label(-1), "all");
    LinuxImcTrafficSource source(LivePackage::options(0, options()));
    ASSERT_TRUE(source.available()) << source.unavailableReason();
    ASSERT_EQ(source.openAttempts().size(), 8);
    for (const auto& attempt : source.openAttempts()) {
      EXPECT_EQ(attempt.cpu, 0);
    }
    EXPECT_THAT(syscalls_->openFds(), testing::SizeIs(8));
    EXPECT_FALSE(LivePackage::options(-1, options()).packageId.has_value());
  }

  {
    auto restricted = options();
    restricted.packageId = 2;
    LinuxImcTrafficSource source(restricted);
    EXPECT_EQ(
        source.unavailableReason(),
        "No memory controller PMU counts on the requested package: 2");
  }
  {
    auto restricted = options();
    restricted.numaNode = 5;
    LinuxImcTrafficSource source(restricted);
    EXPECT_EQ(
        source.unavailableReason(),
        fmt::format(
            "Cannot read the CPUs of the NUMA node: {}/devices/system/node/"
            "node5/cpulist",
            root_->getPath()));
  }
  {
    // A node of memory only, such as CXL memory.
    write("devices/system/node/node2/cpulist", "");
    auto restricted = options();
    restricted.numaNode = 2;
    LinuxImcTrafficSource source(restricted);
    EXPECT_EQ(
        source.unavailableReason(),
        fmt::format(
            "NUMA node 2 has no CPUs, so it cannot select a package. The "
            "memory controller counters belong to a package, not to a node: "
            "set packageId instead: {}/devices/system/node/node2/cpulist",
            root_->getPath()));
    EXPECT_THAT(source.openAttempts(), testing::IsEmpty());
  }
  {
    write("devices/system/node/node3/cpulist", "0-x");
    auto restricted = options();
    restricted.numaNode = 3;
    LinuxImcTrafficSource source(restricted);
    EXPECT_EQ(
        source.unavailableReason(),
        fmt::format(
            "Cannot parse the CPUs '0-x' of the NUMA node: {}/devices/system/"
            "node/node3/cpulist",
            root_->getPath()));
  }
  {
    auto restricted = options();
    restricted.packageId = 0;
    restricted.numaNode = 0;
    LinuxImcTrafficSource source(restricted);
    EXPECT_EQ(
        source.unavailableReason(),
        "Options packageId and numaNode must not both be set");
  }
  {
    // The package of a CPU of the cpumask is unknown.
    remove("devices/system/cpu/cpu56/topology/physical_package_id");
    auto restricted = options();
    restricted.packageId = 0;
    LinuxImcTrafficSource source(restricted);
    EXPECT_EQ(
        source.unavailableReason(),
        fmt::format(
            "Cannot read the package of a CPU: {}/devices/system/cpu/cpu56/"
            "topology/physical_package_id",
            root_->getPath()));
  }
}

// With both families present only the free-running counters are used, so
// that no traffic is counted twice.
TEST_F(LinuxImcTrafficSourceTest, prefersFreeRunning) {
  addFreeRunningPmu(0, 31);
  addChannelPmu(0, 80);
  LinuxImcTrafficSource source(options());
  ASSERT_TRUE(source.available()) << source.unavailableReason();
  ASSERT_EQ(source.openAttempts().size(), 2);
  EXPECT_EQ(source.openAttempts()[0].pmu, "uncore_imc_free_running_0");
  EXPECT_EQ(source.openAttempts()[1].pmu, "uncore_imc_free_running_0");
}

// Controllers whose counts stand for different numbers of bytes.
TEST_F(LinuxImcTrafficSourceTest, units) {
  addFreeRunningPmu(0, 31);
  addFreeRunningPmu(1, 32);
  // 128 bytes for reads and 1 KiB for writes on the second controller.
  writePmu(
      "uncore_imc_free_running_1", "events/data_read.scale", "1.220703125e-4");
  writePmu("uncore_imc_free_running_1", "events/data_write.scale", "1");
  writePmu("uncore_imc_free_running_1", "events/data_write.unit", "KiB");

  LinuxImcTrafficSource source(options());
  ASSERT_TRUE(source.available()) << source.unavailableReason();
  const auto& attempts = source.openAttempts();
  ASSERT_EQ(attempts.size(), 4);
  EXPECT_EQ(attempts[0].bytesPerCount, 64);
  EXPECT_EQ(attempts[1].bytesPerCount, 64);
  EXPECT_EQ(attempts[2].bytesPerCount, 128);
  EXPECT_EQ(attempts[3].bytesPerCount, 1'024);

  syscalls_->setCount(0, 3);
  syscalls_->setCount(1, 5);
  syscalls_->setCount(2, 7);
  syscalls_->setCount(3, 11);
  const auto sample = source.sample();
  EXPECT_TRUE(sample.bytesValid);
  EXPECT_EQ(sample.readBytes, 3 * 64 + 7 * 128);
  EXPECT_EQ(sample.writeBytes, 5 * 64 + 11 * 1'024);
}

TEST_F(LinuxImcTrafficSourceTest, missingPmu) {
  const std::string noPmu{
      "No memory controller PMU found: no uncore_imc_free_running PMU with "
      "data_read and data_write events and no uncore_imc PMU with "
      "cas_count_read and cas_count_write events"};
  {
    SCOPED_TRACE("No PMU at all, as in a virtual machine.");
    writePmu("cpu", "type", "4");
    writePmu("software", "type", "1");
    verifyUnavailable(noPmu, "bus/event_source/devices");
  }
  {
    SCOPED_TRACE("Memory controller PMUs without the events.");
    addEventlessPmu(0, 29);
    addEventlessPmu(1, 30);
    verifyUnavailable(noPmu, "bus/event_source/devices");
  }
  {
    SCOPED_TRACE("A PMU with only one of the two events.");
    addFreeRunningPmu(0, 31);
    remove(
        "bus/event_source/devices/uncore_imc_free_running_0/events/"
        "data_write");
    verifyUnavailable(noPmu, "bus/event_source/devices");
  }
  {
    SCOPED_TRACE("Other PMUs whose names start the same.");
    writePmu("uncore_imc_other_0", "events/cas_count_read", "event=0x04");
    writePmu("uncore_imc_other_0", "events/cas_count_write", "event=0x04");
    verifyUnavailable(noPmu, "bus/event_source/devices");
  }
  {
    SCOPED_TRACE("No sysfs.");
    std::filesystem::remove_all(root_->getPath() + "/bus");
    LinuxImcTrafficSource source(options());
    EXPECT_FALSE(source.available());
    EXPECT_THAT(
        source.unavailableReason(),
        testing::AllOf(
            testing::StartsWith("Cannot list the PMUs ("),
            testing::EndsWith(devicesPath())));
    EXPECT_THAT(syscalls_->opens(), testing::IsEmpty());
  }
}

TEST_F(LinuxImcTrafficSourceTest, badUnit) {
  const std::string pmu{"bus/event_source/devices/uncore_imc_free_running_0"};
  addFreeRunningPmu(0, 31);
  {
    writePmu("uncore_imc_free_running_0", "events/data_write.unit", "furlongs");
    verifyUnavailable(
        "Unsupported event unit 'furlongs'", pmu + "/events/data_write.unit");
  }
  {
    // Decimal megabytes are not what the counter counts in.
    writePmu("uncore_imc_free_running_0", "events/data_write.unit", "MB");
    verifyUnavailable(
        "Unsupported event unit 'MB'", pmu + "/events/data_write.unit");
  }
  {
    remove(pmu + "/events/data_write.unit");
    verifyUnavailable(
        "Cannot read event unit", pmu + "/events/data_write.unit");
  }
  addFreeRunningPmu(0, 31);
  for (const auto* scale : {"abc", "", "6.1e-5x", "-1", "0", "inf", "nan"}) {
    SCOPED_TRACE(scale);
    writePmu("uncore_imc_free_running_0", "events/data_read.scale", scale);
    verifyUnavailable(
        fmt::format("Cannot parse event scale '{}'", scale),
        pmu + "/events/data_read.scale");
  }
  {
    // 10.48576 bytes per count.
    writePmu("uncore_imc_free_running_0", "events/data_read.scale", "1e-5");
    verifyUnavailable(
        "Event scale '1e-5' MiB is not a whole number of bytes per count",
        pmu + "/events/data_read.scale");
  }
  {
    // Half a byte per count.
    writePmu("uncore_imc_free_running_0", "events/data_read.scale", "0.5");
    writePmu("uncore_imc_free_running_0", "events/data_read.unit", "Bytes");
    verifyUnavailable(
        "Event scale '0.5' Bytes is not a whole number of bytes per count",
        pmu + "/events/data_read.scale");
  }
  {
    remove(pmu + "/events/data_read.scale");
    verifyUnavailable(
        "Cannot read event scale", pmu + "/events/data_read.scale");
  }
}

TEST_F(LinuxImcTrafficSourceTest, badEncoding) {
  const std::string pmu{"bus/event_source/devices/uncore_imc_free_running_0"};
  const auto setEncoding = [&](const std::string& encoding) {
    addFreeRunningPmu(0, 31);
    writePmu("uncore_imc_free_running_0", "events/data_read", encoding);
  };
  {
    setEncoding("event=0xff,umask=0x20,thresh=1");
    verifyUnavailable(
        "Event encoding 'event=0xff,umask=0x20,thresh=1' has term 'thresh' "
        "that the PMU has no format for",
        pmu + "/format/thresh");
  }
  {
    setEncoding("event=0x1ff");
    verifyUnavailable(
        "Cannot place term 'event=0x1ff' of event encoding 'event=0x1ff' into "
        "format 'config:0-7'",
        pmu + "/format/event");
  }
  {
    setEncoding("event=red");
    verifyUnavailable(
        "Cannot parse term 'event=red' of event encoding 'event=red'",
        pmu + "/events/data_read");
  }
  {
    setEncoding("");
    verifyUnavailable("Cannot read event encoding", pmu + "/events/data_read");
  }
  {
    setEncoding("event=0xff,umask=0x20");
    writePmu("uncore_imc_free_running_0", "format/umask", "raw:8-15");
    verifyUnavailable(
        "Cannot place term 'umask=0x20' of event encoding "
        "'event=0xff,umask=0x20' into format 'raw:8-15'",
        pmu + "/format/umask");
  }
  {
    setEncoding("event=0xff,umask=0x20");
    writePmu("uncore_imc_free_running_0", "type", "imc");
    verifyUnavailable("Cannot read the PMU type", pmu + "/type");
  }
  {
    setEncoding("event=0xff,umask=0x20");
    writePmu("uncore_imc_free_running_0", "cpumask", "");
    verifyUnavailable("Cannot read the PMU cpumask", pmu + "/cpumask");
  }
}

// Terms that span configs and split bit ranges, and a flag without a value.
TEST_F(LinuxImcTrafficSourceTest, encodingFormats) {
  addFreeRunningPmu(0, 31);
  writePmu("uncore_imc_free_running_0", "format/wide", "config:16-19,32-35");
  writePmu("uncore_imc_free_running_0", "format/filter", "config1:0-63");
  writePmu("uncore_imc_free_running_0", "format/extra", "config2:4-11");
  writePmu("uncore_imc_free_running_0", "format/edge", "config:18");
  writePmu(
      "uncore_imc_free_running_0",
      "events/data_read",
      "event=0xff,umask=0x20,wide=0xa3,filter=0xffffffffffffffff,extra=255");
  writePmu(
      "uncore_imc_free_running_0", "events/data_write", "event=1,umask=2,edge");

  LinuxImcTrafficSource source(options());
  ASSERT_TRUE(source.available()) << source.unavailableReason();
  ASSERT_EQ(source.openAttempts().size(), 2);
  EXPECT_EQ(
      source.openAttempts()[0].config,
      (PerfEventConfig{31, 0xa'0003'20ffULL, ~0ULL, 0xff0}));
  EXPECT_EQ(
      source.openAttempts()[1].config, (PerfEventConfig{31, 0x40201, 0, 0}));
}

TEST_F(LinuxImcTrafficSourceTest, permissionDenied) {
  addFreeRunningPmu(0, 31);
  addFreeRunningPmu(1, 32);
  for (const int error : {EACCES, EPERM}) {
    SCOPED_TRACE(error);
    syscalls_ = std::make_shared<FakePerfEventSyscalls>();
    syscalls_->failAllOpens(error);
    LinuxImcTrafficSource source(options());
    EXPECT_FALSE(source.available());
    EXPECT_EQ(
        source.unavailableReason(),
        fmt::format(
            "perf_event_open failed for 4 of 4 counters, first for "
            "uncore_imc_free_running_0/data_read on CPU 0: {}{}",
            error == EACCES ? "EACCES (Permission denied)"
                            : "EPERM (Operation not permitted)",
            kPermissionHint));
    // Every counter was tried and has its own error.
    ASSERT_EQ(source.openAttempts().size(), 4);
    for (const auto& attempt : source.openAttempts()) {
      EXPECT_EQ(attempt.error, error);
      EXPECT_EQ(
          attempt.errorMessage,
          error == EACCES ? "Permission denied" : "Operation not permitted");
    }
    EXPECT_EQ(syscalls_->opens().size(), 4);
    EXPECT_EQ(source.numCounters(), 0);

    const auto sample = source.sample();
    EXPECT_FALSE(sample.bytesValid);
    EXPECT_FALSE(sample.timeValid);
    EXPECT_EQ(syscalls_->numReads(), 0);
  }
}

// One open fails, at each position in turn: every counter is still tried,
// those that opened are closed exactly once and the source is unavailable.
TEST_F(LinuxImcTrafficSourceTest, partialOpen) {
  addFreeRunningPmu(0, 31);
  addFreeRunningPmu(1, 32);
  struct {
    int error;
    std::string text;
  } errors[] = {
      {EINVAL, "EINVAL (Invalid argument)"},
      {ENOENT, "ENOENT (No such file or directory)"},
      {ENODEV, "ENODEV (No such device)"},
      {EMFILE, "EMFILE (Too many open files)"},
      {EACCES, std::string("EACCES (Permission denied)") + kPermissionHint},
  };
  for (const auto& error : errors) {
    for (auto failed = 0; failed < 4; ++failed) {
      SCOPED_TRACE(fmt::format("{} at open {}", error.text, failed));
      syscalls_ = std::make_shared<FakePerfEventSyscalls>();
      syscalls_->failOpen(failed, error.error);
      std::vector<int> expectedClosed;
      {
        LinuxImcTrafficSource source(options());
        EXPECT_FALSE(source.available());
        EXPECT_EQ(
            source.unavailableReason(),
            fmt::format(
                "perf_event_open failed for 1 of 4 counters, first for "
                "uncore_imc_free_running_{}/{} on CPU 0: {}",
                failed / 2,
                failed % 2 == 0 ? "data_read" : "data_write",
                error.text));
        ASSERT_EQ(source.openAttempts().size(), 4);
        for (auto i = 0; i < 4; ++i) {
          EXPECT_EQ(
              source.openAttempts()[i].error, i == failed ? error.error : 0);
          if (i != failed) {
            expectedClosed.push_back(FakePerfEventSyscalls::kFirstFd + i);
          }
        }

        EXPECT_EQ(syscalls_->opens().size(), 4);
        EXPECT_THAT(syscalls_->openFds(), testing::IsEmpty());
        EXPECT_THAT(
            syscalls_->closedFds(),
            testing::UnorderedElementsAreArray(expectedClosed));
        EXPECT_EQ(source.numCounters(), 0);
        EXPECT_FALSE(source.sample().bytesValid);
        EXPECT_EQ(syscalls_->numReads(), 0);
      }
      // Nothing is closed again when the source is destroyed.
      EXPECT_THAT(
          syscalls_->closedFds(),
          testing::UnorderedElementsAreArray(expectedClosed));
    }
  }

  // Two opens fail.
  syscalls_ = std::make_shared<FakePerfEventSyscalls>();
  syscalls_->failOpen(1, EBUSY);
  syscalls_->failOpen(3, EINVAL);
  LinuxImcTrafficSource source(options());
  EXPECT_EQ(
      source.unavailableReason(),
      "perf_event_open failed for 2 of 4 counters, first for "
      "uncore_imc_free_running_0/data_write on CPU 0: EBUSY (Device or "
      "resource busy)");
  EXPECT_THAT(syscalls_->openFds(), testing::IsEmpty());
  EXPECT_THAT(syscalls_->closedFds(), testing::UnorderedElementsAre(100, 102));
}

TEST_F(LinuxImcTrafficSourceTest, failedRead) {
  addFreeRunningPmu(0, 31);
  addFreeRunningPmu(1, 32);
  LinuxImcTrafficSource source(options());
  ASSERT_TRUE(source.available()) << source.unavailableReason();
  for (auto i = 0; i < 4; ++i) {
    syscalls_->setCount(i, 1'000);
  }
  EXPECT_TRUE(source.sample().bytesValid);

  {
    // The read of one counter fails. The bytes read from the others are not
    // reported as the total.
    syscalls_->failNextRead(2, -EIO);
    const auto sample = source.sample();
    EXPECT_FALSE(sample.bytesValid);
    EXPECT_TRUE(sample.timeValid);
    EXPECT_EQ(sample.readBytes, 0);
    EXPECT_EQ(sample.writeBytes, 0);
    EXPECT_EQ(source.numFailedSamples(), 1);
    EXPECT_EQ(source.lastReadError(), EIO);
  }
  {
    // A short read.
    syscalls_->failNextRead(3, 4);
    const auto sample = source.sample();
    EXPECT_FALSE(sample.bytesValid);
    EXPECT_TRUE(sample.timeValid);
    EXPECT_EQ(source.numFailedSamples(), 2);
    EXPECT_EQ(source.lastReadError(), EIO);
  }
  {
    // End of file, which is what a pinned counter the kernel could not
    // schedule reads.
    syscalls_->failNextRead(0, 0);
    const auto sample = source.sample();
    EXPECT_FALSE(sample.bytesValid);
    EXPECT_TRUE(sample.timeValid);
    EXPECT_EQ(sample.readBytes, 0);
    EXPECT_EQ(sample.writeBytes, 0);
    EXPECT_EQ(source.numFailedSamples(), 3);
    EXPECT_EQ(source.lastReadError(), EIO);
  }
  {
    syscalls_->failNextRead(1, -EBADF);
    EXPECT_FALSE(source.sample().bytesValid);
    EXPECT_EQ(source.lastReadError(), EBADF);
  }
  {
    // The next sample reads all counters again.
    const auto sample = source.sample();
    EXPECT_TRUE(sample.bytesValid);
    EXPECT_EQ(sample.readBytes, 2'000 * 64);
    EXPECT_EQ(sample.writeBytes, 2'000 * 64);
    EXPECT_EQ(source.numFailedSamples(), 4);
  }
}

// Both command schedulers of each channel, each event on its own descriptor:
// the legacy events plus the same encodings with event 0x06.
TEST_F(LinuxImcTrafficSourceTest, secondScheduler) {
  using Layout = LinuxImcTrafficSource::Layout;
  for (auto i = 0; i < 4; ++i) {
    addChannelPmu(i, 80 + i);
  }
  addServerTopology();
  addCpuinfo(173);

  LinuxImcTrafficSource source(schedulerOptions(Layout::kSingle));
  ASSERT_TRUE(source.available()) << source.unavailableReason();
  const auto& attempts = source.openAttempts();
  ASSERT_EQ(attempts.size(), 16);
  const std::string events[] = {
      "cas_count_read",
      "cas_count_write",
      "cas_count_read_sch1_raw",
      "cas_count_write_sch1_raw",
  };
  const uint64_t configs[] = {0xcf05, 0xf005, 0xcf06, 0xf006};
  for (auto i = 0; i < 16; ++i) {
    SCOPED_TRACE(i);
    const auto& attempt = attempts[i];
    EXPECT_EQ(attempt.pmu, fmt::format("uncore_imc_{}", i / 4));
    EXPECT_EQ(attempt.cpu, 0);
    EXPECT_EQ(attempt.event, events[i % 4]);
    EXPECT_EQ(attempt.scheduler, i % 4 / 2);
    EXPECT_EQ(attempt.isRaw, i % 4 >= 2);
    EXPECT_EQ(attempt.isWrite, i % 2 == 1);
    EXPECT_EQ(attempt.group, -1);
    EXPECT_EQ(attempt.bytesPerCount, 64);
    PerfEventConfig expected{80u + i / 4, configs[i % 4], 0, 0};
    expected.readFormat =
        PerfReadFormat::kTotalTimeEnabled | PerfReadFormat::kTotalTimeRunning;
    EXPECT_EQ(attempt.config, expected);
    EXPECT_EQ(syscalls_->opens()[i].groupFd, -1);
    syscalls_->setCount(i, 100 * (i + 1));
  }
  EXPECT_THAT(syscalls_->enabledGroups(), testing::IsEmpty());
  // The check read after opening.
  EXPECT_EQ(syscalls_->numReads(), 16);

  ASSERT_EQ(source.numCounters(), 16);
  uint64_t counts[16];
  const auto sample = source.sampleCounters(counts);
  EXPECT_EQ(syscalls_->numReads(), 32);
  EXPECT_TRUE(sample.bytesValid);
  uint64_t readCounts{0};
  uint64_t writeCounts{0};
  for (auto i = 0; i < 16; ++i) {
    EXPECT_EQ(counts[i], 100 * (i + 1)) << i;
    (i % 2 == 0 ? readCounts : writeCounts) += counts[i];
  }
  EXPECT_EQ(sample.readBytes, readCounts * 64);
  EXPECT_EQ(sample.writeBytes, writeCounts * 64);
  EXPECT_EQ(source.numFailedSamples(), 0);
}

// Granite Rapids declares the umask as two bit ranges. The encodings of both
// schedulers are the same as with one.
TEST_F(LinuxImcTrafficSourceTest, wideUmask) {
  using Layout = LinuxImcTrafficSource::Layout;
  for (auto i = 0; i < 2; ++i) {
    addChannelPmu(i, 80 + i);
    writePmu(
        fmt::format("uncore_imc_{}", i), "format/umask", "config:8-15,32-55");
  }
  addServerTopology();
  addCpuinfo(173);

  for (const auto layout : {Layout::kSingle, Layout::kGroupPerPmu}) {
    SCOPED_TRACE(layout == Layout::kSingle ? "single" : "group");
    LinuxImcTrafficSource source(schedulerOptions(layout));
    ASSERT_TRUE(source.available()) << source.unavailableReason();
    std::vector<uint64_t> configs;
    for (const auto& attempt : source.openAttempts()) {
      configs.push_back(attempt.config.config);
    }
    EXPECT_THAT(
        configs,
        testing::ElementsAre(
            0xcf05, 0xf005, 0xcf06, 0xf006, 0xcf05, 0xf005, 0xcf06, 0xf006));

    // One enabled time per read, which advances with every sample.
    const auto enabled = source.readEnabledNanos();
    EXPECT_THAT(enabled, testing::SizeIs(layout == Layout::kSingle ? 8 : 2));
    EXPECT_THAT(enabled, testing::Each(testing::Gt(0)));
    ASSERT_TRUE(source.sample().bytesValid);
    const auto later = source.readEnabledNanos();
    ASSERT_EQ(later.size(), enabled.size());
    for (size_t i = 0; i < enabled.size(); ++i) {
      EXPECT_GT(later[i], enabled[i]) << i;
    }
  }
  {
    // Without the options no time is read.
    auto plain = options();
    plain.packageId = 0;
    LinuxImcTrafficSource source(plain);
    ASSERT_TRUE(source.available()) << source.unavailableReason();
    EXPECT_THAT(source.readEnabledNanos(), testing::IsEmpty());
  }
}

// One group per PMU, read with one system call each.
TEST_F(LinuxImcTrafficSourceTest, groups) {
  using Layout = LinuxImcTrafficSource::Layout;
  for (auto i = 0; i < 4; ++i) {
    addChannelPmu(i, 80 + i);
  }
  addServerTopology();
  addCpuinfo(173);
  const auto firstFd = FakePerfEventSyscalls::kFirstFd;

  {
    LinuxImcTrafficSource source(schedulerOptions(Layout::kGroupPerPmu));
    ASSERT_TRUE(source.available()) << source.unavailableReason();
    const auto& attempts = source.openAttempts();
    ASSERT_EQ(attempts.size(), 16);
    for (auto i = 0; i < 16; ++i) {
      SCOPED_TRACE(i);
      const auto& attempt = attempts[i];
      const bool leader = i % 4 == 0;
      EXPECT_EQ(attempt.group, i / 4);
      EXPECT_EQ(attempt.isLeader, leader);
      EXPECT_EQ(attempt.eventId, FakePerfEventSyscalls::kFirstId + firstFd + i);
      // Only the leader is pinned, and it starts disabled.
      EXPECT_EQ(attempt.config.pinned, leader);
      EXPECT_EQ(attempt.config.disabled, leader);
      EXPECT_EQ(
          attempt.config.readFormat,
          leader ? PerfReadFormat::kGroup | PerfReadFormat::kId |
                  PerfReadFormat::kTotalTimeEnabled |
                  PerfReadFormat::kTotalTimeRunning
                 : PerfReadFormat::kId);
      EXPECT_EQ(
          syscalls_->opens()[i].groupFd, leader ? -1 : firstFd + i / 4 * 4);
      syscalls_->setCount(i, 7 * (i + 1));
    }
    // Each group was enabled as a whole, after its siblings were added.
    EXPECT_THAT(
        syscalls_->enabledGroups(),
        testing::ElementsAre(firstFd, firstFd + 4, firstFd + 8, firstFd + 12));
    // The check read: one read per group.
    EXPECT_EQ(syscalls_->numReads(), 4);

    uint64_t counts[16];
    auto sample = source.sampleCounters(counts);
    EXPECT_EQ(syscalls_->numReads(), 8);
    ASSERT_TRUE(sample.bytesValid);
    for (auto i = 0; i < 16; ++i) {
      EXPECT_EQ(counts[i], 7 * (i + 1)) << i;
    }
    // Counters 0, 2, .., 14 count reads.
    EXPECT_EQ(sample.readBytes, 7 * 64 * 64);
    EXPECT_EQ(sample.writeBytes, 7 * 72 * 64);

    // Each kind of bad read invalidates the whole sample, and the next
    // sample is valid again.
    {
      // The event shared its counter.
      syscalls_->setRunningLag(4, 1);
      EXPECT_FALSE(source.sample().bytesValid);
      EXPECT_EQ(source.lastReadError(), EBUSY);
      syscalls_->setRunningLag(4, 0);
      EXPECT_TRUE(source.sample().bytesValid);
    }
    {
      // The event did not count since the previous read.
      syscalls_->freezeTime(8, true);
      EXPECT_FALSE(source.sample().bytesValid);
      EXPECT_EQ(source.lastReadError(), ESTALE);
      syscalls_->freezeTime(8, false);
      EXPECT_TRUE(source.sample().bytesValid);
    }
    {
      // End of file: the kernel could not schedule the pinned group.
      syscalls_->failNextRead(12, 0);
      EXPECT_FALSE(source.sample().bytesValid);
      EXPECT_EQ(source.lastReadError(), ENODATA);
      EXPECT_TRUE(source.sample().bytesValid);
    }
    {
      // The group reports another event than the one opened.
      syscalls_->setReportedId(5, 1);
      EXPECT_FALSE(source.sample().bytesValid);
      EXPECT_EQ(source.lastReadError(), EIO);
      syscalls_->setReportedId(
          5, FakePerfEventSyscalls::kFirstId + firstFd + 5);
      EXPECT_TRUE(source.sample().bytesValid);
    }
    EXPECT_EQ(source.numFailedSamples(), 4);
  }
  EXPECT_THAT(syscalls_->openFds(), testing::IsEmpty());
}

// Groups of the legacy events alone: two events per PMU.
TEST_F(LinuxImcTrafficSourceTest, groupsOfTwo) {
  for (auto i = 0; i < 4; ++i) {
    addChannelPmu(i, 80 + i);
  }
  addServerTopology();
  auto groupOptions = options();
  groupOptions.packageId = 0;
  groupOptions.layout = LinuxImcTrafficSource::Layout::kGroupPerPmu;

  LinuxImcTrafficSource source(groupOptions);
  ASSERT_TRUE(source.available()) << source.unavailableReason();
  ASSERT_EQ(source.openAttempts().size(), 8);
  for (auto i = 0; i < 8; ++i) {
    EXPECT_EQ(source.openAttempts()[i].group, i / 2) << i;
    EXPECT_EQ(source.openAttempts()[i].isLeader, i % 2 == 0) << i;
    EXPECT_EQ(source.openAttempts()[i].scheduler, 0) << i;
  }
  EXPECT_EQ(syscalls_->enabledGroups().size(), 4);
  EXPECT_EQ(syscalls_->numReads(), 4);
  EXPECT_TRUE(source.sample().bytesValid);
  EXPECT_EQ(syscalls_->numReads(), 8);
}

// A kernel that names the events of each scheduler needs no raw encoding and
// no check of the processor.
TEST_F(LinuxImcTrafficSourceTest, schedulerEvents) {
  using Layout = LinuxImcTrafficSource::Layout;
  for (auto i = 0; i < 2; ++i) {
    addChannelPmu(i, 80 + i);
    useSchedulerEvents(i);
  }
  addServerTopology();
  addCpuinfo(143);

  {
    LinuxImcTrafficSource source(schedulerOptions(Layout::kGroupPerPmu));
    ASSERT_TRUE(source.available()) << source.unavailableReason();
    const auto& attempts = source.openAttempts();
    ASSERT_EQ(attempts.size(), 8);
    const std::string events[] = {
        "cas_count_read_sch0",
        "cas_count_write_sch0",
        "cas_count_read_sch1",
        "cas_count_write_sch1",
    };
    const uint64_t configs[] = {0xcf05, 0xf005, 0xcf06, 0xf006};
    for (auto i = 0; i < 8; ++i) {
      SCOPED_TRACE(i);
      EXPECT_EQ(attempts[i].event, events[i % 4]);
      EXPECT_EQ(attempts[i].config.config, configs[i % 4]);
      EXPECT_EQ(attempts[i].scheduler, i % 4 / 2);
      EXPECT_FALSE(attempts[i].isRaw);
    }
  }
  {
    // Without the option such a kernel has no event the source knows.
    LinuxImcTrafficSource source(options());
    EXPECT_FALSE(source.available());
  }
}

// The raw event of the second scheduler is built only on Granite Rapids and
// only from the one known encoding of the legacy events.
TEST_F(LinuxImcTrafficSourceTest, rawSecondSchedulerRefused) {
  using Layout = LinuxImcTrafficSource::Layout;
  for (auto i = 0; i < 2; ++i) {
    addChannelPmu(i, 80 + i);
  }
  addServerTopology();
  const auto verify = [&](const std::string& reason) {
    LinuxImcTrafficSource source(schedulerOptions(Layout::kSingle));
    EXPECT_FALSE(source.available());
    EXPECT_EQ(source.unavailableReason(), reason);
    EXPECT_THAT(syscalls_->opens(), testing::IsEmpty());
  };
  const auto cpuinfoPath = root_->getPath() + "/cpuinfo";
  const std::string modelReason =
      "The raw event of the second scheduler exists only on Granite Rapids "
      "(family 6, model 173), and the kernel has no cas_count_*_sch1 event: ";
  {
    // No cpuinfo.
    verify(modelReason + "family -1, model -1: " + cpuinfoPath);
  }
  {
    // Sapphire Rapids has the same legacy events and no second scheduler.
    addCpuinfo(143);
    verify(modelReason + "family 6, model 143: " + cpuinfoPath);
  }
  {
    addCpuinfo(173);
    writePmu("uncore_imc_0", "events/cas_count_write", "event=0x05,umask=0xf1");
    verify(
        fmt::format(
            "The raw event of the second scheduler is derived from the legacy "
            "event, which must be exactly 'event=0x05,umask=0xf0': "
            "'event=0x05,umask=0xf1': {}/uncore_imc_0/events/cas_count_write",
            devicesPath()));
  }
  {
    // An extra term.
    writePmu("uncore_imc_0", "events/cas_count_write", "event=0x05,umask=0xf0");
    writePmu(
        "uncore_imc_0", "events/cas_count_read", "event=0x05,umask=0xcf,edge");
    verify(
        fmt::format(
            "The raw event of the second scheduler is derived from the legacy "
            "event, which must be exactly 'event=0x05,umask=0xcf': "
            "'event=0x05,umask=0xcf,edge': "
            "{}/uncore_imc_0/events/cas_count_read",
            devicesPath()));
  }
  {
    // The option is about the server events only.
    std::filesystem::remove_all(devicesPath());
    std::filesystem::create_directories(devicesPath());
    addFreeRunningPmu(0, 31);
    verify(
        fmt::format(
            "No memory controller PMU with command scheduler events found: no "
            "uncore_imc PMU with cas_count_read and cas_count_write events or "
            "with cas_count_read_sch0, cas_count_write_sch0, "
            "cas_count_read_sch1 and cas_count_write_sch1 events: {}",
            devicesPath()));
  }
}

// Opening a group fails as a whole.
TEST_F(LinuxImcTrafficSourceTest, groupOpenFailures) {
  using Layout = LinuxImcTrafficSource::Layout;
  for (auto i = 0; i < 2; ++i) {
    addChannelPmu(i, 80 + i);
  }
  addServerTopology();
  addCpuinfo(173);
  const auto verify = [&](const std::string& reason, size_t numOpens) {
    LinuxImcTrafficSource source(schedulerOptions(Layout::kGroupPerPmu));
    EXPECT_FALSE(source.available());
    EXPECT_EQ(source.unavailableReason(), reason);
    EXPECT_EQ(syscalls_->opens().size(), numOpens);
    EXPECT_THAT(syscalls_->openFds(), testing::IsEmpty());
    EXPECT_EQ(source.numCounters(), 0);
    EXPECT_FALSE(source.sample().bytesValid);
    syscalls_ = std::make_shared<FakePerfEventSyscalls>();
  };
  {
    // The box has no counter for the fourth event of a group.
    syscalls_->failOpen(3, EINVAL);
    verify(
        "perf_event_open failed for 1 of 8 counters, first for "
        "uncore_imc_0/cas_count_write_sch1_raw on CPU 0: EINVAL (Invalid "
        "argument)",
        8);
  }
  {
    // Without a leader the siblings are not opened.
    syscalls_->failOpen(0, EBUSY);
    verify(
        "perf_event_open failed for 4 of 8 counters, first for "
        "uncore_imc_0/cas_count_read on CPU 0: EBUSY (Device or resource "
        "busy)",
        5);
  }
  {
    syscalls_->failEnable(EPERM);
    verify(
        "Cannot enable a group of counters: EPERM (Operation not permitted)",
        8);
  }
  {
    // The first read shows a group that shares its counters.
    syscalls_->setRunningLag(4, 10);
    verify(
        "The check read after opening the counters failed: EBUSY: the running "
        "time of an event differs from its enabled time, so it shares its "
        "counter with other events",
        8);
  }
  {
    syscalls_->failNextRead(0, 0);
    verify(
        "The check read after opening the counters failed: ENODATA: end of "
        "file, a pinned event or group the kernel could not put on the PMU's "
        "counters",
        8);
  }
}

// Opens the counters of this host and prints what it gets. Skipped unless
// --memory_traffic_smoke is passed, so that a default run never takes pinned
// counters or depends on the host. Passes whether or not the counters are
// available: they are not in a virtual machine, on a processor without these
// PMUs or without the permission to count for every process.
TEST_F(LinuxImcTrafficSourceTest, liveProbe) {
  if (!FLAGS_memory_traffic_smoke) {
    GTEST_SKIP() << "Pass --memory_traffic_smoke to run.";
  }
  const auto package = LivePackage::label(FLAGS_memory_traffic_package_id);
  LinuxImcTrafficSource source(
      LivePackage::options(FLAGS_memory_traffic_package_id));
  std::cout << "IMC_PROBE package=" << package
            << " available=" << source.available() << std::endl;
  if (!source.available()) {
    std::cout << "IMC_PROBE package=" << package
              << " unavailable: " << source.unavailableReason() << std::endl;
  }
  for (const auto& attempt : source.openAttempts()) {
    std::cout << fmt::format(
                     "IMC_PROBE package={} open pmu={} event={} type={} "
                     "config={:#x} pinned={} cpu={} bytes_per_count={} "
                     "errno={} message={}",
                     package,
                     attempt.pmu,
                     attempt.event,
                     attempt.config.type,
                     attempt.config.config,
                     attempt.config.pinned,
                     attempt.cpu,
                     attempt.bytesPerCount,
                     attempt.error,
                     attempt.error == 0 ? "ok" : attempt.errorMessage)
              << std::endl;
  }

  if (!source.available()) {
    EXPECT_NE(source.unavailableReason(), "");
    EXPECT_EQ(source.numCounters(), 0);
    const auto sample = source.sample();
    EXPECT_FALSE(sample.bytesValid);
    EXPECT_FALSE(sample.timeValid);
    return;
  }

  EXPECT_EQ(source.numCounters(), source.openAttempts().size());
  const auto first = source.sample();
  const auto second = source.sample();
  std::cout << fmt::format(
                   "IMC_PROBE package={} sample read_bytes={} write_bytes={} "
                   "valid={} delta_read_bytes={} delta_write_bytes={} "
                   "delta_nanos={}",
                   package,
                   first.readBytes,
                   first.writeBytes,
                   first.bytesValid && second.bytesValid,
                   second.readBytes - first.readBytes,
                   second.writeBytes - first.writeBytes,
                   second.monotonicNanos - first.monotonicNanos)
            << std::endl;
  EXPECT_TRUE(first.bytesValid);
  EXPECT_TRUE(second.bytesValid);
  EXPECT_GE(second.readBytes, first.readBytes);
  EXPECT_GE(second.writeBytes, first.writeBytes);
  EXPECT_GE(second.monotonicNanos, first.monotonicNanos);
}

TEST_F(LinuxImcTrafficSourceTest, asyncInFlightStop) {
  write("cpuinfo", "cpu family : 6\nmodel : 173");
  write("devices/system/cpu/cpu0/topology/physical_package_id", "0");
  for (int i = 0; i < 16; ++i) {
    const auto name = GnrGroups::name(i);
    writePmu(name, "type", std::to_string(20 + i));
    writePmu(name, "cpumask", "0,64");
    writePmu(name, "format/event", "config:0-7");
    writePmu(name, "format/umask", "config:8-15,32-55");
  }
  if (!pilot::topology(4))
    GTEST_SKIP() << "Requires CPU 2 and CPU 4";
  GnrGroups g(
      syscalls_,
      root_->getPath(),
      root_->getPath() + "/cpuinfo",
      GnrGroups::Scope::Screen);
  ASSERT_TRUE(g.error.empty());
  pilot::Collector c(g, 4, 0, 2);
  syscalls_->pauseUntilStop = &c.stop;
  c.prepare();
  c.go = true;
  pilot::awaitReady([&] { return syscalls_->entered.load(); });
  c.finish();
  EXPECT_EQ(c.size, 1);
  EXPECT_EQ(syscalls_->numReads(), 8);
  EXPECT_LE(c.stopRequest, c.history[0].published);
  EXPECT_LE(c.history[0].published, c.handoff);
}

TEST_F(LinuxImcTrafficSourceTest, asyncGnrGroups) {
  write("cpuinfo", "cpu family : 6\nmodel : 173");
  write("devices/system/cpu/cpu0/topology/physical_package_id", "0");
  for (int i = 0; i < 16; ++i) {
    const auto name = GnrGroups::name(i);
    writePmu(name, "type", std::to_string(20 + i));
    writePmu(name, "cpumask", "0,64");
    writePmu(name, "format/event", "config:0-7");
    writePmu(name, "format/umask", "config:8-15,32-55");
  }
  GnrGroups g(
      syscalls_,
      root_->getPath(),
      root_->getPath() + "/cpuinfo",
      GnrGroups::Scope::Fresh);
  ASSERT_TRUE(g.error.empty()) << g.error;
  ASSERT_EQ(syscalls_->opens().size(), 16);
  const auto first = g.read(1);
  syscalls_->failNextRead(0, 8);
  const auto failed = g.read(1);
  auto record = familyWindow(1, first, failed, g.width(8) == 2);
  EXPECT_FALSE(record["valid"].asBool());
  EXPECT_FALSE(record.count("partial_count"));
  EXPECT_EQ(record["boxes"][0]["counts"].size(), 2);
  for (int i = 0; i < 8; ++i) {
    EXPECT_EQ(g.acquire(i).error, 0);
    syscalls_->failNextRead(2 * i, 8);
    EXPECT_NE(g.acquire(i).error, 0);
    syscalls_->setReportedId(2 * i + 1, 0);
    EXPECT_NE(g.acquire(i).error, 0);
  }
}

TEST_F(LinuxImcTrafficSourceTest, pairedGnrGroups) {
  write("cpuinfo", "cpu family : 6\nmodel : 173");
  write("devices/system/cpu/cpu0/topology/physical_package_id", "0");
  for (int i = 0; i < 16; ++i) {
    const auto name = GnrGroups::name(i);
    writePmu(name, "type", std::to_string(20 + i));
    writePmu(name, "cpumask", "0,64");
    writePmu(name, "format/event", "config:0-7");
    writePmu(name, "format/umask", "config:8-15,32-55");
  }
  auto open = [&]() {
    return GnrGroups(
        syscalls_, root_->getPath(), root_->getPath() + "/cpuinfo");
  };
  {
    auto groups = open();
    ASSERT_TRUE(groups.error.empty()) << groups.error;
    ASSERT_EQ(syscalls_->opens().size(), 64);
    EXPECT_EQ(syscalls_->enabledGroups().size(), 16);
    const uint64_t configs[] = {
        0xcf05,
        0xcf06,
        0xf005,
        0xf006,
        0x100000424,
        0x100001025,
        0x100000125,
        0x100000225};
    for (int i = 0; i < 64; ++i) {
      const auto& event = syscalls_->opens()[i];
      EXPECT_EQ(event.cpu, 0);
      EXPECT_EQ(event.config.type, 20 + i / 4);
      EXPECT_EQ(event.config.config, configs[(i / 32) * 4 + i % 4]);
      EXPECT_EQ(event.config.pinned, i % 4 == 0);
      EXPECT_EQ(event.config.disabled, i % 4 == 0);
      EXPECT_EQ(event.config.readFormat, 15);
      syscalls_->setCount(i, i + 1);
    }
    auto a = groups.read(1);
    auto b = groups.read(1);
    EXPECT_TRUE(b.validSince(a));
    EXPECT_EQ(b.sample.readBytes, (33 + 61) * 4 * 64);
    EXPECT_EQ(b.sample.writeBytes, (34 + 62) * 4 * 64);
    syscalls_->setCount(35, 0);
    EXPECT_FALSE(groups.read(1).validSince(b));
    syscalls_->freezeTime(0, true);
    EXPECT_FALSE(groups.read(0).validSince(groups.read(0)));
    syscalls_->failNextRead(32, 8);
    EXPECT_FALSE(groups.read(1).sample.bytesValid);
    syscalls_->setRunningLag(32, 1);
    EXPECT_FALSE(groups.read(1).sample.bytesValid);
    syscalls_->setReportedId(5, 4);
    EXPECT_FALSE(groups.read(0).sample.bytesValid);
  }
  EXPECT_TRUE(syscalls_->openFds().empty());
  syscalls_->failOpen(64 + 32, EINVAL);
  EXPECT_NE(open().error.find("read_format=15"), std::string::npos);
  EXPECT_TRUE(syscalls_->openFds().empty());
  EXPECT_EQ(syscalls_->opens().size(), 97);
  writePmu(GnrGroups::name(15), "format/umask", "config:8-15");
  EXPECT_NE(open().error.find("umask"), std::string::npos);
  write("cpuinfo", "cpu family : 6\nmodel : 172");
  EXPECT_NE(open().error.find("173"), std::string::npos);
}

} // namespace
} // namespace facebook::velox::memtraffic::test
