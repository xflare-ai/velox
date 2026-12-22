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

#include <sys/types.h>

#include <atomic>
#include <cerrno>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "velox/experimental/memtraffic/MemoryTrafficSource.h"

namespace facebook::velox::memtraffic {

/// The event of a PMU to count, as perf_event_open takes it.
struct PerfEventConfig {
  /// Type of the PMU, from its 'type' file in sysfs.
  uint32_t type{0};
  /// perf_event_attr::config.
  uint64_t config{0};
  /// perf_event_attr::config1.
  uint64_t config1{0};
  /// perf_event_attr::config2.
  uint64_t config2{0};
  /// perf_event_attr::pinned: the event stays on its counter or fails,
  /// instead of sharing the counter in turns with other events.
  bool pinned{true};
  /// perf_event_attr::read_format, a mask of PerfReadFormat values. Zero
  /// makes a read return the count alone.
  uint64_t readFormat{0};
  /// perf_event_attr::disabled: the event does not count until it is enabled,
  /// as the leader of a group is while its siblings are added.
  bool disabled{false};

  bool operator==(const PerfEventConfig& other) const = default;
};

/// The bits of perf_event_attr::read_format, as in linux/perf_event.h.
struct PerfReadFormat {
  /// The read also returns the time the event was enabled.
  static constexpr uint64_t kTotalTimeEnabled{1};
  /// The read also returns the time the event was on a counter. Less than the
  /// enabled time if the event shared its counter with others.
  static constexpr uint64_t kTotalTimeRunning{2};
  /// The read also returns the id of each event.
  static constexpr uint64_t kId{4};
  /// A read of the leader returns every event of its group.
  static constexpr uint64_t kGroup{8};
};

/// The system calls LinuxImcTrafficSource makes, so that tests can replace
/// them. The methods return a negated errno on failure, never set errno and
/// must be thread-safe.
class PerfEventSyscalls {
 public:
  virtual ~PerfEventSyscalls() = default;

  /// Opens a counter of 'event' on 'cpu' that counts for every process.
  /// Returns the file descriptor.
  virtual int open(const PerfEventConfig& event, int32_t cpu) noexcept = 0;

  /// Reads up to 'size' bytes of the counter into 'buffer'. Returns the number
  /// of bytes read, which is 8 for a complete value.
  virtual ssize_t read(int fd, void* buffer, size_t size) noexcept = 0;

  /// Closes a file descriptor open() returned.
  virtual void close(int fd) noexcept = 0;

  /// Like open(), as a sibling of the group whose leader is 'groupFd' if that
  /// is not negative.
  virtual int
  openInGroup(const PerfEventConfig& event, int32_t cpu, int groupFd) noexcept {
    return groupFd < 0 ? open(event, cpu) : -ENOSYS;
  }

  /// Enables the group of the leader 'leaderFd', which was opened disabled.
  /// Returns zero or a negated errno.
  virtual int enableGroup(int /* leaderFd */) noexcept {
    return -ENOSYS;
  }

  /// Returns the id the kernel gave the event, which a group read reports
  /// next to its count, or zero if it cannot be read.
  virtual uint64_t eventId(int /* fd */) noexcept {
    return 0;
  }

  /// Returns the calls into the kernel. Outside of Linux, open() fails with
  /// ENOSYS.
  static std::shared_ptr<PerfEventSyscalls> system();
};

/// Reads the bytes the integrated memory controllers (IMC) of Intel
/// processors moved to and from DRAM, from the uncore PMUs the Linux kernel
/// exposes through perf_event_open.
///
/// Two families of PMUs carry these counters. Client processors have
/// 'uncore_imc_free_running_<n>' with the events 'data_read' and
/// 'data_write'. Server processors have one 'uncore_imc_<n>' per memory
/// channel with 'cas_count_read' and 'cas_count_write'. The source uses the
/// free-running family if a PMU of it has both events and the other family
/// otherwise, never both, and sums the PMUs of the family.
///
/// Nothing about an event is assumed. Its encoding comes from
/// 'events/<name>' and the bit ranges in 'format/', and the bytes one count
/// stands for from 'events/<name>.scale' and 'events/<name>.unit', which must
/// give a whole number of bytes. A PMU is counted on every CPU its 'cpumask'
/// names, which is one per processor package.
///
/// The source is unavailable, with a reason, if no PMU has the events, as in
/// most virtual machines and on other processors, if anything in sysfs cannot
/// be parsed, or if any counter cannot be opened. Counting for every process
/// on a CPU needs kernel.perf_event_paranoid <= 0 or CAP_PERFMON. Every
/// counter is tried so that openAttempts() shows the error of each, and if
/// one fails those that opened are closed again.
///
/// The counters are opened pinned, so that the kernel never rotates them out
/// in favor of another user of the PMU, which would make them read low. A
/// pinned counter the kernel cannot schedule reads end of file instead.
///
/// sample() makes one read system call per counter. A failed or short read,
/// including that end of file, invalidates the sample's bytes; the next
/// sample tries again.
///
/// Two options change what is opened. Neither is on by default.
///
/// 'includeSecondScheduler': on Granite Rapids each memory channel has two
/// command schedulers and 'cas_count_read' and 'cas_count_write' count the
/// first only. The option adds the events of the second: the kernel's
/// 'cas_count_{read,write}_sch{0,1}' where they exist, otherwise the legacy
/// events plus the same encoding with event 0x06. That raw encoding is used
/// only on Granite Rapids (family 6, model 173) and only if the legacy events
/// are exactly event=0x05,umask=0xcf and event=0x05,umask=0xf0; anything else
/// makes the source unavailable.
///
/// 'layout' kGroupPerPmu opens the events of each PMU and CPU as one group
/// and reads the group with one system call: the leader pinned and disabled,
/// the siblings not pinned, then the group enabled as a whole.
///
/// With either option every read also returns the event's enabled and running
/// times and the ids of a group's events. A read whose running time differs
/// from its enabled time (the event shared its counter), an enabled time
/// that is zero or did not advance since the previous read (the event did not
/// count in between), a group with a different number of events or other ids,
/// and an end of file (a pinned event the kernel could not schedule) each
/// invalidate the whole sample. One
/// check read is made after opening; if it fails the source is unavailable.
class LinuxImcTrafficSource final : public MemoryTrafficSource {
 public:
  /// Where to look and what to count.
  /// How the events of one PMU on one CPU are opened and read.
  enum class Layout {
    /// One file descriptor and one read per event.
    kSingle,
    /// One group and one read per PMU and CPU.
    kGroupPerPmu,
  };

  struct Options {
    /// Root of sysfs.
    std::string sysfsRoot{"/sys"};
    /// System calls to use. PerfEventSyscalls::system() if null.
    std::shared_ptr<PerfEventSyscalls> syscalls;
    /// If set, counts only on the CPUs of this physical package, that is,
    /// only the memory controllers of one socket.
    std::optional<int32_t> packageId;
    /// If set, counts only on the packages that have a CPU of this NUMA node.
    /// A memory controller serves its whole package, so with more than one
    /// node per package this still counts the traffic of the sibling nodes,
    /// and a node without CPUs, such as CXL memory, selects no package and
    /// makes the source unavailable. Must not be set together with
    /// 'packageId'.
    std::optional<int32_t> numaNode;
    /// Also counts the second command scheduler of each memory channel. See
    /// the class comment.
    bool includeSecondScheduler{false};
    /// See the class comment.
    Layout layout{Layout::kSingle};
    /// File with the 'cpu family' and 'model' of the processor, which gate
    /// the raw event of the second scheduler.
    std::string cpuinfoPath{"/proc/cpuinfo"};
  };

  /// One counter the source tried to open.
  struct OpenAttempt {
    /// Name of the PMU, for example "uncore_imc_free_running_0".
    std::string pmu;
    /// Name of the event, for example "data_read".
    std::string event;
    /// What was passed to perf_event_open.
    PerfEventConfig config;
    /// CPU the counter was opened on.
    int32_t cpu{0};
    /// Bytes one count stands for.
    uint64_t bytesPerCount{0};
    /// True if the event counts writes.
    bool isWrite{false};
    /// Command scheduler the event counts, 0 or 1. Always 0 without
    /// 'includeSecondScheduler', when the events are whatever the kernel's
    /// legacy names count.
    int32_t scheduler{0};
    /// True if the encoding was built here and not read from an event of the
    /// PMU.
    bool isRaw{false};
    /// Index of the event's group, counted over the source, or -1 if it is
    /// read on its own.
    int32_t group{-1};
    /// True for the leader of a group.
    bool isLeader{false};
    /// Id the kernel gave the event, zero if not asked for or not opened.
    uint64_t eventId{0};
    /// Zero if the counter opened, otherwise the errno of perf_event_open.
    int error{0};
    /// Text of 'error', empty if zero.
    std::string errorMessage;
  };

  /// Discovers the PMUs and opens the counters.
  explicit LinuxImcTrafficSource(const Options& options);

  /// Uses the default Options.
  LinuxImcTrafficSource();

  ~LinuxImcTrafficSource() override;

  LinuxImcTrafficSource(const LinuxImcTrafficSource&) = delete;
  LinuxImcTrafficSource& operator=(const LinuxImcTrafficSource&) = delete;

  bool available() const noexcept override {
    return unavailableReason_.empty();
  }

  const std::string& unavailableReason() const noexcept override {
    return unavailableReason_;
  }

  MemoryTrafficSample sample() noexcept override;

  /// Returns the number of counters sample() reads, in the order of the open
  /// attempts: zero if unavailable, and zero if there are more than
  /// kMaxTrafficCounters, in which case sampleCounters() reports no counts.
  int32_t numCounters() const noexcept override;

  MemoryTrafficSample sampleCounters(uint64_t* counts) noexcept override;

  /// Returns every counter the source tried to open, in the order tried.
  /// Empty if discovery failed before any open.
  const std::vector<OpenAttempt>& openAttempts() const {
    return openAttempts_;
  }

  /// Returns the number of samples whose bytes were invalid because a read
  /// failed or was short.
  uint64_t numFailedSamples() const {
    return numFailedSamples_.load(std::memory_order_relaxed);
  }

  /// Returns the enabled time, in nanoseconds, that each read system call of
  /// the last sample returned, in the order of the reads: one per group with
  /// kGroupPerPmu, otherwise one per counter. Empty unless an option asked
  /// for the times. An event that shared no counter still stops counting
  /// while the PMU is stopped for another user; its enabled time then
  /// advances by less than the wall time between two samples.
  std::vector<uint64_t> readEnabledNanos() const;

  /// Returns the errno of the last failed read, or zero if none failed. EIO
  /// stands for a short read or a group with unexpected content, ENODATA for
  /// an end of file, EBUSY for a running time that differs from the enabled
  /// time and ESTALE for an enabled time that is zero or did not advance since
  /// the previous read.
  int lastReadError() const {
    return lastReadError_.load(std::memory_order_relaxed);
  }

 private:
  // An open counter.
  struct Counter {
    int fd;
    uint64_t bytesPerCount;
    bool isWrite;
    // Id a group read must report for this counter.
    uint64_t eventId;
  };

  // One read system call of a sample with enabled and running times.
  struct Read {
    int fd;
    // First counter of 'counters_' the read returns and how many.
    int32_t first;
    int32_t size;
    bool isGroup;
  };

  // Fills 'openAttempts_' from sysfs. Returns the reason discovery failed, or
  // an empty string.
  std::string discover(const Options& options);

  // Opens the counters of 'openAttempts_'. Returns the reason if any failed,
  // after closing the others, or an empty string.
  std::string open();

  void closeCounters() noexcept;

  const std::shared_ptr<PerfEventSyscalls> syscalls_;
  std::vector<OpenAttempt> openAttempts_;
  // True if an option changed the read format: reads go through 'reads_' and
  // are checked.
  const bool checkedReads_;
  std::vector<Counter> counters_;
  // Empty unless 'checkedReads_'.
  std::vector<Read> reads_;
  // Enabled time each read of 'reads_' returned last, zero before the first.
  std::unique_ptr<std::atomic_uint64_t[]> lastEnabledNanos_;
  std::string unavailableReason_;
  std::atomic_uint64_t numFailedSamples_{0};
  std::atomic_int lastReadError_{0};
};

} // namespace facebook::velox::memtraffic
