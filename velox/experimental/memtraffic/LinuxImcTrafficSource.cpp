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
#include <cmath>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <set>
#include <sstream>

#include <fmt/format.h>
#include <folly/String.h>

#include "velox/common/time/Timer.h"

#ifdef __linux__
#include <linux/perf_event.h>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace facebook::velox::memtraffic {
namespace {

#ifdef __linux__

class SystemPerfEventSyscalls final : public PerfEventSyscalls {
 public:
  int open(const PerfEventConfig& event, int32_t cpu) noexcept override {
    return openInGroup(event, cpu, -1);
  }

  int openInGroup(
      const PerfEventConfig& event,
      int32_t cpu,
      int groupFd) noexcept override {
    perf_event_attr attr{};
    attr.size = sizeof(attr);
    attr.type = event.type;
    attr.config = event.config;
    attr.config1 = event.config1;
    attr.config2 = event.config2;
    // An event that is not pinned can be rotated out when other users of the
    // PMU ask for more events than it has counters, and would then read low.
    // A pinned event that cannot be scheduled reads end of file, which
    // sample() reports as a failed read.
    attr.pinned = event.pinned ? 1 : 0;
    attr.read_format = event.readFormat;
    attr.disabled = event.disabled ? 1 : 0;
    // Pid -1 with a CPU counts for every process, which is the only mode an
    // uncore PMU has.
    const auto fd = ::syscall(
        SYS_perf_event_open, &attr, -1, cpu, groupFd, PERF_FLAG_FD_CLOEXEC);
    return fd < 0 ? -errno : static_cast<int>(fd);
  }

  ssize_t read(int fd, void* buffer, size_t size) noexcept override {
    const auto numBytes = ::read(fd, buffer, size);
    return numBytes < 0 ? -errno : numBytes;
  }

  void close(int fd) noexcept override {
    ::close(fd);
  }

  int enableGroup(int leaderFd) noexcept override {
    return ::ioctl(leaderFd, PERF_EVENT_IOC_ENABLE, PERF_IOC_FLAG_GROUP) == 0
        ? 0
        : -errno;
  }

  uint64_t eventId(int fd) noexcept override {
    uint64_t id{0};
    return ::ioctl(fd, PERF_EVENT_IOC_ID, &id) == 0 ? id : 0;
  }
};

static_assert(
    PerfReadFormat::kTotalTimeEnabled == PERF_FORMAT_TOTAL_TIME_ENABLED);
static_assert(
    PerfReadFormat::kTotalTimeRunning == PERF_FORMAT_TOTAL_TIME_RUNNING);
static_assert(PerfReadFormat::kId == PERF_FORMAT_ID);
static_assert(PerfReadFormat::kGroup == PERF_FORMAT_GROUP);

#else

class SystemPerfEventSyscalls final : public PerfEventSyscalls {
 public:
  int open(const PerfEventConfig& /* event */, int32_t /* cpu */) noexcept
      override {
    return -ENOSYS;
  }

  ssize_t read(int /* fd */, void* /* buffer */, size_t /* size */) noexcept
      override {
    return -ENOSYS;
  }

  void close(int /* fd */) noexcept override {}
};

#endif

// Events of one family of memory controller PMUs.
struct Family {
  // The PMUs are named 'prefix' or 'prefix'_<number>.
  std::string_view prefix;
  std::string_view readEvent;
  std::string_view writeEvent;
};

// In order of preference.
constexpr Family kFamilies[] = {
    {"uncore_imc_free_running", "data_read", "data_write"},
    {"uncore_imc", "cas_count_read", "cas_count_write"},
};

bool isDigits(std::string_view text) {
  return !text.empty() && std::all_of(text.begin(), text.end(), [](char c) {
    return c >= '0' && c <= '9';
  });
}

bool belongsTo(std::string_view pmu, const Family& family) {
  if (pmu == family.prefix) {
    return true;
  }
  return pmu.size() > family.prefix.size() + 1 &&
      pmu.starts_with(family.prefix) && pmu[family.prefix.size()] == '_' &&
      isDigits(pmu.substr(family.prefix.size() + 1));
}

// Returns the content of the file without surrounding whitespace, or nullopt
// if it cannot be read.
std::optional<std::string> readFile(const std::string& path) {
  std::ifstream file(path);
  if (!file) {
    return std::nullopt;
  }
  std::stringstream content;
  content << file.rdbuf();
  if (file.bad()) {
    return std::nullopt;
  }
  return std::string(folly::trimWhitespace(content.str()));
}

// Parses all of 'text' as an unsigned integer, decimal or with a 0x prefix.
bool parseUnsigned(const std::string& text, uint64_t& value) {
  if (text.empty() || text[0] == '-' || text[0] == '+') {
    return false;
  }
  errno = 0;
  char* end;
  value = std::strtoull(text.c_str(), &end, 0);
  return errno == 0 && end == text.c_str() + text.size();
}

std::vector<std::string> split(const std::string& text, char delimiter) {
  std::vector<std::string> parts;
  folly::split(delimiter, text, parts);
  for (auto& part : parts) {
    part = std::string(folly::trimWhitespace(part));
  }
  return parts;
}

// Parses a CPU list such as "0,56" or "0-3,8" into 'cpus'. Returns false if
// it is empty or malformed.
bool parseCpuList(const std::string& text, std::vector<int32_t>& cpus) {
  constexpr uint64_t kMaxCpu{1 << 20};
  cpus.clear();
  if (text.empty()) {
    return false;
  }
  for (const auto& part : split(text, ',')) {
    const auto bounds = split(part, '-');
    uint64_t first;
    uint64_t last;
    if (bounds.size() > 2 || !parseUnsigned(bounds[0], first) ||
        !parseUnsigned(bounds.back(), last) || first > last || last > kMaxCpu) {
      return false;
    }
    for (auto cpu = first; cpu <= last; ++cpu) {
      cpus.push_back(cpu);
    }
  }
  return true;
}

// Stores 'value' into the bits of 'event' that 'format' names, for example
// "config:0-7" or "config1:0-3,8-11", lowest bits of the value first. Returns
// false if the format is malformed or the value does not fit.
bool setField(
    const std::string& format,
    uint64_t value,
    PerfEventConfig& event) {
  const auto colon = format.find(':');
  if (colon == std::string::npos) {
    return false;
  }
  uint64_t* target;
  const auto name = format.substr(0, colon);
  if (name == "config") {
    target = &event.config;
  } else if (name == "config1") {
    target = &event.config1;
  } else if (name == "config2") {
    target = &event.config2;
  } else {
    return false;
  }
  for (const auto& range : split(format.substr(colon + 1), ',')) {
    const auto bounds = split(range, '-');
    uint64_t low;
    uint64_t high;
    if (bounds.size() > 2 || !parseUnsigned(bounds[0], low) ||
        !parseUnsigned(bounds.back(), high) || low > high || high > 63) {
      return false;
    }
    const auto width = high - low + 1;
    const auto mask = width == 64 ? ~0ULL : (1ULL << width) - 1;
    *target = (*target & ~(mask << low)) | ((value & mask) << low);
    value = width == 64 ? 0 : value >> width;
  }
  return value == 0;
}

// Encodes the event described by 'events/<event>' of the PMU in 'pmuPath',
// for example "event=0xff,umask=0x20", using the PMU's 'format' files.
// Returns the reason it cannot, or an empty string.
std::string encodeEvent(
    const std::string& pmuPath,
    std::string_view event,
    PerfEventConfig& config) {
  const auto eventPath = fmt::format("{}/events/{}", pmuPath, event);
  const auto description = readFile(eventPath);
  if (!description.has_value() || description->empty()) {
    return fmt::format("Cannot read event encoding: {}", eventPath);
  }
  for (const auto& term : split(*description, ',')) {
    const auto equals = term.find('=');
    const auto name = term.substr(0, equals);
    // A term without a value is a flag that is set.
    uint64_t value{1};
    if (name.empty() ||
        (equals != std::string::npos &&
         !parseUnsigned(term.substr(equals + 1), value))) {
      return fmt::format(
          "Cannot parse term '{}' of event encoding '{}': {}",
          term,
          *description,
          eventPath);
    }
    const auto formatPath = fmt::format("{}/format/{}", pmuPath, name);
    const auto format = readFile(formatPath);
    if (!format.has_value()) {
      return fmt::format(
          "Event encoding '{}' has term '{}' that the PMU has no format for: "
          "{}",
          *description,
          name,
          formatPath);
    }
    if (!setField(*format, value, config)) {
      return fmt::format(
          "Cannot place term '{}' of event encoding '{}' into format '{}': {}",
          term,
          *description,
          *format,
          formatPath);
    }
  }
  return "";
}

// Sets 'bytesPerCount' from 'events/<event>.scale' and 'events/<event>.unit'
// of the PMU in 'pmuPath'. Returns the reason it cannot, or an empty string.
std::string readBytesPerCount(
    const std::string& pmuPath,
    std::string_view event,
    uint64_t& bytesPerCount) {
  const auto scalePath = fmt::format("{}/events/{}.scale", pmuPath, event);
  const auto unitPath = fmt::format("{}/events/{}.unit", pmuPath, event);
  const auto scaleText = readFile(scalePath);
  if (!scaleText.has_value()) {
    return fmt::format("Cannot read event scale: {}", scalePath);
  }
  const auto unit = readFile(unitPath);
  if (!unit.has_value()) {
    return fmt::format("Cannot read event unit: {}", unitPath);
  }

  errno = 0;
  char* end;
  const auto scale = std::strtod(scaleText->c_str(), &end);
  if (scaleText->empty() || errno != 0 ||
      end != scaleText->c_str() + scaleText->size() || !std::isfinite(scale) ||
      scale <= 0) {
    return fmt::format(
        "Cannot parse event scale '{}': {}", *scaleText, scalePath);
  }

  double unitBytes;
  if (*unit == "Bytes" || *unit == "B") {
    unitBytes = 1;
  } else if (*unit == "KiB") {
    unitBytes = 1 << 10;
  } else if (*unit == "MiB") {
    unitBytes = 1 << 20;
  } else if (*unit == "GiB") {
    unitBytes = 1 << 30;
  } else {
    return fmt::format("Unsupported event unit '{}': {}", *unit, unitPath);
  }

  // The kernel prints the scale as a rounded decimal, 6.103515625e-5 MiB for
  // 64 bytes, so allow for the rounding but not for a fraction of a byte.
  constexpr double kMaxBytesPerCount{1ULL << 40};
  const auto bytes = scale * unitBytes;
  const auto rounded = std::round(bytes);
  if (rounded < 1 || rounded > kMaxBytesPerCount ||
      std::abs(bytes - rounded) > 1e-6 * rounded) {
    return fmt::format(
        "Event scale '{}' {} is not a whole number of bytes per count: {}",
        *scaleText,
        *unit,
        scalePath);
  }
  bytesPerCount = rounded;
  return "";
}

// Sets 'packageId' to the physical package of 'cpu'. Returns the reason it
// cannot, or an empty string.
std::string
readPackageId(const std::string& sysfsRoot, int32_t cpu, int32_t& packageId) {
  const auto path = fmt::format(
      "{}/devices/system/cpu/cpu{}/topology/physical_package_id",
      sysfsRoot,
      cpu);
  const auto text = readFile(path);
  uint64_t value;
  if (!text.has_value() || !parseUnsigned(*text, value)) {
    return fmt::format("Cannot read the package of a CPU: {}", path);
  }
  packageId = value;
  return "";
}

// The server family, whose events count one command scheduler each on
// Granite Rapids.
constexpr Family kCasCount{"uncore_imc", "cas_count_read", "cas_count_write"};

constexpr uint64_t kReadFormatSingle{
    PerfReadFormat::kTotalTimeEnabled | PerfReadFormat::kTotalTimeRunning};
constexpr uint64_t kReadFormatLeader{
    kReadFormatSingle | PerfReadFormat::kGroup | PerfReadFormat::kId};
// Events per group at most: read and write of two schedulers.
constexpr int32_t kMaxGroupSize{4};

bool exists(const std::string& path) {
  std::error_code error;
  return std::filesystem::exists(path, error);
}

// Returns the number on the first line "<key> : <number>" of 'cpuinfo', or -1.
int32_t cpuinfoNumber(const std::string& cpuinfo, std::string_view key) {
  std::istringstream lines(cpuinfo);
  std::string line;
  while (std::getline(lines, line)) {
    const auto colon = line.find(':');
    if (colon == std::string::npos ||
        folly::trimWhitespace(line.substr(0, colon)) != key) {
      continue;
    }
    uint64_t value;
    if (parseUnsigned(
            std::string(folly::trimWhitespace(line.substr(colon + 1))),
            value)) {
      return value;
    }
  }
  return -1;
}

// Returns why the event of the second scheduler must not be built from the
// legacy event 'event' of the PMU in 'pmuPath', or an empty string. The raw
// event exists on Granite Rapids only, and is derived from one known encoding
// of the legacy event.
std::string checkRawSecondScheduler(
    const std::string& cpuinfoPath,
    const std::string& pmuPath,
    std::string_view event,
    bool isWrite) {
  constexpr int32_t kGraniteRapidsModel{173};
  const auto cpuinfo = readFile(cpuinfoPath);
  const auto family =
      cpuinfo.has_value() ? cpuinfoNumber(*cpuinfo, "cpu family") : -1;
  const auto model =
      cpuinfo.has_value() ? cpuinfoNumber(*cpuinfo, "model") : -1;
  if (family != 6 || model != kGraniteRapidsModel) {
    return fmt::format(
        "The raw event of the second scheduler exists only on Granite Rapids "
        "(family 6, model {}), and the kernel has no cas_count_*_sch1 event: "
        "family {}, model {}: {}",
        kGraniteRapidsModel,
        family,
        model,
        cpuinfoPath);
  }
  const auto eventPath = fmt::format("{}/events/{}", pmuPath, event);
  const auto description = readFile(eventPath);
  const std::string expected =
      isWrite ? "event=0x05,umask=0xf0" : "event=0x05,umask=0xcf";
  uint64_t eventCode{0};
  uint64_t umask{0};
  bool matches{false};
  if (description.has_value()) {
    const auto terms = split(*description, ',');
    if (terms.size() == 2 && terms[0].starts_with("event=") &&
        terms[1].starts_with("umask=") &&
        parseUnsigned(terms[0].substr(6), eventCode) &&
        parseUnsigned(terms[1].substr(6), umask)) {
      matches = eventCode == 0x05 && umask == (isWrite ? 0xf0 : 0xcf);
    }
  }
  if (!matches) {
    return fmt::format(
        "The raw event of the second scheduler is derived from the legacy "
        "event, which must be exactly '{}': '{}': {}",
        expected,
        description.value_or(""),
        eventPath);
  }
  return "";
}

// Says what an error of LinuxImcTrafficSource::lastReadError() stands for.
std::string_view readFailureText(int error) {
  switch (error) {
    case ENODATA:
      return "end of file, a pinned event or group the kernel could not put "
             "on the PMU's counters";
    case EBUSY:
      return "the running time of an event differs from its enabled time, so "
             "it shares its counter with other events";
    case ESTALE:
      return "the enabled time of an event is zero or did not advance";
    case EIO:
      return "a short read or a group with unexpected events";
    default:
      return "read failed";
  }
}

std::string errnoName(int error) {
  switch (error) {
    case EACCES:
      return "EACCES";
    case EPERM:
      return "EPERM";
    case ENOENT:
      return "ENOENT";
    case EINVAL:
      return "EINVAL";
    case ENODEV:
      return "ENODEV";
    case ENOSYS:
      return "ENOSYS";
    case EOPNOTSUPP:
      return "EOPNOTSUPP";
    case EBUSY:
      return "EBUSY";
    case EMFILE:
      return "EMFILE";
    case ECANCELED:
      return "ECANCELED";
    case ENODATA:
      return "ENODATA";
    case ESTALE:
      return "ESTALE";
    default:
      return fmt::format("errno {}", error);
  }
}

} // namespace

// static
std::shared_ptr<PerfEventSyscalls> PerfEventSyscalls::system() {
  return std::make_shared<SystemPerfEventSyscalls>();
}

LinuxImcTrafficSource::LinuxImcTrafficSource()
    : LinuxImcTrafficSource(Options{}) {}

LinuxImcTrafficSource::LinuxImcTrafficSource(const Options& options)
    : syscalls_{options.syscalls != nullptr ? options.syscalls : PerfEventSyscalls::system()},
      checkedReads_{
          options.includeSecondScheduler ||
          options.layout == Layout::kGroupPerPmu} {
  unavailableReason_ = discover(options);
  if (!unavailableReason_.empty()) {
    openAttempts_.clear();
    return;
  }
  unavailableReason_ = open();
}

LinuxImcTrafficSource::~LinuxImcTrafficSource() {
  closeCounters();
}

std::string LinuxImcTrafficSource::discover(const Options& options) {
  if (options.packageId.has_value() && options.numaNode.has_value()) {
    return "Options packageId and numaNode must not both be set";
  }

  const auto devicesPath =
      fmt::format("{}/bus/event_source/devices", options.sysfsRoot);
  std::vector<std::string> names;
  {
    std::error_code error;
    std::filesystem::directory_iterator it(devicesPath, error);
    if (error) {
      return fmt::format(
          "Cannot list the PMUs ({}): {}", error.message(), devicesPath);
    }
    for (const auto& entry : it) {
      names.push_back(entry.path().filename().string());
    }
    std::sort(names.begin(), names.end());
  }

  const Family* family{nullptr};
  std::vector<std::string> pmus;
  if (options.includeSecondScheduler) {
    // Only the server family has schedulers. Its PMUs have either the legacy
    // events or one pair of events per scheduler.
    for (const auto& name : names) {
      const auto eventsPath = fmt::format("{}/{}/events", devicesPath, name);
      if (belongsTo(name, kCasCount) &&
          ((exists(eventsPath + "/cas_count_read") &&
            exists(eventsPath + "/cas_count_write")) ||
           (exists(eventsPath + "/cas_count_read_sch0") &&
            exists(eventsPath + "/cas_count_write_sch0") &&
            exists(eventsPath + "/cas_count_read_sch1") &&
            exists(eventsPath + "/cas_count_write_sch1")))) {
        pmus.push_back(name);
      }
    }
    if (pmus.empty()) {
      return fmt::format(
          "No memory controller PMU with command scheduler events found: no "
          "uncore_imc PMU with cas_count_read and cas_count_write events or "
          "with cas_count_read_sch0, cas_count_write_sch0, cas_count_read_sch1 "
          "and cas_count_write_sch1 events: {}",
          devicesPath);
    }
    family = &kCasCount;
  }
  for (const auto& candidate : kFamilies) {
    if (family != nullptr) {
      break;
    }
    for (const auto& name : names) {
      const auto eventsPath = fmt::format("{}/{}/events", devicesPath, name);
      std::error_code error;
      if (belongsTo(name, candidate) &&
          std::filesystem::exists(
              fmt::format("{}/{}", eventsPath, candidate.readEvent), error) &&
          std::filesystem::exists(
              fmt::format("{}/{}", eventsPath, candidate.writeEvent), error)) {
        pmus.push_back(name);
      }
    }
    if (!pmus.empty()) {
      family = &candidate;
      break;
    }
  }
  if (family == nullptr) {
    return fmt::format(
        "No memory controller PMU found: no uncore_imc_free_running PMU with "
        "data_read and data_write events and no uncore_imc PMU with "
        "cas_count_read and cas_count_write events: {}",
        devicesPath);
  }

  // Packages to count on. Empty for all.
  std::set<int32_t> packages;
  if (options.packageId.has_value()) {
    packages.insert(*options.packageId);
  } else if (options.numaNode.has_value()) {
    const auto path = fmt::format(
        "{}/devices/system/node/node{}/cpulist",
        options.sysfsRoot,
        *options.numaNode);
    const auto text = readFile(path);
    if (!text.has_value()) {
      return fmt::format("Cannot read the CPUs of the NUMA node: {}", path);
    }
    if (text->empty()) {
      // A node of memory only, such as CXL memory.
      return fmt::format(
          "NUMA node {} has no CPUs, so it cannot select a package. The "
          "memory controller counters belong to a package, not to a node: "
          "set packageId instead: {}",
          *options.numaNode,
          path);
    }
    std::vector<int32_t> cpus;
    if (!parseCpuList(*text, cpus)) {
      return fmt::format(
          "Cannot parse the CPUs '{}' of the NUMA node: {}", *text, path);
    }
    for (const auto cpu : cpus) {
      int32_t packageId;
      const auto error = readPackageId(options.sysfsRoot, cpu, packageId);
      if (!error.empty()) {
        return error;
      }
      packages.insert(packageId);
    }
  }

  int32_t numGroups{0};
  for (const auto& pmu : pmus) {
    const auto pmuPath = fmt::format("{}/{}", devicesPath, pmu);

    const auto typePath = pmuPath + "/type";
    const auto typeText = readFile(typePath);
    uint64_t type;
    if (!typeText.has_value() || !parseUnsigned(*typeText, type) ||
        type > std::numeric_limits<uint32_t>::max()) {
      return fmt::format("Cannot read the PMU type: {}", typePath);
    }

    const auto cpumaskPath = pmuPath + "/cpumask";
    const auto cpumask = readFile(cpumaskPath);
    std::vector<int32_t> cpus;
    if (!cpumask.has_value() || !parseCpuList(*cpumask, cpus)) {
      return fmt::format("Cannot read the PMU cpumask: {}", cpumaskPath);
    }

    // The events of this PMU, in the order they are opened and read.
    struct Plan {
      std::string event;
      bool isWrite;
      int32_t scheduler;
      // True if the encoding is that of 'event' with event code 0x06.
      bool isRaw;
    };
    std::vector<Plan> plans;
    if (!options.includeSecondScheduler) {
      plans = {
          {std::string(family->readEvent), false, 0, false},
          {std::string(family->writeEvent), true, 0, false},
      };
    } else if (exists(pmuPath + "/events/cas_count_read_sch0")) {
      plans = {
          {"cas_count_read_sch0", false, 0, false},
          {"cas_count_write_sch0", true, 0, false},
          {"cas_count_read_sch1", false, 1, false},
          {"cas_count_write_sch1", true, 1, false},
      };
    } else {
      plans = {
          {"cas_count_read", false, 0, false},
          {"cas_count_write", true, 0, false},
          {"cas_count_read", false, 1, true},
          {"cas_count_write", true, 1, true},
      };
    }

    std::vector<OpenAttempt> attempts;
    for (const auto& plan : plans) {
      OpenAttempt attempt;
      attempt.pmu = pmu;
      attempt.event = plan.isRaw ? plan.event + "_sch1_raw" : plan.event;
      attempt.isWrite = plan.isWrite;
      attempt.scheduler = plan.scheduler;
      attempt.isRaw = plan.isRaw;
      attempt.config.type = type;
      std::string error;
      if (plan.isRaw) {
        error = checkRawSecondScheduler(
            options.cpuinfoPath, pmuPath, plan.event, plan.isWrite);
      }
      if (error.empty()) {
        error = encodeEvent(pmuPath, plan.event, attempt.config);
      }
      if (error.empty() && plan.isRaw) {
        const auto formatPath = pmuPath + "/format/event";
        const auto format = readFile(formatPath);
        if (!format.has_value() || !setField(*format, 0x06, attempt.config)) {
          error = fmt::format(
              "Cannot set the event code of the second scheduler: {}",
              formatPath);
        }
      }
      if (error.empty()) {
        error = readBytesPerCount(pmuPath, plan.event, attempt.bytesPerCount);
      }
      if (!error.empty()) {
        return error;
      }
      attempts.push_back(std::move(attempt));
    }

    for (const auto cpu : cpus) {
      if (!packages.empty()) {
        int32_t packageId;
        const auto error = readPackageId(options.sysfsRoot, cpu, packageId);
        if (!error.empty()) {
          return error;
        }
        if (!packages.contains(packageId)) {
          continue;
        }
      }
      const bool grouped = options.layout == Layout::kGroupPerPmu;
      for (size_t i = 0; i < attempts.size(); ++i) {
        auto attempt = attempts[i];
        attempt.cpu = cpu;
        if (grouped) {
          attempt.group = numGroups;
          attempt.isLeader = i == 0;
          // The kernel allows only the leader of a group to be pinned. It
          // starts disabled so that the group counts as a whole or not at
          // all.
          attempt.config.pinned = attempt.isLeader;
          attempt.config.disabled = attempt.isLeader;
          attempt.config.readFormat =
              attempt.isLeader ? kReadFormatLeader : PerfReadFormat::kId;
        } else if (checkedReads_) {
          attempt.config.readFormat = kReadFormatSingle;
        }
        openAttempts_.push_back(std::move(attempt));
      }
      if (grouped) {
        ++numGroups;
      }
    }
  }

  if (openAttempts_.empty()) {
    return fmt::format(
        "No memory controller PMU counts on the requested {}: {}",
        options.packageId.has_value() ? "package" : "NUMA node",
        options.packageId.has_value() ? *options.packageId : *options.numaNode);
  }
  return "";
}

std::string LinuxImcTrafficSource::open() {
  const OpenAttempt* firstFailed{nullptr};
  int32_t numFailed{0};
  // File descriptor of the leader of each group, -1 if it did not open.
  std::vector<int> leaders;
  for (auto& attempt : openAttempts_) {
    int fd;
    if (!checkedReads_) {
      fd = syscalls_->open(attempt.config, attempt.cpu);
    } else if (attempt.group < 0 || attempt.isLeader) {
      fd = syscalls_->openInGroup(attempt.config, attempt.cpu, -1);
      if (attempt.isLeader) {
        leaders.push_back(fd >= 0 ? fd : -1);
      }
    } else if (leaders[attempt.group] < 0) {
      // A sibling has no group to join.
      fd = -ECANCELED;
    } else {
      fd = syscalls_->openInGroup(
          attempt.config, attempt.cpu, leaders[attempt.group]);
    }
    if (fd >= 0) {
      if (checkedReads_) {
        attempt.eventId = syscalls_->eventId(fd);
        if (attempt.group < 0 || attempt.isLeader) {
          reads_.push_back(
              {fd,
               static_cast<int32_t>(counters_.size()),
               0,
               attempt.group >= 0});
        }
        ++reads_.back().size;
      }
      counters_.push_back(
          {fd, attempt.bytesPerCount, attempt.isWrite, attempt.eventId});
      continue;
    }
    attempt.error = -fd;
    attempt.errorMessage = folly::errnoStr(attempt.error);
    if (numFailed++ == 0) {
      firstFailed = &attempt;
    }
  }
  if (numFailed > 0) {
    closeCounters();
    const bool denied =
        firstFailed->error == EACCES || firstFailed->error == EPERM;
    return fmt::format(
        "perf_event_open failed for {} of {} counters, first for {}/{} on CPU "
        "{}: {} ({}){}",
        numFailed,
        openAttempts_.size(),
        firstFailed->pmu,
        firstFailed->event,
        firstFailed->cpu,
        errnoName(firstFailed->error),
        firstFailed->errorMessage,
        denied
            ? ". Counting for every process needs kernel.perf_event_paranoid "
              "<= 0 or CAP_PERFMON"
            : "");
  }
  if (!checkedReads_) {
    return "";
  }

  lastEnabledNanos_ = std::make_unique<std::atomic_uint64_t[]>(reads_.size());
  for (size_t i = 0; i < reads_.size(); ++i) {
    lastEnabledNanos_[i] = 0;
  }
  for (const auto leader : leaders) {
    const auto result = syscalls_->enableGroup(leader);
    if (result != 0) {
      closeCounters();
      return fmt::format(
          "Cannot enable a group of counters: {} ({})",
          errnoName(-result),
          folly::errnoStr(-result));
    }
  }
  // One read of everything, so that an event the kernel could not schedule
  // or lets share a counter makes the source unavailable now.
  if (!sampleCounters(nullptr).bytesValid) {
    const auto error = lastReadError();
    closeCounters();
    return fmt::format(
        "The check read after opening the counters failed: {}: {}",
        errnoName(error),
        readFailureText(error));
  }
  return "";
}

void LinuxImcTrafficSource::closeCounters() noexcept {
  for (const auto& counter : counters_) {
    syscalls_->close(counter.fd);
  }
  counters_.clear();
  reads_.clear();
}

MemoryTrafficSample LinuxImcTrafficSource::sample() noexcept {
  return sampleCounters(nullptr);
}

int32_t LinuxImcTrafficSource::numCounters() const noexcept {
  return counters_.size() <= kMaxTrafficCounters ? counters_.size() : 0;
}

std::vector<uint64_t> LinuxImcTrafficSource::readEnabledNanos() const {
  std::vector<uint64_t> result;
  result.reserve(reads_.size());
  for (size_t i = 0; i < reads_.size(); ++i) {
    result.push_back(lastEnabledNanos_[i].load(std::memory_order_relaxed));
  }
  return result;
}

MemoryTrafficSample LinuxImcTrafficSource::sampleCounters(
    uint64_t* counts) noexcept {
  MemoryTrafficSample sample;
  if (!available()) {
    return sample;
  }
  if (counters_.size() > kMaxTrafficCounters) {
    counts = nullptr;
  }
  const auto beginNanos = SteadyTime::now<std::chrono::nanoseconds>();
  uint64_t readBytes{0};
  uint64_t writeBytes{0};
  // Zero, or the errno that stands for the failure. See lastReadError().
  int failure{0};
  if (!checkedReads_) {
    size_t index{0};
    for (const auto& counter : counters_) {
      uint64_t count;
      const auto numBytes = syscalls_->read(counter.fd, &count, sizeof(count));
      if (numBytes != sizeof(count)) {
        failure = numBytes < 0 ? -numBytes : EIO;
        break;
      }
      (counter.isWrite ? writeBytes : readBytes) +=
          count * counter.bytesPerCount;
      if (counts != nullptr) {
        counts[index] = count;
      }
      ++index;
    }
  } else {
    // A group read returns the number of events, the enabled and the running
    // time, then count and id of each event. A single read returns the count,
    // then the two times.
    uint64_t buffer[3 + 2 * kMaxGroupSize];
    for (const auto& read : reads_) {
      const ssize_t size = read.isGroup ? (3 + 2 * read.size) * 8 : 24;
      const auto numBytes = syscalls_->read(read.fd, buffer, size);
      if (numBytes != size) {
        failure = numBytes < 0 ? -numBytes : (numBytes == 0 ? ENODATA : EIO);
        break;
      }
      if (read.isGroup && buffer[0] != static_cast<uint64_t>(read.size)) {
        failure = EIO;
        break;
      }
      if (buffer[1] != buffer[2]) {
        failure = EBUSY;
        break;
      }
      // The enabled time, and with it the equal running time, must advance
      // from one read to the next, or the event did not count in between.
      auto& lastEnabled = lastEnabledNanos_[&read - reads_.data()];
      if (buffer[1] == 0 ||
          buffer[1] ==
              lastEnabled.exchange(buffer[1], std::memory_order_relaxed)) {
        failure = ESTALE;
        break;
      }
      for (int32_t i = 0; i < read.size; ++i) {
        const auto& counter = counters_[read.first + i];
        if (read.isGroup && buffer[4 + 2 * i] != counter.eventId) {
          failure = EIO;
          break;
        }
        const auto count = read.isGroup ? buffer[3 + 2 * i] : buffer[0];
        (counter.isWrite ? writeBytes : readBytes) +=
            count * counter.bytesPerCount;
        if (counts != nullptr) {
          counts[read.first + i] = count;
        }
      }
      if (failure != 0) {
        break;
      }
    }
  }
  if (failure == 0) {
    sample.readBytes = readBytes;
    sample.writeBytes = writeBytes;
    sample.bytesValid = true;
  } else {
    lastReadError_.store(failure, std::memory_order_relaxed);
    numFailedSamples_.fetch_add(1, std::memory_order_relaxed);
  }
  sample.beginNanos = beginNanos;
  sample.monotonicNanos = SteadyTime::now<std::chrono::nanoseconds>();
  sample.timeValid = true;
  return sample;
}

} // namespace facebook::velox::memtraffic
