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

// Measures what one read of the Intel memory controller (IMC) counters costs
// through perf_event_open, in several layouts of events, and checks the
// counters against transfers of a known size. Standalone: no Velox, no
// library beyond libc and libstdc++, so that the binary copies to a lab host.
// Run with --help for the cases and flags.

#include <algorithm>
#include <cerrno>
#include <cinttypes>
#include <cmath>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <vector>

#include <cpuid.h>
#include <dirent.h>
#include <fcntl.h>
#include <immintrin.h>
#include <linux/perf_event.h>
#include <sched.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <sys/utsname.h>
#include <time.h>
#include <unistd.h>

namespace {

constexpr const char* kHelp =
    R"(imc_read_bench: cost and coverage of Intel IMC counter reads through perf.

Needs perf_event_open with pid=-1 on the PMU's cpumask CPU (the same right the
Velox memory traffic reader needs: kernel.perf_event_paranoid <= 0 or
CAP_PERFMON). No root, no host change. Every failure prints its errno and the
run continues where it safely can.

Flags (--name value or --name=value):
  --package P        Required. Physical package (socket) whose IMC boxes to use.
  --caller-cpu C     Pin this thread to CPU C with sched_setaffinity. Without
                     it the affinity given by taskset is kept and printed.
  --other-cpu K      A second CPU of the same package for B2 (software event on
                     another CPU: the price of one IPI). Without it B2 is
                     skipped.
  --iters N          Iterations of each timed loop. Default 200000.
  --reps R           Repetitions of each timed loop. Default 5.
  --pairs N          The pairs case runs N pairs in order AB and N in order BA.
                     Default 3, which is six pairs.
  --pair-layouts A,B The two layouts the pairs case compares. Default l32,g4.
  --pair-iters N     Iterations of the cost loop inside each trial of the pairs
                     case. Default: the value of --iters.
  --seed S           Seed of the shuffle of the pair order. Default 42.
  --works LIST       Known transfers of the pairs case. Default
                     read,ntstore,store,copy.
  --buffer-mib M     Size of each known transfer. Default 8 x the L3 size of
                     the caller CPU from sysfs.
  --idle-mode MODE   spin (default) or sleep, for the idle windows.
  --mem-node N       Bind this process's memory to NUMA node N with
                     set_mempolicy(MPOL_BIND) before allocating buffers. An
                     alternative to numactl --membind.
  --expect-boxes N   Number of IMC boxes the package must have for a layout to
                     be VALID. Default 8.
  --counts LIST      Event counts of the count case. Default 1,2,4,8,16,32.
  --cases LIST       Cases to run, in the fixed order below. Default all.
  --csv PATH         Also write every record to PATH as CSV.
  --sysfs-root DIR   Root of sysfs. Default /sys. For tests with a fixture.
  --cpuinfo PATH     Default /proc/cpuinfo. For tests with a fixture.
  --fake-perf MODE   SELF-TEST ONLY: replace perf_event_open and read with an
                     in-process fake. MODE is ok, fail4 (the fourth event of a
                     group fails with EINVAL), mux (running < enabled) or
                     errstate (a pinned leader reads end of file). Results are
                     not measurements.
  --help             Print this text.

Exit status: 0 if every layout that ran passed its check, 3 if any was
INVALID (the records are still written), 2 for a bad command line.

Cases:
  topology  Kernel, CPU, package, PMUs, event encodings, NUMA nodes. Always
            printed; as a case of its own it runs nothing else.
  base      B0 read of /dev/zero, B1 software event on the caller CPU, B2
            software event on --other-cpu (one IPI per read), B10 user space
            part of a snapshot.
  single    B3 one IMC fd, B6 one group of two, B8 one group of four.
  count     B5 n single fds, read_format 0, for n in --counts.
  l16       Layout a: 16 fds, cas_count read and write of SCH0 on 8 boxes,
            independent, pinned, read_format 0. Today's reader. Reference:
            about 14 us per snapshot on GNR-1.
  l16t      The same events with time_enabled and time_running in each read.
  l32raw    32 fds, SCH0 and SCH1, read_format 0.
  l32       Layout b: 32 independent pinned fds with times.
  g2        Layout d: 8 groups of two (read and write of SCH0), one read per
            box.
  g4        Layout c: 8 groups of four (rd0, wr0, rd1, wr1), pinned leader,
            PERF_FORMAT_GROUP, one read per box.
  pairs     The primary comparison. 2 x --pairs trials per layout of
            --pair-layouts in a shuffled AB/BA order. Each trial opens only its
            layout, times the snapshot, and for each known transfer takes an
            idle window, the transfer window and another idle window of the
            same length. Buffers are allocated, touched and checksummed before
            any window; a different buffer of the same size is swept before
            each transfer to empty the cache.

Only one layout is open at a time: a box has four counters and every event or
group leader is pinned.

Known transfers (expected bytes on the memory bus for a buffer of M bytes):
  read     Checksummed sequential 8-byte loads.            read M, write 0
  ntstore  Non-temporal 8-byte stores.                     read 0, write M
  copy     Loads from one buffer, non-temporal stores
           to another.                                     read M, write M
  store    Ordinary stores, then a cache line flush of
           the buffer inside the window. The read for
           ownership counts as a read.                     read M, write M

The second scheduler (SCH1) is counted with the kernel's cas_count_*_sch1
events where they exist. Otherwise it is the raw event 0x06 with the umask of
the legacy alias, only on Granite Rapids (family 6, model 173) and only if the
aliases are exactly event=0x05,umask=0xcf and event=0x05,umask=0xf0.

A group is opened as the kernel requires: the leader pinned and disabled, the
siblings unpinned, then the group enabled as a whole and read once as a check.

Output lines start with a tag: INFO, PMU, ENC, NODE, OPEN, COUNTER, CHECK, REP,
TIME, LOOPTRAFFIC, WINDOW, EVENT, BOX, KNOWN, STAT, SUMMARY, RESULT. Raw counts are never scaled; columns
named bytes are raw x bytes per count and say so.
)";

struct Flags {
  int package{-1};
  int callerCpu{-1};
  int otherCpu{-1};
  int64_t iters{200'000};
  int reps{5};
  int pairs{3};
  std::string pairLayouts{"l32,g4"};
  int64_t pairIters{-1};
  uint64_t seed{42};
  std::string works{"read,ntstore,store,copy"};
  int64_t bufferMib{-1};
  std::string idleMode{"spin"};
  int memNode{-1};
  int expectBoxes{8};
  std::string counts{"1,2,4,8,16,32"};
  std::string cases{"all"};
  std::string csv;
  std::string sysfsRoot{"/sys"};
  std::string fakePerf;
  std::string cpuinfo{"/proc/cpuinfo"};
};

Flags flags;

// Layouts that failed their check. Makes the exit status 3.
int numInvalidLayouts{0};

// ---------------------------------------------------------------------------
// Text and file helpers.

std::string trim(const std::string& text) {
  size_t begin{0};
  size_t end{text.size()};
  while (begin < end && isspace(static_cast<unsigned char>(text[begin]))) {
    ++begin;
  }
  while (end > begin && isspace(static_cast<unsigned char>(text[end - 1]))) {
    --end;
  }
  return text.substr(begin, end - begin);
}

std::vector<std::string> split(const std::string& text, char delimiter) {
  std::vector<std::string> parts;
  size_t begin{0};
  while (true) {
    const auto end = text.find(delimiter, begin);
    parts.push_back(trim(text.substr(begin, end - begin)));
    if (end == std::string::npos) {
      return parts;
    }
    begin = end + 1;
  }
}

std::optional<std::string> readFile(const std::string& path) {
  FILE* file = fopen(path.c_str(), "r");
  if (file == nullptr) {
    return std::nullopt;
  }
  std::string content;
  char buffer[4096];
  size_t numRead;
  while ((numRead = fread(buffer, 1, sizeof(buffer), file)) > 0) {
    content.append(buffer, numRead);
  }
  fclose(file);
  return trim(content);
}

bool parseUnsigned(const std::string& text, uint64_t& value) {
  if (text.empty() || text[0] == '-' || text[0] == '+') {
    return false;
  }
  errno = 0;
  char* end;
  value = strtoull(text.c_str(), &end, 0);
  return errno == 0 && end == text.c_str() + text.size();
}

// Parses a CPU list such as "0,64" or "0-3,8".
bool parseCpuList(const std::string& text, std::vector<int>& cpus) {
  cpus.clear();
  if (text.empty()) {
    return false;
  }
  for (const auto& part : split(text, ',')) {
    const auto bounds = split(part, '-');
    uint64_t first;
    uint64_t last;
    if (bounds.size() > 2 || !parseUnsigned(bounds[0], first) ||
        !parseUnsigned(bounds.back(), last) || first > last ||
        last > (1 << 20)) {
      return false;
    }
    for (auto cpu = first; cpu <= last; ++cpu) {
      cpus.push_back(cpu);
    }
  }
  return true;
}

std::string format(const char* pattern, ...)
    __attribute__((format(printf, 1, 2)));

std::string format(const char* pattern, ...) {
  va_list arguments;
  va_start(arguments, pattern);
  char buffer[2048];
  vsnprintf(buffer, sizeof(buffer), pattern, arguments);
  va_end(arguments);
  return buffer;
}

const char* errnoName(int error) {
  switch (error) {
    case 0:
      return "OK";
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
    case ENOSPC:
      return "ENOSPC";
    case E2BIG:
      return "E2BIG";
    case EIO:
      return "EIO";
    case ECANCELED:
      return "ECANCELED";
    default:
      return "errno";
  }
}

std::string errnoText(int error) {
  return format("%s(%d: %s)", errnoName(error), error, strerror(error));
}

int64_t nowNanos() {
  timespec now;
  clock_gettime(CLOCK_MONOTONIC, &now);
  return now.tv_sec * 1'000'000'000LL + now.tv_nsec;
}

// ---------------------------------------------------------------------------
// CSV output. One file, one header; a record fills the columns it has.

const std::vector<std::string> kCsvColumns = {
    "record",
    "case",
    "trial",
    "pair",
    "position",
    "layout",
    "work",
    "window",
    "rep",
    "pmu",
    "box",
    "cpu",
    "sched",
    "direction",
    "event",
    "encoding_source",
    "type",
    "config",
    "event_id",
    "scale",
    "unit",
    "bytes_per_count",
    "raw_before",
    "raw_after",
    "raw_delta",
    "enabled_delta",
    "running_delta",
    "bytes_converted",
    "expected_read",
    "expected_write",
    "window_ns",
    "snapshot_ns",
    "ns_per_iter",
    "iters",
    "num_reads",
    "cpu_before",
    "cpu_after",
    "cal_pmu_cpu",
    "cal_caller_cpu",
    "cal_other_cpu",
    "valid",
    "checksum",
    "errno",
    "note",
};

FILE* csvFile{nullptr};

using CsvRow = std::map<std::string, std::string>;

void csvWrite(const CsvRow& row) {
  if (csvFile == nullptr) {
    return;
  }
  bool first{true};
  for (const auto& column : kCsvColumns) {
    if (!first) {
      fputc(',', csvFile);
    }
    first = false;
    const auto it = row.find(column);
    if (it == row.end()) {
      continue;
    }
    // Quote only when needed.
    if (it->second.find_first_of(",\"\n") == std::string::npos) {
      fputs(it->second.c_str(), csvFile);
    } else {
      fputc('"', csvFile);
      for (const char c : it->second) {
        if (c == '"') {
          fputc('"', csvFile);
        }
        fputc(c == '\n' ? ' ' : c, csvFile);
      }
      fputc('"', csvFile);
    }
  }
  fputc('\n', csvFile);
  fflush(csvFile);
}

std::string str(int64_t value) {
  return std::to_string(value);
}

std::string ustr(uint64_t value) {
  return std::to_string(value);
}

std::string hex(uint64_t value) {
  return format("0x%" PRIx64, value);
}

void info(const std::string& key, const std::string& value) {
  printf("INFO %s: %s\n", key.c_str(), value.c_str());
  csvWrite({{"record", "info"}, {"event", key}, {"note", value}});
}

// ---------------------------------------------------------------------------
// The perf system calls, with a fake for self-tests. The fake is selected by
// one predictable branch, so it does not change what the real path costs.

bool fakeEnabled{false};

struct FakeEvent {
  uint32_t type{0};
  uint64_t config{0};
  uint64_t readFormat{0};
  uint64_t value{0};
  int64_t openNanos{0};
  // Indexes of the group members, leader first. Empty for a sibling.
  std::vector<int> members;
  bool open{false};
};

constexpr int kFakeFdBase{1'000'000};
std::vector<FakeEvent> fakeEvents;
int fakeNumBoxes{1};

int fakeOpen(const perf_event_attr& attr, int groupFd) {
  if (groupFd >= 0) {
    auto& leader = fakeEvents[groupFd - kFakeFdBase];
    if (flags.fakePerf == "fail4" && leader.members.size() >= 3) {
      return -EINVAL;
    }
  }
  FakeEvent event;
  event.type = attr.type;
  event.config = attr.config;
  event.readFormat = attr.read_format;
  event.openNanos = nowNanos();
  event.open = true;
  const int index = fakeEvents.size();
  fakeEvents.push_back(event);
  if (groupFd >= 0) {
    fakeEvents[groupFd - kFakeFdBase].members.push_back(index);
  } else {
    fakeEvents[index].members.push_back(index);
  }
  return kFakeFdBase + index;
}

ssize_t fakeRead(int fd, uint64_t* buffer, size_t size) {
  auto& event = fakeEvents[fd - kFakeFdBase];
  const bool isImc = event.type != PERF_TYPE_SOFTWARE;
  if (flags.fakePerf == "errstate" && isImc &&
      (event.readFormat & PERF_FORMAT_GROUP)) {
    return 0;
  }
  const uint64_t enabled = nowNanos() - event.openNanos;
  const uint64_t running = flags.fakePerf == "mux" ? enabled / 2 : enabled;
  size_t numWords{0};
  if (event.readFormat & PERF_FORMAT_GROUP) {
    buffer[numWords++] = event.members.size();
    buffer[numWords++] = enabled;
    buffer[numWords++] = running;
    for (const auto member : event.members) {
      buffer[numWords++] = ++fakeEvents[member].value;
      buffer[numWords++] = member + 1;
    }
  } else {
    buffer[numWords++] = isImc ? ++event.value : event.value;
    if (event.readFormat & PERF_FORMAT_TOTAL_TIME_ENABLED) {
      buffer[numWords++] = enabled;
    }
    if (event.readFormat & PERF_FORMAT_TOTAL_TIME_RUNNING) {
      buffer[numWords++] = running;
    }
  }
  return numWords * 8 <= size ? numWords * 8 : -ENOSPC;
}

// Adds a transfer to the fake counters: spread evenly over the boxes and the
// two schedulers, 64 bytes per count.
void fakeAccount(uint64_t readBytes, uint64_t writeBytes) {
  if (!fakeEnabled) {
    return;
  }
  for (auto& event : fakeEvents) {
    if (!event.open || event.type == PERF_TYPE_SOFTWARE) {
      continue;
    }
    const auto umask = (event.config >> 8) & 0xff;
    const auto bytes = umask == 0xcf ? readBytes : writeBytes;
    event.value += bytes / 64 / 2 / fakeNumBoxes;
  }
}

// Returns the fd or a negated errno.
int perfOpen(
    uint32_t type,
    uint64_t config,
    int cpu,
    int groupFd,
    bool pinned,
    bool disabled,
    uint64_t readFormat) {
  perf_event_attr attr{};
  attr.size = sizeof(attr);
  attr.type = type;
  attr.config = config;
  attr.pinned = pinned ? 1 : 0;
  attr.disabled = disabled ? 1 : 0;
  attr.read_format = readFormat;
  if (fakeEnabled) {
    return fakeOpen(attr, groupFd);
  }
  const auto fd = syscall(
      SYS_perf_event_open, &attr, -1, cpu, groupFd, PERF_FLAG_FD_CLOEXEC);
  return fd < 0 ? -errno : static_cast<int>(fd);
}

// Enables a group through its leader, which was opened disabled. Returns zero
// or the errno.
int perfEnableGroup(int leaderFd) {
  if (fakeEnabled) {
    return 0;
  }
  return ioctl(leaderFd, PERF_EVENT_IOC_ENABLE, PERF_IOC_FLAG_GROUP) == 0
      ? 0
      : errno;
}

// Returns the number of bytes read or a negated errno.
inline ssize_t perfRead(int fd, uint64_t* buffer, size_t size) {
  if (__builtin_expect(fakeEnabled, 0)) {
    return fakeRead(fd, buffer, size);
  }
  const auto numBytes = ::read(fd, buffer, size);
  return numBytes < 0 ? -errno : numBytes;
}

uint64_t perfId(int fd) {
  if (fakeEnabled) {
    return fd - kFakeFdBase + 1;
  }
  uint64_t id{0};
  return ioctl(fd, PERF_EVENT_IOC_ID, &id) == 0 ? id : 0;
}

void perfClose(int fd) {
  if (fakeEnabled) {
    fakeEvents[fd - kFakeFdBase].open = false;
    return;
  }
  close(fd);
}

// ---------------------------------------------------------------------------
// Discovery of the IMC PMUs and their events from sysfs.

struct Pmu {
  std::string name;
  std::string path;
  uint32_t type{0};
  std::string cpumaskText;
  std::vector<int> cpumask;
  // Package of each cpumask CPU, -1 if unknown.
  std::vector<int> cpumaskPackages;
  // The cpumask CPU of the requested package, -1 if the PMU has none.
  int cpu{-1};
};

// One event of one box, ready to open.
struct EventSpec {
  std::string pmu;
  int box{0};
  int cpu{0};
  uint32_t type{0};
  uint64_t config{0};
  // 0 or 1.
  int sched{0};
  bool isWrite{false};
  // "rd0", "wr0", "rd1" or "wr1".
  std::string label;
  // The sysfs event name, or "raw" for an encoding built here.
  std::string eventName;
  // The terms the encoding was built from, such as "event=0x05,umask=0xcf".
  std::string terms;
  std::string scaleText;
  std::string unit;
  uint64_t bytesPerCount{0};
  // True if the scale is taken from the SCH0 event because the kernel has no
  // entry for this one.
  bool scaleAssumed{false};
};

struct Topology {
  std::vector<Pmu> pmus;
  // The PMUs that count on the requested package.
  std::vector<const Pmu*> boxes;
  // Four per box: rd0, wr0, rd1, wr1.
  std::vector<EventSpec> events;
  std::vector<int> packageCpus;
  int pmuCpu{-1};
  // From cpuinfo, -1 if unknown.
  int cpuFamily{-1};
  int cpuModel{-1};
  std::vector<std::string> problems;
};

Topology topology;

int packageOfCpu(int cpu) {
  const auto text = readFile(format(
      "%s/devices/system/cpu/cpu%d/topology/physical_package_id",
      flags.sysfsRoot.c_str(),
      cpu));
  uint64_t value;
  return text.has_value() && parseUnsigned(*text, value)
      ? static_cast<int>(value)
      : -1;
}

std::vector<std::string> listDirectory(const std::string& path) {
  std::vector<std::string> names;
  DIR* directory = opendir(path.c_str());
  if (directory == nullptr) {
    return names;
  }
  while (const dirent* entry = readdir(directory)) {
    if (entry->d_name[0] != '.') {
      names.push_back(entry->d_name);
    }
  }
  closedir(directory);
  std::sort(names.begin(), names.end());
  return names;
}

// Returns the number after 'prefix' if 'name' is prefix<digits>.
std::optional<int> numberedName(
    const std::string& name,
    const std::string& prefix) {
  if (name.size() <= prefix.size() || name.compare(0, prefix.size(), prefix)) {
    return std::nullopt;
  }
  uint64_t number;
  const auto digits = name.substr(prefix.size());
  if (digits.find_first_not_of("0123456789") != std::string::npos ||
      !parseUnsigned("1" + digits, number)) {
    return std::nullopt;
  }
  return atoi(digits.c_str());
}

// Stores 'value' into the bits of 'config' that 'formatText' names, such as
// "config:0-7". Only the config word is supported, which is all the IMC
// events use.
bool setField(const std::string& formatText, uint64_t value, uint64_t& config) {
  const auto colon = formatText.find(':');
  if (colon == std::string::npos || formatText.substr(0, colon) != "config") {
    return false;
  }
  for (const auto& range : split(formatText.substr(colon + 1), ',')) {
    const auto bounds = split(range, '-');
    uint64_t low;
    uint64_t high;
    if (bounds.size() > 2 || !parseUnsigned(bounds[0], low) ||
        !parseUnsigned(bounds.back(), high) || low > high || high > 63) {
      return false;
    }
    const auto width = high - low + 1;
    const auto mask = width == 64 ? ~0ULL : (1ULL << width) - 1;
    config = (config & ~(mask << low)) | ((value & mask) << low);
    value = width == 64 ? 0 : value >> width;
  }
  return value == 0;
}

// Encodes terms such as "event=0x05,umask=0xcf" with the PMU's format files.
// Returns the reason it cannot, or an empty string.
std::string encodeTerms(
    const std::string& pmuPath,
    const std::string& terms,
    uint64_t& config) {
  config = 0;
  for (const auto& term : split(terms, ',')) {
    const auto equals = term.find('=');
    const auto name = term.substr(0, equals);
    uint64_t value{1};
    if (name.empty() ||
        (equals != std::string::npos &&
         !parseUnsigned(term.substr(equals + 1), value))) {
      return format(
          "cannot parse term '%s' of '%s'", term.c_str(), terms.c_str());
    }
    const auto formatPath = pmuPath + "/format/" + name;
    const auto formatText = readFile(formatPath);
    if (!formatText.has_value()) {
      return format("no format file %s", formatPath.c_str());
    }
    if (!setField(*formatText, value, config)) {
      return format(
          "cannot place term '%s' into format '%s'",
          term.c_str(),
          formatText->c_str());
    }
  }
  return "";
}

// Returns the value of 'name' in terms such as "event=0x05,umask=0xcf".
std::optional<uint64_t> termValue(
    const std::string& terms,
    const std::string& name) {
  for (const auto& term : split(terms, ',')) {
    const auto equals = term.find('=');
    uint64_t value;
    if (equals != std::string::npos && term.substr(0, equals) == name &&
        parseUnsigned(term.substr(equals + 1), value)) {
      return value;
    }
  }
  return std::nullopt;
}

// Returns the bytes one count stands for, 0 if the scale or unit is not a
// whole number of bytes.
uint64_t bytesPerCount(const std::string& scaleText, const std::string& unit) {
  char* end;
  errno = 0;
  const double scale = strtod(scaleText.c_str(), &end);
  if (scaleText.empty() || errno != 0 ||
      end != scaleText.c_str() + scaleText.size() || !(scale > 0)) {
    return 0;
  }
  double unitBytes;
  if (unit == "Bytes" || unit == "B") {
    unitBytes = 1;
  } else if (unit == "KiB") {
    unitBytes = 1 << 10;
  } else if (unit == "MiB") {
    unitBytes = 1 << 20;
  } else if (unit == "GiB") {
    unitBytes = 1 << 30;
  } else {
    return 0;
  }
  const double bytes = scale * unitBytes;
  const double rounded = std::round(bytes);
  return rounded >= 1 && std::abs(bytes - rounded) <= 1e-6 * rounded
      ? static_cast<uint64_t>(rounded)
      : 0;
}

// Returns the value of the first "<key> : <number>" line of cpuinfo, -1 if
// there is none.
int cpuinfoNumber(const std::string& cpuinfo, const std::string& key) {
  size_t at{0};
  while ((at = cpuinfo.find(key, at)) != std::string::npos) {
    const bool atLineStart = at == 0 || cpuinfo[at - 1] == '\n';
    size_t cursor = at + key.size();
    while (cursor < cpuinfo.size() &&
           (cpuinfo[cursor] == ' ' || cpuinfo[cursor] == '\t')) {
      ++cursor;
    }
    if (atLineStart && cursor < cpuinfo.size() && cpuinfo[cursor] == ':') {
      return atoi(cpuinfo.c_str() + cursor + 1);
    }
    at = cursor;
  }
  return -1;
}

void discover() {
  auto& t = topology;
  if (const auto cpuinfo = readFile(flags.cpuinfo)) {
    t.cpuFamily = cpuinfoNumber(*cpuinfo, "cpu family");
    t.cpuModel = cpuinfoNumber(*cpuinfo, "model");
  }
  const auto devicesPath = flags.sysfsRoot + "/bus/event_source/devices";
  std::vector<std::pair<int, std::string>> numbered;
  for (const auto& name : listDirectory(devicesPath)) {
    if (const auto number = numberedName(name, "uncore_imc_")) {
      numbered.emplace_back(*number, name);
    } else if (name == "uncore_imc") {
      numbered.emplace_back(-1, name);
    }
  }
  std::sort(numbered.begin(), numbered.end());
  if (numbered.empty()) {
    t.problems.push_back(format(
        "no uncore_imc or uncore_imc_<n> PMU in %s", devicesPath.c_str()));
  }

  for (const auto& [number, name] : numbered) {
    Pmu pmu;
    pmu.name = name;
    pmu.path = devicesPath + "/" + name;
    uint64_t type{0};
    const auto typeText = readFile(pmu.path + "/type");
    if (!typeText.has_value() || !parseUnsigned(*typeText, type)) {
      t.problems.push_back(format("cannot read %s/type", pmu.path.c_str()));
      continue;
    }
    pmu.type = type;
    pmu.cpumaskText = readFile(pmu.path + "/cpumask").value_or("");
    if (!parseCpuList(pmu.cpumaskText, pmu.cpumask)) {
      t.problems.push_back(format(
          "cannot parse %s/cpumask '%s'",
          pmu.path.c_str(),
          pmu.cpumaskText.c_str()));
      continue;
    }
    for (const auto cpu : pmu.cpumask) {
      const auto package = packageOfCpu(cpu);
      pmu.cpumaskPackages.push_back(package);
      if (package == flags.package && pmu.cpu < 0) {
        pmu.cpu = cpu;
      }
    }
    t.pmus.push_back(pmu);
  }
  for (const auto& pmu : t.pmus) {
    if (pmu.cpu >= 0) {
      t.boxes.push_back(&pmu);
      if (t.pmuCpu < 0) {
        t.pmuCpu = pmu.cpu;
      }
    }
  }
  fakeNumBoxes = std::max<size_t>(1, t.boxes.size());

  // CPUs of the package.
  for (const auto& name :
       listDirectory(flags.sysfsRoot + "/devices/system/cpu")) {
    if (const auto cpu = numberedName(name, "cpu")) {
      if (packageOfCpu(*cpu) == flags.package) {
        t.packageCpus.push_back(*cpu);
      }
    }
  }
  std::sort(t.packageCpus.begin(), t.packageCpus.end());

  // Events. The kernel names are used where they exist; SCH1 on a kernel that
  // has only the legacy names is the SCH0 encoding with event 0x06.
  int boxIndex{0};
  for (const auto* pmu : t.boxes) {
    const auto eventsPath = pmu->path + "/events/";
    const bool hasSchedNames =
        readFile(eventsPath + "cas_count_read_sch0").has_value();
    for (int i = 0; i < 4; ++i) {
      EventSpec event;
      event.pmu = pmu->name;
      event.box = boxIndex;
      event.cpu = pmu->cpu;
      event.type = pmu->type;
      event.sched = i / 2;
      event.isWrite = i % 2 == 1;
      event.label = format("%s%d", event.isWrite ? "wr" : "rd", event.sched);
      const std::string direction = event.isWrite ? "write" : "read";
      const auto legacyName = "cas_count_" + direction;
      const auto sch0Name = hasSchedNames ? legacyName + "_sch0" : legacyName;
      const auto name = hasSchedNames
          ? legacyName + format("_sch%d", event.sched)
          : legacyName;
      const auto sch0Terms = readFile(eventsPath + sch0Name);
      std::string scaleName;
      bool refused{false};
      if (hasSchedNames || event.sched == 0) {
        event.eventName = name;
        event.terms = readFile(eventsPath + name).value_or("");
        scaleName = name;
      } else {
        // Raw SCH1: the SCH0 alias with event 0x06. Only on Granite Rapids
        // (family 6, model 173): Sapphire Rapids and Emerald Rapids have the
        // same alias names and no such event. Only if the alias is exactly
        // the encoding this was derived from.
        event.eventName = "raw";
        scaleName = sch0Name;
        event.scaleAssumed = true;
        const uint64_t expectedUmask = event.isWrite ? 0xf0 : 0xcf;
        const auto aliasTerms = sch0Terms.value_or("");
        const bool aliasMatches = split(aliasTerms, ',').size() == 2 &&
            termValue(aliasTerms, "event") == std::optional<uint64_t>(0x05) &&
            termValue(aliasTerms, "umask") ==
                std::optional<uint64_t>(expectedUmask);
        if (t.cpuFamily != 6 || t.cpuModel != 173) {
          refused = true;
          t.problems.push_back(format(
              "%s %s: raw SCH1 event refused: it exists only on Granite "
              "Rapids (family 6, model 173); this CPU is family %d, model %d",
              pmu->name.c_str(),
              event.label.c_str(),
              t.cpuFamily,
              t.cpuModel));
        } else if (!aliasMatches) {
          refused = true;
          t.problems.push_back(format(
              "%s %s: raw SCH1 event refused: %s is '%s', must be exactly "
              "'event=0x05,umask=0x%" PRIx64 "'",
              pmu->name.c_str(),
              event.label.c_str(),
              sch0Name.c_str(),
              aliasTerms.c_str(),
              expectedUmask));
        } else {
          event.terms = format("event=0x06,umask=0x%" PRIx64, expectedUmask);
        }
      }
      if (refused) {
        // Reported above.
      } else if (event.terms.empty()) {
        t.problems.push_back(format(
            "cannot read the encoding of %s/%s",
            pmu->name.c_str(),
            name.c_str()));
      } else {
        const auto error = encodeTerms(pmu->path, event.terms, event.config);
        if (!error.empty()) {
          t.problems.push_back(format(
              "%s/%s: %s", pmu->name.c_str(), name.c_str(), error.c_str()));
          event.terms.clear();
        }
      }
      event.scaleText =
          readFile(eventsPath + scaleName + ".scale").value_or("");
      event.unit = readFile(eventsPath + scaleName + ".unit").value_or("");
      event.bytesPerCount = bytesPerCount(event.scaleText, event.unit);
      if (event.bytesPerCount == 0 && !event.terms.empty()) {
        t.problems.push_back(format(
            "%s/%s: scale '%s' unit '%s' is not a whole number of bytes",
            pmu->name.c_str(),
            scaleName.c_str(),
            event.scaleText.c_str(),
            event.unit.c_str()));
      }
      t.events.push_back(event);
    }
    ++boxIndex;
  }
}

std::string joinInts(const std::vector<int>& values) {
  // Collapses runs: 0-3,8.
  std::string text;
  for (size_t i = 0; i < values.size();) {
    size_t j{i};
    while (j + 1 < values.size() && values[j + 1] == values[j] + 1) {
      ++j;
    }
    if (!text.empty()) {
      text += ",";
    }
    text +=
        j > i ? format("%d-%d", values[i], values[j]) : format("%d", values[i]);
    i = j + 1;
  }
  return text;
}

std::string affinityText() {
  cpu_set_t set;
  CPU_ZERO(&set);
  if (sched_getaffinity(0, sizeof(set), &set) != 0) {
    return "unknown: " + errnoText(errno);
  }
  std::vector<int> cpus;
  for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
    if (CPU_ISSET(cpu, &set)) {
      cpus.push_back(cpu);
    }
  }
  return joinInts(cpus);
}

// Returns the L3 size of 'cpu' in bytes, 0 if unknown.
uint64_t l3Bytes(int cpu) {
  for (int index = 0; index < 8; ++index) {
    const auto base = format(
        "%s/devices/system/cpu/cpu%d/cache/index%d/",
        flags.sysfsRoot.c_str(),
        cpu,
        index);
    if (readFile(base + "level").value_or("") != "3") {
      continue;
    }
    auto text = readFile(base + "size").value_or("");
    uint64_t multiplier{1};
    if (!text.empty() && (text.back() == 'K' || text.back() == 'M')) {
      multiplier = text.back() == 'K' ? 1 << 10 : 1 << 20;
      text.pop_back();
    }
    uint64_t value;
    if (parseUnsigned(text, value)) {
      return value * multiplier;
    }
  }
  return 0;
}

void printTopology() {
  const auto& t = topology;
  utsname name;
  uname(&name);
  info("kernel", format("%s %s", name.release, name.version));
  std::string model{"unknown"};
  if (const auto cpuinfo = readFile(flags.cpuinfo)) {
    const auto at = cpuinfo->find("model name");
    if (at != std::string::npos) {
      const auto colon = cpuinfo->find(':', at);
      model = trim(
          cpuinfo->substr(colon + 1, cpuinfo->find('\n', colon) - colon - 1));
    }
  }
  info("cpu_model", model);
  info(
      "cpu_family_model",
      format(
          "family %d model %d%s",
          topology.cpuFamily,
          topology.cpuModel,
          topology.cpuFamily == 6 && topology.cpuModel == 173
              ? " (Granite Rapids)"
              : " (not Granite Rapids: no raw SCH1 event)"));
  info("package", str(flags.package));
  info(
      "package_cpus",
      t.packageCpus.empty() ? "none found" : joinInts(t.packageCpus));
  info("pmu_cpumask_cpu", str(t.pmuCpu));
  info(
      "perf_event_paranoid",
      readFile("/proc/sys/kernel/perf_event_paranoid").value_or("unreadable"));
  std::string capEff{"unknown"};
  if (const auto status = readFile("/proc/self/status")) {
    const auto at = status->find("CapEff:");
    if (at != std::string::npos) {
      capEff = trim(status->substr(at + 7, status->find('\n', at) - at - 7));
    }
  }
  info("cap_eff", capEff);
  info("affinity_at_start", affinityText());
  info("sysfs_root", flags.sysfsRoot);
  if (fakeEnabled) {
    info(
        "FAKE_COUNTERS",
        "mode " + flags.fakePerf +
            ": self-test only, no line below is a measurement");
  }

  info("num_imc_pmus", str(t.pmus.size()));
  info("num_boxes_on_package", str(t.boxes.size()));
  std::set<int> otherPackages;
  for (const auto& pmu : t.pmus) {
    std::string packages;
    for (const auto package : pmu.cpumaskPackages) {
      packages += (packages.empty() ? "" : ",") + str(package);
      if (package != flags.package) {
        otherPackages.insert(package);
      }
    }
    printf(
        "PMU %s type=%u cpumask=%s cpumask_packages=%s cpu_for_package_%d=%d\n",
        pmu.name.c_str(),
        pmu.type,
        pmu.cpumaskText.c_str(),
        packages.c_str(),
        flags.package,
        pmu.cpu);
    csvWrite(
        {{"record", "pmu"},
         {"pmu", pmu.name},
         {"type", ustr(pmu.type)},
         {"cpu", str(pmu.cpu)},
         {"note", "cpumask=" + pmu.cpumaskText + " packages=" + packages}});
  }
  if (!otherPackages.empty()) {
    std::string list;
    for (const auto package : otherPackages) {
      list += (list.empty() ? "" : ",") + str(package);
    }
    info(
        "other_packages_in_cpumask",
        list +
            " (each PMU name also has a box on these packages; this run opens "
            "events only on the cpumask CPU of package " +
            str(flags.package) + ")");
  } else {
    info("other_packages_in_cpumask", "none");
  }
  if (static_cast<int>(t.boxes.size()) != flags.expectBoxes) {
    info(
        "BOX_COUNT_MISMATCH",
        format(
            "found %zu boxes on package %d, --expect-boxes is %d: every "
            "layout will be INVALID",
            t.boxes.size(),
            flags.package,
            flags.expectBoxes));
  }

  // Encodings, one line per distinct event; the boxes that share it listed.
  std::map<std::string, std::vector<int>> encodings;
  for (const auto& event : t.events) {
    encodings[format(
                  "%s name=%s terms=%s type_config=%s scale=%s unit=%s "
                  "bytes_per_count=%" PRIu64 "%s",
                  event.label.c_str(),
                  event.eventName.c_str(),
                  event.terms.c_str(),
                  hex(event.config).c_str(),
                  event.scaleText.c_str(),
                  event.unit.c_str(),
                  event.bytesPerCount,
                  event.scaleAssumed ? " (scale assumed from SCH0)" : "")]
        .push_back(event.box);
  }
  for (const auto& [text, boxes] : encodings) {
    printf("ENC %s boxes=%s\n", text.c_str(), joinInts(boxes).c_str());
  }
  // The encodings the v6.8 source and mainline 6a8a48644c4b give.
  for (const auto& event : t.events) {
    const uint64_t expected =
        (event.isWrite ? 0xf000 : 0xcf00) | (event.sched == 0 ? 0x05 : 0x06);
    if (!event.terms.empty() && event.config != expected) {
      printf(
          "ENC WARNING %s %s config %s differs from the expected %s\n",
          event.pmu.c_str(),
          event.label.c_str(),
          hex(event.config).c_str(),
          hex(expected).c_str());
    }
  }
  for (const auto& event : t.events) {
    csvWrite(
        {{"record", "encoding"},
         {"pmu", event.pmu},
         {"box", str(event.box)},
         {"cpu", str(event.cpu)},
         {"sched", str(event.sched)},
         {"direction", event.isWrite ? "write" : "read"},
         {"event", event.eventName},
         {"encoding_source", event.terms},
         {"type", ustr(event.type)},
         {"config", hex(event.config)},
         {"scale", event.scaleText},
         {"unit", event.unit},
         {"bytes_per_count", ustr(event.bytesPerCount)},
         {"note", event.scaleAssumed ? "scale assumed from SCH0" : ""}});
  }

  // B11: any free-running IMC PMU and its events.
  bool anyFreeRunning{false};
  const auto devicesPath = flags.sysfsRoot + "/bus/event_source/devices";
  for (const auto& name : listDirectory(devicesPath)) {
    if (name.rfind("uncore_imc_free_running", 0) == 0) {
      anyFreeRunning = true;
      std::string events;
      for (const auto& event :
           listDirectory(devicesPath + "/" + name + "/events")) {
        events += (events.empty() ? "" : " ") + event;
      }
      info("B11_free_running_pmu", name + " events: " + events);
    }
  }
  if (!anyFreeRunning) {
    info("B11_free_running_pmu", "none");
  }

  // NUMA nodes: memory size and CPUs. Readable without root.
  const auto nodesPath = flags.sysfsRoot + "/devices/system/node";
  for (const auto& name : listDirectory(nodesPath)) {
    const auto node = numberedName(name, "node");
    if (!node.has_value()) {
      continue;
    }
    std::string memTotal{"unknown"};
    if (const auto meminfo = readFile(nodesPath + "/" + name + "/meminfo")) {
      const auto at = meminfo->find("MemTotal:");
      if (at != std::string::npos) {
        memTotal =
            trim(meminfo->substr(at + 9, meminfo->find('\n', at) - at - 9));
      }
    }
    const auto cpulist =
        readFile(nodesPath + "/" + name + "/cpulist").value_or("");
    std::vector<int> cpus;
    std::set<int> packages;
    if (parseCpuList(cpulist, cpus)) {
      for (const auto cpu : cpus) {
        packages.insert(packageOfCpu(cpu));
      }
    }
    std::string packageList;
    for (const auto package : packages) {
      packageList += (packageList.empty() ? "" : ",") + str(package);
    }
    printf(
        "NODE node%d mem_total=%s cpus=%s packages=%s%s\n",
        *node,
        memTotal.c_str(),
        cpulist.empty() ? "none" : cpulist.c_str(),
        packageList.empty() ? "none" : packageList.c_str(),
        cpulist.empty() ? " (memory only, such as CXL)" : "");
  }

  for (const auto& problem : t.problems) {
    info("DISCOVERY_PROBLEM", problem);
  }
}

// ---------------------------------------------------------------------------
// Layouts: sets of open events and how one snapshot reads them.

constexpr uint64_t kTimes{
    PERF_FORMAT_TOTAL_TIME_ENABLED | PERF_FORMAT_TOTAL_TIME_RUNNING};
constexpr int kMaxEvents{64};

struct Counter {
  const EventSpec* spec{nullptr};
  int fd{-1};
  uint64_t id{0};
  // Index of the group in Layout::groups, -1 for a single fd.
  int group{-1};
  bool isLeader{false};
  uint64_t readFormat{0};
};

struct Group {
  int fd{-1};
  // First counter of the group in Layout::counters and how many it has.
  int first{0};
  int size{0};
};

struct Layout {
  std::string name;
  bool grouped{false};
  bool withTimes{false};
  // In read order.
  std::vector<Counter> counters;
  std::vector<Group> groups;
  int numRequested{0};
  int numFailedOpens{0};
  int firstOpenErrno{0};
  std::string firstOpenFailure;
  // Empty if every requested event opened on the expected number of boxes.
  std::string invalidReason;
};

struct Reading {
  uint64_t value{0};
  uint64_t enabled{0};
  uint64_t running{0};
};

void closeLayout(Layout& layout) {
  for (const auto& counter : layout.counters) {
    perfClose(counter.fd);
  }
  layout.counters.clear();
  layout.groups.clear();
}

std::string readFormatText(uint64_t readFormat) {
  if (readFormat == 0) {
    return "0";
  }
  std::string text;
  const std::pair<uint64_t, const char*> bits[] = {
      {PERF_FORMAT_GROUP, "GROUP"},
      {PERF_FORMAT_ID, "ID"},
      {PERF_FORMAT_TOTAL_TIME_ENABLED, "ENABLED"},
      {PERF_FORMAT_TOTAL_TIME_RUNNING, "RUNNING"},
  };
  for (const auto& [bit, name] : bits) {
    if (readFormat & bit) {
      text += (text.empty() ? "" : "|") + std::string(name);
    }
  }
  return text;
}

// Opens 'sets' of events. Grouped: each set is one group. Its leader is
// pinned and opened disabled, the siblings are added unpinned (the kernel
// allows only the leader to be pinned), and the group is enabled as a whole.
// Otherwise every event is its own pinned fd.
Layout openLayout(
    const std::string& name,
    const std::vector<std::vector<const EventSpec*>>& sets,
    bool grouped,
    bool withTimes,
    const std::string& caseName) {
  Layout layout;
  layout.name = name;
  layout.grouped = grouped;
  layout.withTimes = withTimes || grouped;
  std::set<int> boxes;
  std::string enableFailure;
  for (const auto& set : sets) {
    Group group;
    group.first = layout.counters.size();
    bool leaderTried{false};
    for (const auto* spec : set) {
      ++layout.numRequested;
      const bool isLeader = !grouped || !leaderTried;
      leaderTried = true;
      const uint64_t readFormat = grouped
          ? (isLeader ? kTimes | PERF_FORMAT_GROUP | PERF_FORMAT_ID
                      : static_cast<uint64_t>(PERF_FORMAT_ID))
          : (withTimes ? kTimes : 0);
      int fd{-EINVAL};
      if (spec->terms.empty()) {
        // No encoding: reported by discovery.
        fd = -ENOENT;
      } else if (grouped && !isLeader && group.fd < 0) {
        // The leader failed; a sibling has nothing to join.
        fd = -ECANCELED;
      } else {
        fd = perfOpen(
            spec->type,
            spec->config,
            spec->cpu,
            grouped && !isLeader ? group.fd : -1,
            isLeader,
            grouped && isLeader,
            readFormat);
      }
      const int error = fd < 0 ? -fd : 0;
      csvWrite(
          {{"record", "open"},
           {"case", caseName},
           {"layout", name},
           {"pmu", spec->pmu},
           {"box", str(spec->box)},
           {"cpu", str(spec->cpu)},
           {"sched", str(spec->sched)},
           {"direction", spec->isWrite ? "write" : "read"},
           {"event", spec->eventName},
           {"type", ustr(spec->type)},
           {"config", hex(spec->config)},
           {"bytes_per_count", ustr(spec->bytesPerCount)},
           {"errno", str(error)},
           {"valid", error == 0 ? "1" : "0"},
           {"note",
            format(
                "%s position %d in set, pinned=%d, read_format=%s",
                grouped ? (isLeader ? "leader" : "sibling") : "single",
                group.size + 1,
                isLeader ? 1 : 0,
                readFormatText(readFormat).c_str())}});
      if (fd < 0) {
        if (layout.numFailedOpens++ == 0) {
          layout.firstOpenErrno = error;
          layout.firstOpenFailure = format(
              "%s %s (%s, event %d of its %s) on CPU %d: %s",
              spec->pmu.c_str(),
              spec->label.c_str(),
              hex(spec->config).c_str(),
              group.size + 1,
              grouped ? "group" : "set",
              spec->cpu,
              errnoText(error).c_str());
        }
        continue;
      }
      if (grouped && isLeader) {
        group.fd = fd;
      }
      Counter counter;
      counter.spec = spec;
      counter.fd = fd;
      counter.id = perfId(fd);
      counter.group = grouped ? static_cast<int>(layout.groups.size()) : -1;
      counter.isLeader = isLeader;
      counter.readFormat = readFormat;
      layout.counters.push_back(counter);
      ++group.size;
      boxes.insert(spec->box);
    }
    if (grouped && group.size > 0) {
      const int error = perfEnableGroup(group.fd);
      if (error != 0 && enableFailure.empty()) {
        enableFailure = format(
            "PERF_EVENT_IOC_ENABLE of the group on %s: %s",
            set[0]->pmu.c_str(),
            errnoText(error).c_str());
      }
      layout.groups.push_back(group);
    }
  }
  printf(
      "OPEN case=%s layout=%s kind=%s requested=%d opened=%zu failed=%d "
      "boxes=%zu\n",
      caseName.c_str(),
      name.c_str(),
      grouped ? "groups" : "single_fds",
      layout.numRequested,
      layout.counters.size(),
      layout.numFailedOpens,
      boxes.size());
  for (const auto& counter : layout.counters) {
    const auto& spec = *counter.spec;
    printf(
        "COUNTER case=%s layout=%s pmu=%s box=%d %s event=%s type=%u "
        "config=%s cpu=%d group=%d role=%s pinned=%d read_format=%s "
        "bytes_per_count=%" PRIu64 " id=%" PRIu64 "\n",
        caseName.c_str(),
        name.c_str(),
        spec.pmu.c_str(),
        spec.box,
        spec.label.c_str(),
        spec.eventName.c_str(),
        spec.type,
        hex(spec.config).c_str(),
        spec.cpu,
        counter.group,
        grouped ? (counter.isLeader ? "leader" : "sibling") : "single",
        counter.isLeader ? 1 : 0,
        readFormatText(counter.readFormat).c_str(),
        spec.bytesPerCount,
        counter.id);
  }
  if (layout.numFailedOpens > 0) {
    printf(
        "OPEN case=%s layout=%s FIRST_FAILURE %s\n",
        caseName.c_str(),
        name.c_str(),
        layout.firstOpenFailure.c_str());
    layout.invalidReason = format(
        "%d of %d events did not open, first: %s",
        layout.numFailedOpens,
        layout.numRequested,
        layout.firstOpenFailure.c_str());
  } else if (!enableFailure.empty()) {
    printf(
        "OPEN case=%s layout=%s ENABLE_FAILURE %s\n",
        caseName.c_str(),
        name.c_str(),
        enableFailure.c_str());
    layout.invalidReason = enableFailure;
  }
  return layout;
}

// Reads every counter of the layout once. Returns false on a failed or short
// read, a group with the wrong number of members or an unexpected event id.
inline bool snapshot(const Layout& layout, Reading* readings) {
  uint64_t buffer[3 + 2 * 8];
  if (layout.grouped) {
    for (const auto& group : layout.groups) {
      const ssize_t size = (3 + 2 * group.size) * 8;
      if (perfRead(group.fd, buffer, sizeof(buffer)) != size ||
          buffer[0] != static_cast<uint64_t>(group.size)) {
        return false;
      }
      for (int i = 0; i < group.size; ++i) {
        auto& reading = readings[group.first + i];
        reading.value = buffer[3 + 2 * i];
        reading.enabled = buffer[1];
        reading.running = buffer[2];
        if (buffer[4 + 2 * i] != layout.counters[group.first + i].id) {
          return false;
        }
      }
    }
    return true;
  }
  const size_t size = layout.withTimes ? 24 : 8;
  const int numCounters = layout.counters.size();
  for (int i = 0; i < numCounters; ++i) {
    buffer[1] = 0;
    buffer[2] = 0;
    if (perfRead(layout.counters[i].fd, buffer, size) !=
        static_cast<ssize_t>(size)) {
      return false;
    }
    readings[i].value = buffer[0];
    readings[i].enabled = buffer[1];
    readings[i].running = buffer[2];
  }
  return true;
}

// The number of read system calls one snapshot of the layout makes.
int numReads(const Layout& layout) {
  return layout.grouped ? layout.groups.size() : layout.counters.size();
}

// Checks that the layout is complete and that its events count: two
// snapshots a short time apart must read the right length, have nonzero
// running time and running == enabled. Prints the CHECK line and sets
// 'invalidReason'.
void checkLayout(
    Layout& layout,
    const std::string& caseName,
    bool fullCoverage) {
  std::string reason = layout.invalidReason;
  std::set<int> boxes;
  for (const auto& counter : layout.counters) {
    boxes.insert(counter.spec->box);
  }
  if (reason.empty() && fullCoverage &&
      static_cast<int>(boxes.size()) != flags.expectBoxes) {
    reason = format(
        "events on %zu boxes, expected %d", boxes.size(), flags.expectBoxes);
  }
  std::string timeCheck{"not available with read_format 0"};
  if (!layout.counters.empty()) {
    Reading first[kMaxEvents];
    Reading second[kMaxEvents];
    const bool firstOk = snapshot(layout, first);
    const auto deadline = nowNanos() + 2'000'000;
    while (nowNanos() < deadline) {
    }
    const bool secondOk = snapshot(layout, second);
    if (!firstOk || !secondOk) {
      if (reason.empty()) {
        reason =
            "a read failed, was short or returned end of file (an event in "
            "error state: a pinned event the kernel could not schedule)";
      }
    } else if (layout.withTimes) {
      int numMultiplexed{0};
      int numNotRunning{0};
      for (size_t i = 0; i < layout.counters.size(); ++i) {
        const auto enabled = second[i].enabled - first[i].enabled;
        const auto running = second[i].running - first[i].running;
        numNotRunning += running == 0 ? 1 : 0;
        numMultiplexed +=
            (running != enabled || second[i].running != second[i].enabled) ? 1
                                                                           : 0;
      }
      timeCheck = format(
          "multiplexed=%d not_running=%d of %zu",
          numMultiplexed,
          numNotRunning,
          layout.counters.size());
      if (reason.empty() && (numMultiplexed > 0 || numNotRunning > 0)) {
        reason =
            "time_running != time_enabled or zero running time: " + timeCheck;
      }
    }
  } else if (reason.empty()) {
    reason = "no event opened";
  }
  layout.invalidReason = reason;
  numInvalidLayouts += reason.empty() ? 0 : 1;
  printf(
      "CHECK case=%s layout=%s %s opened=%zu/%d boxes=%zu/%d times: %s%s%s\n",
      caseName.c_str(),
      layout.name.c_str(),
      reason.empty() ? "PASS" : "FAIL INVALID",
      layout.counters.size(),
      layout.numRequested,
      boxes.size(),
      flags.expectBoxes,
      timeCheck.c_str(),
      reason.empty() ? "" : " reason: ",
      reason.c_str());
  csvWrite(
      {{"record", "check"},
       {"case", caseName},
       {"layout", layout.name},
       {"valid", reason.empty() ? "1" : "0"},
       {"errno", str(layout.firstOpenErrno)},
       {"note", reason.empty() ? timeCheck : reason}});
}

// Returns the event sets of a named layout over all boxes of the package.
bool layoutSets(
    const std::string& name,
    std::vector<std::vector<const EventSpec*>>& sets,
    bool& grouped,
    bool& withTimes) {
  const auto& events = topology.events;
  const int numBoxes = topology.boxes.size();
  sets.clear();
  grouped = name == "g2" || name == "g4";
  withTimes = name != "l16" && name != "l32raw";
  const int perBox = (name == "l16" || name == "l16t" || name == "g2") ? 2 : 4;
  if (name != "l16" && name != "l16t" && name != "l32" && name != "l32raw" &&
      name != "g2" && name != "g4") {
    return false;
  }
  for (int box = 0; box < numBoxes; ++box) {
    std::vector<const EventSpec*> set;
    for (int i = 0; i < perBox; ++i) {
      set.push_back(&events[box * 4 + i]);
    }
    if (grouped) {
      sets.push_back(set);
    } else {
      for (const auto* spec : set) {
        sets.push_back({spec});
      }
    }
  }
  return true;
}

// ---------------------------------------------------------------------------
// Timing.

// Returns the CAL (function call interrupt) counts of 'cpus' from
// /proc/interrupts, -1 where unknown.
std::vector<int64_t> readCal(const std::vector<int>& cpus) {
  std::vector<int64_t> counts(cpus.size(), -1);
  FILE* file = fopen("/proc/interrupts", "r");
  if (file == nullptr) {
    return counts;
  }
  std::vector<int> columns;
  char* line{nullptr};
  size_t capacity{0};
  bool isHeader{true};
  while (getline(&line, &capacity, file) > 0) {
    if (isHeader) {
      isHeader = false;
      for (char* token = strtok(line, " \t\n"); token != nullptr;
           token = strtok(nullptr, " \t\n")) {
        columns.push_back(strncmp(token, "CPU", 3) == 0 ? atoi(token + 3) : -1);
      }
      continue;
    }
    char* cursor = line;
    while (*cursor == ' ') {
      ++cursor;
    }
    if (strncmp(cursor, "CAL:", 4) != 0) {
      continue;
    }
    cursor += 4;
    for (const auto column : columns) {
      char* end;
      const auto value = strtoll(cursor, &end, 10);
      if (end == cursor) {
        break;
      }
      cursor = end;
      for (size_t i = 0; i < cpus.size(); ++i) {
        if (cpus[i] == column) {
          counts[i] = value;
        }
      }
    }
    break;
  }
  free(line);
  fclose(file);
  return counts;
}

struct TimingSummary {
  std::string name;
  std::string description;
  int numReads{0};
  double minNanos{0};
  double medianNanos{0};
  double meanNanos{0};
  double maxNanos{0};
  // Of the single iterations of all repetitions, each timed by itself.
  double innerMeanNanos{0};
  double innerP50Nanos{0};
  double innerP99Nanos{0};
  double innerMaxNanos{0};
  bool valid{false};
  std::string note;
};

std::vector<TimingSummary> timingSummaries;

double median(std::vector<double> values) {
  if (values.empty()) {
    return 0;
  }
  std::sort(values.begin(), values.end());
  const auto middle = values.size() / 2;
  return values.size() % 2 == 1 ? values[middle]
                                : (values[middle - 1] + values[middle]) / 2;
}

uint64_t sink{0};

void idle(int64_t nanos);

// Times 'reps' loops of 'iters' calls of 'body', which returns false on a
// failed read, after a warm-up block that is dropped. Each iteration is also
// timed by itself with two clock reads, as the Velox reader brackets a
// snapshot. Prints every repetition; the minimum, median, mean and maximum of
// the repetitions; and the mean, median, 99th percentile and maximum of the
// single iterations.
template <typename Body>
TimingSummary timeLoop(
    const std::string& caseName,
    const std::string& name,
    const std::string& description,
    int numReadsPerIteration,
    int64_t iters,
    int reps,
    const std::string& invalidReason,
    Body body,
    const CsvRow& extra = {}) {
  const std::vector<int> cpus = {
      topology.pmuCpu, flags.callerCpu, flags.otherCpu};
  // Touched here so that no page fault falls into a timed loop.
  std::vector<uint32_t> inner(static_cast<size_t>(iters) * reps, 0);
  std::vector<double> perIteration;
  int64_t numFailed{0};
  bool moved{false};
  const int64_t warmupIters = std::min<int64_t>(iters, 10'000);
  for (int64_t i = 0; i < warmupIters; ++i) {
    numFailed += body() ? 0 : 1;
  }
  for (int rep = 0; rep < reps; ++rep) {
    uint32_t* slots = inner.data() + static_cast<size_t>(rep) * iters;
    const auto calBefore = readCal(cpus);
    const int cpuBefore = sched_getcpu();
    const auto begin = nowNanos();
    for (int64_t i = 0; i < iters; ++i) {
      const auto iterationBegin = nowNanos();
      numFailed += body() ? 0 : 1;
      slots[i] = std::min<int64_t>(nowNanos() - iterationBegin, UINT32_MAX);
    }
    const auto end = nowNanos();
    const int cpuAfter = sched_getcpu();
    const auto calAfter = readCal(cpus);
    const double nanos = static_cast<double>(end - begin) / iters;
    perIteration.push_back(nanos);
    moved |= cpuBefore != cpuAfter;
    auto calDelta = [&](int i) {
      return calBefore[i] < 0 || calAfter[i] < 0
          ? std::string("na")
          : str(calAfter[i] - calBefore[i]);
    };
    printf(
        "REP case=%s name=%s rep=%d ns_per_iter=%.1f iters=%" PRId64
        " reads_per_iter=%d cpu_before=%d cpu_after=%d cal_delta_pmu_cpu%d=%s "
        "cal_delta_caller_cpu%d=%s cal_delta_other_cpu%d=%s failed_iters=%" PRId64
        "\n",
        caseName.c_str(),
        name.c_str(),
        rep,
        nanos,
        iters,
        numReadsPerIteration,
        cpuBefore,
        cpuAfter,
        cpus[0],
        calDelta(0).c_str(),
        cpus[1],
        calDelta(1).c_str(),
        cpus[2],
        calDelta(2).c_str(),
        numFailed);
    CsvRow row = extra;
    row.insert(
        {{"record", "timing"},
         {"case", caseName},
         {"layout", name},
         {"rep", str(rep)},
         {"ns_per_iter", format("%.2f", nanos)},
         {"iters", str(iters)},
         {"num_reads", str(numReadsPerIteration)},
         {"cpu_before", str(cpuBefore)},
         {"cpu_after", str(cpuAfter)},
         {"cal_pmu_cpu", calDelta(0)},
         {"cal_caller_cpu", calDelta(1)},
         {"cal_other_cpu", calDelta(2)},
         {"valid", invalidReason.empty() && numFailed == 0 ? "1" : "0"},
         {"note", invalidReason}});
    csvWrite(row);
  }
  TimingSummary summary;
  summary.name = name;
  summary.description = description;
  summary.numReads = numReadsPerIteration;
  summary.minNanos =
      *std::min_element(perIteration.begin(), perIteration.end());
  summary.maxNanos =
      *std::max_element(perIteration.begin(), perIteration.end());
  summary.medianNanos = median(perIteration);
  for (const auto nanos : perIteration) {
    summary.meanNanos += nanos / perIteration.size();
  }
  std::sort(inner.begin(), inner.end());
  double innerSum{0};
  for (const auto nanos : inner) {
    innerSum += nanos;
  }
  summary.innerMeanNanos = innerSum / inner.size();
  summary.innerP50Nanos = inner[inner.size() / 2];
  summary.innerP99Nanos = inner[(inner.size() * 99 + 99) / 100 - 1];
  summary.innerMaxNanos = inner.back();
  summary.valid = invalidReason.empty() && numFailed == 0;
  summary.note = !invalidReason.empty()
      ? invalidReason
      : (numFailed > 0 ? format("%" PRId64 " failed iterations", numFailed)
                       : "");
  printf(
      "TIME case=%s name=%s %s min_ns=%.1f median_ns=%.1f mean_ns=%.1f "
      "max_ns=%.1f reads_per_iter=%d median_ns_per_read=%.1f "
      "iteration_mean_ns=%.1f iteration_p50_ns=%.0f iteration_p99_ns=%.0f "
      "iteration_max_ns=%.0f warmup_iters_dropped=%" PRId64 "%s%s%s | %s\n",
      caseName.c_str(),
      name.c_str(),
      summary.valid ? "VALID" : "INVALID",
      summary.minNanos,
      summary.medianNanos,
      summary.meanNanos,
      summary.maxNanos,
      numReadsPerIteration,
      numReadsPerIteration > 0 ? summary.medianNanos / numReadsPerIteration
                               : 0.0,
      summary.innerMeanNanos,
      summary.innerP50Nanos,
      summary.innerP99Nanos,
      summary.innerMaxNanos,
      warmupIters,
      moved ? " CPU_CHANGED_DURING_LOOP" : "",
      summary.note.empty() ? "" : " reason: ",
      summary.note.c_str(),
      description.c_str());
  CsvRow row = extra;
  row.insert(
      {{"record", "timing_summary"},
       {"case", caseName},
       {"layout", name},
       {"ns_per_iter", format("%.2f", summary.medianNanos)},
       {"iters", str(iters)},
       {"num_reads", str(numReadsPerIteration)},
       {"valid", summary.valid ? "1" : "0"},
       {"note",
        format(
            "min_ns=%.1f median_ns=%.1f mean_ns=%.1f max_ns=%.1f "
            "iteration_mean_ns=%.1f iteration_p50_ns=%.0f "
            "iteration_p99_ns=%.0f iteration_max_ns=%.0f reps=%d "
            "warmup_iters_dropped=%" PRId64 " %s",
            summary.minNanos,
            summary.medianNanos,
            summary.meanNanos,
            summary.maxNanos,
            summary.innerMeanNanos,
            summary.innerP50Nanos,
            summary.innerP99Nanos,
            summary.innerMaxNanos,
            reps,
            warmupIters,
            summary.note.c_str())}});
  csvWrite(row);
  return summary;
}

// One snapshot as the Velox reader takes it: the counter reads with the scale
// applied. The two clock reads around it are those of timeLoop. Fails on a
// failed read and on an event whose running time differs from its enabled
// time. Adding the bytes to the sink keeps the reads from being optimized
// away.
inline bool timedSnapshot(const Layout& layout) {
  Reading readings[kMaxEvents];
  bool ok = snapshot(layout, readings);
  uint64_t bytes{0};
  const int numCounters = layout.counters.size();
  for (int i = 0; i < numCounters; ++i) {
    bytes += readings[i].value * layout.counters[i].spec->bytesPerCount;
    ok = ok && readings[i].enabled == readings[i].running;
  }
  sink += bytes;
  return ok;
}

// Sums the bytes between two snapshots of the layout.
void bytesBetween(
    const Layout& layout,
    const Reading* before,
    const Reading* after,
    uint64_t& readBytes,
    uint64_t& writeBytes) {
  readBytes = 0;
  writeBytes = 0;
  for (size_t i = 0; i < layout.counters.size(); ++i) {
    const auto& spec = *layout.counters[i].spec;
    (spec.isWrite ? writeBytes : readBytes) +=
        (after[i].value - before[i].value) * spec.bytesPerCount;
  }
}

TimingSummary timeLayout(
    const std::string& caseName,
    Layout& layout,
    const std::string& description,
    int64_t iters,
    int reps,
    const CsvRow& extra = {}) {
  if (layout.counters.empty()) {
    TimingSummary summary;
    summary.name = layout.name;
    summary.description = description;
    summary.note = layout.invalidReason;
    printf(
        "TIME case=%s name=%s SKIPPED no event opened: %s | %s\n",
        caseName.c_str(),
        layout.name.c_str(),
        layout.invalidReason.c_str(),
        description.c_str());
    return summary;
  }
  // The counters' own traffic over the timing loops, against an idle window
  // right after them.
  Reading before[kMaxEvents];
  Reading after[kMaxEvents];
  Reading afterIdle[kMaxEvents];
  const bool beforeOk = snapshot(layout, before);
  const auto begin = nowNanos();
  const auto summary = timeLoop(
      caseName,
      layout.name,
      description,
      numReads(layout),
      iters,
      reps,
      layout.invalidReason,
      [&]() { return timedSnapshot(layout); },
      extra);
  const bool afterOk = snapshot(layout, after);
  const auto end = nowNanos();
  idle(std::min<int64_t>(end - begin, 200'000'000));
  const bool afterIdleOk = snapshot(layout, afterIdle);
  const auto idleEnd = nowNanos();
  if (beforeOk && afterOk && afterIdleOk) {
    uint64_t loopRead;
    uint64_t loopWrite;
    uint64_t idleRead;
    uint64_t idleWrite;
    bytesBetween(layout, before, after, loopRead, loopWrite);
    bytesBetween(layout, after, afterIdle, idleRead, idleWrite);
    const double loopSeconds = (end - begin) / 1e9;
    const double idleSeconds = (idleEnd - end) / 1e9;
    printf(
        "LOOPTRAFFIC case=%s name=%s loop_ns=%" PRId64
        " loop_read_bytes=%" PRIu64 " loop_write_bytes=%" PRIu64
        " loop_read_bytes_per_s=%.0f loop_write_bytes_per_s=%.0f idle_ns=%" PRId64
        " idle_read_bytes=%" PRIu64 " idle_write_bytes=%" PRIu64
        " idle_read_bytes_per_s=%.0f idle_write_bytes_per_s=%.0f | the "
        "events of this layout over its timing loops against an idle window "
        "after them\n",
        caseName.c_str(),
        layout.name.c_str(),
        end - begin,
        loopRead,
        loopWrite,
        loopRead / loopSeconds,
        loopWrite / loopSeconds,
        idleEnd - end,
        idleRead,
        idleWrite,
        idleRead / idleSeconds,
        idleWrite / idleSeconds);
    CsvRow row = extra;
    row.insert(
        {{"record", "loop_traffic"},
         {"case", caseName},
         {"layout", layout.name},
         {"window_ns", str(end - begin)},
         {"note",
          format(
              "loop_read_bytes=%" PRIu64 " loop_write_bytes=%" PRIu64
              " idle_ns=%" PRId64 " idle_read_bytes=%" PRIu64
              " idle_write_bytes=%" PRIu64,
              loopRead,
              loopWrite,
              idleEnd - end,
              idleRead,
              idleWrite)}});
    csvWrite(row);
  }
  return summary;
}

__attribute__((noinline)) ssize_t
stubRead(int fd, uint64_t* buffer, size_t size) {
  // Keeps the call and the store, without a system call.
  asm volatile("" : : "r"(fd), "r"(size) : "memory");
  buffer[0] = sink;
  return 8;
}

// ---------------------------------------------------------------------------
// Known transfers and windows.

struct Buffer {
  uint64_t* words{nullptr};
  size_t numBytes{0};
  // Sum of the words as filled.
  uint64_t checksum{0};
};

// Allocates and touches a buffer. Asks for transparent huge pages so that
// page table reads are a negligible part of the transfer.
Buffer allocateBuffer(size_t numBytes, uint64_t salt) {
  Buffer buffer;
  void* memory = mmap(
      nullptr,
      numBytes,
      PROT_READ | PROT_WRITE,
      MAP_PRIVATE | MAP_ANONYMOUS,
      -1,
      0);
  if (memory == MAP_FAILED) {
    info(
        "BUFFER_FAILED",
        format("mmap of %zu bytes: %s", numBytes, errnoText(errno).c_str()));
    return buffer;
  }
  madvise(memory, numBytes, MADV_HUGEPAGE);
  buffer.words = static_cast<uint64_t*>(memory);
  buffer.numBytes = numBytes;
  const size_t numWords = numBytes / 8;
  for (size_t i = 0; i < numWords; ++i) {
    const uint64_t word = (i + salt) * 0x9E3779B97F4A7C15ULL + 1;
    buffer.words[i] = word;
    buffer.checksum += word;
  }
  return buffer;
}

// Set if the pages of a buffer are on more than one NUMA node, or not on the
// node of --mem-node. Makes every known transfer INVALID.
std::string buffersInvalidReason;

// Returns the NUMA nodes of the buffer's pages as "node0=4096 node1=12", from
// a move_pages query of up to 4096 pages spread over the buffer. No root.
std::string bufferNodes(const Buffer& buffer) {
  constexpr size_t kPage{4096};
  const size_t numPages = buffer.numBytes / kPage;
  const size_t numSampled = std::min<size_t>(4096, numPages);
  if (numSampled == 0) {
    return "empty";
  }
  std::vector<void*> pages(numSampled);
  std::vector<int> status(numSampled, -1);
  for (size_t i = 0; i < numSampled; ++i) {
    pages[i] = reinterpret_cast<char*>(buffer.words) +
        (i * numPages / numSampled) * kPage;
  }
  if (syscall(
          SYS_move_pages,
          0,
          numSampled,
          pages.data(),
          nullptr,
          status.data(),
          0) != 0) {
    return "unknown: move_pages " + errnoText(errno);
  }
  std::map<int, int> histogram;
  for (const auto node : status) {
    ++histogram[node];
  }
  if (histogram.size() != 1 ||
      (flags.memNode >= 0 && histogram.begin()->first != flags.memNode)) {
    buffersInvalidReason =
        "the pages of a buffer are on more than one NUMA node or on the "
        "wrong node: bind the memory with numactl --membind or --mem-node";
  }
  std::string text;
  for (const auto& [node, count] : histogram) {
    text += format(
        "%s%s%d=%d",
        text.empty() ? "" : " ",
        node >= 0 ? "node" : "error",
        node >= 0 ? node : -node,
        count);
  }
  return text + format(" (of %zu sampled pages)", numSampled);
}

__attribute__((noinline)) uint64_t sweepRead(const Buffer& buffer) {
  const size_t numWords = buffer.numBytes / 8;
  uint64_t sum{0};
  for (size_t i = 0; i < numWords; ++i) {
    sum += buffer.words[i];
  }
  return sum;
}

__attribute__((noinline)) void sweepNonTemporalStore(
    Buffer& buffer,
    uint64_t salt) {
  const size_t numWords = buffer.numBytes / 8;
  auto* words = reinterpret_cast<long long*>(buffer.words);
  for (size_t i = 0; i < numWords; ++i) {
    _mm_stream_si64(words + i, static_cast<long long>(i + salt));
  }
  _mm_sfence();
}

// Writes every cache line of the buffer back to memory and drops it from the
// cache, so that the writes of sweepStore reach the memory bus inside the
// window instead of whenever the lines are evicted.
__attribute__((noinline, target("clflushopt"))) void flushWithClflushopt(
    const Buffer& buffer) {
  const char* bytes = reinterpret_cast<const char*>(buffer.words);
  for (size_t i = 0; i < buffer.numBytes; i += 64) {
    _mm_clflushopt(const_cast<char*>(bytes + i));
  }
  _mm_sfence();
}

__attribute__((noinline)) void flushWithClflush(const Buffer& buffer) {
  const char* bytes = reinterpret_cast<const char*>(buffer.words);
  for (size_t i = 0; i < buffer.numBytes; i += 64) {
    _mm_clflush(bytes + i);
  }
  _mm_sfence();
}

bool hasClflushopt() {
  unsigned int eax;
  unsigned int ebx{0};
  unsigned int ecx;
  unsigned int edx;
  return __get_cpuid_count(7, 0, &eax, &ebx, &ecx, &edx) != 0 &&
      (ebx & (1U << 23)) != 0;
}

// Ordinary 8-byte stores through a volatile pointer, which the compiler can
// turn neither into memset nor into non-temporal stores.
__attribute__((noinline)) void sweepStore(Buffer& buffer, uint64_t salt) {
  const size_t numWords = buffer.numBytes / 8;
  volatile uint64_t* words = buffer.words;
  for (size_t i = 0; i < numWords; ++i) {
    words[i] = i + salt;
  }
}

__attribute__((noinline)) uint64_t
sweepCopy(const Buffer& source, Buffer& target) {
  const size_t numWords = source.numBytes / 8;
  auto* words = reinterpret_cast<long long*>(target.words);
  uint64_t sum{0};
  for (size_t i = 0; i < numWords; ++i) {
    const uint64_t word = source.words[i];
    sum += word;
    _mm_stream_si64(words + i, static_cast<long long>(word));
  }
  _mm_sfence();
  return sum;
}

struct Work {
  std::string name;
  uint64_t expectedRead{0};
  uint64_t expectedWrite{0};
  // Duration of the calibration run, the length of the idle windows.
  int64_t nanos{0};
};

Buffer sourceBuffer;
Buffer targetBuffer;
Buffer evictBuffer;

// Runs the transfer. Returns the checksum of what it read, or the expected
// checksum for a transfer that reads nothing.
uint64_t runWork(const Work& work, uint64_t salt) {
  uint64_t checksum = sourceBuffer.checksum;
  if (work.name == "read") {
    checksum = sweepRead(sourceBuffer);
  } else if (work.name == "ntstore") {
    sweepNonTemporalStore(targetBuffer, salt);
  } else if (work.name == "store") {
    sweepStore(targetBuffer, salt);
    if (hasClflushopt()) {
      flushWithClflushopt(targetBuffer);
    } else {
      flushWithClflush(targetBuffer);
    }
  } else if (work.name == "copy") {
    checksum = sweepCopy(sourceBuffer, targetBuffer);
  }
  fakeAccount(work.expectedRead, work.expectedWrite);
  return checksum;
}

void idle(int64_t nanos) {
  if (flags.idleMode == "sleep") {
    timespec duration{nanos / 1'000'000'000, nanos % 1'000'000'000};
    nanosleep(&duration, nullptr);
    return;
  }
  const auto deadline = nowNanos() + nanos;
  while (nowNanos() < deadline) {
  }
}

struct WindowResult {
  bool valid{false};
  std::string invalidReason;
  int64_t windowNanos{0};
  int64_t snapshotNanosBefore{0};
  int64_t snapshotNanosAfter{0};
  int cpuBefore{-1};
  int cpuAfter{-1};
  uint64_t checksum{0};
  // Raw count deltas summed over the boxes, by direction and scheduler.
  uint64_t rawRead[2]{0, 0};
  uint64_t rawWrite[2]{0, 0};
  // The same converted to bytes with each event's bytes per count.
  uint64_t bytesRead[2]{0, 0};
  uint64_t bytesWrite[2]{0, 0};
};

// Takes a snapshot, runs 'body', takes another, and prints and records every
// event. 'printEvents' selects the per-event text lines; the CSV always has
// them.
template <typename Body>
WindowResult measureWindow(
    const Layout& layout,
    const CsvRow& context,
    const std::string& tag,
    bool printEvents,
    Body body) {
  WindowResult result;
  Reading before[kMaxEvents];
  Reading after[kMaxEvents];
  result.cpuBefore = sched_getcpu();
  const auto t0 = nowNanos();
  const bool beforeOk = snapshot(layout, before);
  const auto t1 = nowNanos();
  result.checksum = body();
  const auto t2 = nowNanos();
  const bool afterOk = snapshot(layout, after);
  const auto t3 = nowNanos();
  result.cpuAfter = sched_getcpu();
  result.windowNanos = t2 - t1;
  result.snapshotNanosBefore = t1 - t0;
  result.snapshotNanosAfter = t3 - t2;

  std::string reason = layout.invalidReason;
  if (reason.empty() && (!beforeOk || !afterOk)) {
    reason = "a snapshot read failed, was short or returned end of file";
  }
  const int numBoxes = topology.boxes.size();
  std::vector<uint64_t> boxRead(numBoxes, 0);
  std::vector<uint64_t> boxWrite(numBoxes, 0);
  // Raw count deltas per box: rd0, wr0, rd1, wr1.
  std::vector<uint64_t> boxRaw(numBoxes * 4, 0);
  int numMultiplexed{0};
  for (size_t i = 0; i < layout.counters.size(); ++i) {
    const auto& spec = *layout.counters[i].spec;
    const bool ok = beforeOk && afterOk;
    const uint64_t delta = ok ? after[i].value - before[i].value : 0;
    const uint64_t enabled = ok ? after[i].enabled - before[i].enabled : 0;
    const uint64_t running = ok ? after[i].running - before[i].running : 0;
    const uint64_t bytes = delta * spec.bytesPerCount;
    if (ok && layout.withTimes &&
        (enabled != running || running == 0 ||
         after[i].enabled != after[i].running)) {
      ++numMultiplexed;
    }
    (spec.isWrite ? result.rawWrite : result.rawRead)[spec.sched] += delta;
    (spec.isWrite ? result.bytesWrite : result.bytesRead)[spec.sched] += bytes;
    (spec.isWrite ? boxWrite : boxRead)[spec.box] += bytes;
    boxRaw[spec.box * 4 + spec.sched * 2 + (spec.isWrite ? 1 : 0)] += delta;
    if (printEvents) {
      printf(
          "EVENT %s pmu=%s box=%d %s id=%" PRIu64
          " type=%u config=%s scale=%s "
          "unit=%s raw_before=%" PRIu64 " raw_after=%" PRIu64
          " raw_delta=%" PRIu64 " enabled_delta_ns=%" PRIu64
          " running_delta_ns=%" PRIu64 " bytes_converted(raw_delta*%" PRIu64
          ")=%" PRIu64 "\n",
          tag.c_str(),
          spec.pmu.c_str(),
          spec.box,
          spec.label.c_str(),
          layout.counters[i].id,
          spec.type,
          hex(spec.config).c_str(),
          spec.scaleText.c_str(),
          spec.unit.c_str(),
          before[i].value,
          after[i].value,
          delta,
          enabled,
          running,
          spec.bytesPerCount,
          bytes);
    }
    CsvRow row = context;
    row.insert(
        {{"record", "event"},
         {"pmu", spec.pmu},
         {"box", str(spec.box)},
         {"cpu", str(spec.cpu)},
         {"sched", str(spec.sched)},
         {"direction", spec.isWrite ? "write" : "read"},
         {"event", spec.eventName},
         {"encoding_source", spec.terms},
         {"type", ustr(spec.type)},
         {"config", hex(spec.config)},
         {"event_id", ustr(layout.counters[i].id)},
         {"scale", spec.scaleText},
         {"unit", spec.unit},
         {"bytes_per_count", ustr(spec.bytesPerCount)},
         {"raw_before", ustr(before[i].value)},
         {"raw_after", ustr(after[i].value)},
         {"raw_delta", ustr(delta)},
         {"enabled_delta", layout.withTimes ? ustr(enabled) : ""},
         {"running_delta", layout.withTimes ? ustr(running) : ""},
         {"bytes_converted", ustr(bytes)},
         {"valid", ok ? "1" : "0"}});
    csvWrite(row);
  }
  if (reason.empty() && numMultiplexed > 0) {
    reason = format(
        "%d events with time_running != time_enabled or zero running time",
        numMultiplexed);
  }
  if (reason.empty() &&
      (result.cpuBefore != result.cpuAfter ||
       packageOfCpu(result.cpuAfter) != flags.package)) {
    reason = format(
        "the thread must stay on one CPU of package %d: CPU %d before, %d "
        "after",
        flags.package,
        result.cpuBefore,
        result.cpuAfter);
  }
  if (reason.empty() && !layout.withTimes) {
    reason = "read_format 0: enabled and running times cannot be checked";
  }
  result.valid = reason.empty();
  result.invalidReason = reason;

  const uint64_t totalRead = result.bytesRead[0] + result.bytesRead[1];
  const uint64_t totalWrite = result.bytesWrite[0] + result.bytesWrite[1];
  for (int box = 0; box < numBoxes; ++box) {
    printf(
        "BOX %s box=%d pmu=%s raw_rd0=%" PRIu64 " raw_wr0=%" PRIu64
        " raw_rd1=%" PRIu64 " raw_wr1=%" PRIu64 " read_bytes=%" PRIu64
        " read_share=%.4f write_bytes=%" PRIu64 " write_share=%.4f\n",
        tag.c_str(),
        box,
        topology.boxes[box]->name.c_str(),
        boxRaw[box * 4],
        boxRaw[box * 4 + 1],
        boxRaw[box * 4 + 2],
        boxRaw[box * 4 + 3],
        boxRead[box],
        totalRead > 0 ? static_cast<double>(boxRead[box]) / totalRead : 0.0,
        boxWrite[box],
        totalWrite > 0 ? static_cast<double>(boxWrite[box]) / totalWrite : 0.0);
  }
  return result;
}

struct Trial {
  int index{0};
  int pair{0};
  int position{0};
  std::string layout;
};

struct KnownResult {
  std::string layout;
  std::string work;
  bool valid{false};
  // Measured over expected for SCH0, SCH1 and their sum, as measured and
  // after subtracting the mean of the two idle windows.
  double read[3]{0, 0, 0};
  double write[3]{0, 0, 0};
  double netRead{0};
  double netWrite{0};
};

double ratio(uint64_t measured, uint64_t expected) {
  return expected > 0 ? static_cast<double>(measured) / expected : 0.0;
}

void printStat(const std::string& label, std::vector<double> values) {
  if (values.empty()) {
    return;
  }
  std::sort(values.begin(), values.end());
  double mean{0};
  for (const auto value : values) {
    mean += value / values.size();
  }
  printf(
      "STAT %s n=%zu min=%.4f median=%.4f mean=%.4f max=%.4f\n",
      label.c_str(),
      values.size(),
      values.front(),
      median(values),
      mean,
      values.back());
}

std::vector<std::string> selectedList(const std::string& text) {
  std::vector<std::string> list;
  for (const auto& part : split(text, ',')) {
    if (!part.empty()) {
      list.push_back(part);
    }
  }
  return list;
}

void runPairs() {
  const auto layoutNames = selectedList(flags.pairLayouts);
  if (layoutNames.size() != 2) {
    info("PAIRS_SKIPPED", "--pair-layouts needs exactly two layouts");
    return;
  }
  for (const auto& name : layoutNames) {
    std::vector<std::vector<const EventSpec*>> sets;
    bool grouped;
    bool withTimes;
    if (!layoutSets(name, sets, grouped, withTimes)) {
      info("PAIRS_SKIPPED", "unknown layout " + name);
      return;
    }
  }

  // Buffers and calibration, all before the first window.
  const auto callerCpu =
      flags.callerCpu >= 0 ? flags.callerCpu : sched_getcpu();
  const auto l3 = l3Bytes(callerCpu);
  size_t numBytes =
      flags.bufferMib > 0 ? static_cast<size_t>(flags.bufferMib) << 20 : 8 * l3;
  if (numBytes == 0) {
    info("PAIRS_SKIPPED", "the L3 size is unknown: pass --buffer-mib");
    return;
  }
  numBytes = (numBytes + (2 << 20) - 1) & ~((2ULL << 20) - 1);
  info("l3_bytes_of_caller_cpu", ustr(l3));
  info(
      "buffer_bytes",
      format(
          "%zu (%.2f x L3)%s",
          numBytes,
          l3 > 0 ? static_cast<double>(numBytes) / l3 : 0.0,
          l3 > 0 && numBytes < 8 * l3 ? " WARNING: below 8 x L3" : ""));

  std::vector<Work> works;
  bool needTarget{false};
  for (const auto& name : selectedList(flags.works)) {
    Work work;
    work.name = name;
    if (name == "read") {
      work.expectedRead = numBytes;
    } else if (name == "ntstore") {
      work.expectedWrite = numBytes;
      needTarget = true;
    } else if (name == "copy" || name == "store") {
      work.expectedRead = numBytes;
      work.expectedWrite = numBytes;
      needTarget = true;
    } else {
      info("PAIRS_SKIPPED", "unknown work " + name);
      return;
    }
    works.push_back(work);
  }

  sourceBuffer = allocateBuffer(numBytes, 1);
  evictBuffer = allocateBuffer(numBytes, 2);
  if (needTarget) {
    targetBuffer = allocateBuffer(numBytes, 3);
  }
  if (sourceBuffer.words == nullptr || evictBuffer.words == nullptr ||
      (needTarget && targetBuffer.words == nullptr)) {
    info("PAIRS_SKIPPED", "buffer allocation failed");
    return;
  }
  info("source_buffer_nodes", bufferNodes(sourceBuffer));
  info("evict_buffer_nodes", bufferNodes(evictBuffer));
  if (needTarget) {
    info("target_buffer_nodes", bufferNodes(targetBuffer));
  }
  info("source_buffer_checksum", hex(sourceBuffer.checksum));
  info(
      "store_kinds",
      format(
          "ntstore and copy: _mm_stream_si64 (MOVNTI) then SFENCE. store: "
          "8-byte MOV through a volatile pointer, then %s of every line and "
          "SFENCE inside the window",
          hasClflushopt() ? "CLFLUSHOPT" : "CLFLUSH"));
  for (auto& work : works) {
    const auto evictSum = sweepRead(evictBuffer);
    const auto begin = nowNanos();
    const auto checksum = runWork(work, 0);
    work.nanos = nowNanos() - begin;
    info(
        "calibration_" + work.name,
        format(
            "window_ns=%" PRId64
            " (%.1f MiB/s) checksum=%s %s evict_checksum_ok=%d",
            work.nanos,
            numBytes / 1048576.0 / (work.nanos / 1e9),
            hex(checksum).c_str(),
            checksum == sourceBuffer.checksum ? "checksum_ok"
                                              : "CHECKSUM_MISMATCH",
            evictSum == evictBuffer.checksum ? 1 : 0));
  }

  // 'pairs' pairs in order AB and 'pairs' in order BA, shuffled.
  std::vector<int> orders;
  for (int i = 0; i < flags.pairs; ++i) {
    orders.push_back(0);
    orders.push_back(1);
  }
  std::mt19937_64 random(flags.seed);
  for (size_t i = orders.size(); i > 1; --i) {
    std::swap(orders[i - 1], orders[random() % i]);
  }
  std::vector<Trial> trials;
  std::string orderText;
  for (size_t pair = 0; pair < orders.size(); ++pair) {
    for (int position = 0; position < 2; ++position) {
      Trial trial;
      trial.index = trials.size();
      trial.pair = pair;
      trial.position = position;
      trial.layout = layoutNames[orders[pair] == 0 ? position : 1 - position];
      trials.push_back(trial);
    }
    orderText += format(
        "%s%s", orderText.empty() ? "" : " ", orders[pair] == 0 ? "AB" : "BA");
  }
  info(
      "pair_order",
      format(
          "A=%s B=%s seed=%" PRIu64 " order=%s",
          layoutNames[0].c_str(),
          layoutNames[1].c_str(),
          flags.seed,
          orderText.c_str()));

  const int64_t pairIters = flags.pairIters > 0 ? flags.pairIters : flags.iters;
  std::vector<KnownResult> results;
  std::map<std::string, std::vector<double>> costs;
  std::map<std::string, bool> costsValid;
  for (const auto& trial : trials) {
    std::vector<std::vector<const EventSpec*>> sets;
    bool grouped;
    bool withTimes;
    layoutSets(trial.layout, sets, grouped, withTimes);
    const auto caseName = format("pairs.t%d", trial.index);
    printf(
        "\n--- pairs trial %d: pair %d position %d layout %s cpu=%d ---\n",
        trial.index,
        trial.pair,
        trial.position,
        trial.layout.c_str(),
        sched_getcpu());
    auto layout = openLayout(trial.layout, sets, grouped, withTimes, caseName);
    checkLayout(layout, caseName, true);
    const CsvRow trialContext = {
        {"case", "pairs"},
        {"trial", str(trial.index)},
        {"pair", str(trial.pair)},
        {"position", str(trial.position)},
        {"layout", trial.layout},
    };
    const auto cost = timeLayout(
        caseName,
        layout,
        "snapshot cost inside the trial",
        pairIters,
        1,
        trialContext);
    if (!layout.counters.empty()) {
      costs[trial.layout].push_back(cost.medianNanos);
      costsValid.emplace(trial.layout, true);
      costsValid[trial.layout] = costsValid[trial.layout] && cost.valid;
    }
    if (layout.counters.empty()) {
      printf(
          "KNOWN trial=%d layout=%s INVALID no event opened: %s\n",
          trial.index,
          trial.layout.c_str(),
          layout.invalidReason.c_str());
      CsvRow row = trialContext;
      row.insert(
          {{"record", "window"},
           {"valid", "0"},
           {"errno", str(layout.firstOpenErrno)},
           {"note", layout.invalidReason}});
      csvWrite(row);
      closeLayout(layout);
      continue;
    }
    for (const auto& work : works) {
      // Outside every window: empty the cache of the buffers of the transfer.
      const auto evictSum = sweepRead(evictBuffer);
      WindowResult windows[3];
      const char* windowNames[3] = {"idle_before", "work", "idle_after"};
      for (int w = 0; w < 3; ++w) {
        CsvRow context = trialContext;
        context.insert({{"work", work.name}, {"window", windowNames[w]}});
        const auto tag = format(
            "trial=%d layout=%s work=%s window=%s",
            trial.index,
            trial.layout.c_str(),
            work.name.c_str(),
            windowNames[w]);
        windows[w] = measureWindow(layout, context, tag, w == 1, [&]() {
          if (w == 1) {
            return runWork(work, trial.index + 1);
          }
          idle(work.nanos);
          return uint64_t{0};
        });
        const auto& window = windows[w];
        printf(
            "WINDOW %s %s window_ns=%" PRId64 " snapshot_before_ns=%" PRId64
            " snapshot_after_ns=%" PRId64
            " cpu_before=%d cpu_after=%d "
            "raw_rd_sch0=%" PRIu64 " raw_rd_sch1=%" PRIu64
            " raw_wr_sch0=%" PRIu64 " raw_wr_sch1=%" PRIu64
            " bytes_rd_sch0=%" PRIu64 " bytes_rd_sch1=%" PRIu64
            " bytes_rd_sum=%" PRIu64 " bytes_wr_sch0=%" PRIu64
            " bytes_wr_sch1=%" PRIu64 " bytes_wr_sum=%" PRIu64 "%s%s\n",
            tag.c_str(),
            window.valid ? "VALID" : "INVALID",
            window.windowNanos,
            window.snapshotNanosBefore,
            window.snapshotNanosAfter,
            window.cpuBefore,
            window.cpuAfter,
            window.rawRead[0],
            window.rawRead[1],
            window.rawWrite[0],
            window.rawWrite[1],
            window.bytesRead[0],
            window.bytesRead[1],
            window.bytesRead[0] + window.bytesRead[1],
            window.bytesWrite[0],
            window.bytesWrite[1],
            window.bytesWrite[0] + window.bytesWrite[1],
            window.valid ? "" : " reason: ",
            window.invalidReason.c_str());
        CsvRow row = context;
        row.insert(
            {{"record", "window"},
             {"expected_read", w == 1 ? ustr(work.expectedRead) : "0"},
             {"expected_write", w == 1 ? ustr(work.expectedWrite) : "0"},
             {"window_ns", str(window.windowNanos)},
             {"snapshot_ns", str(window.snapshotNanosBefore)},
             {"cpu_before", str(window.cpuBefore)},
             {"cpu_after", str(window.cpuAfter)},
             {"valid", window.valid ? "1" : "0"},
             {"checksum", w == 1 ? hex(window.checksum) : ""},
             {"note",
              format(
                  "bytes_rd_sch0=%" PRIu64 " bytes_rd_sch1=%" PRIu64
                  " bytes_wr_sch0=%" PRIu64 " bytes_wr_sch1=%" PRIu64 " %s",
                  window.bytesRead[0],
                  window.bytesRead[1],
                  window.bytesWrite[0],
                  window.bytesWrite[1],
                  window.invalidReason.c_str())}});
        csvWrite(row);
      }
      const auto& window = windows[1];
      const bool checksumOk = window.checksum == sourceBuffer.checksum &&
          evictSum == evictBuffer.checksum;
      KnownResult known;
      known.layout = trial.layout;
      known.work = work.name;
      known.valid = windows[0].valid && window.valid && windows[2].valid &&
          checksumOk && buffersInvalidReason.empty();
      const std::string knownReason = !buffersInvalidReason.empty()
          ? buffersInvalidReason
          : (!checksumOk ? std::string("checksum mismatch")
                         : (!window.valid ? window.invalidReason
                                          : (!windows[0].valid
                                                 ? windows[0].invalidReason
                                                 : windows[2].invalidReason)));
      for (int s = 0; s < 2; ++s) {
        known.read[s] = ratio(window.bytesRead[s], work.expectedRead);
        known.write[s] = ratio(window.bytesWrite[s], work.expectedWrite);
      }
      known.read[2] = known.read[0] + known.read[1];
      known.write[2] = known.write[0] + known.write[1];
      // Background: the mean of the two idle windows, scaled to the length of
      // the work window.
      auto net = [&](bool isWrite) {
        double background{0};
        for (const int w : {0, 2}) {
          const auto& idleWindow = windows[w];
          const double bytes = isWrite
              ? idleWindow.bytesWrite[0] + idleWindow.bytesWrite[1]
              : idleWindow.bytesRead[0] + idleWindow.bytesRead[1];
          background += idleWindow.windowNanos > 0
              ? bytes * window.windowNanos / idleWindow.windowNanos / 2
              : 0;
        }
        const double measured = isWrite
            ? window.bytesWrite[0] + window.bytesWrite[1]
            : window.bytesRead[0] + window.bytesRead[1];
        const auto expected = isWrite ? work.expectedWrite : work.expectedRead;
        return expected > 0 ? (measured - background) / expected : 0.0;
      };
      known.netRead = net(false);
      known.netWrite = net(true);
      printf(
          "KNOWN trial=%d pair=%d position=%d layout=%s work=%s %s "
          "expected_read_bytes=%" PRIu64 " expected_write_bytes=%" PRIu64
          " read_ratio_sch0=%.4f read_ratio_sch1=%.4f read_ratio_sum=%.4f "
          "read_ratio_sum_minus_idle=%.4f write_ratio_sch0=%.4f "
          "write_ratio_sch1=%.4f write_ratio_sum=%.4f "
          "write_ratio_sum_minus_idle=%.4f window_ns=%" PRId64
          " checksum=%s checksum_ok=%d%s%s\n",
          trial.index,
          trial.pair,
          trial.position,
          trial.layout.c_str(),
          work.name.c_str(),
          known.valid ? "VALID" : "INVALID",
          work.expectedRead,
          work.expectedWrite,
          known.read[0],
          known.read[1],
          known.read[2],
          known.netRead,
          known.write[0],
          known.write[1],
          known.write[2],
          known.netWrite,
          window.windowNanos,
          hex(window.checksum).c_str(),
          checksumOk ? 1 : 0,
          known.valid ? "" : " reason: ",
          known.valid ? "" : knownReason.c_str());
      results.push_back(known);
    }
    closeLayout(layout);
  }

  printf("\n--- pairs: summary over trials ---\n");
  for (const auto& name : layoutNames) {
    printStat(
        format(
            "pairs layout=%s snapshot_ns%s",
            name.c_str(),
            costsValid[name] ? "" : " (INVALID configuration)"),
        costs[name]);
    TimingSummary summary;
    summary.name = "pairs:" + name;
    summary.description = "median over the trials of the pairs case";
    summary.valid = costsValid[name] && !costs[name].empty();
    summary.medianNanos = median(costs[name]);
    summary.minNanos = costs[name].empty()
        ? 0
        : *std::min_element(costs[name].begin(), costs[name].end());
    summary.maxNanos = costs[name].empty()
        ? 0
        : *std::max_element(costs[name].begin(), costs[name].end());
    timingSummaries.push_back(summary);
    for (const auto& work : works) {
      std::vector<double> values[8];
      bool allValid{true};
      int count{0};
      for (const auto& known : results) {
        if (known.layout != name || known.work != work.name) {
          continue;
        }
        ++count;
        allValid = allValid && known.valid;
        for (int i = 0; i < 3; ++i) {
          values[i].push_back(known.read[i]);
          values[3 + i].push_back(known.write[i]);
        }
        values[6].push_back(known.netRead);
        values[7].push_back(known.netWrite);
      }
      const char* labels[8] = {
          "read_ratio_sch0",
          "read_ratio_sch1",
          "read_ratio_sum",
          "write_ratio_sch0",
          "write_ratio_sch1",
          "write_ratio_sum",
          "read_ratio_sum_minus_idle",
          "write_ratio_sum_minus_idle",
      };
      for (int i = 0; i < 8; ++i) {
        const bool isWrite = (i >= 3 && i < 6) || i == 7;
        if ((isWrite ? work.expectedWrite : work.expectedRead) == 0) {
          continue;
        }
        printStat(
            format(
                "pairs layout=%s work=%s %s%s",
                name.c_str(),
                work.name.c_str(),
                labels[i],
                allValid && count > 0 ? "" : " (INVALID configuration)"),
            values[i]);
      }
    }
  }
}

// ---------------------------------------------------------------------------
// The cases.

bool caseSelected(const std::string& name) {
  if (flags.cases == "all") {
    return true;
  }
  for (const auto& selected : selectedList(flags.cases)) {
    if (selected == name) {
      return true;
    }
  }
  return false;
}

void runNamedLayout(const std::string& name, const std::string& description) {
  std::vector<std::vector<const EventSpec*>> sets;
  bool grouped;
  bool withTimes;
  layoutSets(name, sets, grouped, withTimes);
  printf("\n--- %s: %s ---\n", name.c_str(), description.c_str());
  auto layout = openLayout(name, sets, grouped, withTimes, name);
  checkLayout(layout, name, true);
  timingSummaries.push_back(
      timeLayout(name, layout, description, flags.iters, flags.reps));
  closeLayout(layout);
}

void runBase() {
  printf("\n--- base: B0, B1, B2, B10 ---\n");
  uint64_t buffer[4];
  const int zeroFd = open("/dev/zero", O_RDONLY | O_CLOEXEC);
  if (zeroFd < 0) {
    printf(
        "TIME case=base name=B0 SKIPPED open /dev/zero: %s\n",
        errnoText(errno).c_str());
  } else {
    timingSummaries.push_back(timeLoop(
        "base",
        "B0",
        "read(/dev/zero, 8): system call floor",
        1,
        flags.iters,
        flags.reps,
        "",
        [&]() { return ::read(zeroFd, buffer, 8) == 8; }));
    close(zeroFd);
  }

  const int callerCpu = flags.callerCpu >= 0 ? flags.callerCpu : sched_getcpu();
  struct SoftwareCase {
    const char* name;
    int cpu;
    const char* description;
  };
  const SoftwareCase softwareCases[] = {
      {"B1",
       callerCpu,
       "software dummy event on the caller CPU: perf read path without a PMU"},
      {"B2",
       flags.otherCpu,
       "software dummy event on --other-cpu: one IPI per read"},
  };
  for (const auto& software : softwareCases) {
    if (software.cpu < 0) {
      printf("TIME case=base name=%s SKIPPED no --other-cpu\n", software.name);
      continue;
    }
    const int fd = perfOpen(
        PERF_TYPE_SOFTWARE,
        PERF_COUNT_SW_DUMMY,
        software.cpu,
        -1,
        false,
        false,
        0);
    csvWrite(
        {{"record", "open"},
         {"case", "base"},
         {"layout", software.name},
         {"cpu", str(software.cpu)},
         {"event", "software_dummy"},
         {"errno", str(fd < 0 ? -fd : 0)},
         {"valid", fd < 0 ? "0" : "1"}});
    if (fd < 0) {
      printf(
          "TIME case=base name=%s SKIPPED perf_event_open(SOFTWARE, DUMMY, "
          "pid=-1, cpu=%d): %s | %s\n",
          software.name,
          software.cpu,
          errnoText(-fd).c_str(),
          software.description);
      continue;
    }
    timingSummaries.push_back(timeLoop(
        "base",
        software.name,
        format("%s (cpu %d)", software.description, software.cpu),
        1,
        flags.iters,
        flags.reps,
        "",
        [&]() { return perfRead(fd, buffer, 8) == 8; }));
    perfClose(fd);
  }

  timingSummaries.push_back(timeLoop(
      "base",
      "B10",
      "user space part of a 16-read snapshot: 2 clock reads, 16 stub calls",
      16,
      flags.iters,
      flags.reps,
      "",
      [&]() {
        uint64_t bytes{0};
        for (int i = 0; i < 16; ++i) {
          uint64_t count;
          stubRead(i, &count, 8);
          bytes += count * 64;
        }
        sink += bytes;
        return true;
      }));
}

void runSingle() {
  printf("\n--- single: B3, B6, B8 on the first box ---\n");
  if (topology.events.size() < 4) {
    printf("TIME case=single SKIPPED no box on the package\n");
    return;
  }
  const auto* events = topology.events.data();
  struct SingleCase {
    const char* name;
    int numEvents;
    bool grouped;
    const char* description;
  };
  const SingleCase singleCases[] = {
      {"B3", 1, false, "one IMC fd (rd0), read_format 0"},
      {"B3t", 1, false, "one IMC fd (rd0) with enabled and running times"},
      {"B6", 2, true, "one group of two (rd0, wr0)"},
      {"B8", 4, true, "one group of four (rd0, wr0, rd1, wr1)"},
  };
  for (const auto& single : singleCases) {
    std::vector<std::vector<const EventSpec*>> sets(1);
    for (int i = 0; i < single.numEvents; ++i) {
      sets[0].push_back(events + i);
    }
    auto layout = openLayout(
        single.name,
        sets,
        single.grouped,
        std::string(single.name) == "B3t",
        "single");
    checkLayout(layout, "single", false);
    if (std::string(single.name) == "B8") {
      // The first group of four on a host is itself a test: an IMC box must
      // hold four events at once and the kernel must accept them as a group.
      info(
          "GROUP_OF_FOUR_TEST",
          layout.invalidReason.empty()
              ? "PASS: four events of one IMC box opened as one group, "
                "enabled and read with running == enabled"
              : "FAIL: " + layout.invalidReason);
    }
    timingSummaries.push_back(timeLayout(
        "single", layout, single.description, flags.iters, flags.reps));
    closeLayout(layout);
  }
}

void runCount() {
  printf("\n--- count: B5, n single fds, read_format 0 ---\n");
  // Order: the reader's 16 (rd0, wr0 of each box), then rd1, wr1 of each box.
  std::vector<const EventSpec*> order;
  const int numBoxes = topology.boxes.size();
  for (int first = 0; first < 4; first += 2) {
    for (int box = 0; box < numBoxes; ++box) {
      order.push_back(&topology.events[box * 4 + first]);
      order.push_back(&topology.events[box * 4 + first + 1]);
    }
  }
  for (const auto& text : selectedList(flags.counts)) {
    uint64_t count;
    if (!parseUnsigned(text, count) || count == 0 || count > order.size()) {
      printf(
          "TIME case=count name=n%s SKIPPED needs 1 to %zu events\n",
          text.c_str(),
          order.size());
      continue;
    }
    std::vector<std::vector<const EventSpec*>> sets;
    for (uint64_t i = 0; i < count; ++i) {
      sets.push_back({order[i]});
    }
    const auto name = format("n%" PRIu64, count);
    auto layout = openLayout(name, sets, false, false, "count");
    checkLayout(layout, "count", false);
    timingSummaries.push_back(timeLayout(
        "count",
        layout,
        format("%" PRIu64 " single fds, read_format 0", count),
        flags.iters,
        flags.reps));
    closeLayout(layout);
  }
}

const TimingSummary* findSummary(const std::string& name) {
  for (const auto& summary : timingSummaries) {
    if (summary.name == name && summary.valid) {
      return &summary;
    }
  }
  return nullptr;
}

void printDerived(
    const std::string& label,
    const std::string& a,
    const std::string& b,
    const std::string& meaning,
    bool asRatio = false) {
  const auto* first = findSummary(a);
  const auto* second = findSummary(b);
  if (first == nullptr || second == nullptr) {
    printf(
        "SUMMARY derived %s: not available | %s\n",
        label.c_str(),
        meaning.c_str());
    return;
  }
  if (asRatio) {
    printf(
        "SUMMARY derived %s = %.3f (%.1f ns / %.1f ns) | %s\n",
        label.c_str(),
        second->medianNanos > 0 ? first->medianNanos / second->medianNanos
                                : 0.0,
        first->medianNanos,
        second->medianNanos,
        meaning.c_str());
  } else {
    printf(
        "SUMMARY derived %s = %.1f ns | %s\n",
        label.c_str(),
        first->medianNanos - second->medianNanos,
        meaning.c_str());
  }
}

void printSummary() {
  printf("\n--- summary: medians in ns per iteration ---\n");
  for (const auto& summary : timingSummaries) {
    printf(
        "SUMMARY %-10s %s median_ns=%.1f min_ns=%.1f mean_ns=%.1f max_ns=%.1f "
        "iteration_p99_ns=%.0f reads=%d | %s%s%s\n",
        summary.name.c_str(),
        summary.valid ? "VALID  " : "INVALID",
        summary.medianNanos,
        summary.minNanos,
        summary.meanNanos,
        summary.maxNanos,
        summary.innerP99Nanos,
        summary.numReads,
        summary.description.c_str(),
        summary.note.empty() ? "" : " | ",
        summary.note.c_str());
  }
  if (const auto* reader = findSummary("l16")) {
    constexpr double kLabNanos{14'050};
    const double measured = reader->medianNanos;
    printf(
        "SUMMARY reference l16 (today's reader layout): lab saw about %.0f ns "
        "per snapshot (frozen-af56d17b7 sampleCost); measured median %.0f ns, "
        "ratio %.2f: %s\n",
        kLabNanos,
        measured,
        measured / kLabNanos,
        std::abs(measured / kLabNanos - 1) <= 0.25
            ? "REPRODUCED within 25%"
            : "NOT REPRODUCED: the other numbers do not transfer to the reader "
              "as is");
  } else {
    printf(
        "SUMMARY reference l16 (today's reader layout): no valid measurement; "
        "the lab saw about 14050 ns per snapshot\n");
  }
  printDerived("B1-B0", "B1", "B0", "perf read path without a PMU");
  printDerived("B2-B1", "B2", "B1", "one synchronous IPI");
  printDerived("B3-B1", "B3", "B1", "MMIO read and counter update (H2)");
  printDerived("B6-B3t", "B6", "B3t", "one more pmu->read inside a group read");
  printDerived("B8-B6", "B8", "B6", "two more pmu->read inside a group read");
  printDerived(
      "g2/l16",
      "g2",
      "l16",
      "8 groups of two against today's 16 reads (H3)",
      true);
  printDerived(
      "g2/l16t", "g2", "l16t", "the same against 16 reads with times", true);
  printDerived(
      "g4/l32", "g4", "l32", "8 groups of four against 32 single reads", true);
  printDerived(
      "l32/l16t", "l32", "l16t", "price of adding SCH1 without groups", true);
  printDerived(
      "g4/l16",
      "g4",
      "l16",
      "both schedulers grouped against today's reader",
      true);
  printDerived(
      "pairs:B/A",
      "pairs:" +
          (selectedList(flags.pairLayouts).size() == 2
               ? selectedList(flags.pairLayouts)[1]
               : ""),
      "pairs:" +
          (selectedList(flags.pairLayouts).size() == 2
               ? selectedList(flags.pairLayouts)[0]
               : ""),
      "second layout of --pair-layouts against the first, from the pairs case",
      true);
}

bool parseFlags(int argc, char** argv) {
  for (int i = 1; i < argc; ++i) {
    std::string name = argv[i];
    if (name == "--help" || name == "-h") {
      fputs(kHelp, stdout);
      exit(0);
    }
    if (name.rfind("--", 0) != 0) {
      fprintf(stderr, "Unexpected argument: %s\n", name.c_str());
      return false;
    }
    std::string value;
    const auto equals = name.find('=');
    if (equals != std::string::npos) {
      value = name.substr(equals + 1);
      name = name.substr(0, equals);
    } else if (i + 1 < argc) {
      value = argv[++i];
    } else {
      fprintf(stderr, "Flag needs a value: %s\n", name.c_str());
      return false;
    }
    auto integer = [&](auto& target, int64_t minimum) {
      char* end;
      errno = 0;
      const auto parsed = strtoll(value.c_str(), &end, 0);
      if (value.empty() || errno != 0 || *end != '\0' || parsed < minimum) {
        fprintf(
            stderr,
            "Flag %s needs an integer >= %" PRId64 ", got: %s\n",
            name.c_str(),
            minimum,
            value.c_str());
        return false;
      }
      target = parsed;
      return true;
    };
    bool ok{true};
    if (name == "--package") {
      ok = integer(flags.package, 0);
    } else if (name == "--caller-cpu") {
      ok = integer(flags.callerCpu, 0);
    } else if (name == "--other-cpu") {
      ok = integer(flags.otherCpu, 0);
    } else if (name == "--iters") {
      ok = integer(flags.iters, 1);
    } else if (name == "--reps") {
      ok = integer(flags.reps, 1);
    } else if (name == "--pairs") {
      ok = integer(flags.pairs, 1);
    } else if (name == "--pair-iters") {
      ok = integer(flags.pairIters, 1);
    } else if (name == "--seed") {
      ok = integer(flags.seed, 0);
    } else if (name == "--buffer-mib") {
      ok = integer(flags.bufferMib, 1);
    } else if (name == "--mem-node") {
      ok = integer(flags.memNode, 0);
    } else if (name == "--expect-boxes") {
      ok = integer(flags.expectBoxes, 1);
    } else if (name == "--pair-layouts") {
      flags.pairLayouts = value;
    } else if (name == "--works") {
      flags.works = value;
    } else if (name == "--idle-mode") {
      flags.idleMode = value;
      ok = value == "spin" || value == "sleep";
    } else if (name == "--counts") {
      flags.counts = value;
    } else if (name == "--cases") {
      flags.cases = value;
    } else if (name == "--csv") {
      flags.csv = value;
    } else if (name == "--sysfs-root") {
      flags.sysfsRoot = value;
    } else if (name == "--cpuinfo") {
      flags.cpuinfo = value;
    } else if (name == "--fake-perf") {
      flags.fakePerf = value;
      ok = value == "ok" || value == "fail4" || value == "mux" ||
          value == "errstate";
    } else {
      fprintf(stderr, "Unknown flag: %s\n", name.c_str());
      return false;
    }
    if (!ok) {
      fprintf(stderr, "Bad value for %s: %s\n", name.c_str(), value.c_str());
      return false;
    }
  }
  if (flags.package < 0) {
    fprintf(stderr, "--package is required. See --help.\n");
    return false;
  }
  const std::set<std::string> known = {
      "all",
      "topology",
      "base",
      "single",
      "count",
      "l16",
      "l16t",
      "l32raw",
      "l32",
      "g2",
      "g4",
      "pairs",
  };
  for (const auto& name : selectedList(flags.cases)) {
    if (known.count(name) == 0) {
      fprintf(stderr, "Unknown case: %s. See --help.\n", name.c_str());
      return false;
    }
  }
  return true;
}

} // namespace

int main(int argc, char** argv) {
  if (!parseFlags(argc, argv)) {
    return 2;
  }
  setvbuf(stdout, nullptr, _IOLBF, 0);
  fakeEnabled = !flags.fakePerf.empty();
  if (!flags.csv.empty()) {
    csvFile = fopen(flags.csv.c_str(), "w");
    if (csvFile == nullptr) {
      fprintf(
          stderr,
          "Cannot write %s: %s\n",
          flags.csv.c_str(),
          errnoText(errno).c_str());
      return 2;
    }
    bool first{true};
    for (const auto& column : kCsvColumns) {
      fprintf(csvFile, "%s%s", first ? "" : ",", column.c_str());
      first = false;
    }
    fputc('\n', csvFile);
  }

  discover();
  printTopology();

  // Affinity and memory policy, before any buffer or event.
  if (flags.callerCpu >= 0) {
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(flags.callerCpu, &set);
    if (sched_setaffinity(0, sizeof(set), &set) != 0) {
      info(
          "PIN_FAILED",
          format(
              "sched_setaffinity to CPU %d: %s",
              flags.callerCpu,
              errnoText(errno).c_str()));
    }
  } else {
    info(
        "caller_cpu",
        "not set: the thread is not pinned by this program and may move "
        "within its affinity mask");
  }
  const int cpu = sched_getcpu();
  info("affinity", affinityText());
  info("sched_getcpu", str(cpu));
  info("caller_cpu_package", str(packageOfCpu(cpu)));
  if (packageOfCpu(cpu) != flags.package) {
    info(
        "CALLER_NOT_ON_PACKAGE",
        format(
            "CPU %d is not on package %d: every IMC read costs one IPI",
            cpu,
            flags.package));
  }
  info(
      "caller_cpu_thread_siblings",
      readFile(format(
                   "%s/devices/system/cpu/cpu%d/topology/thread_siblings_list",
                   flags.sysfsRoot.c_str(),
                   cpu))
              .value_or("unknown") +
          " (keep the sibling idle)");
  if (flags.otherCpu >= 0) {
    info("other_cpu_package", str(packageOfCpu(flags.otherCpu)));
  }
  if (flags.memNode >= 0) {
    constexpr int kMpolBind{2};
    unsigned long mask[16] = {};
    if (flags.memNode < static_cast<int>(sizeof(mask) * 8)) {
      mask[flags.memNode / 64] |= 1UL << (flags.memNode % 64);
    }
    if (syscall(SYS_set_mempolicy, kMpolBind, mask, sizeof(mask) * 8) != 0) {
      info(
          "MEM_NODE_FAILED",
          format(
              "set_mempolicy(MPOL_BIND, node %d): %s",
              flags.memNode,
              errnoText(errno).c_str()));
    } else {
      info(
          "mem_node",
          format("bound to node %d with set_mempolicy", flags.memNode));
    }
  }
  info(
      "settings",
      format(
          "iters=%" PRId64 " reps=%d pairs=%d pair_layouts=%s seed=%" PRIu64
          " works=%s idle_mode=%s expect_boxes=%d counts=%s cases=%s",
          flags.iters,
          flags.reps,
          flags.pairs,
          flags.pairLayouts.c_str(),
          flags.seed,
          flags.works.c_str(),
          flags.idleMode.c_str(),
          flags.expectBoxes,
          flags.counts.c_str(),
          flags.cases.c_str()));

  const bool onlyTopology = flags.cases == "topology";
  if (!onlyTopology && topology.boxes.empty()) {
    info(
        "NO_BOXES",
        format(
            "no IMC PMU counts on package %d: only the base case can run",
            flags.package));
  }
  struct NamedLayout {
    const char* name;
    const char* description;
  };
  const NamedLayout namedLayouts[] = {
      {"l16",
       "layout a: 16 single pinned fds, SCH0 read and write, read_format 0 (today's reader)"},
      {"l16t", "layout a with enabled and running times in each read"},
      {"l32raw", "32 single pinned fds, SCH0 and SCH1, read_format 0"},
      {"l32", "layout b: 32 single pinned fds, SCH0 and SCH1, with times"},
      {"g2", "layout d: 8 groups of two (rd0, wr0), one read per box"},
      {"g4",
       "layout c: 8 groups of four (rd0, wr0, rd1, wr1), one read per box"},
  };
  if (!onlyTopology) {
    if (caseSelected("base")) {
      printf("CASE base cpu_before=%d\n", sched_getcpu());
      runBase();
      printf("CASE base cpu_after=%d\n", sched_getcpu());
    }
    if (!topology.boxes.empty()) {
      if (caseSelected("single")) {
        printf("CASE single cpu_before=%d\n", sched_getcpu());
        runSingle();
        printf("CASE single cpu_after=%d\n", sched_getcpu());
      }
      if (caseSelected("count")) {
        printf("CASE count cpu_before=%d\n", sched_getcpu());
        runCount();
        printf("CASE count cpu_after=%d\n", sched_getcpu());
      }
      for (const auto& named : namedLayouts) {
        if (caseSelected(named.name)) {
          printf("CASE %s cpu_before=%d\n", named.name, sched_getcpu());
          runNamedLayout(named.name, named.description);
          printf("CASE %s cpu_after=%d\n", named.name, sched_getcpu());
        }
      }
      if (caseSelected("pairs")) {
        printf("CASE pairs cpu_before=%d\n", sched_getcpu());
        runPairs();
        printf("CASE pairs cpu_after=%d\n", sched_getcpu());
      }
    }
    printSummary();
  }
  if (csvFile != nullptr) {
    fclose(csvFile);
  }
  // Printing the sink keeps the timed loops from being optimized away.
  printf(
      "RESULT %s invalid_layout_checks=%d sink=%" PRIu64 "\n",
      numInvalidLayouts == 0 ? "OK" : "INVALID",
      numInvalidLayouts,
      sink);
  return numInvalidLayouts == 0 ? 0 : 3;
}
