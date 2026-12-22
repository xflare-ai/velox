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

// Keeps a set of cores busy next to a measured query, either with reads that
// stream through memory or with arithmetic that stays in registers, so that
// the two can be compared as a pressure on memory bandwidth and its control.
//
//   velox_memtraffic_stress_helper --mode=memory|cpu --cpus=4,6,8
//     --forbid-cpus=0,2 --node=0 --buffer-kib=262144 --duty-percent=100
//     --warm-ms=1000 --progress-ms=10 --max-seconds=30 --parent-pid=1234
//     --ready-file=helper.ready --output=helper.json [--sysfs-root=/sys]
//
// One worker thread per CPU of --cpus, each pinned to its CPU. In both modes
// the workers are the same threads on the same CPUs with the same duty
// cycle; outside of its duty share a worker spins with pauses, so its core
// is busy either way. A memory worker sums its own buffer again and again; a
// cpu worker runs a chain of multiplications.
//
// A separate process, so that it shares no address space with the query.
// Nothing talks to it while it runs: every worker logs its own progress into
// memory it has touched before, and the log is written when the helper
// stops. It stops on SIGTERM or SIGINT, when its parent is gone, and after
// --max-seconds at the latest.
//
// It refuses to start, with the reason in its output, if a CPU it was given
// is forbidden, offline, not allowed or shares a core with another of its
// CPUs, if the mask it was started with holds a forbidden CPU, or if a page
// of a buffer is not on --node.
//
// Depends on nothing but libc and libstdc++:
//   g++ -std=c++17 -O2 -pthread -o stress_helper StressHelper.cpp

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cinttypes>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <immintrin.h>
#include <sched.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

namespace {

struct Options {
  std::string mode;
  std::vector<int> cpus;
  std::vector<int> forbidden;
  int node{-1};
  uint64_t bufferKib{262'144};
  int dutyPercent{100};
  int warmMillis{1'000};
  int progressMillis{10};
  int maxSeconds{60};
  long parentPid{0};
  std::string readyFile;
  std::string output;
  std::string sysfsRoot{"/sys"};
};

// One entry of a worker's log.
struct Progress {
  uint64_t nanos;
  // Bytes read from the buffer so far. Zero in cpu mode.
  uint64_t bytes;
  // Passes over the buffer, or blocks of steps of the chain, so far.
  uint64_t iterations;
  uint64_t threadCpuNanos;
  int32_t cpu;
};

struct Worker {
  int cpu{-1};
  uint64_t* buffer{nullptr};
  uint64_t numWords{0};
  std::vector<Progress> log;
  std::atomic<uint64_t> numLogged{0};
  std::atomic<bool> ready{false};
  // A CPU other than its own the worker found itself on, or negative.
  std::atomic<int> strayCpu{-1};
  uint64_t pagesChecked{0};
  uint64_t pagesOnNode{0};
  uint64_t sink{0};
  std::string error;
};

std::atomic<bool> stopRequested{false};

void onSignal(int /*signal*/) {
  stopRequested.store(true);
}

uint64_t nowNanos() {
  timespec time;
  clock_gettime(CLOCK_MONOTONIC, &time);
  return static_cast<uint64_t>(time.tv_sec) * 1'000'000'000ULL + time.tv_nsec;
}

uint64_t threadCpuNanos() {
  timespec time;
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &time);
  return static_cast<uint64_t>(time.tv_sec) * 1'000'000'000ULL + time.tv_nsec;
}

bool parseList(const std::string& text, std::vector<int>& values) {
  values.clear();
  size_t start{0};
  while (start < text.size()) {
    auto end = text.find(',', start);
    if (end == std::string::npos) {
      end = text.size();
    }
    const auto item = text.substr(start, end - start);
    if (item.empty()) {
      return false;
    }
    char* tail{nullptr};
    const auto dash = item.find('-');
    const long first = std::strtol(item.c_str(), &tail, 10);
    long last{first};
    if (dash != std::string::npos) {
      if (tail != item.c_str() + dash) {
        return false;
      }
      last = std::strtol(item.c_str() + dash + 1, &tail, 10);
    }
    if (*tail != '\0' && *tail != '\n') {
      return false;
    }
    if (first < 0 || last < first || last > 4'095) {
      return false;
    }
    for (long value = first; value <= last; ++value) {
      values.push_back(static_cast<int>(value));
    }
    start = end + 1;
  }
  return true;
}

bool readFile(const std::string& path, std::string& content) {
  FILE* file = std::fopen(path.c_str(), "r");
  if (file == nullptr) {
    return false;
  }
  char buffer[4'096];
  const auto size = std::fread(buffer, 1, sizeof(buffer) - 1, file);
  std::fclose(file);
  buffer[size] = '\0';
  content = buffer;
  while (!content.empty() &&
         (content.back() == '\n' || content.back() == ' ')) {
    content.pop_back();
  }
  return true;
}

std::string listJson(const std::vector<int>& values) {
  std::string result{"["};
  for (size_t i = 0; i < values.size(); ++i) {
    result += (i == 0 ? "" : ",") + std::to_string(values[i]);
  }
  return result + "]";
}

std::vector<int> currentMask() {
  cpu_set_t set;
  CPU_ZERO(&set);
  std::vector<int> cpus;
  if (sched_getaffinity(0, sizeof(set), &set) == 0) {
    for (auto cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
      if (CPU_ISSET(cpu, &set)) {
        cpus.push_back(cpu);
      }
    }
  }
  return cpus;
}

bool pinTo(const std::vector<int>& cpus) {
  cpu_set_t set;
  CPU_ZERO(&set);
  for (const auto cpu : cpus) {
    CPU_SET(cpu, &set);
  }
  return sched_setaffinity(0, sizeof(set), &set) == 0;
}

// A chain of multiplications that stays in registers.
__attribute__((noinline)) uint64_t chain(uint64_t numSteps, uint64_t seed) {
  uint64_t value{seed | 1};
  for (uint64_t i = 0; i < numSteps; ++i) {
    value = value * 6'364'136'223'846'793'005ULL + 1'442'695'040'888'963'407ULL;
    value ^= value >> 29;
  }
  return value;
}

__attribute__((noinline)) uint64_t
sumWords(const uint64_t* words, uint64_t numWords) {
  uint64_t sum{0};
  for (uint64_t i = 0; i < numWords; ++i) {
    sum += words[i];
  }
  return sum;
}

// Maps the buffer of a worker bound to 'node', touches it on the calling
// thread and counts its pages by node. Returns false with worker.error set.
bool makeBuffer(Worker& worker, const Options& options) {
  const uint64_t numBytes = options.bufferKib * 1'024;
  void* address = mmap(
      nullptr,
      numBytes,
      PROT_READ | PROT_WRITE,
      MAP_PRIVATE | MAP_ANONYMOUS,
      -1,
      0);
  if (address == MAP_FAILED) {
    worker.error = std::string("Cannot map the buffer: ") + strerror(errno);
    return false;
  }
  if (options.node >= 0) {
    constexpr int kBind{2};
    unsigned long mask[16]{};
    mask[options.node / (8 * sizeof(unsigned long))] |= 1UL
        << (options.node % (8 * sizeof(unsigned long)));
    if (syscall(
            SYS_mbind, address, numBytes, kBind, mask, 8 * sizeof(mask), 0) !=
        0) {
      worker.error =
          std::string("Cannot bind the buffer to its node: ") + strerror(errno);
      return false;
    }
  }
  worker.buffer = static_cast<uint64_t*>(address);
  worker.numWords = numBytes / 8;
  for (uint64_t i = 0; i < worker.numWords; ++i) {
    worker.buffer[i] = i * 0x9e3779b97f4a7c15ULL;
  }
  if (options.node >= 0) {
    const auto pageSize = static_cast<uint64_t>(sysconf(_SC_PAGESIZE));
    // Every sixteenth page, in batches.
    std::vector<void*> pages;
    std::vector<int> status;
    for (uint64_t offset = 0; offset < numBytes; offset += 16 * pageSize) {
      pages.push_back(static_cast<char*>(address) + offset);
      if (pages.size() == 4'096 || offset + 16 * pageSize >= numBytes) {
        status.assign(pages.size(), -1);
        if (syscall(
                SYS_move_pages,
                0,
                pages.size(),
                pages.data(),
                nullptr,
                status.data(),
                0) != 0) {
          worker.error = std::string("Cannot find the node of the buffer: ") +
              strerror(errno);
          return false;
        }
        for (const auto node : status) {
          ++worker.pagesChecked;
          worker.pagesOnNode += node == options.node;
        }
        pages.clear();
      }
    }
    if (worker.pagesOnNode != worker.pagesChecked) {
      worker.error = "Pages of the buffer are not on the node: " +
          std::to_string(worker.pagesChecked - worker.pagesOnNode) + " of " +
          std::to_string(worker.pagesChecked) + " checked";
      return false;
    }
  }
  return true;
}

void runWorker(Worker& worker, const Options& options, uint64_t maxEntries) {
  if (!pinTo({worker.cpu})) {
    worker.error =
        std::string("Cannot pin a worker to its CPU: ") + strerror(errno);
    worker.ready.store(true);
    return;
  }
  const bool memory = options.mode == "memory";
  if (memory && !makeBuffer(worker, options)) {
    worker.ready.store(true);
    return;
  }
  // Touched here, so that logging takes no page fault.
  worker.log.assign(maxEntries, Progress{});
  worker.ready.store(true);

  constexpr uint64_t kChainSteps{20'000};
  // Words per piece of work: short enough to keep the duty cycle and the
  // log on time.
  const uint64_t pieceWords =
      memory ? std::min<uint64_t>(worker.numWords, 32 * 1'024) : 0;
  const uint64_t progressNanos = options.progressMillis * 1'000'000ULL;
  // The duty cycle runs over periods of one millisecond.
  constexpr uint64_t kPeriodNanos{1'000'000};
  const uint64_t busyNanos = kPeriodNanos * options.dutyPercent / 100;
  uint64_t bytes{0};
  uint64_t iterations{0};
  uint64_t position{0};
  uint64_t numLogged{0};
  uint64_t nextLog{nowNanos()};
  const auto start = nextLog;
  while (!stopRequested.load(std::memory_order_relaxed)) {
    const auto now = nowNanos();
    if (now >= nextLog && numLogged < maxEntries) {
      const auto cpu = sched_getcpu();
      worker.log[numLogged] =
          Progress{now, bytes, iterations, threadCpuNanos(), cpu};
      worker.numLogged.store(++numLogged, std::memory_order_release);
      if (cpu != worker.cpu) {
        worker.strayCpu.store(cpu);
      }
      nextLog += progressNanos;
    }
    if ((now - start) % kPeriodNanos >= busyNanos) {
      _mm_pause();
      continue;
    }
    if (memory) {
      const auto numWords = std::min(pieceWords, worker.numWords - position);
      worker.sink += sumWords(worker.buffer + position, numWords);
      bytes += numWords * 8;
      position += numWords;
      if (position == worker.numWords) {
        position = 0;
        ++iterations;
      }
    } else {
      worker.sink += chain(kChainSteps, iterations);
      ++iterations;
    }
  }
  // One last entry, so that the log reaches the stop.
  if (numLogged < maxEntries) {
    worker.log[numLogged] = Progress{
        nowNanos(), bytes, iterations, threadCpuNanos(), sched_getcpu()};
    worker.numLogged.store(++numLogged, std::memory_order_release);
  }
}

std::string escape(const std::string& text) {
  std::string result;
  for (const auto c : text) {
    if (c == '"' || c == '\\') {
      result += '\\';
    }
    result += c == '\n' ? ' ' : c;
  }
  return result;
}

// Writes the output: what was asked, whether the helper ran, and the logs.
void writeOutput(
    const Options& options,
    const std::string& refusal,
    const std::vector<int>& initialMask,
    const std::vector<Worker*>& workers,
    uint64_t readyNanos,
    uint64_t stopNanos,
    const std::string& stopCause) {
  FILE* file = options.output.empty()
      ? stdout
      : std::fopen((options.output + ".tmp").c_str(), "w");
  if (file == nullptr) {
    return;
  }
  std::fprintf(
      file,
      "{\"record\":\"helper\",\"schema\":1,\"mode\":\"%s\",\"cpus\":%s,"
      "\"forbidden_cpus\":%s,\"node\":%d,\"buffer_kib\":%" PRIu64
      ",\"duty_percent\":%d,\"warm_ms\":%d,\"progress_ms\":%d,"
      "\"max_seconds\":%d,\"pid\":%ld,\"parent_pid\":%ld,"
      "\"initial_mask\":%s,\"started\":%s,\"refusal\":\"%s\","
      "\"ready_ns\":%" PRIu64 ",\"stop_ns\":%" PRIu64
      ",\"stop_cause\":\"%s\",\"workers\":[",
      escape(options.mode).c_str(),
      listJson(options.cpus).c_str(),
      listJson(options.forbidden).c_str(),
      options.node,
      options.mode == "memory" ? options.bufferKib : 0,
      options.dutyPercent,
      options.warmMillis,
      options.progressMillis,
      options.maxSeconds,
      static_cast<long>(getpid()),
      options.parentPid,
      listJson(initialMask).c_str(),
      refusal.empty() ? "true" : "false",
      escape(refusal).c_str(),
      readyNanos,
      stopNanos,
      stopCause.c_str());
  for (size_t i = 0; i < workers.size(); ++i) {
    const auto& worker = *workers[i];
    const auto numLogged = worker.numLogged.load();
    std::fprintf(
        file,
        "%s{\"cpu\":%d,\"pages_checked\":%" PRIu64 ",\"pages_on_node\":%" PRIu64
        ",\"stray_cpu\":%d,\"error\":\"%s\",\"entries\":%" PRIu64 ",\"log\":[",
        i == 0 ? "" : ",",
        worker.cpu,
        worker.pagesChecked,
        worker.pagesOnNode,
        worker.strayCpu.load(),
        escape(worker.error).c_str(),
        numLogged);
    for (uint64_t j = 0; j < numLogged; ++j) {
      const auto& entry = worker.log[j];
      std::fprintf(
          file,
          "%s[%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%d]",
          j == 0 ? "" : ",",
          entry.nanos,
          entry.bytes,
          entry.iterations,
          entry.threadCpuNanos,
          entry.cpu);
    }
    std::fprintf(file, "]}");
  }
  std::fprintf(
      file,
      "],\"log_columns\":[\"monotonic_ns\",\"bytes\",\"iterations\","
      "\"thread_cpu_ns\",\"cpu\"]}\n");
  if (file != stdout) {
    std::fclose(file);
    // In place at once, so that a reader never sees half of it.
    std::rename((options.output + ".tmp").c_str(), options.output.c_str());
  }
}

bool parseOptions(int argc, char** argv, Options& options, std::string& error) {
  for (auto i = 1; i < argc; ++i) {
    const std::string argument{argv[i]};
    const auto equals = argument.find('=');
    if (argument.rfind("--", 0) != 0 || equals == std::string::npos) {
      error = "Arguments must be --name=value: " + argument;
      return false;
    }
    const auto name = argument.substr(2, equals - 2);
    const auto value = argument.substr(equals + 1);
    if (name == "mode") {
      options.mode = value;
    } else if (name == "cpus") {
      if (!parseList(value, options.cpus)) {
        error = "Not a list of CPUs: " + value;
        return false;
      }
    } else if (name == "forbid-cpus") {
      if (!parseList(value, options.forbidden)) {
        error = "Not a list of CPUs: " + value;
        return false;
      }
    } else if (name == "node") {
      options.node = std::atoi(value.c_str());
    } else if (name == "buffer-kib") {
      options.bufferKib = std::strtoull(value.c_str(), nullptr, 10);
    } else if (name == "duty-percent") {
      options.dutyPercent = std::atoi(value.c_str());
    } else if (name == "warm-ms") {
      options.warmMillis = std::atoi(value.c_str());
    } else if (name == "progress-ms") {
      options.progressMillis = std::atoi(value.c_str());
    } else if (name == "max-seconds") {
      options.maxSeconds = std::atoi(value.c_str());
    } else if (name == "parent-pid") {
      options.parentPid = std::atol(value.c_str());
    } else if (name == "ready-file") {
      options.readyFile = value;
    } else if (name == "output") {
      options.output = value;
    } else if (name == "sysfs-root") {
      options.sysfsRoot = value;
    } else {
      error = "Unknown argument: " + argument;
      return false;
    }
  }
  if (options.mode != "memory" && options.mode != "cpu") {
    error = "--mode must be memory or cpu: " + options.mode;
    return false;
  }
  if (options.cpus.empty()) {
    error = "--cpus must name at least one CPU";
    return false;
  }
  if (options.dutyPercent < 1 || options.dutyPercent > 100 ||
      options.warmMillis < 0 || options.progressMillis < 1 ||
      options.maxSeconds < 1 || options.maxSeconds > 3'600 ||
      options.bufferKib < 64) {
    error = "A number is out of range";
    return false;
  }
  return true;
}

// Returns why the helper must not run on its CPUs, or an empty string.
std::string checkCpus(const Options& options, const std::vector<int>& mask) {
  const std::set<int> forbidden(
      options.forbidden.begin(), options.forbidden.end());
  for (const auto cpu : mask) {
    if (forbidden.count(cpu) != 0) {
      return "The mask the helper was started with holds a forbidden CPU: " +
          std::to_string(cpu);
    }
  }
  std::string online;
  std::vector<int> onlineCpus;
  const bool knowsOnline =
      readFile(options.sysfsRoot + "/devices/system/cpu/online", online) &&
      parseList(online, onlineCpus);
  const std::set<int> onlineSet(onlineCpus.begin(), onlineCpus.end());
  // CPUs already claimed, each with every CPU of its core.
  std::set<int> claimed;
  for (const auto cpu : options.cpus) {
    if (forbidden.count(cpu) != 0) {
      return "A CPU of the helper is forbidden: " + std::to_string(cpu);
    }
    if (knowsOnline && onlineSet.count(cpu) == 0) {
      return "A CPU of the helper is not online: " + std::to_string(cpu);
    }
    if (claimed.count(cpu) != 0) {
      return "Two CPUs of the helper are the same or share a core: " +
          std::to_string(cpu);
    }
    std::string text;
    std::vector<int> siblings;
    if (!readFile(
            options.sysfsRoot + "/devices/system/cpu/cpu" +
                std::to_string(cpu) + "/topology/thread_siblings_list",
            text) ||
        !parseList(text, siblings)) {
      return "Cannot read the core of a CPU of the helper: " +
          std::to_string(cpu);
    }
    for (const auto sibling : siblings) {
      if (forbidden.count(sibling) != 0) {
        return "A CPU of the helper shares a core with a forbidden CPU: " +
            std::to_string(cpu) + " with " + std::to_string(sibling);
      }
      claimed.insert(sibling);
    }
    claimed.insert(cpu);
  }
  return "";
}

} // namespace

int main(int argc, char** argv) {
  Options options;
  std::string refusal;
  const auto initialMask = currentMask();
  if (!parseOptions(argc, argv, options, refusal)) {
    writeOutput(options, refusal, initialMask, {}, 0, 0, "refused");
    std::fprintf(stderr, "%s\n", refusal.c_str());
    return 2;
  }
  // Gone with the parent, even if the parent is killed. The parent may be
  // gone already.
  prctl(PR_SET_PDEATHSIG, SIGTERM);
  if (options.parentPid > 0 && getppid() != options.parentPid) {
    refusal = "The parent is gone";
  }
  struct sigaction action{};
  action.sa_handler = onSignal;
  sigaction(SIGTERM, &action, nullptr);
  sigaction(SIGINT, &action, nullptr);

  if (refusal.empty()) {
    refusal = checkCpus(options, initialMask);
  }
  // The main thread only waits. It stays on the CPUs of the helper.
  if (refusal.empty() && !pinTo(options.cpus)) {
    refusal =
        std::string("A CPU of the helper is not allowed: ") + strerror(errno);
  }
  if (refusal.empty()) {
    const auto mask = currentMask();
    if (mask != [&] {
          auto sorted = options.cpus;
          std::sort(sorted.begin(), sorted.end());
          return sorted;
        }()) {
      refusal =
          "A CPU of the helper is not allowed: the mask is " + listJson(mask);
    }
  }
  if (!refusal.empty()) {
    writeOutput(options, refusal, initialMask, {}, 0, 0, "refused");
    std::fprintf(stderr, "%s\n", refusal.c_str());
    return 2;
  }

  const uint64_t maxEntries = static_cast<uint64_t>(options.maxSeconds) *
          1'000 / options.progressMillis +
      16;
  std::vector<Worker*> workers;
  std::vector<std::thread> threads;
  for (const auto cpu : options.cpus) {
    auto* worker = new Worker();
    worker->cpu = cpu;
    workers.push_back(worker);
  }
  for (auto* worker : workers) {
    threads.emplace_back(
        [&, worker] { runWorker(*worker, options, maxEntries); });
  }
  const auto deadline =
      nowNanos() + static_cast<uint64_t>(options.maxSeconds) * 1'000'000'000ULL;
  for (auto* worker : workers) {
    while (!worker->ready.load() && nowNanos() < deadline) {
      usleep(200);
    }
    if (!worker->error.empty() && refusal.empty()) {
      refusal = worker->error;
    }
  }
  uint64_t readyNanos{0};
  std::string stopCause;
  if (!refusal.empty()) {
    stopRequested.store(true);
    stopCause = "refused";
  } else {
    // Warm before anyone is told that the helper is ready.
    const auto warmEnd =
        nowNanos() + static_cast<uint64_t>(options.warmMillis) * 1'000'000ULL;
    while (!stopRequested.load() && nowNanos() < warmEnd) {
      usleep(500);
    }
    readyNanos = nowNanos();
    if (!options.readyFile.empty()) {
      FILE* file = std::fopen((options.readyFile + ".tmp").c_str(), "w");
      if (file != nullptr) {
        std::fprintf(file, "%" PRIu64 "\n", readyNanos);
        std::fclose(file);
        std::rename(
            (options.readyFile + ".tmp").c_str(), options.readyFile.c_str());
      }
    }
    while (true) {
      if (stopRequested.load()) {
        stopCause = "signal";
        break;
      }
      if (nowNanos() >= deadline) {
        stopCause = "max_seconds";
        break;
      }
      if (options.parentPid > 0 && getppid() != options.parentPid) {
        stopCause = "parent_gone";
        break;
      }
      usleep(1'000);
    }
    stopRequested.store(true);
  }
  for (auto& thread : threads) {
    thread.join();
  }
  const auto stopNanos = nowNanos();
  writeOutput(
      options, refusal, initialMask, workers, readyNanos, stopNanos, stopCause);
  if (!refusal.empty()) {
    std::fprintf(stderr, "%s\n", refusal.c_str());
    return 2;
  }
  return 0;
}
