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
#include <sched.h>
#include <atomic>
#include <thread>
#include "velox/exec/OperatorCallListener.h"
#include "velox/experimental/memtraffic/tests/PairedTraffic.h"

namespace facebook::velox::memtraffic::test::pilot {

inline bool pinned(int cpu) {
  cpu_set_t mask;
  return cpu >= 0 && cpu < CPU_SETSIZE &&
      !sched_getaffinity(0, sizeof(mask), &mask) && CPU_COUNT(&mask) == 1 &&
      CPU_ISSET(cpu, &mask) && sched_getcpu() == cpu;
}

inline bool topology(int cpu) {
  if (!pinned(2) || cpu < 1 || cpu >= CPU_SETSIZE || cpu == 2 ||
      access(
          fmt::format("/sys/devices/system/cpu/cpu{}/node0", cpu).c_str(),
          F_OK)) {
    return false;
  }
  auto siblings = [](int n) {
    std::ifstream file(
        fmt::format(
            "/sys/devices/system/cpu/cpu{}/topology/thread_siblings_list", n));
    std::string list;
    file >> list;
    return list;
  };
  const auto list = siblings(cpu);
  return !list.empty() && !siblings(0).empty() && !siblings(2).empty() &&
      list != siblings(0) && list != siblings(2);
}

// A blocked kernel read cannot safely be detached or have its buffers freed.
// Fail the process on a stuck ownership transfer. The runner also supervises
// the whole cell, including the query drain and final thread teardown.
template <typename Predicate>
inline void awaitReady(Predicate predicate, uint64_t limit = 10000000000ULL) {
  const auto begin = rawTime();
  while (!predicate()) {
    if (rawTime() - begin >= limit) {
      std::fputs("B2CMI ownership timeout\n", stderr);
      std::_Exit(124);
    }
  }
}

struct Call {
  uint64_t start, end, ordinal;
  int pipeline, op, method;
  char plan[48];
  bool threw;
};

struct Markers final : exec::OperatorCallListener {
  explicit Markers(size_t capacity) : calls(capacity) {}
  std::vector<Call> calls;
  uint64_t ordinals[32][64][exec::kNumOperatorMethods]{};
  size_t size{}, dropped{}, outstanding{};
  const std::thread::id owner = std::this_thread::get_id();
  std::atomic<size_t> foreign{0};
  uint64_t generation{};
  bool owned() noexcept {
    if (std::this_thread::get_id() == owner)
      return true;
    ++foreign;
    return false;
  }
  void reset() {
    if (!owned() || outstanding || foreign || generation == UINT32_MAX ||
        calls.size() > UINT32_MAX)
      throw std::logic_error("Unsafe marker reset");
    ++generation;
    size = dropped = 0;
    memset(ordinals, 0, sizeof(ordinals));
  }
  uint64_t onEnter(const exec::OperatorCallInfo& info) noexcept override {
    if (!owned())
      return 0;
    const auto p = info.pipelineId;
    const auto o = info.operatorId;
    const auto m = static_cast<int>(info.method);
    if (size == calls.size() || p < 0 || p >= 32 || o < 0 || o >= 64 || m < 0 ||
        m >= exec::kNumOperatorMethods || info.planNodeId.size() >= 48) {
      dropped += 2;
      return 0;
    }
    auto& c = calls[size++];
    c.pipeline = p;
    c.op = o;
    c.method = m;
    c.ordinal = ordinals[p][o][m]++;
    info.planNodeId.copy(c.plan, 47);
    c.plan[info.planNodeId.size()] = 0;
    c.end = 0;
    c.start = rawTime();
    ++outstanding;
    return (generation << 32) | size;
  }
  void onExit(
      const exec::OperatorCallInfo&,
      uint64_t token,
      bool threw) noexcept override {
    if (!owned() || !token)
      return;
    const auto slot = static_cast<uint32_t>(token);
    if ((token >> 32) != generation || !slot || slot > size ||
        calls[slot - 1].end) {
      ++dropped;
      return;
    }
    --outstanding;
    {
      calls[slot - 1].end = rawTime();
      calls[slot - 1].threw = threw;
    }
  }
};

struct Sweep {
  std::array<GnrGroups::Box, 8> boxes;
  uint64_t published{};
  int cpu{};
};

struct Collector {
  GnrGroups& groups;
  const int cpu;
  const uint64_t period;
  std::vector<Sweep> history;
  size_t size{}, dropped{}, overruns{};
  uint64_t cpuNs{}, stopped{}, handoff{}, stopRequest{};
  std::atomic<bool> ready{}, go{}, stop{}, exited{};
  bool placement{};
  std::thread thread;

  Collector(GnrGroups& g, int core, uint64_t ns, size_t capacity = 16384)
      : groups(g), cpu(core), period(ns), history(capacity) {
    if (g.scope == GnrGroups::Scope::Legacy || !g.error.empty() || cpu < 0 ||
        cpu >= CPU_SETSIZE)
      throw std::logic_error("Invalid collector scope or CPU");
  }

  ~Collector() {
    if (thread.joinable())
      finish();
  }

  bool pin() const {
    cpu_set_t mask;
    CPU_ZERO(&mask);
    CPU_SET(cpu, &mask);
    return !sched_setaffinity(0, sizeof(mask), &mask) && pinned(cpu);
  }

  void sweep() {
    Sweep scratch;
    auto& s = size < history.size() ? history[size++] : scratch;
    dropped += &s == &scratch;
    for (int i = 0; i < 8; ++i)
      s.boxes[i] = groups.acquire(i);
    s.cpu = sched_getcpu();
    s.published = rawTime();
  }

  // No measured callback touches history. Only join transfers ownership.
  void prepare() {
    if (thread.joinable() || groups.scope != GnrGroups::Scope::Screen)
      throw std::logic_error("Invalid collector prepare");
    if (!topology(cpu))
      throw std::runtime_error("Bad pilot topology");
    size = dropped = overruns = cpuNs = stopped = handoff = stopRequest = 0;
    exited = ready = go = stop = false;
    thread = std::thread([this] {
      placement = pin();
      ready.store(true, std::memory_order_release);
      awaitReady([&] { return go.load(std::memory_order_acquire); });
      const auto start = rawTime(CLOCK_THREAD_CPUTIME_ID);
      while (!stop.load(std::memory_order_acquire)) {
        const auto deadline = rawTime() + period;
        sweep();
        if (period) {
          overruns += rawTime() > deadline;
          while (!stop.load() && rawTime() < deadline) {
          }
        }
      }
      stopped = rawTime();
      cpuNs = rawTime(CLOCK_THREAD_CPUTIME_ID) - start;
      placement = placement && pinned(cpu);
      exited = true;
    });
    awaitReady([&] { return ready.load(std::memory_order_acquire); });
    if (!placement) {
      finish();
      throw std::runtime_error("Reader affinity failed");
    }
  }

  void finish() {
    if (!thread.joinable())
      throw std::logic_error("No active collector");
    stopRequest = rawTime();
    stop = true;
    go = true;
    awaitReady([&] { return exited.load(); });
    thread.join();
    handoff = rawTime();
  }

  void save(std::ostream& out, int id) const {
    for (size_t i = 0; i < size; ++i) {
      const auto& s = history[i];
      out << id << ',' << i << ',' << s.published << ',' << s.cpu;
      for (const auto& b : s.boxes) {
        out << fmt::format(
            ",{},{},{},{},{},{},{}",
            b.begin,
            b.end,
            b.reads,
            b.writes,
            b.enabled,
            b.running,
            b.error);
      }
      out << '\n';
    }
    out.flush();
  }
};

// Arm only after prepare succeeds. On exceptional exit, quiesce before
// unwinding to the cell error reporter, even if go was never signalled.
class Session {
 public:
  explicit Session(Collector* reader) : reader_(reader) {
    if (reader_)
      reader_->prepare();
  }
  Session(const Session&) = delete;
  Session& operator=(const Session&) = delete;
  ~Session() {
    finish();
  }
  void finish() {
    if (reader_) {
      reader_->finish();
      reader_ = nullptr;
    }
  }

 private:
  Collector* reader_;
};

inline void
describeSamples(folly::dynamic& record, size_t retained, size_t lost) {
  record["boundary_snapshots"] = folly::dynamic::object("imc", 2)("b2cmi", 2);
  record["sweeps"] = retained;
  record["dropped_sweeps"] = lost;
  record["attempted_sweeps"] = retained + lost;
}

inline void fresh(GnrGroups& groups, int cpu, const std::string& path) {
  if (groups.scope != GnrGroups::Scope::Fresh)
    throw std::logic_error("Fresh scope required");
  if (!groups.error.empty())
    throw std::runtime_error(groups.error);
  std::ofstream log, sweeps;
  for (auto* file : {&log, &sweeps})
    file->exceptions(std::ios::badbit | std::ios::failbit);
  log.open(path);
  sweeps.open(path + ".sweeps");
  constexpr int n = 2500;
  Collector c(groups, cpu, 0, n + 1);
  for (int trial = 0; trial < 6; ++trial) {
    if (!topology(cpu))
      throw std::runtime_error("Bad freshness topology");
    struct Request {
      uint64_t begin, postStore, observed;
    };
    std::vector<Request> times(n + 1);
    std::atomic<int> request{0}, done{-1};
    c.size = 0;
    std::thread worker([&] {
      c.placement = c.pin();
      if (!c.placement) {
        done.store(-2);
        return;
      }
      c.sweep(); // sequence zero is the raw delta baseline
      done.store(0, std::memory_order_release);
      for (int i = 1; i <= n; ++i) {
        awaitReady(
            [&] { return request.load(std::memory_order_acquire) == i; });
        c.sweep();
        done.store(i, std::memory_order_release);
      }
      c.placement = pinned(cpu);
    });
    awaitReady([&] { return done.load() != -1; });
    if (done.load() == -2) {
      worker.join();
      throw std::runtime_error("Fresh reader affinity failed");
    }
    for (int i = 1; i <= n; ++i) {
      auto& t = times[i];
      // Request timestamp precedes release. postStore is diagnostic only.
      t.begin = rawTime();
      request.store(i, std::memory_order_release);
      t.postStore = rawTime();
      // Only sample the watchdog clock on an exceptionally long wait.
      for (uint64_t spins = 0; done.load(std::memory_order_acquire) != i;
           ++spins) {
        if ((spins & 0xffffff) == 0xffffff &&
            rawTime() - t.begin > 10000000000ULL) {
          std::fputs("B2CMI completion timeout\n", stderr);
          std::_Exit(124);
        }
      }
      t.observed = rawTime();
    }
    worker.join();
    c.save(sweeps, trial);
    const bool ok = c.placement && topology(cpu);
    log << folly::toJson(
               folly::dynamic::object("trial", trial)("reader_cpu", cpu)(
                   "fake", groups.fake())("request_cpu", 2)("read_format", 15)(
                   "box_cpu", 0)(
                   "configs",
                   folly::dynamic::array(
                       int64_t{0x100000424}, int64_t{0x100001025}))(
                   "placement", ok)(
                   "ids",
                   folly::dynamic::array(
                       groups.ids.begin() + 32, groups.ids.end())))
        << '\n';
    for (int i = 1; i <= n; ++i) {
      const auto& t = times[i];
      log << fmt::format(
          "[{},{},{},{},{}]\n", trial, i, t.begin, t.postStore, t.observed);
    }
    log.flush();
    if (!ok)
      throw std::runtime_error("Fresh placement changed");
  }
}
} // namespace facebook::velox::memtraffic::test::pilot
