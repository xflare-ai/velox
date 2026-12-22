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
#include <linux/perf_event.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <array>
#include <atomic>
#include <stdexcept>
#include <system_error>
#include <thread>
#if defined(__x86_64__)
#include <cpuid.h>
#include <x86intrin.h>
#endif
#include <fmt/format.h>

namespace facebook::velox::memtraffic::test::rd {
using U = uint64_t;
using Page = perf_event_mmap_page;
inline constexpr U config[] = {0x1f25, 0x12a, 0x12b, 0x82d0};
inline constexpr U masks[] = {0, 0x70C004477, 0x10800, 0};
inline constexpr const char* names[] = {
    "L2_LINES_IN.ALL",
    "OCR.READS_TO_CORE.LOCAL_SOCKET_DRAM",
    "OCR.STREAMING_WR.ANY_RESPONSE",
    "MEM_INST_RETIRED.ALL_STORES"};
inline constexpr U r2Config[] = {0x8021, 0x1f25, 0x12a, 0x12b};
inline constexpr U r2Masks[] = {0, 0, 0x70C004477, 0xFBFF80822};
inline constexpr const char* r2Names[] = {
    "OFFCORE_REQUESTS.ALL_REQUESTS",
    "L2_LINES_IN.ALL",
    "OCR.READS_TO_CORE.LOCAL_SOCKET_DRAM",
    "OCR.WRITE_ESTIMATE.MEMORY"};

inline std::array<__int128, 3> r2Directions(const std::array<U, 4>& raw) {
  const __int128 read = __int128(raw[0]) - 2 * __int128(raw[1]) + raw[2];
  return {read, raw[3], read + raw[3]};
}

inline U now(clockid_t id = CLOCK_MONOTONIC_RAW) noexcept {
  timespec t{};
  return clock_gettime(id, &t) ? 0 : U(t.tv_sec) * 1000000000 + t.tv_nsec;
}
inline bool gnr() {
#if defined(__x86_64__)
  unsigned a, b, c, d;
  if (!__get_cpuid(0, &a, &b, &c, &d) || b != 0x756e6547 || d != 0x49656e69 ||
      c != 0x6c65746e)
    return false;
  return __get_cpuid(1, &a, &b, &c, &d) && ((a >> 8) & 15) == 6 &&
      (((a >> 12) & 240) | ((a >> 4) & 15)) == 173;
#else
  return false;
#endif
}
inline void fence() {
#if defined(__x86_64__)
  _mm_lfence();
#endif
}
struct Slot {
  unsigned seq{}, index{}, width{}, retry{};
  bool cap{};
  int64_t offset{};
  U enabled{}, running{}, raw{}, value{};
  const char* error{};
};
struct Snap {
  U begin{}, end{};
  Slot slots[4]{};
  bool valid() const {
    if (!begin || end <= begin)
      return false;
    for (auto& s : slots)
      if (s.error || !s.index)
        return false;
    return true;
  }
};
struct State {
  unsigned index{}, width{};
  U last{}, enabled{};
};
template <class Access>
inline void counter(Access& io, int i, State& state, Slot& s) noexcept {
  auto* p = io.pages[i];
  for (s.retry = 0; s.retry < 8; ++s.retry) {
    s.seq = io.lock(p);
    if (s.seq & 1)
      continue;
    s.index = __atomic_load_n(&p->index, __ATOMIC_RELAXED);
    s.width = __atomic_load_n(&p->pmc_width, __ATOMIC_RELAXED);
    s.cap = (__atomic_load_n(&p->capabilities, __ATOMIC_RELAXED) &
             (1ULL << 2)) != 0;
    s.offset = __atomic_load_n(&p->offset, __ATOMIC_RELAXED);
    s.enabled = __atomic_load_n(&p->time_enabled, __ATOMIC_RELAXED);
    s.running = __atomic_load_n(&p->time_running, __ATOMIC_RELAXED);
    bool safe = s.cap && s.index && s.width && s.width <= 64;
    bool changed =
        state.index && (s.index != state.index || s.width != state.width);
    s.raw = safe && !changed ? io.pmc(s.index - 1) : 0;
    std::atomic_signal_fence(std::memory_order_seq_cst);
    if (s.seq != io.lock(p))
      continue;
    if (!safe || changed || s.enabled != s.running ||
        s.enabled < state.enabled) {
      s.error = !safe ? "metadata" : changed ? "remap" : "time";
      return;
    }
    unsigned shift = 64 - s.width;
    s.value = U(s.offset) + U(static_cast<int64_t>(s.raw << shift) >> shift);
    if (s.value < state.last) {
      s.error = "backward";
      return;
    }
    state = {s.index, s.width, s.value, s.enabled};
    return;
  }
  s.error = "exhausted";
}
struct Live {
  Page* pages[4]{};
  int openEvent(perf_event_attr& a, int group) {
    return syscall(SYS_perf_event_open, &a, 0, -1, group, PERF_FLAG_FD_CLOEXEC);
  }
  int id(int fd, U& id) {
    return ioctl(fd, PERF_EVENT_IOC_ID, &id);
  }
  int enable(int fd) {
    return ioctl(fd, PERF_EVENT_IOC_ENABLE, PERF_IOC_FLAG_GROUP);
  }
  Page* map(int fd) {
    return static_cast<Page*>(
        mmap(nullptr, getpagesize(), PROT_READ, MAP_SHARED, fd, 0));
  }
  void release(Page* p, int fd) {
    if (p && p != MAP_FAILED)
      munmap(p, getpagesize());
    if (fd >= 0)
      close(fd);
  }
  unsigned lock(Page* p) {
    return __atomic_load_n(&p->lock, __ATOMIC_ACQUIRE);
  }
  U pmc(unsigned n) {
#if defined(__x86_64__)
    return __rdpmc(n);
#else
    return 0;
#endif
  }
};
struct Packet {
  U begin{}, end{};
  ssize_t bytes{};
  int error{};
  U data[11]{};
};
struct Check {
  Snap a, b;
  Packet packet;
  int cpu{};
  bool valid{};
};
struct ThreadGroup {
  explicit ThreadGroup(bool fake, bool r2 = false) : fake(fake), r2(r2) {}
  const char* eventName(int i) const {
    return r2 ? r2Names[i] : names[i];
  }
  U eventConfig(int i) const {
    return r2 ? r2Config[i] : config[i];
  }
  U eventMask(int i) const {
    return r2 ? r2Masks[i] : masks[i];
  }
  ThreadGroup(const ThreadGroup&) = delete;
  const bool fake;
  const bool r2;
  bool attempted{}, ready{};
  Live live;
  const std::thread::id owner = std::this_thread::get_id();
  int fds[4] = {-1, -1, -1, -1};
  U ids[4]{};
  State states[4]{};
  U previous{}, tick{};
  template <typename IO>
  void setup(IO& io) {
    auto check = [](bool ok, const char* op, int i) {
      if (!ok)
        throw std::system_error(
            errno, std::generic_category(), fmt::format("{} slot {}", op, i));
    };
    for (int i = 0; i < 4; i++) {
      perf_event_attr a{};
      a.type = PERF_TYPE_RAW;
      a.size = sizeof(a);
      a.config = eventConfig(i);
      a.config1 = eventMask(i);
      a.read_format = 15;
      a.pinned = a.disabled = i == 0;
      a.exclude_kernel = a.exclude_hv = 1;
      fds[i] = io.openEvent(a, i ? fds[0] : -1);
      check(fds[i] >= 0, "open", i);
      check(io.id(fds[i], ids[i]) == 0 && ids[i], "id", i);
      for (int j = 0; j < i; j++)
        check(ids[i] != ids[j], "duplicate id", i);
      io.pages[i] = io.map(fds[i]);
      check(io.pages[i] && io.pages[i] != MAP_FAILED, "mmap", i);
    }
    check(io.enable(fds[0]) == 0, "enable", 0);
  }
  void start() {
    if (owner != std::this_thread::get_id() || attempted)
      throw std::logic_error("Foreign or repeated start");
    attempted = true;
    if (fake) {
      for (int i = 0; i < 4; i++)
        ids[i] = i + 1;
      ready = true;
      return;
    }
    if (!gnr())
      throw std::runtime_error("Require Intel family 6 model 173");
    setup(live);
    ready = true;
  }
  ~ThreadGroup() {
    for (int i = 3; i >= 0; i--)
      live.release(live.pages[i], fds[i]);
  }
  template <class Clock = U (*)()>
  Snap snap(Clock clock = +[]() { return now(); }) noexcept {
    Snap s{};
    if (owner != std::this_thread::get_id() || !ready)
      return s;
    s.begin = clock();
    fence();
    if (fake) {
      ++tick;
      for (unsigned i = 0; i < 4; i++) {
        auto& v = s.slots[i];
        v.index = i + 1;
        v.cap = true;
        v.width = 48;
        v.enabled = v.running = tick;
        v.raw = v.value = tick * (i + 1);
      }
    } else
      for (int i = 0; i < 4; i++)
        counter(live, i, states[i], s.slots[i]);
    fence();
    s.end = clock();
    return s;
  }
  bool validate(const Check& c) const {
    auto& p = c.packet;
    auto x = p.data;
    if (c.cpu != 2 || !c.a.valid() || !c.b.valid() || p.begin < c.a.end ||
        p.end <= p.begin || c.b.begin < p.end || p.bytes != sizeof(p.data) ||
        p.error || x[0] != 4 || x[1] <= previous || x[1] != x[2])
      return false;
    for (int i = 0; i < 4; i++)
      if (x[4 + 2 * i] != ids[i] || c.a.slots[i].value > x[3 + 2 * i] ||
          c.b.slots[i].value < x[3 + 2 * i])
        return false;
    return true;
  }
  Check verify() {
    Check c{};
    if (owner != std::this_thread::get_id() || !ready)
      return c;
    c.a = snap();
    auto& p = c.packet;
    p.begin = now();
    if (fake) {
      p.bytes = sizeof(p.data);
      p.data[0] = 4;
      p.data[1] = p.data[2] = tick;
      for (int i = 0; i < 4; i++) {
        p.data[3 + 2 * i] = c.a.slots[i].value;
        p.data[4 + 2 * i] = ids[i];
      }
    } else {
      p.bytes = read(fds[0], p.data, sizeof(p.data));
      if (p.bytes < 0)
        p.error = errno;
    }
    p.end = now();
    c.b = snap();
    c.cpu = sched_getcpu();
    c.valid = validate(c);
    previous = p.data[1];
    return c;
  }
};
} // namespace facebook::velox::memtraffic::test::rd
