#pragma once
#include <pthread.h>
#include <sched.h>
#include <sys/resource.h>
#include <x86intrin.h>
#include "Wire.h"
#if C68B_LIVE
#include <cpuid.h>
#include <linux/perf_event.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <sys/utsname.h>
#include <sstream>
#endif

namespace opraw {
#if C68B_LIVE
// No booking or approval exists. The live review artifact must be rebuilt
// with an independently reviewed manifest pin before acquisition is possible.
[[gnu::noinline]] inline bool approvedHost() try {
  if (env("C68B_MODE") != "live" || env("C68B_MANIFEST").empty())
    return false;
  string input = file(env("C68B_MANIFEST")), digest = hexOf(hashOf(input));
  if (digest != env("C68B_APPROVAL") || digest != env("C68B_TOKEN"))
    return false;
  istringstream in(input);
  string mode, host, machine, booking, spare;
  U model, cpu, limit, deadline;
  if (!(in >> mode >> host >> machine >> booking >> model >> cpu >> limit >>
        deadline) ||
      in >> spare)
    return false;
  utsname unameBuf{};
  unsigned a, b, c, d;
  cpu_set_t set;
  if (mode != "live" || uname(&unameBuf) || host != unameBuf.nodename ||
      machine + "\n" != file("/etc/machine-id") ||
      booking != env("C68B_BOOKING") || booking == "none" || model != 173 ||
      !__get_cpuid(1, &a, &b, &c, &d) || ((a >> 8) & 15) != 6 ||
      (((a >> 12) & 240) | ((a >> 4) & 15)) != 173 || cpu != 2 ||
      sched_getcpu() != 2 || sched_getaffinity(0, sizeof(set), &set) ||
      CPU_COUNT(&set) != 1 || !CPU_ISSET(2, &set) || limit != 1568 ||
      now() >= deadline || deadline - now() > 900000000000ULL)
    return false;
  return digest == string(64, '0');
} catch (...) {
  return false;
}
#endif

struct History {
  Slot last{};
  U value = 0;
  bool accept(const Slot& s) {
    if (s.first != s.last || (s.last & 1) || !s.index || !s.width ||
        s.width > 64 || !s.cap || s.en < s.run || s.en < last.en ||
        s.run < last.run || s.run - last.run > s.en - last.en)
      return false;
    if (last.index &&
        (last.index != s.index || last.width != s.width ||
         s.first < last.first || s.first - last.first >= 0x80000000u ||
         (s.first == last.first &&
          (s.en != last.en || s.run != last.run || s.offset != last.offset))))
      return false;
    U mask = missing >> (64 - s.width), sign = U(1) << (s.width - 1);
    U raw = s.raw & mask;
    if (raw < (last.raw & mask) ||
        ((raw ^ sign) - sign + s.offset) != s.value || s.value < value)
      return false;
    last = s;
    value = s.value;
    return true;
  }
};
struct Group {
  Header& h;
  History history[4]{};
  bool script;
  int openError = 0;
  U openStage = 2;
  U fakeValue = 0;
  int fd[4] = {-1, -1, -1, -1};
#if C68B_LIVE
  perf_event_mmap_page* pages[4]{};
  size_t pageSize = sysconf(_SC_PAGESIZE);
  [[gnu::noinline]] bool acquire() {
    if (!approvedHost() || h.task >= 1568 || h.mode || h.group > 1)
      return false;
    for (int i = 0; i < 4; i++) {
      perf_event_attr a{};
      a.size = sizeof(a);
      a.type = PERF_TYPE_RAW;
      a.config = h.attrs[i][1];
      a.config1 = h.attrs[i][2];
      a.read_format = 15;
      a.exclude_kernel = a.exclude_hv = 1;
      a.disabled = a.pinned = i == 0;
      fd[i] =
          syscall(SYS_perf_event_open, &a, 0, -1, fd[0], PERF_FLAG_FD_CLOEXEC);
      if (fd[i] < 0) {
        openError = errno;
        return false;
      }
      h.opened |= 1U << i;
      if (ioctl(fd[i], PERF_EVENT_IOC_ID, &h.ids[i])) {
        openError = errno;
        openStage = 1;
        return false;
      }
      if (!h.ids[i])
        return false;
      auto ptr = mmap(nullptr, pageSize, PROT_READ, MAP_SHARED, fd[i], 0);
      if (ptr == MAP_FAILED) {
        openStage = 3;
        openError = errno;
        return false;
      }
      pages[i] = static_cast<perf_event_mmap_page*>(ptr);
      h.mapped |= 1U << i;
    }
    return true;
  }
  [[gnu::noinline]] bool counter(int i, Slot& s) noexcept {
    auto p = pages[i];
    U info = 0;
    for (int r = 0; r < 8; r++) {
      uint32_t seq = __atomic_load_n(&p->lock, __ATOMIC_ACQUIRE);
      s = {
          seq,
          seq,
          missing,
          missing,
          0,
          missing,
          missing,
          missing,
          missing,
          missing,
          missing};
      if (seq & 1) {
        info |= U(1) << (8 + r);
        s.attempt = info + r + 1;
        continue;
      }
      s.index = __atomic_load_n(&p->index, __ATOMIC_RELAXED);
      s.width = __atomic_load_n(&p->pmc_width, __ATOMIC_RELAXED);
      s.cap = (__atomic_load_n(&p->capabilities, __ATOMIC_RELAXED) >> 2) & 1;
      s.offset = __atomic_load_n(&p->offset, __ATOMIC_RELAXED);
      s.en = __atomic_load_n(&p->time_enabled, __ATOMIC_RELAXED);
      s.run = __atomic_load_n(&p->time_running, __ATOMIC_RELAXED);
      const auto& last = history[i].last;
      bool valid = s.cap && s.index && s.index <= 8 && s.width &&
          s.width <= 64 &&
          (!last.index || (s.index == last.index && s.width == last.width));
      if (valid) {
        _mm_lfence();
        s.raw = __rdpmc(s.index - 1);
        _mm_lfence();
        unsigned shift = 64 - s.width;
        s.value = s.offset + U(int64_t(s.raw << shift) >> shift);
      }
      atomic_signal_fence(memory_order_seq_cst);
      s.last = __atomic_load_n(&p->lock, __ATOMIC_ACQUIRE);
      if (seq == s.last) {
        s.attempt = info + r + 1;
        return valid;
      }
      info |= U(1) << (16 + r);
      if (s.last & 1)
        info |= U(1) << (24 + r);
      s.attempt = info + r + 1;
    }
    return false;
  }
#endif
  explicit Group(Header& hdr, bool scripted) : h(hdr), script(scripted) {}
  bool invalidTime = false;
  U lastStamp = 0;
#if !C68B_LIVE
  enum Inject { None, Open, Id, Map, Enable, Read, Eof, Short, Disable, Unmap, Close };
  Inject inject = None;
  int target = 0;
  bool mappedPage[4]{};
  vector<int> trace;
  U failAt = missing, replacement = missing;
#endif
  U stamp(U t) noexcept {
#if !C68B_LIVE
    if (script && t == failAt)
      t = replacement;
#endif
    U value =
#if !C68B_LIVE
        script ? t :
#endif
        relative(h.origin, now());
    if (!validTime(value) || value < lastStamp)
      invalidTime = true;
    lastStamp = value;
    return value;
  }
  bool finishService(Stats& stats, const Snap& z, bool ok) noexcept {
    if (!stats.update(z, ok))
      invalidTime = true;
    return ok && !invalidTime;
  }
  bool snapshot(Snap& z, U t, [[maybe_unused]] bool bad = false) noexcept {
    z.begin = stamp(t + 1);
    _mm_lfence();
    bool ok = !invalidTime;
    for (int i = 0; ok && i < 4; i++) {
      auto& s = z.slots[i];
#if C68B_LIVE
      ok = counter(i, s);
#else
      if (!mappedPage[i]) return false;
      U ticks = script ? t : z.begin;
      uint32_t seq = uint32_t(ticks * 2 + bad);
      if (bad) {
        s = {
            seq,
            seq,
            missing,
            missing,
            0xff08,
            missing,
            missing,
            missing,
            missing,
            missing,
            missing};
        ok = false;
      } else {
        s = {
            seq,
            seq,
            U(i + 1),
            48,
            1,
            1,
            0,
            ticks,
            ticks,
            fakeValue,
            fakeValue};
      }
#endif
      if (!ok || !history[i].accept(s) || s.index > 64 ||
          !(h.attrs[i][8] & (U(1) << (s.index - 1)))) {
        h.fail.slot = i;
        h.fail.attempt = s.attempt & 255;
        ok = false;
        break;
      }
      for (int j = 0; j < i; j++)
        if (s.index == z.slots[j].index)
          ok = false;
      if (!ok)
        break;
    }
    _mm_lfence();
    z.end = stamp(t + 2);
    if (z.end <= z.begin)
      invalidTime = true;
    return ok && !invalidTime;
  }
  bool audit(Snap& z, int side, U t, bool bad) {
    z.start = stamp(t);
    bool ok = snapshot(z, t, bad);
    z.finish = stamp(t + 3);
    return finishService(h.audit[side], z, ok);
  }
  bool direct(int j, U t = 0, int fault = 0) {
    auto& d = h.direct[j];
    d.state = 1;
    h.fail.direct = j + 1;
    bool bracket = j != 0 && j != 5;
    if (bracket) {
      d.brackets = 1;
      if (!audit(d.frames[0], 0, t, fault == 1))
        return false;
    }
    U a = t + (bracket ? 3 : 0);
    d.begin = stamp(a);
    if (invalidTime)
      return false;
#if C68B_LIVE
    d.length = read(fd[0], d.packet, 88);
    if (d.length == missing)
      d.error = errno;
#else
    U ticks = j == 0 ? 0
        : j == 5     ? (script ? t - 1 : h.direct[4].frames[1].slots[0].en)
                     : d.begin;
    d.packet[0] = 4;
    d.packet[1] = d.packet[2] = ticks;
    for (int i = 0; i < 4; i++) {
      d.packet[3 + 2 * i] = fakeValue;
      d.packet[4 + 2 * i] = h.ids[i];
    }
    d.length = 88;
    if (j == target && (inject == Read || inject == Eof || inject == Short)) {
      d.length = inject == Read ? missing : inject == Short ? 16 : 0;
      d.error = inject == Read ? EIO : 0;
      memset(d.packet + (inject == Short ? 2 : 0), 0, inject == Short ? 72 : 88);
    }
#endif
    d.end = stamp(a + 1);
    if (d.end <= d.begin)
      invalidTime = true;
    if (invalidTime || d.length != 88 || d.packet[0] != 4)
      return false;
    for (int i = 0; i < 4; i++) {
      auto v = d.packet[3 + i * 2];
      if (d.packet[4 + i * 2] != h.ids[i] || (!j && v) || v < history[i].value)
        return false;
      history[i].value = v;
    }
    auto& l = history[0].last;
    if (j &&
        (d.packet[2] < l.run || d.packet[1] < l.en ||
         d.packet[2] - l.run > d.packet[1] - l.en))
      return false;
    if (bracket) {
      d.brackets = 2;
      if (!audit(d.frames[1], 1, a + 1, fault == 2))
        return false;
    }
    d.state = 2;
    return true;
  }
  bool open() {
#if C68B_LIVE
    if (!acquire())
      return false;
#else
    for (int i = 0; i < 4; i++) {
      if (i == target && inject == Open) {
        openError = EBUSY;
        return false;
      }
      fd[i] = 100 + i;
      h.opened |= 1U << i;
      if (i == target && inject == Id) {
        openStage = 1;
        openError = EIO;
        return false;
      }
      h.ids[i] = (script ? 42 : 100 + 4 * h.task) + i;
      if (i == target && inject == Map) {
        openStage = 3;
        openError = ENOMEM;
        return false;
      }
      mappedPage[i] = true;
      h.mapped |= 1U << i;
    }
#endif
    if (!direct(0, 1)) {
      openStage = 4;
      openError = h.direct[0].error;
      return false;
    }
#if C68B_LIVE
    if (ioctl(fd[0], PERF_EVENT_IOC_ENABLE, PERF_IOC_FLAG_GROUP)) {
      openStage = 5;
      openError = errno;
      return false;
    }
#else
    if (inject == Enable) {
      openStage = 5;
      openError = EIO;
      return false;
    }
#endif
    h.enabled = 1;
    return true;
  }
  bool disable() {
    if (!h.enabled || h.disabled)
      return true;
#if C68B_LIVE
    if (ioctl(fd[0], PERF_EVENT_IOC_DISABLE, PERF_IOC_FLAG_GROUP))
      return false;
#else
    if (inject == Disable) return false;
#endif
    h.disabled = 1;
    return true;
  }
  U cleanupStage = 0;
  array<array<U, 3>, 8> teardown{};
  uint32_t attempts = 0;
  bool cleanup() {
    bool ok = disable();
    if (!ok) cleanupStage = 15;
#if C68B_LIVE
    for (int i = 3; i >= 0; i--)
      if (pages[i]) {
        int rc = munmap(pages[i], pageSize);
        teardown[attempts++] = {17, U(i), rc ? U(errno) : 0};
        if (!rc)
          h.unmapped |= 1U << i;
        else {
          if (!cleanupStage) cleanupStage = 17;
          ok = false;
        }
        pages[i] = nullptr;
      }
    for (int i = 3; i >= 0; i--)
      if (fd[i] >= 0) {
        int rc = close(fd[i]);
        teardown[attempts++] = {18, U(i), rc ? U(errno) : 0};
        if (!rc)
          h.closed |= 1U << i;
        else {
          if (!cleanupStage) cleanupStage = 18;
          ok = false;
        }
        fd[i] = -1;
      }
#else
    for (int stage : {17, 18}) {
      for (int i = 3; i >= 0; --i) {
        if (stage == 17 ? !mappedPage[i] : fd[i] < 0) continue;
        trace.push_back(stage * 10 + i);
        bool failed = target == i && inject == (stage == 17 ? Unmap : Close);
        teardown[attempts++] = {U(stage), U(i), failed ? U(EIO) : 0};
        if (failed) {
          if (!cleanupStage) cleanupStage = stage;
          ok = false;
        } else {
          (stage == 17 ? h.unmapped : h.closed) |= 1U << i;
        }
        if (stage == 17) mappedPage[i] = false;
        else fd[i] = -1;
      }
    }
#endif
    return ok;
  }
  ~Group() {
    if (!cleanupStage && (h.closed != h.opened || h.unmapped != h.mapped))
      cleanup();
  }
};
} // namespace opraw
