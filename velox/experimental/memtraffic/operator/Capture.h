#pragma once
#include "Group.h"

namespace opraw {
enum Fault {
  clean,
  preAudit,
  postAudit,
  body,
  failedExit,
  exhaustion,
  entryClock,
  exitClock,
  stopClock,
  leftClock,
  leftPlain,
  wrongToken,
  reverseStop,
  thrown,
  ownerCheck,
  tokenCheck,
  readyCheck,
  reverseEntry,
  reverseExit,
  reverseLeft,
#if !C68B_LIVE
  counterOverflow,
  activeOverflow,
#endif
};
struct Listener final : Capture {
  Store& store;
  Header& h;
  const Schedule& schedule;
  const Plan& plan;
  Group group;
  Fault fault;
  pthread_t owner = pthread_self();
  atomic<U> ready{0};
  U active = 0;
  U ord[3][6][8]{};
  Counts before{};
  Listener(
      Store& s,
      const Schedule& sched,
      U task,
      bool scripted = false,
      Fault f = clean)
      : store(s),
        h(s.h),
        schedule(sched),
        plan(sched.plans[task]),
        group(h, scripted),
        fault(f) {
    initialize(h, task, plan);
  }
  static Key expected(const Identity& k) {
    static constexpr const char* nodes[3][6] = {
        {"2", "3", "4", "5", "6", "7"}, {"0", "3"}, {"1", "4"}};
    static constexpr const char* types[3][6] = {
        {"TableScan",
         "HashProbe",
         "HashProbe",
         "Aggregation",
         "FilterProject",
         "TopN"},
        {"TableScan", "HashBuild"},
        {"TableScan", "HashBuild"}};
    return {k.p, k.o, k.m, nodes[k.p][k.o], types[k.p][k.o], true};
  }
  void poison(U stage, U reason = 8) noexcept {
    if (!h.status) {
      h.status = 2;
      h.fail.stage = stage;
      h.fail.reason = group.invalidTime ? 4 : reason;
      h.fail.token = active ? active : missing;
    }
  }
  void recordFailure(U stage, U reason) noexcept {
    poison(stage, reason);
    h.status = 2;
    h.fail.reason |= reason;
  }
  void deadline(U observed, U limit) noexcept {
    if (!validTime(observed) || observed >= limit)
      recordFailure(19, Expiry);
  }
  void teardown() {
    if (!group.cleanup())
      recordFailure(group.cleanupStage, Cleanup);
  }
  bool start() {
    if (!group.open()) {
      int e = group.openError;
      poison(group.openStage, 1);
      h.fail.error = e;
      if (group.openStage == 2 && !h.enabled && !h.fail.direct &&
          (e == 2 || e == 22 || e == 95 || e == 19 || e == 16 || e == 28))
        h.status = 1;
    } else if (!group.direct(1, 10, fault == preAudit))
      poison(6, 64);
    else if (!group.direct(2, 30))
      poison(7, 16);
    if (!h.status)
      h.construct = group.stamp(90);
    if (group.invalidTime)
      poison(8, 4);
    return !h.status;
  }
  [[gnu::noinline]] bool service(Row& row, bool exit, U t) noexcept {
    if (h.snaps >= 892)
      return false;
    auto& z = store.snaps[h.snaps++];
    z.start = group.stamp(t);
    atomic_signal_fence(memory_order_seq_cst);
    _mm_lfence();
    atomic_signal_fence(memory_order_seq_cst);
    bool owned = pthread_equal(owner, pthread_self());
    U expectedToken = active;
#if !C68B_LIVE
    if (fault == ownerCheck)
      owned = false;
    if (fault == tokenCheck)
      ++expectedToken;
#endif
    bool identity = owned && expectedToken == row.token &&
        row.token == ((h.generation << 32) | (row.seq + 1)) &&
        row.generation == h.generation;
    bool ok =
        identity && ready.load(memory_order_acquire) == (exit ? row.token : 0);
    if (!ok) {
      z.begin = z.end = missing;
      z.finish = group.stamp(t + 3);
      ++h.endpoint[exit].requests;
      poison(exit ? 11 : 9, identity ? 2 : 8);
      return false;
    }
    if (exit)
      ++group.fakeValue;
    ok = ok &&
        group.snapshot(z, t, exit ? fault == failedExit : fault == exhaustion);
    if (ok && !exit) {
      for (int i = 0; i < 4; i++)
        before[i] = z.slots[i].value;
      ready.store(row.token, memory_order_release);
    } else if (ok) {
      auto& str = h.strata[row.k];
      Counts updated;
      U elapsed = row.stop - row.start;
      for (int i = 0; i < 4; i++) {
        U delta = z.slots[i].value - before[i];
        updated[i] = str.delta[i] + delta;
        if (updated[i] < delta || (!h.group && i == 3 && !delta))
          ok = false;
      }
      if (row.stop < row.start || str.active > missing - elapsed ||
          str.version >= 7536)
        ok = false;
      if (ok) {
        str.delta = updated;
        ++str.calls;
        ++str.selected;
        str.active += elapsed;
        str.selectedActive += elapsed;
        ++h.pairs;
        ready.store(0, memory_order_relaxed);
        atomic_ref<U>(str.version).store(str.selected, memory_order_release);
      }
    }
    atomic_signal_fence(memory_order_seq_cst);
    _mm_mfence();
    _mm_lfence();
    atomic_signal_fence(memory_order_seq_cst);
    z.finish = group.stamp(t + 3);
    // A failed trailing clock cannot revoke a published release store.
    if (ok)
      row.flags |= exit ? 8 : 4;
    return group.finishService(h.endpoint[exit], z, ok);
  }
  U enter(Key k) noexcept override {
    if (h.status)
      return 0;
    U i = h.rows, t = 100 + i * 20, a = group.stamp(t);
    if (group.invalidTime) {
      poison(9, 4);
      return 0;
    }
    if (active || i >= 7536 || !pthread_equal(owner, pthread_self())) {
      if (active)
        store.rows[i - 1].flags |= 32;
      poison(9);
      return 0;
    }
    auto id = schedule.keys[i];
    if (k != expected(id) || ord[id.p][id.o][id.m]++ != id.n) {
      poison(9);
      return 0;
    }
    active = (h.generation << 32) | (i + 1);
    bool sel = plan.bits[i];
    Row& row = store.rows[h.rows++];
    row = {
        i,
        id.p,
        id.o,
        id.m,
        id.n,
        id.k,
        sel,
        sel ? h.snaps * 352 : missing,
        a,
        missing,
        missing,
        missing,
        missing,
        missing,
        h.generation,
        active};
    if (sel) {
      if (!service(row, false, t)) {
        poison(9, 64);
        return 0;
      }
    }
    row.start = group.stamp(t + 4);
    row.entered = group.stamp(t + 5);
    if (group.invalidTime) {
      poison(9, 4);
      return 0;
    }
    return active;
  }
  // Re-evaluate checked additions only on a failed exit. No diagnostic work
  // in the service window, and no inference from an unaccepted snapshot.
  [[gnu::cold, gnu::noinline]] U exitReason(const Row& row) const noexcept {
    if (h.status || group.invalidTime || h.fail.slot != missing ||
        h.snaps != 2 * (h.pairs + 1) || row.stop < row.start)
      return 64;
    const auto& z = store.snaps[h.snaps - 1];
    const auto& str = h.strata[row.k];
    bool overflow = str.active > missing - (row.stop - row.start);
    for (unsigned i = 0; i < 4; ++i) {
      const auto& slot = z.slots[i];
      if (!slot.index || slot.value < before[i] ||
          group.history[i].value != slot.value)
        return 64;
      for (unsigned j = 0; j < i; ++j)
        if (slot.index == z.slots[j].index)
          return 64;
      overflow |= str.delta[i] > missing - (slot.value - before[i]);
    }
    return overflow ? U(Overflow) : 64;
  }
  void leave(Key k, U token, bool threw) noexcept override {
    if (h.status)
      return;
    U t = 100 + (h.rows - 1) * 20, a = group.stamp(t + 9),
      stop = group.stamp(t + 10);
    if (h.status)
      return;
    if (!active || !pthread_equal(owner, pthread_self())) {
      poison(11);
      return;
    }
    auto& row = store.rows[h.rows - 1];
    if (group.invalidTime || !validTime(row.start) || stop < row.start) {
      poison(11, 4);
      return;
    }
    if (token != active || token != row.token || token >> 32 != h.generation ||
        uint32_t(token) != h.rows || k != expected(schedule.keys[h.rows - 1])) {
      poison(11);
      return;
    }
    row.leave = a;
    row.stop = stop;
    row.flags |= 64;
    if (threw) {
      row.flags |= 16;
      poison(11);
      return;
    }
    row.flags |= 2;
    if (row.flags & 1) {
      row.flags |= 128;
#if !C68B_LIVE
      // Stage an overflowing operand for one selected call only. Retain the
      // exact previously committed prefix in the serialized failure record.
      auto& str = h.strata[row.k];
      U* operand = fault == counterOverflow ? &str.delta[0]
          : fault == activeOverflow ? &str.active : nullptr;
      U saved = operand ? *operand : 0;
      if (operand)
        *operand = missing;
#endif
      if (!service(row, true, t + 10)) {
        poison(11, exitReason(row));
#if !C68B_LIVE
        if (operand)
          *operand = saved;
#endif
        return;
      }

    } else {
      auto& str = h.strata[row.k];
      if (str.active > missing - (stop - row.start)) {
        poison(11, Overflow);
        return;
      }
      str.active += stop - row.start;
      ++str.calls;
    }
    ++h.committed;
    active = 0;
    row.left = group.stamp(t + 14);
    if (group.invalidTime) {
      poison(11, 4);
      h.fail.token = row.token;
    }
  }
  bool resultsReady() const noexcept override {
    return h.committed == 7536 && !active && h.release != missing &&
        (!h.status || h.fail.stage >= 13);
  }
  void deleted() override {
    if (!h.status)
      h.deletion = group.stamp(151000);
  }
  void released() override {
    if (h.status)
      return;
    h.release = group.stamp(151001);
    if (group.invalidTime || active || h.committed != 7536 ||
        h.pairs != (plan.label % 2 ? 446 : 292))
      poison(12);
    else if (!group.direct(3, 151010))
      poison(13, 16);
    else if (!group.direct(4, 151030, fault == postAudit ? 2 : 0))
      poison(14, 64);
    else if (!group.disable())
      recordFailure(15, Cleanup);
    else if (!group.direct(5, 151050))
      poison(16, 16);
    teardown();
  }
};
} // namespace opraw
