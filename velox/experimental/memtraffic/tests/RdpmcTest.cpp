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
#include <gtest/gtest.h>
#include "RdpmcGroup.h"

namespace facebook::velox::memtraffic::test::rd {
namespace {
struct Script {
  Page page{};
  Page* pages[4] = {&page};
  int calls{}, reads{};
  std::vector<unsigned> locks;
  bool recover{};
  Script() {
    page.index = 1;
    page.pmc_width = 48;
    page.cap_user_rdpmc = 1;
  }
  unsigned lock(Page*) {
    if (recover && calls == 2) {
      page.index = 1;
      page.offset = 11;
      page.cap_user_rdpmc = 1;
    }
    return calls < int(locks.size()) ? locks[calls++] : 2;
  }
  U pmc(unsigned n) {
    ++reads;
    return 0xffffffffffffffffULL;
  }
};
TEST(RdpmcTest, ownership) {
  ThreadGroup g(true);
  EXPECT_FALSE(g.snap().valid());
  EXPECT_FALSE(g.verify().valid);
  std::thread other([&] { EXPECT_THROW(g.start(), std::logic_error); });
  other.join();
  EXPECT_FALSE(g.attempted);
  g.start();
  EXPECT_THROW(g.start(), std::logic_error);
  EXPECT_EQ(g.tick, 0);
  EXPECT_TRUE(g.snap().valid());
}
TEST(RdpmcTest, eighthAttempt) {
  for (bool exhausted : {false, true}) {
    Script io;
    io.page.offset = 11;
    for (unsigned j = 0; j < 8; ++j) {
      io.locks.push_back(2 * j);
      io.locks.push_back(2 * j + (j == 7 && !exhausted ? 0 : 2));
    }
    State state{};
    Slot slot{};
    counter(io, 0, state, slot);
    EXPECT_EQ(io.reads, 8);
    EXPECT_EQ(io.calls, 16);
    EXPECT_EQ(slot.retry, exhausted ? 8 : 7);
    if (exhausted)
      EXPECT_STREQ(slot.error, "exhausted");
    else
      EXPECT_EQ(slot.error, nullptr);
    EXPECT_EQ(state.last, exhausted ? 0 : 10);
  }
}
TEST(RdpmcTest, retryReload) {
  Script io;
  io.recover = true;
  io.locks = {0, 2, 2, 2};
  io.page.offset = 5;
  State st;
  Slot s;
  counter(io, 0, st, s);
  EXPECT_EQ(io.reads, 2);
  EXPECT_EQ(s.retry, 1);
  EXPECT_EQ(s.value, 10);
}
TEST(RdpmcTest, sequence) {
  for (bool clear : {true, false}) {
    Script io;
    io.recover = true;
    if (clear)
      io.page.index = 0;
    else
      io.page.cap_user_rdpmc = 0;
    io.locks = {0, 2, 2, 2};
    State state;
    Slot s;
    io.page.offset = 11;
    counter(io, 0, state, s);
    EXPECT_FALSE(s.error);
    EXPECT_EQ(s.value, 10);
    EXPECT_EQ(io.reads, 1);
    EXPECT_EQ(s.retry, 1);
    io.page.index = 2;
    counter(io, 0, state, s);
    EXPECT_STREQ(s.error, "remap");
    EXPECT_EQ(io.reads, 1);
  }
  for (unsigned w : {0, 1, 48, 64, 65}) {
    Script io;
    io.page.pmc_width = w;
    io.page.offset = 10;
    io.locks = {1, 2, 2};
    Slot s;
    State st;
    counter(io, 0, st, s);
    EXPECT_EQ(bool(s.error), w == 0 || w > 64);
    if (!s.error) {
      EXPECT_EQ(s.value, 9);
    }
  }
  Script io;
  io.locks.assign(8, 1);
  Slot s;
  State st;
  counter(io, 0, st, s);
  EXPECT_STREQ(s.error, "exhausted");
  io.page.index = 0;
  counter(io, 0, st, s);
  EXPECT_STREQ(s.error, "metadata");
  EXPECT_EQ(io.reads, 0);
  io.page.index = 1;
  io.page.time_enabled = 1;
  counter(io, 0, st, s);
  EXPECT_STREQ(s.error, "time");
}
struct Faults {
  int fail;
  Page* pages[4]{};
  Page page{};
  int opened{};
  bool r2{};
  int openEvent(perf_event_attr& a, int group) {
    EXPECT_EQ(a.config, r2 ? r2Config[opened] : config[opened]);
    EXPECT_EQ(a.config1, r2 ? r2Masks[opened] : masks[opened]);
    EXPECT_EQ(group, opened ? 100000 : -1);
    return fail == 0 ? -1 : 100000 + opened++;
  }
  int id(int fd, U& id) {
    id = fd;
    return fail == 1 ? -1 : 0;
  }
  Page* map(int) {
    return fail == 2 ? static_cast<Page*>(MAP_FAILED) : &page;
  }
  int enable(int) {
    return fail == 3 ? -1 : 0;
  }
};
TEST(RdpmcTest, r2) {
  ThreadGroup group(true, true);
  Faults io{-1};
  io.r2 = true;
  group.setup(io);
  std::fill_n(group.fds, 4, -1);
  EXPECT_EQ(io.opened, 4);
  const auto counts = r2Directions({2, 5, 1, 3});
  EXPECT_EQ(counts[0], -7);
  EXPECT_EQ(counts[1], 3);
  EXPECT_EQ(counts[2], -4);
  EXPECT_EQ(r2Directions({0, UINT64_MAX, 0, 0})[0], -2 * __int128(UINT64_MAX));
}
TEST(RdpmcTest, releaseFailures) {
#ifdef NDEBUG
  for (int i = 0; i < 4; i++) {
    ThreadGroup g(true);
    Faults f{i};
    EXPECT_THROW(g.setup(f), std::system_error);
    std::fill_n(g.fds, 4, -1);
  }
#endif
  ThreadGroup g(true);
  g.start();
  auto c = g.verify();
  g.previous = 0;
  c.cpu = 2;
  ASSERT_TRUE(g.validate(c));
  for (int n : {0, 8, -1}) {
    auto bad = c;
    bad.packet.bytes = n;
    EXPECT_FALSE(g.validate(bad));
  }
  std::swap(c.packet.data[4], c.packet.data[6]);
  EXPECT_FALSE(g.validate(c));
  std::swap(c.packet.data[4], c.packet.data[6]);
  c.packet.data[2]++;
  EXPECT_FALSE(g.validate(c));
  c.packet.data[2]--;
  c.packet.data[3] = 0;
  EXPECT_FALSE(g.validate(c));
  U n = 10;
  EXPECT_FALSE(g.snap([&]() { return --n; }).valid());
}
} // namespace
} // namespace facebook::velox::memtraffic::test::rd

#include "CompactTraffic.h"
namespace facebook::velox::memtraffic::test::rd {
TEST(RdpmcTest, loss) {
  ThreadGroup g(true);
  g.start();
  exec::OperatorCallInfo i{};
  Calls l(g, 1);
  l.reset('R', 7);
  auto a = l.onEnter(i);
  auto b = l.onEnter(i);
  l.onExit(i, b, false);
  l.onExit(i, a, false);
  EXPECT_THROW(l.exclusive(), std::runtime_error);
}
TEST(RdpmcTest, siblings) {
  ThreadGroup g(true);
  g.start();
  exec::OperatorCallInfo i{};
  Calls l(g, 4);
  l.reset('R', 7);
  auto a = l.onEnter(i), b = l.onEnter(i), c = l.onEnter(i);
  l.onExit(i, c, false);
  l.onExit(i, b, false);
  auto d = l.onEnter(i);
  l.onExit(i, d, false);
  l.onExit(i, a, false);
  for (int k = 0; k < 4; k++) {
    auto& e = l.rows[k].endpoints;
    e[1].snap.slots[0].value =
        e[0].snap.slots[0].value + std::array<int, 4>{100, 30, 10, 15}[k];
  }
  auto v = l.exclusive();
  for (int k = 0; k < 4; k++) {
    EXPECT_EQ(v[k]->at(0), (std::array<int, 4>{55, 20, 10, 15}[k]));
  }
  auto& e = l.rows[1].endpoints[0];
  e.snap.slots[0].error = "bad child";
  EXPECT_THROW(l.exclusive(), std::runtime_error);
  e.snap.slots[0].error = nullptr;
  e.end = 0;
  EXPECT_THROW(l.exclusive(), std::runtime_error);
  e.end = e.copyEnd - 1;
  EXPECT_THROW(l.exclusive(), std::runtime_error);
}
TEST(RdpmcTest, nesting) {
  ThreadGroup group(true);
  group.start();
  Calls calls(group, 3);
  calls.reset('R', 0);
  exec::OperatorCallInfo info{};
  auto a = calls.onEnter(info), b = calls.onEnter(info),
       c = calls.onEnter(info);
  calls.onExit(info, c, false);
  calls.onExit(info, b, false);
  calls.onExit(info, a, false);
  ASSERT_TRUE(calls.valid());
  for (int i = 0; i < 3; i++) {
    auto& r = calls.rows[i];
    r.endpoints[1].snap.slots[0].value =
        r.endpoints[0].snap.slots[0].value + std::array<int, 3>{100, 30, 10}[i];
  }
  auto v = calls.exclusive();
  EXPECT_EQ(v[0]->at(0), 70);
  EXPECT_EQ(v[1]->at(0), 20);
  EXPECT_EQ(v[2]->at(0), 10);
  calls.rows[1].selected = calls.rows[2].selected = false;
  EXPECT_FALSE(calls.exclusive()[0]);
  calls.rows[1].selected = true;
  calls.rows[1].endpoints[1].snap.slots[0].value = 1000;
  EXPECT_THROW(calls.exclusive(), std::runtime_error);
  calls.onExit(info, a, false);
  EXPECT_FALSE(calls.valid());
  calls.reset('S', 7);
  a = calls.onEnter(info);
  calls.onExit(info, a, true);
  EXPECT_FALSE(calls.valid());
  EXPECT_EQ(calls.depth, 0);
  calls.reset('M', 7);
  info.method = exec::OperatorMethod::kClose;
  std::thread t([&] {
    auto token = calls.onEnter(info);
    calls.onExit(info, token, false);
  });
  t.join();
  EXPECT_EQ(calls.foreign, 2);
  EXPECT_FALSE(calls.valid());
}
} // namespace facebook::velox::memtraffic::test::rd

namespace facebook::velox::memtraffic::test::rd {
TEST(RdpmcTest, compactNested) {
  ThreadGroup g(true);
  g.start();
  Calls markers(g, 2);
  markers.reset('M', 7);
  Compact c;
  c.reset();
  exec::OperatorCallInfo i{};
  for (exec::OperatorCallListener* listener :
       std::array<exec::OperatorCallListener*, 2>{&markers, &c}) {
    auto a = listener->onEnter(i);
    auto b = listener->onEnter(i);
    listener->onExit(i, b, false);
    listener->onExit(i, a, false);
  }
  EXPECT_TRUE(c.valid());
  EXPECT_EQ(c.ordinal[0][0][0], 2);
  EXPECT_EQ(c.peak, 2);
  EXPECT_EQ(replayMarkers(markers), std::pair(c.digest, c.peak));
  c.reset();
  EXPECT_EQ(c.ordinal[0][0][0], 0);
  EXPECT_EQ(c.digest, kOffset);
  auto a = c.onEnter(i);
  auto b = c.onEnter(i);
  c.onExit(i, b, true);
  c.onExit(i, a, true);
  EXPECT_EQ(c.depth, 0);
  EXPECT_EQ(c.throws, 2);
  EXPECT_FALSE(c.valid());
}

TEST(RdpmcTest, compactIntegrity) {
  Compact c;
  c.reset();
  exec::OperatorCallInfo i{};
  auto a = c.onEnter(i);
  auto b = c.onEnter(i);
  c.onExit(i, a, false);
  EXPECT_EQ(c.depth, 2);
  c.onExit(i, b, false);
  c.onExit(i, a, false);
  EXPECT_FALSE(c.valid());
  c.reset();
  c.size = c.exits = 65536;
  EXPECT_EQ(c.onEnter(i), 0);
  EXPECT_FALSE(c.valid());
  c.reset();
  for (int j = 0; j < 64; ++j)
    EXPECT_NE(c.onEnter(i), 0);
  EXPECT_EQ(c.onEnter(i), 0);
  EXPECT_EQ(c.depth, 64);
  EXPECT_NE(c.errors, 0);
}

TEST(RdpmcTest, compactForeignClose) {
  Compact c;
  c.reset();
  exec::OperatorCallInfo i{};
  i.method = exec::OperatorMethod::kClose;
  auto t = c.onEnter(i);
  std::thread other([&] { c.onExit(i, t, false); });
  other.join();
  EXPECT_EQ(c.depth, 1);
  c.onExit(i, t, false);
  EXPECT_FALSE(c.valid());
  EXPECT_THROW(c.reset(), std::runtime_error);
}
} // namespace facebook::velox::memtraffic::test::rd

#include "RdpmcSession.h"
namespace facebook::velox::memtraffic::test::rd::c60 {
TEST(C60, bins) {
  for (int endpoint : {0, 1}) {
    Row row{};
    auto& s = row.stats[endpoint];
    for (U ns : {999, 1000, 1001, 8000, 8001})
      ASSERT_TRUE(s.record(ns, 0));
    EXPECT_EQ(s.bins[19], 2);
    EXPECT_EQ(s.bins[20], 1);
    EXPECT_EQ(s.bins[24], 1);
    EXPECT_EQ(s.bins[25], 1);
    EXPECT_EQ(s.misses, 3);
    s.retries = UINT64_MAX;
    EXPECT_FALSE(s.record(9000, 1));
    Row dst{};
    EXPECT_THROW(reduce(dst, row), std::runtime_error);
  }
}

TEST(C60, vectors) {
  if (!getenv("C60_DIR"))
    GTEST_SKIP();
  std::string dir = getenv("C60_DIR");
  Policy p(dir + "/ordinal-map.csv");
  std::ostringstream actual;
  actual << "label,seed_hex,first_word_hex,first_bound,first_index,result\n";
  orders(&actual);
  p.select(-1, 0, &actual);
  p.select(0, 0, &actual);
  p.select(47, 7, &actual);
  std::ifstream file(dir + "/vectors.csv");
  EXPECT_EQ(
      actual.str(), std::string(std::istreambuf_iterator<char>(file), {}));
}

TEST(C60, frame) {
  if (!getenv("C60_DIR"))
    GTEST_SKIP();
  Policy p(std::string(getenv("C60_DIR")) + "/ordinal-map.csv");
  exec::OperatorCallInfo i{
      "task", UINT32_MAX, 0, 0, 0, "2", "TableScan", exec::OperatorMethod(0)};
  for (int fault = 0; fault <= 9; ++fault) {
    Listener l(p, 'D', 1, 0, 0, true);
    l.delay = 9000;
    l.retry = fault == 1 ? 8 : 7;
    l.badTime = fault == 2;
    U t = l.onEnter(i);
    if (fault == 3)
      l.onEnter(i);
    if (fault == 4)
      ++t;
    if (fault == 5)
      ++l.frameToken;
    if (fault == 6)
      std::thread([&] { l.onExit(i, t, false); }).join();
    if (fault == 7)
      l.poisoned = true;
    if (fault == 8)
      l.rows[l.row].active = UINT64_MAX;
    if (fault == 9)
      i.operatorId = 1;
    l.onExit(i, t, false);
    if (fault) {
      EXPECT_TRUE(l.poisoned) << fault;
      EXPECT_EQ(l.onEnter(i), 0);
      Saved s;
      EXPECT_THROW(publish(l, s), std::runtime_error);
    } else {
      EXPECT_FALSE(l.poisoned);
      for (auto& s : l.rows[l.row].stats) {
        EXPECT_EQ(s.bins[25], 1);
        EXPECT_EQ(s.retries, 7);
      }
      l.onExit(i, t, false);
      EXPECT_TRUE(l.poisoned);
    }
  }
}

TEST(C60, rejectBeforeCommit) {
  if (!getenv("C60_DIR"))
    GTEST_SKIP();
  Policy p(std::string(getenv("C60_DIR")) + "/ordinal-map.csv");
  exec::OperatorCallInfo i{
      "task", UINT32_MAX, 0, 0, 0, "2", "TableScan", exec::OperatorMethod(0)};
  for (auto failure : {"throw", "generation", "overflow"}) {
    SCOPED_TRACE(failure);
    Listener l(p, 'D', 2, 0, 0, true);
    auto token = l.onEnter(i);
    ASSERT_EQ(l.ready.load(), token);
    auto& row = l.rows[l.row];
    const std::string kind(failure);
    if (kind == "overflow")
      row.sums[3] = std::numeric_limits<__int128>::max();
    auto initial = row.sums;
    l.onExit(
        i,
        kind == "generation" ? token - (U(1) << 32) : token,
        kind == "throw");
    EXPECT_TRUE(l.poisoned);
    EXPECT_EQ(l.ready.load(), token);
    EXPECT_EQ(l.versions[l.row].load(), 0);
    EXPECT_EQ(row.calls, 0);
    EXPECT_EQ(row.sums, initial);
  }
}
TEST(C60, receipt) {
  if (!getenv("C60_DIR"))
    GTEST_SKIP();
  Policy p(std::string(getenv("C60_DIR")) + "/ordinal-map.csv");
  for (char mode : {'D', 'T'}) {
    for (auto fault :
         {Fault::None,
          Fault::Length,
          Fault::Digest,
          Fault::Receipt,
          Fault::Deferred}) {
      Listener l(p, mode, 1, 0, 0, true);
      l.seq = 7536;
      l.digest = kDigest;
      l.issued = 576;
      for (int j = 0; j < 80; ++j) {
        auto k = p.strata[j];
        auto& r = l.rows[j];
        r.calls = p.eligible.at(k).size();
        r.pairs = 1 + (r.calls - 1) / (k[3] ? 64 : 32);
        l.versions[j] = r.pairs;
        for (auto& s : r.stats)
          for (unsigned n = 0; n < r.pairs; ++n)
            ASSERT_TRUE(s.record(120, 0));
      }
      Saved s;
      if (fault == Fault::None) {
        publish(l, s);
        EXPECT_EQ(s.bytes.size(), 93120);
      } else {
        EXPECT_THROW(publish(l, s, fault), std::runtime_error);
        EXPECT_FALSE(s.bytes.empty());
      }
    }
  }
}
} // namespace facebook::velox::memtraffic::test::rd::c60
