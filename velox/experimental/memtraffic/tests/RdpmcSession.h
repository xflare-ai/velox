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
#include <folly/json.h>
#include "AsyncTraffic.h"
#include "CompactTraffic.h"
#include "SelectiveTraffic.h"

namespace facebook::velox::memtraffic::test::rd {
using D = folly::dynamic;
inline D packet(const Packet& p) {
  D a = D::array(p.begin, p.end, p.bytes, p.error);
  for (auto v : p.data)
    a.push_back(number(v));
  return a;
}
inline std::string snapshot(const U (&ids)[4], const Snap& s) {
  auto out = fmt::format("[{},{},{}", s.begin, s.end, s.end - s.begin);
  for (int i = 0; i < 4; i++) {
    auto& v = s.slots[i];
    out += fmt::format(
        ",[{},{},{},{},{},{},{},{},{},{},{},\"{}\"]",
        ids[i],
        v.seq,
        v.index,
        v.cap,
        v.width,
        v.offset,
        v.enabled,
        v.running,
        v.raw,
        v.value,
        v.retry,
        v.error ? v.error : "");
  }
  return out + "]";
}
inline std::string snapshot(const ThreadGroup& g, const Snap& s) {
  return snapshot(g.ids, s);
}
struct Family {
  GnrSnapshot snap{};
  Packet boxes[8]{};
  void read(GnrGroups& g, int f) {
    auto& s = snap.sample;
    s.beginNanos = now();
    s.bytesValid = true;
    for (int j = 0; j < 8; j++) {
      auto& p = boxes[j];
      int k = f * 8 + j, w = g.width(k);
      int bytes = 8 * (3 + 2 * w);
      p.begin = now();
      p.bytes = g.readPacket(k, p.data, bytes);
      p.end = now();
      auto x = p.data;
      snap.enabled[j] = x[1];
      snap.running[j] = x[2];
      if (p.bytes != bytes || x[0] != w || !x[1] || x[1] != x[2] || !p.begin ||
          p.end <= p.begin)
        p.error = p.bytes < 0 ? -p.bytes : EIO;
      for (int i = 0; i < w; i++) {
        snap.counts[4 * j + i] = x[3 + 2 * i];
        if (x[4 + 2 * i] != g.ids[4 * k + i])
          p.error = EIO;
      }
      snap.errors[j] = p.error;
      s.bytesValid &= !p.error;
    }
    s.monotonicNanos = now();
    s.timeValid = s.beginNanos && s.monotonicNanos > s.beginNanos;
  }
};
struct Window {
  Family families[2][2];
  Snap core[2];
  U wall[2]{}, drain[2]{};
  void start(GnrGroups& g, ThreadGroup& group) {
    wall[0] = now();
    families[0][0].read(g, 0);
    families[0][1].read(g, 1);
    core[0] = group.snap();
    drain[0] = now();
  }
  void finish(GnrGroups& g, ThreadGroup& group) {
    drain[1] = now();
    core[1] = group.snap();
    families[1][1].read(g, 1);
    families[1][0].read(g, 0);
    wall[1] = now();
  }
  D uncore() const {
    D r = D::object;
    for (int f : {0, 1}) {
      auto& a = families[0][f];
      auto& b = families[1][f];
      auto& v = r[familyName(f)];
      v = familyWindow(f, a.snap, b.snap, f);
      for (int i = 0; i < 8; i++) {
        v["boxes"][i]["a"] = packet(a.boxes[i]);
        v["boxes"][i]["b"] = packet(b.boxes[i]);
      }
    }
    for (int j : {0, 1})
      r[j ? "finish_skew_ns" : "start_skew_ns"] = std::abs(
          int64_t(midpoint(families[j][1].snap)) -
          int64_t(midpoint(families[j][0].snap)));
    return r;
  }
  D describe(const ThreadGroup& group) const {
    auto r = uncore();
    r["core"] = D::array(
        folly::parseJson(snapshot(group, core[0])),
        folly::parseJson(snapshot(group, core[1])));
    r["drain"] = D::array(drain[0], drain[1]);
    r["wall"] = D::array(wall[0], wall[1]);
    return r;
  }
  bool valid() const {
    return wall[0] && wall[0] < wall[1] && core[0].valid() && core[1].valid() &&
        core[0].end <= drain[0] && drain[0] <= drain[1] &&
        drain[1] <= core[1].begin &&
        families[1][0].snap.validSince(families[0][0].snap) &&
        families[1][1].snap.validSince(families[0][1].snap);
  }
};
struct Session {
  GnrGroups& groups;
  ThreadGroup group;
  std::shared_ptr<Calls> calls;
  std::shared_ptr<Compact> compact;
  // First and second instrumented arms in execution order. Compare only
  // after both arms have finished, before advancing to another block.
  std::map<std::pair<int, int>, D> markers, counted;
  void finishArm() {
    if (markers.empty() || counted.empty())
      return;
    if (markers != counted)
      throw std::runtime_error("Compact counts or digest mismatch");
    markers.clear();
    counted.clear();
  }
  std::ofstream output;
  std::function<void(const D&)> emit;
  std::map<std::pair<int, int>, std::vector<std::string>> traces;
  explicit Session(
      GnrGroups& g,
      std::function<void(const D&)> write,
      bool r2)
      : groups(g), group(g.fake(), r2), emit(std::move(write)) {
    if (!pilot::pinned(2))
      throw std::runtime_error("Expected singleton CPU 2");
    if (g.fake())
      for (unsigned i = 0; i < 64; i++)
        g.ids[i] = 100 + i;
    group.start();
    for (int i = 0; i < 4; i++) {
      D counter =
          D::object("record", "counter")("family", "thread")("index", i)(
              "event", group.eventName(i))("id", group.ids[i])(
              "config", group.eventConfig(i))("config1", group.eventMask(i))(
              "read_format", 15)("pid", 0)("cpu", -1)(
              "pinned", i == 0)("exclude_kernel", true)("exclude_hv", true)(
              "supported", true);
      if (r2)
        counter["type"] = int(PERF_TYPE_RAW);
      emit(counter);
    }
  }
  void check(std::string scope, int id) {
    auto c = group.verify();
    emit(
        D::object("record", "check")("scope", scope)("owner", id)("cpu", c.cpu)(
            "a", folly::parseJson(snapshot(group, c.a)))(
            "packet", packet(c.packet))(
            "b", folly::parseJson(snapshot(group, c.b)))("valid", c.valid));
    if (!c.valid || !pilot::pinned(2))
      throw std::runtime_error("Invalid thread group or placement");
  }
  void open(const std::string& path) {
    output.exceptions(std::ios::badbit | std::ios::failbit);
    output.open(path + ".calls");
    calls = std::make_shared<Calls>(group);
  }
  bool saveIdentity(D& record, int block, int repeat, bool counting) {
    auto& c = *compact;
    auto [digest, peak] = counting ? std::pair(c.digest, c.peak)
                                   : replayMarkers(*calls);
    auto& counts = counting ? c.ordinal : calls->ordinal;
    D strata = D::array;
    for (int p = 0; p < 32; ++p)
      for (int o = 0; o < 64; ++o)
        for (int m = 0; m < 8; ++m)
          if (counts[p][o][m])
            strata.push_back(D::array(p, o, m, counts[p][o][m]));
    auto& identity = record["identity"];
    identity = D::object("digest", std::to_string(digest))("max_depth", peak)(
        "counts", std::move(strata));
    if (peak != 1 || record["eligible"].asInt() != 7536)
      return false;
    return (counting ? counted : markers)
        .emplace(std::pair(block, repeat), identity)
        .second;
  }

  bool save(
      D& record,
      int execution,
      int block,
      int repeat,
      const std::string& task) {
    auto& l = *calls;
    record["task"] = task;
    if (compact && l.mode == 'C') {
      auto& c = *compact;
      record["counts_zeroed_before_timing"] = true;
      record["eligible"] = c.size;
      record["exits"] = c.exits;
      record["selected"] = 0;
      record["errors"] = c.errors;
      record["dropped"] = c.errors;
      record["foreign"] = int(c.foreign.load());
      record["outstanding"] = c.depth;
      record["throws"] = c.throws;
      return saveIdentity(record, block, repeat, true) && c.valid();
    }
    record["eligible"] = l.size;
    record["selected"] = l.selected;
    record["exits"] = l.seq - l.size;
    record["dropped"] = l.lost;
    record["throws"] = l.throws;
    record["foreign"] = l.foreign.load();
    record["outstanding"] = l.depth;
    record["errors"] = l.errors;
    std::vector<std::string> trace;
    for (unsigned k = 0; k < l.size; k++) {
      auto& c = l.rows[k];
      auto identity = fmt::format(
          "{},{},{},{},{},{},{},{},\"{}\",\"{}\",{},{},{}",
          k,
          c.parent,
          c.depth,
          c.entry,
          c.exit,
          c.split,
          c.driver,
          c.pipeline,
          c.plan,
          c.type,
          c.op,
          c.method,
          c.ordinal);
      trace.push_back(identity);
      output << fmt::format(
          "[{},\"{}\",{},{},{},{}",
          execution,
          task,
          identity,
          c.selected,
          c.threw,
          l.mode == 'S' ? std::to_string(
                              SelectiveTrafficListener::drawValue(
                                  l.seed,
                                  c.pipeline,
                                  c.op,
                                  exec::OperatorMethod(c.method),
                                  c.ordinal))
                        : "null");
      for (auto& e : c.endpoints)
        output << fmt::format(
            ",[{},{},{},{},{},{},{}]",
            e.begin,
            e.copyBegin,
            e.copyEnd,
            e.end,
            e.snap.begin,
            e.snap.end,
            c.selected ? snapshot(group, e.snap) : "null");
      output << "]\n";
    }
    output.flush();
    if (!l.valid())
      return false;
    l.exclusive();
    if (l.mode == 'G')
      return trace.empty();
    if (compact)
      return saveIdentity(record, block, repeat, false);
    auto key = std::pair(block, repeat);
    auto it = traces.find(key);
    if (it == traces.end())
      traces.emplace(key, std::move(trace));
    else {
      bool same = it->second == trace;
      traces.erase(it);
      return same;
    }
    return l.size > 0;
  }
};
} // namespace facebook::velox::memtraffic::test::rd

namespace facebook::velox::memtraffic::test::rd::c60 {
inline constexpr size_t kBytes = 13 * 8 + 151 * 77 * 8;
static_assert(kBytes == 93120 && std::endian::native == std::endian::little);
static_assert(sizeof(Stats) == 31 * 8);
struct Receipt {
  U task, generation, length;
  std::string hash;
  bool operator==(const Receipt&) const = default;
};
struct Saved {
  std::string bytes;
  Receipt receipt{};
  std::vector<Trace> trace;
  std::vector<Service> packets;
};
enum class Fault { None, Length, Digest, Receipt, Deferred };

template <typename T>
inline void add(T& dst, T value) {
  require(!__builtin_add_overflow(dst, value, &dst), "reduction overflow");
}
inline void reduce(Row& dst, const Row& src) {
  add(dst.calls, src.calls);
  add(dst.active, src.active);
  add(dst.pairs, src.pairs);
  for (int j = 0; j < 4; j++)
    add(dst.sums[j], src.sums[j]);
  for (int j = 0; j < 2; j++) {
    auto& a = dst.stats[j];
    auto& b = src.stats[j];
    U count = 0, late = 0;
    for (int i = 0; i < 26; i++) {
      add(a.bins[i], b.bins[i]);
      add(count, b.bins[i]);
      if (i >= 20)
        add(late, b.bins[i]);
    }
    require(
        count == src.pairs && b.requests == count && b.commits == count &&
            late == b.misses,
        "lost records");
    add(a.requests, b.requests);
    add(a.commits, b.commits);
    add(a.retries, b.retries);
    add(a.misses, b.misses);
    a.maximum = std::max(a.maximum, b.maximum);
  }
}

inline void publish(Listener& l, Saved& saved, Fault fault = Fault::None) {
  require(
      l.owned() && !l.token && !l.ready && l.seq == 7536 &&
          l.digest == kDigest && l.issued == (l.mode == 'C' ? 0 : 576),
      "INVALID identity or service");
  const auto& policy = l.policy;
  Row totals[71]{};
  for (unsigned i = 0; i < 80; ++i) {
    auto k = policy.strata[i];
    auto [p, o, m, c] = k;
    auto& r = l.rows[i];
    auto n = policy.eligible.at(k).size();
    require(
        r.calls == n && r.pairs == l.versions[i] &&
            r.pairs == (l.mode == 'C' ? 0 : 1 + (n - 1) / (c ? 64 : 32)),
        "stratum mismatch");
    reduce(totals[policy.dense[p][o][m].index], r);
  }
  std::array<U, 13> header{
      1,
      U(l.mode),
      l.generation,
      l.generation,
      kBytes,
      1,
      l.digest,
      0,
      0,
      0,
      0,
      71,
      80};
  unsigned size;
  require(
      EVP_DigestFinal_ex(
          l.selection.get(),
          reinterpret_cast<unsigned char*>(&header[7]),
          &size) &&
          size == 32,
      "selection digest");
  std::string src;
  src.reserve(kBytes);
  auto append = [&](const auto& v) {
    src.append(reinterpret_cast<const char*>(&v), sizeof(v));
  };
  append(header);
  auto each = [&](auto visit) {
    for (unsigned i = 0; i < 71; ++i)
      visit(policy.keys[i], totals[i]);
    for (unsigned i = 0; i < 80; ++i)
      visit(policy.strata[i], l.rows[i]);
  };
  each([&](auto& k, auto& r) {
    append(k);
    append(r.calls);
    append(r.active);
    append(r.pairs);
    append(r.sums);
    append(r.stats);
  });
  require(src.size() == kBytes, "export size");
  saved.bytes = src;
  if (fault == Fault::Length)
    saved.bytes.pop_back();
  if (fault == Fault::Digest)
    saved.bytes.back() ^= 1;
  auto& bytes = saved.bytes;
  require(bytes.size() == kBytes, "INVALID length");
  size_t at = 0;
  auto decode = [&](const auto& expected) {
    std::decay_t<decltype(expected)> value;
    memcpy(&value, bytes.data() + at, sizeof(value));
    at += sizeof(value);
    require(value == expected, "INVALID decode");
  };
  for (auto w : header)
    decode(w);
  each([&](auto& k, auto& r) {
    for (auto w : k)
      decode(w);
    decode(r.calls);
    decode(r.active);
    decode(r.pairs);
    for (auto w : r.sums)
      decode(w);
    for (auto& s : r.stats) {
      decode(s.requests);
      decode(s.commits);
      decode(s.retries);
      decode(s.misses);
      decode(s.maximum);
      for (auto w : s.bins)
        decode(w);
    }
  });
  require(at == kBytes && bytes == src, "INVALID copy");
  U ids[2];
  memcpy(ids, bytes.data() + 16, sizeof(ids));
  if (fault != Fault::Deferred)
    saved.receipt = {ids[0], ids[1], bytes.size(), sha256Hex(bytes)};
  if (fault == Fault::Receipt)
    ++saved.receipt.task;
  require(
      saved.receipt ==
          Receipt{l.generation, l.generation, src.size(), sha256Hex(src)},
      "INVALID receipt");
  saved.trace = std::move(l.trace);
  saved.packets = std::move(l.packets);
}

inline void archive(std::ostream& out, const Saved& s) {
  out.write(s.bytes.data(), s.bytes.size());
  static_assert(sizeof(Trace) == 88);
  out.write(
      reinterpret_cast<const char*>(s.trace.data()),
      s.trace.size() * sizeof(Trace));
  for (auto& p : s.packets) {
    auto put = [&](U x) { out.write(reinterpret_cast<char*>(&x), 8); };
    put(p.begin);
    put(p.end);
    put(p.snap.begin);
    put(p.snap.end);
    for (auto& v : p.snap.slots) {
      put(v.seq);
      put(v.index);
      put(v.width);
      put(v.retry);
      put(v.cap);
      put(v.offset);
      put(v.enabled);
      put(v.running);
      put(v.raw);
      put(v.value);
    }
  }
}
} // namespace facebook::velox::memtraffic::test::rd::c60
