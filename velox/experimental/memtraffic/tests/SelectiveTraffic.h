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
#include "CompactTraffic.h"
#include "ResultText.h"

namespace facebook::velox::memtraffic::test::rd::c60 {
inline constexpr U kDigest = 0x6dee40b4f119a2a5;
inline void require(bool ok, const char* why) {
  if (!ok)
    throw std::runtime_error(why);
}

inline U nextWord(U& state) {
  U z = (state += 0x9e3779b97f4a7c15ULL);
  z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
  z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
  return z ^ (z >> 31);
}

template <typename T>
void draw(
    std::vector<T>& pool,
    size_t q,
    U seed,
    const std::string& label,
    std::ostream* vectors) {
  U state = seed;
  for (size_t i = 0; i < q; ++i) {
    U n = pool.size() - i, x;
    do {
      x = nextWord(state);
    } while (x < -n % n);
    if (!i && vectors)
      *vectors << fmt::format(
          "{},{:016x},{:016x},{},{},", label, seed, x, n, x % n);
    std::swap(pool[i], pool[i + x % n]);
  }
  if (vectors) {
    const size_t count = label == "order" ? pool.size() : q;
    for (size_t i = 0; i < count; ++i)
      *vectors << (i ? " " : "") << pool[i];
    *vectors << '\n';
  }
}

inline std::vector<std::string> orders(std::ostream* vectors = nullptr) {
  std::vector<std::string> result{"GCDT"};
  for (U seed : {6001, 6002}) {
    std::vector<std::string> pool;
    std::string s = "0123";
    do {
      std::string arm;
      for (char c : s)
        arm += "GCDT"[c - '0'];
      pool.push_back(arm);
    } while (std::next_permutation(s.begin(), s.end()));
    draw(pool, 23, seed, "order", vectors);
    result.insert(result.end(), pool.begin(), pool.end());
  }
  return result;
}

using Key = std::array<U, 4>;
// Joined to numeric export keys through (pipeline, operator).
struct Metadata {
  std::string_view node, type;
};
inline constexpr Metadata metadata[3][6] = {
    {{"2", "TableScan"},
     {"3", "HashProbe"},
     {"4", "HashProbe"},
     {"5", "Aggregation"},
     {"6", "FilterProject"},
     {"7", "TopN"}},
    {{"0", "TableScan"}, {"3", "HashBuild"}},
    {{"1", "TableScan"}, {"4", "HashBuild"}}};
struct Policy {
  struct Lookup {
    std::vector<unsigned> strata;
    unsigned index{};
  };
  Lookup dense[32][64][8];
  std::vector<Key> keys, strata, first;
  std::map<Key, std::vector<unsigned>> eligible;
  explicit Policy(const std::string& path) {
    std::ifstream file(path);
    std::string bytes((std::istreambuf_iterator<char>(file)), {});
    require(
        sha256Hex(bytes) ==
            "643fc25c6faacc42e8bb7f15c31383e7fd2dad49e68bcfd52295551832a5d845",
        "ordinal map");
    std::istringstream input(bytes);
    std::string line;
    std::getline(input, line);
    while (std::getline(input, line)) {
      unsigned p, o, m, n, c;
      require(
          sscanf(line.c_str(), "%u,%u,%u,%u,%u", &p, &o, &m, &n, &c) == 5 &&
              p < 32 && o < 64 && m < 8 && c < 2,
          "map bounds");
      Key k{p, o, m, c};
      auto& list = eligible[k];
      if (list.empty())
        first.push_back(k);
      list.push_back(n);
      auto& d = dense[p][o][m];
      require(n == d.strata.size(), "ordinal");
      d.strata.push_back(c);
    }
    for (const auto& [k, list] : eligible) {
      auto [p, o, m, c] = k;
      Key total{p, o, m, 2};
      if (keys.empty() || keys.back() != total) {
        dense[p][o][m].index = keys.size();
        keys.push_back(total);
      }
      strata.push_back(k);
    }
    for (auto [p, o, m, c] : keys)
      for (auto& x : dense[p][o][m].strata)
        x = std::lower_bound(strata.begin(), strata.end(), Key{p, o, m, x}) -
            strata.begin();
    require(keys.size() == 71 && strata.size() == 80, "policy shape");
  }

  using Bits = std::array<std::vector<bool>, 71>;
  Bits select(int block, int repeat, std::ostream* vectors = nullptr) const {
    Bits bits;
    for (auto [p, o, m, c] : keys) {
      auto& d = dense[p][o][m];
      bits[d.index].resize(d.strata.size());
    }
    for (auto k : first) {
      auto [p, o, m, c] = k;
      auto label =
          fmt::format("C60/{}/{}/{}/{}/{}/{}", block, repeat, p, o, m, c);
      U seed = std::stoull(sha256Hex(label).substr(0, 16), nullptr, 16);
      auto pool = eligible.at(k);
      size_t q = 1 + (pool.size() - 1) / (c ? 64 : 32);
      draw(pool, q, seed, label, vectors);
      for (size_t i = 0; i < q; ++i)
        bits[dense[p][o][m].index][pool[i]] = true;
    }
    return bits;
  }
};

inline constexpr U edges[] = {50,  100,  150,  200,  250,  300,  350, 400, 450,
                              500, 550,  600,  650,  700,  750,  800, 850, 900,
                              950, 1000, 1250, 1500, 2000, 4000, 8000};
struct Stats {
  U requests{}, commits{}, retries{}, misses{}, maximum{}, bins[26]{};
  bool record(U ns, U retry) noexcept {
    auto bin = std::lower_bound(std::begin(edges), std::end(edges), ns) - edges;
    if (requests == UINT64_MAX || commits == UINT64_MAX ||
        bins[bin] == UINT64_MAX || misses == UINT64_MAX ||
        retries > UINT64_MAX - retry)
      return false;
    ++requests;
    ++commits;
    retries += retry;
    misses += ns > 1000;
    maximum = std::max(maximum, ns);
    ++bins[bin];
    return true;
  }
};
struct Row {
  U calls{}, active{}, pairs{};
  std::array<__int128, 4> sums{};
  Stats stats[2];
};
struct Trace {
  U pipeline, op, method, ordinal, selected, enter, start, entered, leave, stop,
      left;
};
struct Service {
  U begin, end;
  Snap snap;
};
struct Listener final : exec::OperatorCallListener {
  const Policy& policy;
  const char mode;
  const U generation;
  const bool scripted;
  const std::thread::id owner = std::this_thread::get_id();
  std::atomic<bool> poisoned{false};
  ThreadGroup group;
  Policy::Bits bits;
  unsigned ord[71]{};
  Row rows[80]{};
  std::atomic<U> versions[80]{};
  std::atomic<U> ready{};
  Identity id{};
  Counts values{};
  Identity frame{};
  U frameToken{};
  U seq{}, digest{kOffset}, token{}, start{}, tick{100}, row{}, selected{},
      issued{};
  U delay{}, retry{}, lastClock{};
  bool badTime{};
  std::vector<Trace> trace;
  std::vector<Service> packets;
  std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> selection{
      EVP_MD_CTX_new(),
      EVP_MD_CTX_free};
  Listener(
      const Policy& p,
      char arm,
      U task,
      int block,
      int repeat,
      bool script,
      bool fake = true)
      : policy(p),
        mode(arm),
        generation(task),
        scripted(script),
        group(fake, true) {
    require(
        task && task <= UINT32_MAX && (arm == 'C' || arm == 'D' || arm == 'T'),
        "generation or mode");
    if (arm != 'C') {
      bits = p.select(block, repeat);
      group.start();
    }
    if (arm == 'T') {
      trace.resize(7536);
      packets.resize(576);
    }
    require(
        selection &&
            EVP_DigestInit_ex(selection.get(), EVP_sha256(), nullptr) == 1,
        "digest init");
  }
  U stamp() noexcept {
    return scripted ? tick += 40 : now();
  }
  U outer() noexcept {
    return scripted ? tick : now();
  }
  bool owned() noexcept {
    if (owner != std::this_thread::get_id())
      poisoned = true;
    return !poisoned;
  }
  bool matches(const exec::OperatorCallInfo& i, U t) const noexcept {
    return t == token && t == ((generation << 32) | seq) &&
        id.split == i.splitGroupId && !i.driverId &&
        id.pipeline == unsigned(i.pipelineId) &&
        id.op == unsigned(i.operatorId) && id.method == unsigned(i.method) &&
        metadata[id.pipeline][id.op].node == i.planNodeId &&
        metadata[id.pipeline][id.op].type == i.operatorType &&
        id.ordinal + 1 ==
        ord[policy.dense[id.pipeline][id.op][id.method].index];
  }
  [[gnu::noinline]] Snap sample() noexcept {
    return group.snap([this] { return stamp(); });
  }
  template <bool Exit>
  [[gnu::noinline]] bool
  request(const exec::OperatorCallInfo& i, U t, U stop) noexcept {
    const U t0 = stamp();
    asm volatile("lfence" ::: "memory");
    if (!t0 || !owned() || t0 < lastClock || !matches(i, t) ||
        ready.load() != (Exit ? t : 0) || issued >= 576 ||
        (Exit && (!start || stop < start || t0 < stop)))
      return false;
    if (Exit &&
        (frameToken != t || frame.pipeline != id.pipeline ||
         frame.op != id.op || frame.method != id.method ||
         frame.ordinal != id.ordinal))
      return false;
    Snap snap = sample();
    if (!snap.valid() || snap.begin < t0)
      return false;
    if (group.fake) {
      snap.slots[0].retry = retry;
      if (badTime)
        ++snap.slots[0].enabled;
    }
    Counts next;
    U retries = 0;
    auto& r = rows[row];
    for (int j = 0; j < 4; ++j) {
      auto& s = snap.slots[j];
      if (!s.cap || s.retry >= 8 || s.enabled != s.running ||
          (Exit && s.value < values[j]))
        return false;
      retries += s.retry;
      next[j] = s.value;
    }
    auto* commit = &ready;
    U version = t;
    if constexpr (Exit) {
      auto sums = r.sums;
      for (int j = 0; j < 4; ++j)
        if (__builtin_add_overflow(sums[j], next[j] - values[j], &sums[j]))
          return false;
      U active;
      if (__builtin_add_overflow(r.active, stop - start, &active) ||
          r.calls == UINT64_MAX || r.pairs == UINT64_MAX ||
          versions[row].load() != r.pairs)
        return false;
      r.sums = sums;
      r.active = active;
      ++r.calls;
      version = ++r.pairs;
      frameToken = 0;
      ready.store(0, std::memory_order_relaxed);
      commit = &versions[row];
    } else {
      values = next;
      frame = id;
      frameToken = t;
    }
    if (scripted)
      tick += delay;
    commit->store(version, std::memory_order_release);
    asm volatile("mfence\n\tlfence" ::: "memory");
    U t1 = stamp();
    if (mode == 'T')
      packets[issued] = {t0, t1, snap};
    ++issued;
    lastClock = t1;
    return t1 >= snap.end && r.stats[Exit].record(t1 - t0, retries);
  }

  U onEnter(const exec::OperatorCallInfo& i) noexcept override {
    if (owner != std::this_thread::get_id()) {
      poisoned = true;
      return 0;
    }
    U begin = mode == 'T' ? outer() : 0;
    if (poisoned)
      return 0;
    unsigned p = i.pipelineId, o = i.operatorId, m = unsigned(i.method);
    if (token || seq >= 7536 || p >= 32 || o >= 64 || m >= 8 || i.driverId ||
        i.splitGroupId != UINT32_MAX) {
      poisoned = true;
      return 0;
    }
    auto& d = policy.dense[p][o][m];
    auto& n = ord[d.index];
    if (n >= d.strata.size() || p >= 3 || o >= 6 ||
        metadata[p][o].node != i.planNodeId ||
        metadata[p][o].type != i.operatorType) {
      poisoned = true;
      return 0;
    }
    row = d.strata[n];
    selected = mode != 'C' && bits[d.index][n];
    uint8_t bit = selected;
    if (!EVP_DigestUpdate(selection.get(), &bit, 1))
      poisoned = true;
    id = {i.splitGroupId, 0, p, o, m, n++, 0};
    id.feed(digest, 1);
    token = (generation << 32) | ++seq;
    if (selected && !request<false>(i, token, 0))
      poisoned = true;
    start = stamp();
    if (!start || start < lastClock)
      poisoned = true;
    if (mode == 'T')
      trace[seq - 1] = {
          p, o, m, id.ordinal, selected, begin, start, outer(), 0, 0, 0};
    return token;
  }
  void onExit(const exec::OperatorCallInfo& i, U t, bool threw) noexcept
      override {
    if (owner != std::this_thread::get_id()) {
      poisoned = true;
      return;
    }
    U begin = mode == 'T' ? outer() : 0;
    U stop = stamp();
    if (poisoned || !token || threw || !matches(i, t) || !start ||
        stop < start) {
      poisoned = true;
      return;
    }
    auto& r = rows[row];
    if (selected) {
      if (!request<true>(i, t, stop))
        poisoned = true;
    } else if (
        r.calls == UINT64_MAX || r.active > UINT64_MAX - (stop - start)) {
      poisoned = true;
    } else {
      ++r.calls;
      r.active += stop - start;
    }
    if (!selected)
      lastClock = stop;
    id.feed(digest, 2);
    if (mode == 'T') {
      auto& v = trace[seq - 1];
      v.leave = begin;
      v.stop = stop;
      v.left = outer();
    }
    if (!poisoned)
      token = 0;
  }
};
} // namespace facebook::velox::memtraffic::test::rd::c60
