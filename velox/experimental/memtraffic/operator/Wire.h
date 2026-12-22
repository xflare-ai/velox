#pragma once
#include <openssl/sha.h>
#include <time.h>
#include <unistd.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include "Panel.h"

namespace opraw {
using namespace std;
constexpr U missing = ~U(0);
using Hash = array<unsigned char, 32>;
using Counts = array<U, 4>;
inline void check(bool b, const char* why) {
  if (!b)
    throw runtime_error(why);
}
inline U now(clockid_t clock = CLOCK_MONOTONIC_RAW) {
  timespec t{};
  return clock_gettime(clock, &t) ? 0 : U(t.tv_sec) * 1000000000 + t.tv_nsec;
}
inline bool validTime(U t) {
  return t && t != missing;
}
inline U relative(U origin, U absolute) {
  return validTime(origin) && validTime(absolute) && absolute > origin
      ? absolute - origin
      : missing;
}
inline string env(const char* k) {
  auto v = getenv(k);
  return v ? v : "";
}
inline string file(const string& path) {
  ifstream f(path, ios::binary);
  check(bool(f), "missing input");
  return string(istreambuf_iterator<char>(f), {});
}
inline Hash hashOf(string_view s) {
  Hash h{};
  check(
      SHA256(
          reinterpret_cast<const unsigned char*>(s.data()), s.size(), h.data()),
      "sha");
  return h;
}
inline string hexOf(Hash h) {
  string s;
  for (auto c : h)
    for (auto n : {c >> 4, c & 15})
      s += "0123456789abcdef"[n];
  return s;
}
inline Hash fromHex(string_view s) {
  Hash h;
  for (int i = 0; i < 32; i++)
    h[i] = stoul(string(s.substr(i * 2, 2)), nullptr, 16);
  return h;
}
template <class T>
string_view bytes(const T& t) {
  static_assert(is_trivially_copyable_v<T>);
  return {reinterpret_cast<const char*>(&t), sizeof(T)};
}
struct Buffer : string {
  void add(initializer_list<U> words) {
    for (U x : words)
      append(bytes(x));
  }
  void count(uint32_t n) {
    append(bytes(n));
  }
  void text(string_view s) {
    count(s.size());
    append(s);
  }
};
inline void save(string path, string_view s) {
  ofstream f;
  f.exceptions(ios::badbit | ios::failbit);
  f.open(path, ios::binary);
  f.write(s.data(), s.size());
  f.close();
}
struct Identity {
  U p, o, m, n, k;
};
struct Plan {
  U block, repeat, label, position;
  Hash draw;
  U table[84][11];
  unsigned char bits[7536];
};
struct Schedule {
  array<Identity, 7536> keys;
  vector<Plan> plans;
  Schedule() {
    auto root = env("C68B_SEAL") + "/";
    auto a = file(root + "keys.bin"), b = file(root + "plans.bin");
    check(
        a.size() == sizeof(keys) &&
            hexOf(hashOf(a)) ==
                "a463098d2529e1224410371faecf4393f83f6e2620779880f3f9cb0f20d32ed8",
        "keys");
    check(
        b.size() == 1568 * sizeof(Plan) &&
            hexOf(hashOf(b)) ==
                "2a138400ca25fb6a774633fae9712968c5a71e585b3498b381d44ef5b23de210",
        "plans");
    memcpy(keys.data(), a.data(), a.size());
    plans.resize(1568);
    memcpy(plans.data(), b.data(), b.size());
  }
};
struct Slot {
  uint32_t first, last;
  U index, width, attempt, cap, offset, en, run, raw, value;
};
struct Snap {
  U start, begin, end, finish;
  Slot slots[4];
};
struct Direct {
  U state, begin, end, length, error;
  U packet[11], brackets;
  Snap frames[2];
};
struct Row {
  U seq, p, o, m, n, k, flags, offset, enter, start, entered, leave, stop, left,
      generation, token;
};
struct Stats {
  U requests, commits, retries, misses, maximum, bins[26];
  bool update(const Snap& z, bool ok) noexcept {
    ++requests;
    commits += ok;
    if (!validTime(z.start) || !validTime(z.finish) ||
        !(z.start <= z.begin && z.begin < z.end && z.end <= z.finish))
      return false;
    const U ns = z.finish - z.start;
    for (auto& s : z.slots)
      if (s.attempt)
        retries += (s.attempt & 255) - 1;
    maximum = max(ns, maximum);
    misses += ns > 1000;
    unsigned i = ns <= 1000 ? (ns - 1) / 50
                            : 20 + (ns > 1250) + (ns > 1500) + (ns > 2000) +
            (ns > 4000) + (ns > 8000);
    bins[i]++;
    return true;
  }
};
struct Stratum {
  U key[11], calls, active, selected, selectedActive;
  Counts delta;
  U version;
};
enum Reason : U { Overflow = 512, Cleanup = 1024, Expiry = 2048 };
struct Failure {
  U stage, error, direct, rows, snaps, token, slot, attempt, reason;
};
struct Header {
  char magic[8];
  U version, used, task, generation, block, repeat, warm, label, position, mode,
      group;
  U rows, snaps, committed, pairs, status;
  Hash run, score, design, draw, selection, population, identity;
  U fnv, depth, resultCount;
  Hash ordered, multi;
  U origin, construct, deletion, release, serialized;
  U thread, process, threadPre, processPre, vol, invol, minor, major;
  U owner, before, after, migrations;
  U attrs[4][10];
  Counts ids;
  U opened, mapped, enabled, disabled, unmapped, closed;
  Direct direct[6];
  Stratum strata[84];
  Stats endpoint[2], audit[2];
  Failure fail;
};
static_assert(
    endian::native == endian::little && sizeof(Header) == 20528 &&
    offsetof(Header, direct) == 984 && offsetof(Header, fail) == 20456 &&
    sizeof(Snap) == 352 && sizeof(Row) == 128 && sizeof(Direct) == 840);
struct Store {
  Header h;
  char padding[65536 - sizeof(Header)];
  Row rows[7536];
  Snap snaps[892];
  string_view seal() {
    h.fail.rows = h.rows;
    h.fail.snaps = h.snaps;
    U off = 65536 + h.rows * 128;
    for (U i = 0; i < h.rows; i++)
      if (rows[i].offset != missing)
        rows[i].offset += off;
    auto p = reinterpret_cast<char*>(this);
    memmove(p + off, snaps, h.snaps * 352);
    return {p, off + h.snaps * 352};
  }
};
static_assert(sizeof(Store) == 1344128);
inline void initialize(Header& h, U t, const Plan& p) {
  memcpy(h.magic, "C68BOP03", 8);
  h.version = 3;
  h.used = sizeof(h);
  h.task = t;
  h.generation = t + 1;
  h.block = p.block;
  h.repeat = p.repeat;
  h.warm = p.block == missing;
  h.label = p.label;
  h.position = p.position;
  h.group = p.label / 2;
  h.score = fromHex(
      "0baffd0e1af0788c65d6cab2e27e90e437ec9d5dbee2a58cbd593359728cea32");
  h.design = fromHex(
      "9f37022fe25b72ea37bc6232c9013caf06942163bf6a95322a7ab5539d9f5e40");
  h.draw = p.draw;
  h.selection = hashOf(bytes(p.bits));
  Buffer pop;
  for (int j = 0; j < 84; j++) {
    memcpy(h.strata[j].key, p.table[j], 88);
    pop.append(bytes(p.table[j]).substr(0, 64));
  }
  h.population = hashOf(pop);
  h.before = 2 * t;
  h.after = 2 * t + 1;
  h.construct = h.deletion = h.release = missing;
  h.fail.token = h.fail.slot = h.fail.attempt = missing;
  for (auto& d : h.direct)
    d.begin = d.end = missing;
  constexpr U config[2][4] = {
      {0x60006a3, 0x1020, 0x20d1, 60}, {0x8021, 0x1f25, 0x12a, 0x12b}};
  for (U i = 0; i < 4; i++) {
    bool ocr = h.group && i >= 2;
    U a[] = {
        4,
        config[h.group][i],
        ocr ? (i == 2 ? 0x70c004477ULL : 0xfbff80822ULL) : 0,
        0,
        15,
        0,
        missing,
        i ? 12UL : 31UL,
        (!h.group && i == 3) ? 255UL : 15UL,
        ocr ? 0x1a4 + i : missing};
    memcpy(h.attrs[i], a, 80);
  }
}
inline Buffer encodeCalls(Header& h, const Row* rows) {
  Buffer data;
  data.reserve(964608);
  h.fnv = 14695981039346656037ULL;
  h.depth = h.rows != 0;
  for (U i = 0; i < h.rows; i++) {
    auto& r = rows[i];
    for (U tag = 1; tag <= (i < h.committed ? 2UL : 1UL); tag++) {
      U tuple[] = {tag, UINT32_MAX, 0, r.p, r.o, r.m, r.n, 0};
      for (U word : tuple)
        h.fnv = (h.fnv ^ word) * 1099511628211ULL;
      data.append(bytes(tuple));
    }
  }
  h.identity = hashOf(data);
  return data;
}
inline Buffer completion(
    U task,
    U stage,
    U error,
    U received,
    U released,
    U thread,
    U process,
    U end) {
  Buffer b;
  b.add(
      {task, task + 1, stage, error, received, released, thread, process, end});
  b.count(8);
  for (U j : {17, 18})
    for (U i : {3, 2, 1, 0})
      b.add({j, i, 0});
  b.append(bytes(hashOf("")));
  b.add({U(stage != 0)});
  return b;
}
inline void sample(
    Buffer& b,
    U task,
    U phase,
    U stamp,
    U tid,
    U cpu,
    U node,
    U package,
    U sibling,
    U online) {
  b.add({task, phase, stamp, tid, cpu, node, package, sibling, online});
  b.count(1);
  b.add({cpu});
  b.text("CLOCK_MONOTONIC_RAW");
}
} // namespace opraw
