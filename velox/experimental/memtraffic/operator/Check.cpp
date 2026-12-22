// Guarded, fake-only protocol regression checks. No Velox test registration.
#include <iostream>
#include "Capture.h"
#if C68B_LIVE
#error Fake-only test
#endif
using namespace opraw;
namespace {
int tests = 0;
void expect(bool valid, const char* name) {
  check(valid, name);
  cout << ++tests << " " << name << "\n";
}
bool timing(const Header& h, const U* c) {
  if (!validTime(h.origin) || !validTime(h.serialized) ||
      !validTime(h.thread) || !validTime(h.process) || !validTime(c[6]) ||
      !validTime(c[7]))
    return false;
  return c[0] == h.task && c[1] == h.generation && !c[2] && !c[3] &&
      h.origin <= missing - h.serialized && h.origin + h.serialized <= c[4] &&
      c[4] <= c[5] && c[5] <= c[8] && c[8] != missing &&
      h.thread <= h.threadPre && h.threadPre <= c[6] &&
      h.process <= h.processPre && h.processPre <= c[7];
}
} // namespace
int main(int argc, char** argv) {
  check(argc == 2, "vector directory");
  string root = string(argv[1]) + "/";
  Header h{};
  auto header = file(root + "header.bin");
  check(header.size() == 65536, "header size");
  memcpy(&h, header.data(), sizeof h);
  array<U, 9> c;
  auto load = [&](string fileName) {
    auto data = file(root + fileName + ".bin");
    check(data.size() == 312, "completion size");
    memcpy(c.data(), data.data() + 4, sizeof c);
  };
  load("completion");
  expect(timing(h, c.data()), "full CPU chain");
  for (int i : {0, 1, 4, 5, 6, 7, 8}) {
    auto bad = c;
    bad[i] = 0;
    expect(!timing(h, bad.data()), "wrong identity or timestamp");
  }
  load("transfer-error");
  expect(
      !timing(h, c.data()) && c[2] == 20 && c[4] == missing, "post-hash error");
  for (auto [name, off] : initializer_list<pair<string, U>>{
           {"exhaustion", 65696},
           {"failed-exit", 66048},
           {"pre-audit", 1992},
           {"post-audit", 4864}}) {
    auto data = file(root + name + ".bin");
    check(data.size() >= off + 320, "partial length");
    Slot slot;
    memcpy(&slot, data.data() + off, sizeof slot);
    expect(
        slot.first == slot.last && (slot.first & 1) && slot.attempt == 0xff08 &&
            slot.index == missing && slot.width == missing &&
            slot.cap == missing && slot.offset == missing &&
            slot.en == missing && slot.run == missing && slot.raw == missing &&
            slot.value == missing &&
            data.substr(off + 80, 240) == string(240, 0),
        "all odd and untouched suffix");
  }
  Slot s{2, 2, 1, 8, 1, 1, 0, 12, 12, 5, 5};
  History history;
  expect(history.accept(s), "first slot");
  s.raw = s.value = 6;
  expect(history.accept(s), "stale page");
  for (int i = 0; i < 9; i++) {
    auto altered = s;
    switch (i) {
      case 0:
        altered.last++;
        break;
      case 1:
        altered.index++;
        break;
      case 2:
        altered.width++;
        break;
      case 3:
        altered.cap = 0;
        break;
      case 4:
        altered.first = altered.last = 0;
        break;
      case 5:
        altered.en++;
        break;
      case 6:
        altered.first = altered.last = 4;
        altered.offset = 5;
        altered.raw = 257;
        break;
      case 7:
        altered.value++;
        break;
      case 8:
        altered.first = altered.last = 2 + (1U << 31);
        break;
    }
    expect(!history.accept(altered), "invalid history");
  }
  auto test = s;
  test.first = test.last = 4;
  test.offset = 256;
  test.raw = 255;
  test.value = 255;
  expect(history.accept(test), "sign extension");
  Stats bins{};
  Snap z{};
  for (U n : {50, 1000, 1001, 1250, 8001}) {
    z.start = 1;
    z.begin = 2;
    z.end = 3;
    z.finish = n + 1;
    bins.update(z, true);
  }
  expect(
      bins.bins[0] == 1 && bins.bins[19] == 1 && bins.bins[20] == 2 &&
          bins.bins[25] == 1 && bins.maximum == 8001 && bins.misses == 3,
      "inclusive endpoints");

  expect(
      relative(100, 99) == missing && relative(0, 100) == missing &&
          relative(100, 0) == missing && relative(100, missing) == missing &&
          relative(100, 101) == 1,
      "relative clocks");
  for (bool audit : {false, true}) {
    for (int fault = 0; fault < 6; ++fault) {
      Header header{};
      Group group(header, true);
      auto& stats = audit ? header.audit[0] : header.endpoint[0];
      Snap attempt{};
      attempt.start = 10;
      attempt.begin = 11;
      attempt.end = 12;
      attempt.finish = 13;
      switch (fault) {
        case 0:
          attempt.finish = 10;
          break;
        case 1:
          attempt.finish = 9;
          break;
        case 2:
          attempt.begin = missing;
          break;
        case 3:
          attempt.start = 0;
          break;
        case 4:
          attempt.end = 11;
          break;
      }
      expect(
          !group.finishService(stats, attempt, false) && stats.requests == 1 &&
              !stats.commits && group.invalidTime == (fault != 5) &&
              stats.maximum == (fault == 5 ? 3U : 0U) &&
              stats.bins[0] == (fault == 5),
          audit ? "audit failure clock" : "callback failure clock");
    }
  }

  load("completion");
  for (int i : {4, 5, 6, 7, 8}) {
    auto bad = c;
    bad[i] = missing;
    expect(!timing(h, bad.data()), "missing completion clock");
  }
  Schedule schedule;
  for (bool audit : {false, true}) {
    auto store = make_unique<Store>();
    Listener listener(*store, schedule, 8, true);
    auto& hdr = store->h;
    if (audit) {
      // Force an invalid relative origin on the first pre-read snapshot.
      listener.group.lastStamp = 11;
      bool ok = listener.group.direct(1, 10);
      if (!ok)
        listener.poison(6);
      expect(
          !ok && hdr.status == 2 && hdr.fail.reason == 4 &&
              hdr.direct[1].brackets == 1 && hdr.audit[0].requests == 1 &&
              hdr.audit[0].commits == 0,
          "audit clock poison prefix");
    } else {
      // An unavailable clock cannot be represented by a usable interval.
      auto& row = store->rows[0];
      row.generation = 9;
      row.token = listener.active = (9UL << 32) | 1;
      bool ok = listener.service(row, false, 0);
      if (!ok)
        listener.poison(9);
      expect(
          !ok && hdr.status == 2 && hdr.fail.reason == 4 && hdr.snaps == 1 &&
              hdr.endpoint[0].requests == 1 && hdr.endpoint[0].maximum == 0 &&
              hdr.endpoint[0].commits == 0,
          "callback clock poison prefix");
    }
  }
}
