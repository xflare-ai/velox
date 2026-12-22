#include <iostream>
#include <set>
#include <sstream>
#include <thread>
#include "Capture.h"
#include "Transfer.h"
#if !C68B_LIVE
#include "FaultTests.h"
#endif

namespace opraw {
namespace {
Buffer vectorOf(U n, string_view bytes) {
  Buffer out;
  out.count(n);
  out.append(bytes);
  return out;
}
[[maybe_unused]] void emit(string name, string_view data) {
  auto path = name + ".bin";
  save(env("C68B_OUT") + "/" + path, data);
  check(data == file(env("C68B_REF") + "/" + path), "golden mismatch");
  cout << path << " " << data.size() << " " << hexOf(hashOf(data)) << endl;
}
void publishResult(
    Listener& listener,
    vector<string> rows,
    const string& expected,
    const string& out) {
  if (!listener.resultsReady())
    return;
  auto& h = listener.h;
  Buffer encoded;
  for (auto& row : rows)
    encoded += row;
  auto original = vectorOf(rows.size(), encoded);
  check(rows.size() == 38 && original == expected, "ordered reference");
  sort(rows.begin(), rows.end());
  encoded.clear();
  for (auto& row : rows)
    encoded += row;
  auto ordered = hashOf(original),
       multi = hashOf(vectorOf(rows.size(), encoded));
  if (!h.task)
    save(out + "results.bin", original);
  h.ordered = ordered;
  h.multi = multi;
  h.resultCount = rows.size();
}
void makeDir() {
  check(
      !env("C68B_OUT").empty() && filesystem::create_directory(env("C68B_OUT")),
      "new output required");
}
} // namespace
void golden() {
#if C68B_LIVE
  throw runtime_error("no synthetic entry on live target");
#else
  makeDir();
  Schedule schedule;
  exerciseFaults(schedule);
  for (auto fault :
       {clean,      body,       failedExit,   exhaustion,  preAudit,
        postAudit,  entryClock, exitClock,    stopClock,   leftClock,
        leftPlain,  wrongToken, reverseStop,  thrown,      ownerCheck,
        tokenCheck, readyCheck, reverseEntry, reverseExit, reverseLeft}) {
    auto s = make_unique<Store>();
    Listener l(*s, schedule, 8, true, fault);
    Header& h = s->h;
    h.owner = 101;
    h.origin = 201000000;
    h.run = hashOf("fixture-run");
    h.draw = hashOf("fixture-draw");
    if (l.start()) {
      for (auto& id : schedule.keys) {
        auto key = l.expected(id);
        if (fault == readyCheck)
          l.ready.store(1);
        if (fault == entryClock || fault == reverseEntry)
          l.group.failAt = 103;
        if (fault == exitClock || fault == reverseExit)
          l.group.failAt = 113;
        if (fault == stopClock || fault == reverseStop)
          l.group.failAt = 110;
        if (fault == leftClock || fault == reverseLeft ||
            (fault == leftPlain && !l.plan.bits[h.rows]))
          l.group.failAt = 114 + 20 * h.rows;
        if (fault == reverseEntry || fault == reverseExit ||
            fault == reverseLeft || fault == reverseStop)
          l.group.replacement = 99;
        auto token = l.enter(key);
        if (fault == body) {
          l.poison(10);
          break;
        }
        if (!h.status)
          l.leave(key, token + (fault == wrongToken), fault == thrown);
        if (h.status)
          break;
      }
      if (!h.status) {
        l.deleted();
        l.released();
      }
    }
    // Exercise the production publisher even if a caller supplies rows after
    // poison.
    auto expected = vectorOf(38, string(38, 'x'));
    publishResult(l, vector<string>(38, "x"), expected, "");
    bool complete = fault == clean || fault == postAudit;
    Hash want = complete ? hashOf(expected) : Hash{};
    check(
        h.resultCount == (complete ? 38 : 0) && h.ordered == want &&
            h.multi == want,
        "result publication");
    if (complete)
      h.ordered = h.multi = hashOf("fixture-result");
    l.group.cleanup();
    h.serialized = 152000;
    h.thread = 500;
    h.process = 600;
    h.threadPre = 700;
    h.processPre = 800;
    auto calls = encodeCalls(h, s->rows);
    auto data = s->seal();
    if (fault == clean) {
      emit("calls", calls);
      emit("header", data.substr(0, 65536));
    }
    const char* labels[] = {
        "success",      "pre-audit",     "post-audit",      "entry-only",
        "failed-exit",  "exhaustion",    "entry-clock",     "exit-clock",
        "stop-clock",   "left-selected", "left-unselected", "wrong-token",
        "reverse-stop", "throw",         "owner-check",     "token-check",
        "ready-check",  "reverse-entry", "reverse-exit",    "reverse-left"};
    if (fault > exhaustion) {
      check(
          h.status == 2 && h.fail.token == s->rows[h.rows - 1].token &&
              (l.active == 0) == (h.committed == h.rows) &&
              l.ready.load() ==
                  (fault == readyCheck
                       ? 1
                       : (h.endpoint[0].commits > h.endpoint[1].commits
                              ? h.fail.token
                              : 0)),
          "release evidence");
      string name = string(labels[fault]) + ".bin";
      save(env("C68B_OUT") + "/" + name, data);
      cout << name << " " << data.size() << " " << hexOf(hashOf(data)) << endl;
      continue;
    }
    emit(labels[fault], data);
  }
  Buffer samples, quiet;
  for (U i : {0, 1}) {
    emit(
        i ? "transfer-error" : "completion",
        vectorOf(
            1,
            completion(
                8,
                i ? 20 : 0,
                i ? 5 : 0,
                i ? missing : 201152010,
                201152020,
                710,
                810,
                201152030)));
    sample(samples, 8, i, i ? 201152031 : 200999999, 101, 2, 0, 0, 98, 1);
    quiet.add(
        {missing,
         1,
         1,
         i,
         i ? 300000000UL : 100UL,
         i ? 500000000UL : 200000100UL});
  }
  emit("samples", vectorOf(2, samples));
  emit("quiet", vectorOf(2, quiet));
  for (int test = 0; test < 5; test++) {
    auto store = make_unique<Store>();
    Listener listener(*store, schedule, 8, true);
    auto key = Listener::expected(schedule.keys.front());
    check(listener.start(), "start");
    U token = listener.enter(key);
    if (test == 0)
      token ^= 1UL << 32;
    if (test == 1)
      token++;
    if (test == 2)
      listener.enter(key);
    if (test == 3)
      key.method++;
    listener.leave(key, token, test == 4);
    check(store->h.status == 2 && !store->h.committed, "token/nesting/throw");
  }
  cout << "rejected generation sequence nesting identity throw" << endl;
#endif
}
bool authorize() {
#if C68B_LIVE
  return approvedHost();
#else
  if (env("C68B_RUN").empty() || env("C68B_MODE") != "synthetic" ||
      env("C68B_DATA").empty() || env("C68B_SEAL").empty() ||
      env("C68B_OUT").empty())
    return false;
  for (
      auto [table, pin] : initializer_list<pair<string, string>>{
          {"item",
           "d85d22763ee74f5477fc3d36561a96749d61f714fb1562653ec061c56ecc349b"},
          {"date_dim",
           "c4979cea2bb0da8fcdb80cfc1dc767a6053dabe1b5a86f8495875e965009351c"},
          {"store_sales",
           "b287e4ff83589075fcedbfa93ca9b6a1338b660691e02cad112656cb15d9f6f7"}})
    if (hexOf(hashOf(file(
            env("C68B_DATA") + "/" + table + "/part-00000.parquet"))) != pin)
      return false;
  return true;
#endif
}
void panel(string_view builder, const Query& query) {
  check(authorize(), "interlock");
  makeDir();
  string out = env("C68B_OUT") + "/";
  Schedule schedule;
  save(out + "builder.json", builder);
  Channel control("C68B_CONTROL_FD", 120), sink("C68B_SINK_FD", 2);
  check(control.fd != sink.fd, "independent streams");
  U tid = gettid(), error = 0;
  control.publish(bytes(tid));
  Hash authorized{};
  check(control.receive(authorized, error), "missing run pin");
  auto run = file(env("C68B_RUN"));
  auto runPin = hashOf(run);
  check(run.size() >= 8 && authorized == runPin, "run mismatch");
  U deadline;
  memcpy(&deadline, run.data() + run.size() - 8, 8);
  const auto expectedResult = file(env("C68B_EXPECTED"));
  U count = 1568;
#if !C68B_LIVE
  if (env("C68B_WARM_ONLY") == "1")
    count = 32;
#endif
  cpu_set_t mask;
  int cpu = sched_getcpu();
  check(
      !sched_getaffinity(0, sizeof(mask), &mask) && CPU_COUNT(&mask) == 1 &&
          cpu >= 0,
      "single owner CPU");
  Buffer source;
  set<U> ids;
  ofstream stream;
  stream.exceptions(ios::failbit | ios::badbit);
  stream.open(out + "records.bin", ios::binary);
  U lastThread = 0, lastProcess = 0;
  for (U t = 0; t < count; t++) {
    control.barrier(t);
    check(sched_getcpu() == cpu && U(gettid()) == tid, "migration");
    U origin = now(), thr = now(CLOCK_THREAD_CPUTIME_ID),
      proc = now(CLOCK_PROCESS_CPUTIME_ID);
    check(
        validTime(origin) && validTime(thr) && validTime(proc) &&
            thr >= lastThread && proc >= lastProcess,
        "origin and CPU clocks");
    rusage before{}, after{};
    check(!getrusage(RUSAGE_THREAD, &before), "resource");
    auto store = make_unique<Store>();
    Buffer teardown;
    Header& h = store->h;
    {
      Listener listener(*store, schedule, t);
#if !C68B_LIVE
      auto fixture = env("C68B_STOP_FIXTURE");
      if (fixture == "first-open" || fixture == "partial-open" ||
          (fixture == "eighth" && t == 7)) {
        listener.group.inject = Group::Open;
        listener.group.target = fixture == "partial-open" ? 2 : 0;
      } else if (fixture == "callback") {
        listener.fault = ownerCheck;
      } else if (fixture == "counter-overflow") {
        listener.fault = counterOverflow;
      } else if (fixture == "active-overflow") {
        listener.fault = activeOverflow;
      }
#endif
      h.origin = origin;
      h.thread = thr;
      h.process = proc;
      h.owner = tid;
      h.run = runPin;
      listener.deadline(origin, deadline);
      if (!h.status && listener.start()) {
        try {
          auto rows = query(listener, t + 1);
          publishResult(listener, move(rows), expectedResult, out);
        } catch (const exception& e) {
          cerr << "query: " << e.what() << endl;
          listener.poison(10);
        }
      }
      listener.teardown();
      auto& group = listener.group;
      teardown.count(group.attempts);
      for (uint32_t i = 0; i < group.attempts; ++i)
        teardown.append(bytes(group.teardown[i]));
      listener.deadline(now(), deadline);
      for (U id : h.ids)
        if (!id || !ids.insert(id).second)
          listener.poison(2, 8);
      encodeCalls(h, store->rows);
      if (h.fnv != 0x6dee40b4f119a2a5ULL || h.resultCount != 38 ||
          hexOf(h.identity) !=
              "fef327fa86a2e1a631a73d345597be8cdc7e3d83e3e986a3ac7ad74dfd902b65")
        listener.poison(19);
    }
    check(!getrusage(RUSAGE_THREAD, &after), "resource");
    h.vol = after.ru_nvcsw - before.ru_nvcsw;
    h.invol = after.ru_nivcsw - before.ru_nivcsw;
    h.minor = after.ru_minflt - before.ru_minflt;
    h.major = after.ru_majflt - before.ru_majflt;
    auto data = store->seal();
    h.threadPre = now(CLOCK_THREAD_CPUTIME_ID);
    h.processPre = now(CLOCK_PROCESS_CPUTIME_ID);
    h.serialized = relative(origin, now());
    if (!validTime(h.serialized) || !validTime(h.threadPre) ||
        !validTime(h.processPre) || h.threadPre < thr || h.processPre < proc) {
      h.status = 2;
      if (!h.fail.stage) h.fail.stage = 19;
      h.fail.reason |= 4;
    }
    U preT = h.threadPre, preP = h.processPre, serialized = h.serialized;
    Buffer receipt;
    receipt.add({t, t + 1, data.size()});
    receipt.append(bytes(hashOf(data)));
    source += receipt;
    // Persist before IPC. Even a truncated send leaves the complete source.
    stream.write(data.data(), data.size());
    stream.flush();
    U status = h.status;
    error = 0;
    U received = sink.transfer(data, receipt, error);
    U released = missing;
    if (validTime(received) && validTime(serialized) &&
        received >= origin && received - origin >= serialized &&
        received <= now()) {
      store.reset();
      released = now();
    } else {
      received = missing;
    }
    U te = now(CLOCK_THREAD_CPUTIME_ID), pe = now(CLOCK_PROCESS_CPUTIME_ID);
    U end = now();
    bool timed = validTime(received) && validTime(released) && validTime(end) &&
        validTime(te) && validTime(pe) && te >= preT && pe >= preP &&
        received <= released && released <= end;
    lastThread = te;
    lastProcess = pe;
    bool stop = status || !timed || end >= deadline;
    Buffer report;
    report.add({t, t + 1, timed ? 0UL : 20UL, error, received, released,
                te, pe, end});
    report += teardown;
    report.add({U(stop)});
    control.publish(report);
    control.barrier(t + 1);
    if (stop || t + 1 == count)
      save(out + "source.bin", vectorOf(t + 1, source));
    check(!stop, "capture or transfer stopped");
  }
}
} // namespace opraw
