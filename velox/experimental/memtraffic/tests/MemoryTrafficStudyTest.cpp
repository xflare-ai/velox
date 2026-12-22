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

// Measures, for a set of queries named only by an id, what sampled calls
// show of their memory traffic and how much slower they run when other
// cores of the socket stream through memory, as two series that never mix:
//
//   features  Six quiet runs per id with SelectiveTrafficListener drawing
//             one call in N. No helper process exists.
//   outcomes  Six triples per id of the query without a listener, each
//             triple once quiet (Q), once next to a helper that streams
//             through memory (M) and once next to the same helper computing
//             in registers (P), in the order the study file gives.
//
// Which query an id stands for, the seeds and the order of the runs come
// from a study file that the person running the study writes. This file
// holds only the kinds of query there are and their parameters; neither it
// nor anything it logs says which id has which.
//
// An outcome series checks its pressure before and after the triples: the
// helper alone against the frozen reference and against the quiet socket,
// and three sentinel queries whose answer is known. Every check is a logged
// gate. A failed gate drops nothing and makes the summary say
// "inconclusive"; nothing is subtracted for idle traffic anywhere.
//
//   pressure_calibration  Times the helper alone at several numbers of
//                         workers and freezes the smallest that reaches 90%
//                         of the best rate into a reference file.
//   check                 Validates a study file and runs nothing.
//
// MemoryTrafficStudyTest.cell runs what --memory_traffic_study names and is
// skipped without it. The other cases run small series over a fake source.

#include <spawn.h>
#include <sys/wait.h>

#include <algorithm>
#include <condition_variable>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <random>
#include <set>
#include <thread>

#include <folly/String.h>
#include <folly/json.h>
#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/exec/OperatorCallListener.h"
#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/experimental/memtraffic/LinuxImcTrafficSource.h"
#include "velox/experimental/memtraffic/SelectiveTrafficListener.h"
#include "velox/experimental/memtraffic/tests/FakeMemoryTrafficSource.h"
#include "velox/experimental/memtraffic/tests/TrafficCell.h"
#include "velox/experimental/memtraffic/tests/TrafficStage.h"

extern char** environ;

DECLARE_int32(memory_traffic_cpu);
DECLARE_int32(memory_traffic_node);
DECLARE_int32(memory_traffic_package_id);
DECLARE_bool(memory_traffic_second_scheduler);
DECLARE_string(memory_traffic_layout);
DECLARE_int32(memory_traffic_expect_imcs);
DECLARE_string(memory_traffic_imc_groups);

DEFINE_string(
    memory_traffic_study,
    "",
    "What MemoryTrafficStudyTest.cell runs: pressure_calibration, features, "
    "outcomes or check. Empty skips it.");
DEFINE_string(
    memory_traffic_study_source,
    "imc",
    "Counters of the series: 'imc' for the memory controllers of the host, "
    "'fake' for a source that counts its own samples.");
DEFINE_string(
    memory_traffic_study_file,
    "",
    "The study file: ids, what each runs, seeds and the order of the runs.");
DEFINE_string(
    memory_traffic_study_ids,
    "",
    "Comma-separated ids to run. Empty runs all of the study file.");
DEFINE_string(
    memory_traffic_study_output,
    "",
    "File the records are written to.");
DEFINE_uint32(
    memory_traffic_study_sample_one_in,
    64,
    "A feature run samples one call in this many per stratum.");
DEFINE_int32(
    memory_traffic_study_idle_ms,
    200,
    "Length of the idle window before and after every run.");
DEFINE_int32(
    memory_traffic_study_sentinel_triples,
    3,
    "Triples of each sentinel before and after the outcomes.");
DEFINE_uint64(
    memory_traffic_study_sentinel_seed,
    0,
    "Seed of the order within the triples of the sentinels. Zero picks a "
    "fresh one.");
DEFINE_int64(
    memory_traffic_study_sentinel_rows,
    1LL << 28,
    "Rows of the streaming sentinel, eight bytes each.");
DEFINE_string(
    memory_traffic_study_stream_gate,
    "velox",
    "The streaming sentinel the stream gate reads: 'velox' for the Velox "
    "query, 'raw' for a cold payload summed word by word. Both run and are "
    "recorded either way.");
DEFINE_string(
    memory_traffic_helper_path,
    "",
    "Path of velox_memtraffic_stress_helper. Empty looks next to this "
    "binary and in ../tools.");
DEFINE_string(
    memory_traffic_helper_cpus,
    "",
    "CPUs the helper may use, in the order they are taken. A calibration "
    "with N workers uses the first N.");
DEFINE_string(
    memory_traffic_helper_workers,
    "4,8,16,24",
    "Numbers of workers a calibration times.");
DEFINE_int32(
    memory_traffic_helper_window_ms,
    1'000,
    "Length of a window of the helper alone.");
DEFINE_int32(
    memory_traffic_helper_warm_ms,
    1'000,
    "Time the helper runs before it is used.");
DEFINE_uint64(
    memory_traffic_helper_buffer_kib,
    0,
    "Buffer of one worker of the helper. Zero splits eight times the last "
    "level cache over the workers, at least 64 MiB each.");
DEFINE_string(
    memory_traffic_pressure_reference_out,
    "",
    "File a calibration writes its frozen reference to.");
DEFINE_string(
    memory_traffic_pressure_reference,
    "",
    "The frozen reference an outcome series takes its helper from.");
DEFINE_int32(
    memory_traffic_study_sample_cost_iterations,
    20'000,
    "Number of samples timed back to back before the first run.");

namespace facebook::velox::memtraffic::test {
namespace {

using exec::OperatorMethod;
using exec::Task;
using SelectionKind = SelectiveTrafficListener::SelectionKind;

const char* gateName(bool pass) {
  return pass ? "PASS" : "FAIL";
}

double medianOf(std::vector<double> values) {
  if (values.empty()) {
    return 0;
  }
  std::sort(values.begin(), values.end());
  const auto size = values.size();
  return size % 2 == 1 ? values[size / 2]
                       : (values[size / 2 - 1] + values[size / 2]) / 2;
}

// One id of a study file.
struct StudyId {
  std::string id;
  // "anchor" or "holdout".
  std::string role;
  // What an anchor is known to be. Empty for a holdout.
  std::string label;
  folly::dynamic config;
  uint64_t bufferSeed{0};
  // Zero draws a fresh seed.
  uint64_t dSeed{0};
  // Six orders of Q, M and P.
  std::vector<std::string> tripleOrders;
};

struct StudyFile {
  std::vector<StudyId> ids;
  // Id and replicate of every feature run and of every triple, in the order
  // they run.
  std::vector<std::pair<std::string, int32_t>> featureOrder;
  std::vector<std::pair<std::string, int32_t>> outcomeOrder;

  const StudyId* find(const std::string& id) const {
    for (const auto& each : ids) {
      if (each.id == id) {
        return &each;
      }
    }
    return nullptr;
  }
};

constexpr int32_t kNumReplicates{6};

// Reads a study file. Returns what is wrong with it, or an empty string.
//
//   {"schema": 1,
//    "ids": [{"id": "...", "role": "anchor" | "holdout", "label": "...",
//             "config": {"kind": ..., ...}, "buffer_seed": n, "d_seed": n,
//             "triple_orders": ["QMP", ... six distinct ...]}, ...],
//    "feature_order": [{"id": "...", "replicate": 0}, ...],
//    "outcome_order": [{"id": "...", "replicate": 0}, ...]}
//
// It needs at least two anchors, labelled streaming and cpu, and four
// holdouts, each with a buffer seed of its own, and both orders must hold
// every id with every replicate from 0 to 5 once.
std::string parseStudy(const std::string& text, StudyFile& study) {
  study = StudyFile{};
  folly::dynamic json;
  try {
    json = folly::parseJson(text);
  } catch (const std::exception& e) {
    return fmt::format("The study file is not JSON: {}", e.what());
  }
  try {
    if (!json.isObject() || json.getDefault("schema", 0) != 1) {
      return "The study file must be an object with schema 1";
    }
    std::set<std::string> seen;
    std::set<uint64_t> bufferSeeds;
    std::set<std::string> labels;
    int32_t numHoldouts{0};
    for (const auto& entry : json.at("ids")) {
      StudyId id;
      id.id = entry.at("id").asString();
      id.role = entry.at("role").asString();
      id.label = entry.getDefault("label", "").asString();
      id.config = entry.at("config");
      id.bufferSeed = entry.at("buffer_seed").asInt();
      id.dSeed = entry.getDefault("d_seed", 0).asInt();
      if (id.id.empty() || !seen.insert(id.id).second) {
        return "An id of the study file is empty or listed twice: " + id.id;
      }
      if (id.role == "anchor") {
        if (id.label.empty()) {
          return "An anchor must have a label: " + id.id;
        }
        labels.insert(id.label);
      } else if (id.role == "holdout") {
        if (!id.label.empty()) {
          return "A holdout must not have a label: " + id.id;
        }
        ++numHoldouts;
      } else {
        return "The role of an id must be anchor or holdout: " + id.id;
      }
      if (!id.config.isObject() || !id.config.count("kind")) {
        return "The config of an id must be an object with a kind: " + id.id;
      }
      if (id.bufferSeed == 0 || !bufferSeeds.insert(id.bufferSeed).second) {
        return "Every id must have a buffer seed of its own that is not "
               "zero: " +
            id.id;
      }
      std::set<std::string> orders;
      for (const auto& order : entry.at("triple_orders")) {
        auto sorted = order.asString();
        std::sort(sorted.begin(), sorted.end());
        if (sorted != "MPQ") {
          return "A triple order must hold Q, M and P once each: " + id.id;
        }
        orders.insert(order.asString());
        id.tripleOrders.push_back(order.asString());
      }
      if (id.tripleOrders.size() != kNumReplicates ||
          orders.size() != kNumReplicates) {
        return "An id must have the six orders of Q, M and P, each once: " +
            id.id;
      }
      study.ids.push_back(std::move(id));
    }
    if (labels.count("streaming") == 0 || labels.count("cpu") == 0) {
      return "The study file must have an anchor labelled streaming and one "
             "labelled cpu";
    }
    if (numHoldouts < 4) {
      return fmt::format(
          "The study file must have at least four holdouts: {}", numHoldouts);
    }
    for (const auto* name : {"feature_order", "outcome_order"}) {
      auto& order = std::string(name) == "feature_order" ? study.featureOrder
                                                         : study.outcomeOrder;
      std::set<std::pair<std::string, int32_t>> runs;
      for (const auto& entry : json.at(name)) {
        const auto id = entry.at("id").asString();
        const auto replicate =
            static_cast<int32_t>(entry.at("replicate").asInt());
        if (seen.count(id) == 0 || replicate < 0 ||
            replicate >= kNumReplicates ||
            !runs.insert({id, replicate}).second) {
          return fmt::format(
              "{} names an unknown id, a replicate outside of 0 to 5, or a "
              "run twice: {} {}",
              name,
              id,
              replicate);
        }
        order.emplace_back(id, replicate);
      }
      if (runs.size() != seen.size() * kNumReplicates) {
        return fmt::format(
            "{} must hold every id with every replicate from 0 to 5 once: {} "
            "of {} runs",
            name,
            runs.size(),
            seen.size() * kNumReplicates);
      }
    }
  } catch (const std::exception& e) {
    return fmt::format(
        "The study file lacks a field or has a wrong type: {}", e.what());
  }
  return "";
}

// What the log of a helper says about the time from 'beginNanos' to
// 'endNanos': whether it covers it, how busy every worker was, how fast the
// workers read, inside and before, and whether a worker left its CPU. The
// values are over the entries of the log that enclose that time, so up to
// one period of the log on each side is counted with it.
folly::dynamic pressureStats(
    const folly::dynamic& helper,
    uint64_t beginNanos,
    uint64_t endNanos) {
  folly::dynamic result = folly::dynamic::object;
  const uint64_t readyNanos = helper.getDefault("ready_ns", 0).asInt();
  bool covers{helper.getDefault("started", false).asBool()};
  bool stray{false};
  double minBusy{1e9};
  double sumBusy{0};
  double insideRate{0};
  double beforeRate{0};
  bool hasBefore{true};
  folly::dynamic busy = folly::dynamic::array;
  const auto& workers = helper.getDefault("workers", folly::dynamic::array());
  for (const auto& worker : workers) {
    const auto& log = worker["log"];
    const int64_t numEntries = log.size();
    // The last entry at or before the begin and the first at or after the
    // end: the shortest stretch of the log that holds the whole run,
    // however short the run is.
    int64_t first{-1};
    int64_t last{-1};
    int64_t ready{-1};
    for (int64_t i = 0; i < numEntries; ++i) {
      const uint64_t nanos = log[i][0].asInt();
      if (ready < 0 && nanos >= readyNanos) {
        ready = i;
      }
      if (nanos <= beginNanos) {
        first = i;
      }
      if (last < 0 && nanos >= endNanos) {
        last = i;
      }
    }
    for (auto i = std::max<int64_t>(first, 0); i <= last; ++i) {
      stray |= log[i][4].asInt() != worker["cpu"].asInt();
    }
    stray |= worker["stray_cpu"].asInt() != -1 &&
        worker["stray_cpu"].asInt() != worker["cpu"].asInt();
    const bool inside = first >= 0 && last > first;
    covers &= inside;
    double fraction{0};
    if (inside) {
      const double nanos = log[last][0].asInt() - log[first][0].asInt();
      fraction = (log[last][3].asInt() - log[first][3].asInt()) / nanos;
      insideRate +=
          (log[last][1].asInt() - log[first][1].asInt()) * 1e9 / nanos;
    }
    if (ready >= 0 && first > ready) {
      const double nanos = log[first][0].asInt() - log[ready][0].asInt();
      beforeRate +=
          (log[first][1].asInt() - log[ready][1].asInt()) * 1e9 / nanos;
    } else {
      hasBefore = false;
    }
    busy.push_back(fraction);
    minBusy = std::min(minBusy, fraction);
    sumBusy += fraction;
  }
  const bool any = !workers.empty();
  covers &= any;
  result["workers"] = workers.size();
  result["helper_covers_run"] = covers;
  result["busy_fraction"] = busy;
  result["min_busy_fraction"] = any ? minBusy : 0.0;
  result["mean_busy_fraction"] = any ? sumBusy / workers.size() : 0.0;
  result["logical_bytes_per_s"] = insideRate;
  result["logical_bytes_per_s_before"] =
      hasBefore && any ? folly::dynamic(beforeRate) : folly::dynamic(nullptr);
  if (hasBefore && any && beforeRate > 0) {
    const auto ratio = insideRate / beforeRate;
    result["in_run_over_before_rate"] = ratio;
    result["in_run_rate_change"] = ratio < 0.9 || ratio > 1.1;
  } else {
    result["in_run_over_before_rate"] = nullptr;
    result["in_run_rate_change"] = nullptr;
  }
  result["left_its_cpu"] = stray;
  result["gate_coverage"] = gateName(covers);
  result["gate_busy"] = gateName(covers && minBusy >= 0.9);
  result["gate_placement"] = gateName(!stray);
  return result;
}

// The smallest number of workers whose median rate is at least 90% of the
// largest median rate. Zero if 'medians' is empty.
int32_t frozenWorkers(const std::map<int32_t, double>& medians) {
  double largest{0};
  for (const auto& [workers, median] : medians) {
    largest = std::max(largest, median);
  }
  for (const auto& [workers, median] : medians) {
    if (median >= 0.9 * largest) {
      return workers;
    }
  }
  return 0;
}

// Starts and stops the helper process. The thread that spawns it lives as
// long as this object and has the CPUs of the helper as its mask, so that
// the helper starts with that mask whatever the mask of the measured thread
// is, and so that the helper's wish to die with its parent holds until this
// object is gone.
class HelperProcess {
 public:
  struct Setup {
    std::string path;
    // The CPUs the helper may use, in the order they are taken.
    std::vector<int32_t> cpus;
    std::vector<int32_t> forbidden;
    int32_t node{-1};
    std::string sysfsRoot{"/sys"};
    // Where the helper writes its ready file and its output.
    std::string directory;
    int32_t warmMillis{1'000};
    // The period of the progress log.
    int32_t progressMillis{10};
  };

  explicit HelperProcess(Setup setup) : setup_{std::move(setup)} {
    spawner_ = std::thread([this] { spawnLoop(); });
  }

  ~HelperProcess() {
    if (alive()) {
      stop();
    }
    {
      std::lock_guard<std::mutex> guard(mutex_);
      done_ = true;
    }
    wake_.notify_all();
    spawner_.join();
  }

  bool alive() const {
    return pid_ > 0;
  }

  // Starts the helper on the first 'numWorkers' CPUs and waits until it is
  // warm. Returns why it did not start, or an empty string.
  std::string start(
      const std::string& mode,
      int32_t numWorkers,
      uint64_t bufferKib,
      int32_t maxSeconds) {
    if (alive()) {
      return "A helper is already running";
    }
    if (numWorkers <= 0 ||
        numWorkers > static_cast<int32_t>(setup_.cpus.size())) {
      return fmt::format(
          "The helper has {} CPUs, not {}", setup_.cpus.size(), numWorkers);
    }
    const auto base =
        fmt::format("{}/helper-{}", setup_.directory, numStarted_++);
    readyPath_ = base + ".ready";
    outputPath_ = base + ".json";
    std::vector<int32_t> cpus(
        setup_.cpus.begin(), setup_.cpus.begin() + numWorkers);
    std::vector<std::string> arguments{
        setup_.path,
        "--mode=" + mode,
        "--cpus=" + folly::join(",", cpus),
        "--forbid-cpus=" + folly::join(",", setup_.forbidden),
        fmt::format("--node={}", setup_.node),
        fmt::format("--buffer-kib={}", bufferKib),
        "--duty-percent=100",
        fmt::format("--warm-ms={}", setup_.warmMillis),
        fmt::format("--progress-ms={}", setup_.progressMillis),
        fmt::format("--max-seconds={}", maxSeconds),
        fmt::format("--parent-pid={}", getpid()),
        "--ready-file=" + readyPath_,
        "--output=" + outputPath_,
        "--sysfs-root=" + setup_.sysfsRoot,
    };
    {
      std::unique_lock<std::mutex> lock(mutex_);
      arguments_ = std::move(arguments);
      spawned_ = false;
      pending_ = true;
      wake_.notify_all();
      wake_.wait(lock, [this] { return spawned_; });
      if (!spawnError_.empty()) {
        return spawnError_;
      }
    }
    // Until the helper says it is warm, or is gone.
    const auto deadline = nowNanos() +
        (static_cast<uint64_t>(setup_.warmMillis) + 60'000) * 1'000'000ULL;
    while (!std::filesystem::exists(readyPath_)) {
      int status{0};
      if (waitpid(pid_, &status, WNOHANG) == pid_) {
        pid_ = 0;
        const auto output = readOutput();
        return "The helper refused to start: " +
            (output.isObject() ? output.getDefault("refusal", "").asString()
                               : std::string("no output"));
      }
      if (nowNanos() > deadline) {
        stop();
        return "The helper did not become ready";
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return "";
  }

  // Stops the helper, waits until it is gone and returns its output, or
  // null if there is none.
  folly::dynamic stop() {
    if (!alive()) {
      return nullptr;
    }
    kill(pid_, SIGTERM);
    int status{0};
    waitpid(pid_, &status, 0);
    pid_ = 0;
    return readOutput();
  }

 private:
  folly::dynamic readOutput() const {
    const auto text = readText(outputPath_);
    if (!text.has_value()) {
      return nullptr;
    }
    try {
      return folly::parseJson(*text);
    } catch (const std::exception&) {
      return nullptr;
    }
  }

  void spawnLoop() {
    const bool pinned = setAffinity(setup_.cpus);
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
      wake_.wait(lock, [this] { return pending_ || done_; });
      if (done_) {
        return;
      }
      pending_ = false;
      spawnError_.clear();
      if (!pinned) {
        spawnError_ = "The CPUs of the helper are not allowed: " +
            folly::join(",", setup_.cpus);
      } else {
        std::vector<char*> argv;
        for (auto& argument : arguments_) {
          argv.push_back(argument.data());
        }
        argv.push_back(nullptr);
        pid_t pid{0};
        const auto error = posix_spawn(
            &pid, setup_.path.c_str(), nullptr, nullptr, argv.data(), environ);
        if (error != 0) {
          spawnError_ = fmt::format(
              "Cannot start the helper {}: {}",
              setup_.path,
              folly::errnoStr(error));
        } else {
          pid_ = pid;
        }
      }
      spawned_ = true;
      wake_.notify_all();
    }
  }

  const Setup setup_;
  std::thread spawner_;
  std::mutex mutex_;
  std::condition_variable wake_;
  std::vector<std::string> arguments_;
  bool pending_{false};
  bool spawned_{false};
  bool done_{false};
  std::string spawnError_;
  pid_t pid_{0};
  int32_t numStarted_{0};
  std::string readyPath_;
  std::string outputPath_;
};

// What a series measures. See the flags.
struct StudyConfig : TrafficCellConfig {
  // "pressure_calibration", "features" or "outcomes".
  std::string mode;
  StudyFile study;
  // Checksum of the study file, for the header.
  std::string studyDigest;
  // Ids to run. Empty runs all.
  std::set<std::string> ids;
  uint32_t oneIn{64};
  int32_t numSentinelTriples{3};
  uint64_t sentinelSeed{0};
  folly::dynamic streamSentinel = folly::dynamic::object("kind", "scan")(
      "rows",
      1LL << 28)("batch_size", 16'384)("expression", "light");
  // A cold payload summed word by word, with next to no work per byte.
  folly::dynamic rawStreamSentinel = folly::dynamic::object("kind", "stage")(
      "x",
      "read")("y", "idle")("chunk_kib", 1'024)("batches", 2'048);
  // The sentinel the stream gate reads: "velox" for the Velox query, "raw"
  // for the summed payload. Both run and are recorded either way.
  std::string streamGate{"velox"};
  folly::dynamic registerSentinel =
      folly::dynamic::object("kind", "stage")("x", "compute")("y", "compute")(
          "batches",
          2'048)("compute_iterations", 100'000);
  folly::dynamic cacheSentinel = folly::dynamic::object("kind", "stage")(
      "x",
      "warm_read")("y", "idle")("chunk_kib", 8'192)("batches", 512);
  std::string helperPath;
  std::vector<int32_t> helperCpus;
  std::vector<int32_t> helperWorkers{4, 8, 16, 24};
  int32_t helperWindowMillis{1'000};
  int32_t helperWarmMillis{1'000};
  // The period of the helper's progress log.
  int32_t helperProgressMillis{10};
  uint64_t helperBufferKib{0};
  std::string referenceOutPath;
  std::string referencePath;
};

// Runs one series. See the comment at the top of the file.
class StudyCell : public TrafficCell {
 public:
  StudyCell(
      const StudyConfig& config,
      std::shared_ptr<MemoryTrafficSource> source,
      memory::MemoryPool* pool)
      : TrafficCell(config, std::move(source)), config_{config}, pool_{pool} {}

  ~StudyCell() {
    activeWork[0] = nullptr;
    activeWork[1] = nullptr;
    helper_.reset();
    for (const auto& [address, numBytes] : mappings_) {
      munmap(address, numBytes);
    }
  }

  // Runs the series and writes its records. Returns false if it stopped,
  // with the cause in failure().
  bool run() {
    if (config_.outputPath.empty() || !openOutput()) {
      failure_ = "Cannot write the output file: " + config_.outputPath;
      return false;
    }
    try {
      setUp();
      if (config_.mode == "pressure_calibration") {
        calibratePressure();
      } else if (config_.mode == "features") {
        runFeatures();
      } else {
        runOutcomes();
      }
      completed_ = true;
    } catch (const CellStop& stop) {
      failure_ = stop.what();
    } catch (const std::exception& e) {
      failure_ = fmt::format("Unexpected error: {}", e.what());
    }
    activeWork[0] = nullptr;
    activeWork[1] = nullptr;
    helper_.reset();
    if (!failure_.empty()) {
      folly::dynamic record = folly::dynamic::object;
      record["record"] = "failure";
      record["reason"] = failure_;
      record["num_runs_written"] = numRuns_;
      write(record);
    }
    folly::dynamic summary = folly::dynamic::object;
    summary["record"] = "summary";
    summary["mode"] = config_.mode;
    summary["complete"] = completed_ && failure_.empty();
    summary["failure"] = failure_;
    summary["runs"] = numRuns_;
    if (config_.mode == "outcomes") {
      folly::dynamic failed = folly::dynamic::array;
      for (const auto& gate : failedGates_) {
        failed.push_back(gate);
      }
      summary["failed_gates"] = failed;
      summary["inference"] =
          completed_ && failure_.empty() && failedGates_.empty()
          ? "valid"
          : "inconclusive";
      summary["inference_note"] =
          "inconclusive: a control failed or the series stopped. Every run "
          "is in the file; none may be used for inference.";
    }
    write(summary);
    return failure_.empty();
  }

  const std::string& failure() const {
    return failure_;
  }

 private:
  // One query with its buffers.
  struct Plan {
    std::string kind;
    core::PlanNodePtr plan;
    int64_t expectedSum{0};
    bool hasStages{false};
    // The work of X and of Y before a run, and what each must have done
    // after it.
    StageWork works[2];
    uint64_t expectedStageBytes[2]{};
    uint64_t expectedStageChecksums[2]{};
    int32_t numBatches{0};
    // Memory evicted before every run.
    std::vector<std::pair<void*, uint64_t>> cold;
    // Plan nodes declared to make the transfer of the query.
    std::set<core::PlanNodeId> payloadNodes;
    std::vector<RowVectorPtr> batches;
  };

  struct QueryRun {
    folly::dynamic record;
    std::vector<folly::dynamic> strata;
    uint64_t wallStart{0};
    uint64_t wallEnd{0};
    std::string stopReason;
  };

  static int64_t
  param(const folly::dynamic& config, const char* name, int64_t fallback) {
    return config.getDefault(name, fallback).asInt();
  }

  void* map(uint64_t numBytes) {
    void* address = mmap(
        nullptr,
        numBytes,
        PROT_READ | PROT_WRITE,
        MAP_PRIVATE | MAP_ANONYMOUS,
        -1,
        0);
    if (address == MAP_FAILED) {
      stop(fmt::format("Cannot map {} bytes", numBytes));
    }
    mappings_.emplace_back(address, numBytes);
    return address;
  }

  // Bytes the buffers of a query of 'config' take.
  static uint64_t planBytes(const folly::dynamic& config) {
    const auto kind = config["kind"].asString();
    if (kind == "stage") {
      const auto chunk = param(config, "chunk_kib", 512) * 1'024;
      const auto x = config.getDefault("x", "idle").asString();
      const auto y = config.getDefault("y", "idle").asString();
      const bool moves =
          x == "read" || x == "write" || y == "read" || y == "write";
      return moves ? chunk * param(config, "batches", 4'096) : chunk;
    }
    return param(config, "rows", 1 << 20) * (kind == "groupby" ? 16 : 8);
  }

  // Builds the query of 'config'. The kinds and their parameters:
  //
  //   stage    x, y: read | write | compute | idle | warm_read; chunk_kib;
  //            batches; compute_iterations. Values -> Project X ->
  //            Project Y -> Filter -> sum, as MemoryTrafficStageTest. read
  //            and write move one cold chunk per batch, half of it each if
  //            both stages move; warm_read sums one chunk that stays in the
  //            cache.
  //   scan     rows; batch_size; expression: light | heavy. A cold column
  //            streamed through a filter, a projection and a sum.
  //   groupby  rows; batch_size; groups. A cold key and value column
  //            aggregated into 'groups' groups, then summed.
  Plan makePlan(const folly::dynamic& config, uint64_t seed) {
    Plan plan;
    plan.kind = config["kind"].asString();
    if (plan.kind == "stage") {
      makeStagePlan(config, seed, plan);
    } else if (plan.kind == "scan" || plan.kind == "groupby") {
      makeInputPlan(config, seed, plan);
    } else {
      stop("Unknown kind of query: " + plan.kind);
    }
    return plan;
  }

  void makeStagePlan(const folly::dynamic& config, uint64_t seed, Plan& plan) {
    const uint64_t chunkBytes = param(config, "chunk_kib", 512) * 1'024;
    plan.numBatches = param(config, "batches", 4'096);
    const uint64_t iterations = param(config, "compute_iterations", 50'000);
    const std::string roles[2]{
        config.getDefault("x", "idle").asString(),
        config.getDefault("y", "idle").asString()};
    if (plan.numBatches <= 0 || plan.numBatches % 16 != 0 || chunkBytes == 0 ||
        chunkBytes % (2 * kCacheLineBytes) != 0) {
      stop(
          "A stage query needs batches in a multiple of 16 and a chunk in a "
          "multiple of two cache lines");
    }
    int32_t numMoving{0};
    bool warm{false};
    for (const auto& role : roles) {
      if (role == "read" || role == "write") {
        ++numMoving;
      } else if (role == "warm_read") {
        warm = true;
      } else if (role != "compute" && role != "idle") {
        stop("Unknown role of a stage: " + role);
      }
    }
    if (warm && numMoving > 0) {
      stop("A stage query cannot both move a payload and read a warm chunk");
    }
    const uint64_t wordsPerChunk = chunkBytes / 8;
    uint64_t* payload{nullptr};
    if (numMoving > 0 || warm) {
      const uint64_t numBytes =
          warm ? chunkBytes : chunkBytes * plan.numBatches;
      payload = static_cast<uint64_t*>(map(numBytes));
      for (uint64_t i = 0; i < numBytes / 8; ++i) {
        payload[i] = mix(seed + i);
      }
      checkOnNode(payload, numBytes, config_.node, "a payload");
      checkedPages_.push_back(payload);
      if (!warm) {
        plan.cold.emplace_back(payload, numBytes);
      }
    }
    int32_t part{0};
    for (auto stage = 0; stage < 2; ++stage) {
      auto& work = plan.works[stage];
      const auto& role = roles[stage];
      if (role == "read" || role == "write") {
        work.wordsPerCall = wordsPerChunk / numMoving;
        work.strideWords = wordsPerChunk;
        work.words = payload + part++ * work.wordsPerCall;
        work.write = role == "write";
        work.writeFirst = static_cast<uint64_t>(stage + 1) << 44;
      } else if (role == "warm_read") {
        work.wordsPerCall = wordsPerChunk;
        work.strideWords = 0;
        work.words = payload;
      } else if (role == "compute") {
        work.computeIterations = iterations;
      }
      plan.expectedStageBytes[stage] = work.wordsPerCall * 8 * plan.numBatches;
      if (work.wordsPerCall > 0 && !work.write) {
        uint64_t sum{0};
        for (auto call = 0; call < plan.numBatches; ++call) {
          const auto* words = work.words + call * work.strideWords;
          for (uint64_t i = 0; i < work.wordsPerCall; ++i) {
            sum += words[i];
          }
        }
        plan.expectedStageChecksums[stage] = sum;
      }
    }
    plan.hasStages = true;
    constexpr int32_t kBatchSize{1'024};
    const auto rowType = ROW({"c0", "k"}, BIGINT());
    int64_t sum{0};
    for (auto batch = 0; batch < 16; ++batch) {
      auto values =
          BaseVector::create<FlatVector<int64_t>>(BIGINT(), kBatchSize, pool_);
      auto keys =
          BaseVector::create<FlatVector<int64_t>>(BIGINT(), kBatchSize, pool_);
      for (auto row = 0; row < kBatchSize; ++row) {
        const int64_t value = batch * 1'000'003LL + row;
        values->set(row, value);
        keys->set(row, batch % 2);
        sum += batch % 2 == 0 ? value : 0;
      }
      plan.batches.push_back(
          std::make_shared<RowVector>(
              pool_,
              rowType,
              nullptr,
              kBatchSize,
              std::vector<VectorPtr>{values, keys}));
    }
    plan.expectedSum = sum * (plan.numBatches / 16);
    core::PlanNodeId nodes[2];
    plan.plan = exec::test::PlanBuilder()
                    .values(plan.batches, false, plan.numBatches / 16)
                    .project({"memtraffic_stage_x(c0) AS c0", "k"})
                    .capturePlanNodeId(nodes[0])
                    .project({"memtraffic_stage_y(c0) AS c0", "k"})
                    .capturePlanNodeId(nodes[1])
                    .filter("k = 0")
                    .singleAggregation({}, {"sum(c0)"})
                    .planNode();
    for (auto stage = 0; stage < 2; ++stage) {
      if (roles[stage] == "read" || roles[stage] == "write") {
        plan.payloadNodes.insert(nodes[stage]);
      }
    }
  }

  void makeInputPlan(const folly::dynamic& config, uint64_t seed, Plan& plan) {
    const int64_t numRows = param(config, "rows", 1 << 20);
    const int64_t batchSize = param(config, "batch_size", 16'384);
    const bool groupBy = plan.kind == "groupby";
    const int64_t numGroups = param(config, "groups", 1'024);
    const auto expression = config.getDefault("expression", "light").asString();
    if (numRows <= 0 || batchSize <= 0 || numRows % batchSize != 0 ||
        numRows % 2 != 0 || numGroups <= 0 ||
        (expression != "light" && expression != "heavy")) {
      stop(
          "A scan or group-by query needs an even number of rows in whole "
          "batches, a positive number of groups and a light or heavy "
          "expression");
    }
    const bool heavy = expression == "heavy";
    const auto rowType =
        groupBy ? ROW({"k", "v"}, BIGINT()) : ROW("x", BIGINT());
    int64_t sum{0};
    for (int64_t start = 0; start < numRows; start += batchSize) {
      auto values =
          BaseVector::create<FlatVector<int64_t>>(BIGINT(), batchSize, pool_);
      auto* raw = values->mutableRawValues();
      std::vector<VectorPtr> children;
      if (groupBy) {
        auto keys =
            BaseVector::create<FlatVector<int64_t>>(BIGINT(), batchSize, pool_);
        auto* rawKeys = keys->mutableRawValues();
        for (auto row = 0; row < batchSize; ++row) {
          rawKeys[row] = mix(seed + start + row) % numGroups;
          raw[row] = start + row;
          sum += raw[row];
        }
        plan.cold.emplace_back(rawKeys, batchSize * 8);
        checkOnNode(rawKeys, batchSize * 8, config_.node, "an input column");
        children.push_back(keys);
      } else {
        for (auto row = 0; row < batchSize; ++row) {
          const int64_t x = start + row;
          raw[row] = x;
          if (x % 2 == 0) {
            int64_t y = x + 1;
            if (heavy) {
              for (auto i = 0; i < 8; ++i) {
                y = (17 * y + 3) % 1'000'003;
              }
            }
            sum += y;
          }
        }
      }
      plan.cold.emplace_back(raw, batchSize * 8);
      checkOnNode(raw, batchSize * 8, config_.node, "an input column");
      children.push_back(values);
      plan.batches.push_back(
          std::make_shared<RowVector>(
              pool_, rowType, nullptr, batchSize, std::move(children)));
    }
    checkedPages_.push_back(plan.cold.front().first);
    plan.expectedSum = sum;
    core::PlanNodeId first;
    core::PlanNodeId second;
    if (groupBy) {
      plan.plan = exec::test::PlanBuilder()
                      .values(plan.batches)
                      .singleAggregation({"k"}, {"sum(v) AS s"})
                      .capturePlanNodeId(first)
                      .singleAggregation({}, {"sum(s)"})
                      .planNode();
      plan.payloadNodes.insert(first);
    } else {
      std::string project{"x + 1"};
      if (heavy) {
        for (auto i = 0; i < 8; ++i) {
          project = fmt::format("(17 * ({}) + 3) % 1000003", project);
        }
      }
      plan.plan = exec::test::PlanBuilder()
                      .values(plan.batches)
                      .filter("x % 2 = 0")
                      .capturePlanNodeId(first)
                      .project({project + " AS y"})
                      .capturePlanNodeId(second)
                      .singleAggregation({}, {"sum(y)"})
                      .planNode();
      // One operator runs both; it carries the id of one of the nodes.
      plan.payloadNodes.insert(first);
      plan.payloadNodes.insert(second);
    }
  }

  uint64_t llcBytes() const {
    if (config_.cpu < 0) {
      return 0;
    }
    const auto text = readText(sysfs(
        fmt::format(
            "devices/system/cpu/cpu{}/cache/index3/size", config_.cpu)));
    return text.has_value() ? std::strtoull(text->c_str(), nullptr, 10) * 1'024
                            : 0;
  }

  // The buffer of one worker of a helper with 'numWorkers' workers.
  uint64_t helperBufferKib(int32_t numWorkers) const {
    if (config_.helperBufferKib > 0) {
      return config_.helperBufferKib;
    }
    return std::max<uint64_t>(64 * 1'024, 8 * llcBytes() / 1'024 / numWorkers);
  }

  bool usesHelper() const {
    return config_.mode != "features";
  }

  void setUp() {
    if (config_.mode != "pressure_calibration" && config_.mode != "features" &&
        config_.mode != "outcomes") {
      stop("Unknown series: " + config_.mode);
    }
    if (config_.oneIn == 0 || config_.idleMillis < 0 ||
        config_.numSentinelTriples <= 0 || config_.helperWindowMillis <= 0 ||
        config_.helperWarmMillis < 0 || config_.numSampleCostIterations <= 0) {
      stop("A count or length of the configuration is out of range");
    }
    if (config_.sourceName == "imc" &&
        (config_.cpu < 0 || config_.node < 0 || config_.packageId < 0)) {
      stop(
          "A series over the counters of the host must name its CPU, NUMA "
          "node and package: --memory_traffic_cpu, --memory_traffic_node, "
          "--memory_traffic_package_id");
    }
    parseImcGroups();
    registerStageFunctions();
    if (usesHelper()) {
      if (config_.helperCpus.empty()) {
        stop("The helper needs its CPUs: --memory_traffic_helper_cpus");
      }
      if (!std::filesystem::exists(config_.helperPath)) {
        stop("The helper is not at its path: " + config_.helperPath);
      }
    }
    if (config_.mode == "outcomes") {
      readReference();
    }
    if (config_.mode != "pressure_calibration") {
      for (const auto& [id, replicate] : order()) {
        if (wanted(id)) {
          plannedIds_.insert(id);
        }
      }
      if (plannedIds_.empty()) {
        stop("No id of the study file is to be run");
      }
    }

    describeCounters();
    place();

    // The memory of the queries and of the helper, before any is taken.
    uint64_t needed{0};
    for (const auto& id : plannedIds_) {
      needed += planBytes(config_.study.find(id)->config);
    }
    int32_t maxWorkers{referenceWorkers_};
    if (config_.mode == "outcomes") {
      needed += planBytes(config_.streamSentinel) +
          planBytes(config_.rawStreamSentinel) +
          planBytes(config_.registerSentinel) +
          planBytes(config_.cacheSentinel);
    } else if (config_.mode == "pressure_calibration") {
      for (const auto workers : config_.helperWorkers) {
        if (workers <= static_cast<int32_t>(config_.helperCpus.size())) {
          maxWorkers = std::max(maxWorkers, workers);
        }
      }
      if (maxWorkers == 0) {
        stop("The helper has fewer CPUs than the smallest number of workers");
      }
    }
    const uint64_t helperBytes = usesHelper()
        ? (referenceBufferKib_ > 0 ? referenceBufferKib_
                                   : helperBufferKib(maxWorkers)) *
            1'024 * maxWorkers
        : 0;
    const auto memory = checkMemory(needed + helperBytes);
    const auto imcMap =
        config_.imcGroups.empty() ? folly::dynamic(nullptr) : measureImcMap();

    for (const auto& id : plannedIds_) {
      const auto* entry = config_.study.find(id);
      plans_.emplace(id, makePlan(entry->config, entry->bufferSeed));
    }
    seed_ = config_.sentinelSeed;
    if (seed_ == 0) {
      std::random_device device;
      seed_ = (static_cast<uint64_t>(device()) << 32) ^ device() ^ nowNanos();
      if (seed_ == 0) {
        seed_ = 1;
      }
    }
    if (config_.mode == "outcomes") {
      sentinels_.emplace("stream", makePlan(config_.streamSentinel, seed_ + 1));
      sentinels_.emplace(
          "register", makePlan(config_.registerSentinel, seed_ + 2));
      sentinels_.emplace("cache", makePlan(config_.cacheSentinel, seed_ + 3));
      sentinels_.emplace(
          "raw_stream", makePlan(config_.rawStreamSentinel, seed_ + 4));
    }
    if (usesHelper()) {
      helperDirectory_ = common::testutil::TempDirectoryPath::create();
      HelperProcess::Setup setup;
      setup.path = config_.helperPath;
      setup.cpus = config_.helperCpus;
      // Never the measured CPU, the CPU the counters are read on, or a CPU
      // that shares a core with either.
      std::set<int32_t> forbidden(
          measuredSiblings_.begin(), measuredSiblings_.end());
      forbidden.insert(boxSiblings_.begin(), boxSiblings_.end());
      if (config_.cpu >= 0) {
        forbidden.insert(config_.cpu);
      } else {
        forbidden.insert(currentCpu());
      }
      if (boxCpu_ >= 0) {
        forbidden.insert(boxCpu_);
      }
      setup.forbidden.assign(forbidden.begin(), forbidden.end());
      setup.node = config_.node;
      setup.sysfsRoot = config_.sysfsRoot;
      setup.directory = helperDirectory_->getPath();
      setup.warmMillis = config_.helperWarmMillis;
      setup.progressMillis = config_.helperProgressMillis;
      helperForbidden_ = setup.forbidden;
      helper_ = std::make_unique<HelperProcess>(std::move(setup));
    }

    folly::dynamic header = folly::dynamic::object;
    header["record"] = "header";
    header["kind"] = "study";
    header["schema"] = 1;
    header["mode"] = config_.mode;
    header["study_file_digest"] = config_.studyDigest.empty()
        ? folly::dynamic(nullptr)
        : folly::dynamic(config_.studyDigest);
    {
      folly::dynamic ids = folly::dynamic::array;
      for (const auto& id : plannedIds_) {
        ids.push_back(id);
      }
      header["ids"] = ids;
    }
    header["sample_one_in"] = config_.oneIn;
    header["memory"] = memory;
    header["llc_bytes"] = number(llcBytes());
    header["imc_groups"] = config_.imcGroups.empty()
        ? folly::dynamic(nullptr)
        : folly::dynamic(config_.imcGroups);
    header["imc_map"] = imcMap;
    header["helper_cpus"] = numbers(config_.helperCpus);
    header["helper_forbidden_cpus"] = numbers(helperForbidden_);
    header["helper_warm_ms"] = config_.helperWarmMillis;
    header["fixed_seconds_estimate"] = fixedSeconds();
    header["fixed_seconds_note"] =
        "Idle windows, warm-up of the helper and windows of the helper "
        "alone. The time of the queries comes on top.";
    std::cout << "This series waits about " << fixedSeconds()
              << " s in idle windows, warm-up of the helper and windows of "
                 "the helper alone; the time of the queries comes on top."
              << std::endl;
    header["helper_progress_ms"] = config_.helperProgressMillis;
    header["helper_window_ms"] = config_.helperWindowMillis;
    header["pressure_reference"] = reference_;
    header["sentinel_seed"] = folly::to<std::string>(seed_);
    header["stream_gate"] = config_.streamGate;
    header["blind_note"] =
        "This file names queries by id only. Which query an id runs is in "
        "the study file and nowhere here.";
    header["raw_note"] =
        "Every value is as measured. Nothing is subtracted for idle or "
        "background traffic and no correction is applied. The gates are "
        "checks that are logged; no run is left out for failing one.";
    addPlacement(header);
    write(header);
    writeCounters();
    checkCounters();
    measureSampleCost();
  }

  const std::vector<std::pair<std::string, int32_t>>& order() const {
    return config_.mode == "features" ? config_.study.featureOrder
                                      : config_.study.outcomeOrder;
  }

  bool wanted(const std::string& id) const {
    return config_.ids.empty() || config_.ids.count(id) != 0;
  }

  void readReference() {
    const auto text = readText(config_.referencePath);
    if (!text.has_value()) {
      stop(
          "An outcome series needs the frozen reference of the helper: "
          "--memory_traffic_pressure_reference");
    }
    try {
      reference_ = folly::parseJson(*text);
      referenceWorkers_ = reference_["workers"].asInt();
      referenceBufferKib_ = reference_["buffer_kib"].asInt();
      referenceRate_ =
          reference_["reference_socket_read_bytes_per_s"].asDouble();
      referenceLogicalRate_ =
          reference_.getDefault("reference_logical_bytes_per_s", 0).asDouble();
      std::vector<int32_t> cpus;
      for (const auto& cpu : reference_["cpus"]) {
        cpus.push_back(cpu.asInt());
      }
      if (referenceWorkers_ <= 0 ||
          referenceWorkers_ > static_cast<int32_t>(config_.helperCpus.size()) ||
          !std::equal(cpus.begin(), cpus.end(), config_.helperCpus.begin()) ||
          static_cast<int32_t>(cpus.size()) != referenceWorkers_) {
        stop(
            "The CPUs of the frozen reference are not the first CPUs of "
            "--memory_traffic_helper_cpus");
      }
    } catch (const CellStop&) {
      throw;
    } catch (const std::exception& e) {
      stop(fmt::format("Cannot read the frozen reference: {}", e.what()));
    }
  }

  void
  startHelper(const std::string& mode, int32_t numWorkers, uint64_t bufferKib) {
    const auto error = helper_->start(mode, numWorkers, bufferKib, 120);
    if (!error.empty()) {
      stop(error);
    }
  }

  // A window of 'helperWindowMillis' between two samples of the counters.
  folly::dynamic timedWindow(const char* what) {
    auto start = makeSnapshot();
    auto finish = makeSnapshot();
    take(start);
    // The clock of the helper's log, which a source may not share.
    const auto begin = nowNanos();
    std::this_thread::sleep_for(
        std::chrono::milliseconds(config_.helperWindowMillis));
    const auto end = nowNanos();
    take(finish);
    auto record = window(start, finish, what);
    record["helper_begin_ns"] = begin;
    record["helper_end_ns"] = end;
    record["group_bytes"] = groupBytes(record["counts"]);
    return record;
  }

  static double rate(const folly::dynamic& record, const char* key) {
    const auto nanos = record["counter_interval_ns"].asInt();
    return nanos == 0 ? 0.0 : record[key].asInt() * 1e9 / nanos;
  }

  // Seconds the series spends outside its queries: idle windows, warm-up of
  // the helper and windows of the helper alone.
  double fixedSeconds() const {
    const double idle = config_.idleMillis / 1e3;
    const double warm = config_.helperWarmMillis / 1e3;
    const double window = config_.helperWindowMillis / 1e3;
    const auto numSelected =
        [&](const std::vector<std::pair<std::string, int32_t>>& order) {
          int64_t count{0};
          for (const auto& [id, replicate] : order) {
            count += config_.ids.empty() || config_.ids.count(id) > 0;
          }
          return count;
        };
    if (config_.mode == "pressure_calibration") {
      int32_t numCounts{0};
      for (const auto numWorkers : config_.helperWorkers) {
        numCounts +=
            numWorkers <= static_cast<int32_t>(config_.helperCpus.size());
      }
      return numCounts * 2 * (warm + 3 * window) + 3 * window;
    }
    if (config_.mode == "features") {
      return numSelected(config_.study.featureOrder) * 2 * idle;
    }
    const double triple = 6 * idle + 2 * warm;
    const double check =
        2 * (warm + window) + window + config_.numSentinelTriples * 4 * triple;
    return numSelected(config_.study.outcomeOrder) * triple + 2 * check;
  }

  // Times the helper alone at each number of workers, then quiet windows,
  // and writes the frozen reference.
  void calibratePressure() {
    std::map<int32_t, double> medians;
    std::map<int32_t, double> socketMedians;
    folly::dynamic skipped = folly::dynamic::array;
    constexpr int32_t kNumWindows{3};
    for (const auto numWorkers : config_.helperWorkers) {
      if (numWorkers > static_cast<int32_t>(config_.helperCpus.size())) {
        skipped.push_back(numWorkers);
        continue;
      }
      const auto bufferKib = helperBufferKib(numWorkers);
      for (const auto* mode : {"memory", "cpu"}) {
        startHelper(mode, numWorkers, bufferKib);
        std::vector<folly::dynamic> windows;
        for (auto i = 0; i < kNumWindows; ++i) {
          windows.push_back(timedWindow("a window of the helper"));
        }
        const auto output = helper_->stop();
        if (!output.isObject()) {
          stop("The helper left no output");
        }
        std::vector<double> rates;
        std::vector<double> socketRates;
        for (auto i = 0; i < kNumWindows; ++i) {
          auto& record = windows[i];
          record["record"] = "pressure_window";
          record["workers"] = numWorkers;
          record["cpus"] = output["cpus"];
          record["mode"] = mode;
          record["sample"] = i;
          record["buffer_kib"] = bufferKib;
          record["pressure"] = pressureStats(
              output,
              record["helper_begin_ns"].asInt(),
              record["helper_end_ns"].asInt());
          record["socket_read_bytes_per_s"] = rate(record, "read_bytes");
          record["socket_write_bytes_per_s"] = rate(record, "write_bytes");
          rates.push_back(record["pressure"]["logical_bytes_per_s"].asDouble());
          socketRates.push_back(rate(record, "read_bytes"));
          write(record);
          ++numRuns_;
        }
        if (std::string(mode) == "memory") {
          medians[numWorkers] = medianOf(rates);
          socketMedians[numWorkers] = medianOf(socketRates);
        }
      }
    }
    for (auto i = 0; i < kNumWindows; ++i) {
      auto record = timedWindow("a quiet window");
      record["record"] = "pressure_window";
      record["workers"] = 0;
      record["mode"] = "quiet";
      record["sample"] = i;
      record["socket_read_bytes_per_s"] = rate(record, "read_bytes");
      record["socket_write_bytes_per_s"] = rate(record, "write_bytes");
      write(record);
      ++numRuns_;
    }
    const auto frozen = frozenWorkers(socketMedians);
    folly::dynamic reference = folly::dynamic::object;
    reference["record"] = "pressure_reference";
    reference["schema"] = 1;
    reference["workers"] = frozen;
    reference["cpus"] = numbers(
        std::vector<int32_t>(
            config_.helperCpus.begin(), config_.helperCpus.begin() + frozen));
    reference["duty_percent"] = 100;
    reference["buffer_kib"] = number(helperBufferKib(frozen));
    reference["reference_logical_bytes_per_s"] = medians[frozen];
    reference["reference_socket_read_bytes_per_s"] = socketMedians[frozen];
    folly::dynamic byWorkers = folly::dynamic::object;
    folly::dynamic socketByWorkers = folly::dynamic::object;
    for (const auto& [workers, median] : medians) {
      byWorkers[folly::to<std::string>(workers)] = median;
      socketByWorkers[folly::to<std::string>(workers)] = socketMedians[workers];
    }
    reference["median_logical_bytes_per_s_by_workers"] = byWorkers;
    reference["median_socket_read_bytes_per_s_by_workers"] = socketByWorkers;
    reference["skipped_workers"] = skipped;
    reference["rule"] =
        "The smallest number of workers whose median read rate of the "
        "socket over three windows, each over the interval of its own two "
        "samples of the counters, is at least 90% of the largest such "
        "median. The helper's own rates are recorded next to it.";
    reference["source_file"] = config_.outputPath;
    write(reference);
    if (!config_.referenceOutPath.empty()) {
      std::ofstream out(config_.referenceOutPath, std::ios::trunc);
      folly::json::serialization_opts options;
      options.sort_keys = true;
      out << folly::json::serialize(reference, options) << '\n';
      if (!out) {
        stop("Cannot write the frozen reference: " + config_.referenceOutPath);
      }
    }
  }

  // Runs the query of 'plan' once: without a listener between two samples
  // of the counters, or with a listener that draws with 'seed'.
  QueryRun runQuery(Plan& plan, bool drawn, uint64_t seed) {
    QueryRun run;
    StageWork works[2]{plan.works[0], plan.works[1]};
    auto task = Task::create(
        fmt::format("memory-traffic-study-{}", numRuns_),
        core::PlanFragment{plan.plan},
        0,
        core::QueryCtx::create(),
        Task::ExecutionMode::kSerial,
        exec::Consumer{});
    std::shared_ptr<SelectiveTrafficListener> listener;
    if (drawn) {
      SelectiveTrafficListener::Options options;
      options.selection.kind = SelectionKind::kRandom;
      options.selection.seed = seed;
      options.selection.oneIn = config_.oneIn;
      options.selection.certainFirst = 0;
      options.maxCallRecords = 1 << 18;
      listener = std::make_shared<SelectiveTrafficListener>(source_, options);
      std::string reason;
      if (!SelectiveTrafficListener::attach(listener, *task, reason)) {
        stop("Cannot attach the listener: " + reason);
      }
    }
    auto start = makeSnapshot();
    auto finish = makeSnapshot();
    int64_t sum{0};
    int64_t numResultRows{0};
    const auto drain = [&]() {
      while (auto result = task->next()) {
        const auto* values = result->childAt(0)->asFlatVector<int64_t>();
        for (auto row = 0; row < result->size(); ++row) {
          sum += values->valueAt(row);
        }
        numResultRows += result->size();
      }
    };
    const auto placementBefore = checkPlacement("before a run");
    const auto activityBefore = readActivity();
    if (plan.hasStages) {
      activeWork[0] = &works[0];
      activeWork[1] = &works[1];
    }
    uint64_t cpuStart;
    uint64_t cpuEnd;
    if (drawn) {
      run.wallStart = nowNanos();
      cpuStart = threadCpuNanos();
      listener->startRun();
      if (imc_ != nullptr) {
        start.enabledNanos = imc_->readEnabledNanos();
      }
      drain();
      listener->finishRun();
      if (imc_ != nullptr) {
        finish.enabledNanos = imc_->readEnabledNanos();
      }
      cpuEnd = threadCpuNanos();
      run.wallEnd = nowNanos();
      start.sample = listener->runStart();
      start.counts = listener->runStartCounts();
      finish.sample = listener->runFinish();
      finish.counts = listener->runFinishCounts();
    } else {
      take(start);
      run.wallStart = nowNanos();
      cpuStart = threadCpuNanos();
      drain();
      cpuEnd = threadCpuNanos();
      run.wallEnd = nowNanos();
      take(finish);
    }
    activeWork[0] = nullptr;
    activeWork[1] = nullptr;
    const auto activityAfter = readActivity();
    const auto placementAfter = checkPlacement("after a run");

    auto& record = run.record;
    record = window(start, finish, "a run");
    record["group_bytes"] = groupBytes(record["counts"]);
    record["wall_ns"] = number(run.wallEnd - run.wallStart);
    record["wall_start_ns"] = number(run.wallStart);
    record["wall_end_ns"] = number(run.wallEnd);
    record["thread_cpu_ns"] = number(cpuEnd - cpuStart);
    record["placement_before"] = placementBefore;
    record["placement_after"] = placementAfter;
    record["cpu_activity"] = activityDelta(activityBefore, activityAfter);
    record["result_ok"] = sum == plan.expectedSum && numResultRows == 1;
    if (sum != plan.expectedSum || numResultRows != 1) {
      run.stopReason = "The query returned a wrong result";
    } else if (!task->isFinished() || task->numTotalDrivers() != 1) {
      run.stopReason = "The task did not finish with one driver";
    }
    if (plan.hasStages && run.stopReason.empty()) {
      for (auto stage = 0; stage < 2; ++stage) {
        const auto& work = works[stage];
        if (work.numCalls != static_cast<uint64_t>(plan.numBatches) ||
            work.bytes != plan.expectedStageBytes[stage] ||
            work.checksum != plan.expectedStageChecksums[stage]) {
          run.stopReason = "A stage of the query did not do its work";
        }
      }
    }
    if (listener == nullptr) {
      record["snapshots"] = 2;
      return run;
    }

    // The operators declared to make the transfer.
    std::set<int32_t> payloadOperators;
    const auto stats = task->taskStats();
    for (const auto& operatorStats : stats.pipelineStats[0].operatorStats) {
      if (plan.payloadNodes.count(operatorStats.planNodeId) != 0) {
        payloadOperators.insert(operatorStats.operatorId);
      }
    }
    std::map<int32_t, uint64_t> payloadValid;
    for (const auto operatorId : payloadOperators) {
      payloadValid[operatorId] = 0;
    }
    const auto check = listener->check();
    record["listener_valid"] = check.valid;
    record["listener_invalid_reason"] = check.invalidReason;
    record["snapshots"] = number(listener->numSnapshots());
    if (!check.valid && run.stopReason.empty()) {
      run.stopReason =
          "The listener's run is not valid: " + check.invalidReason;
    }
    uint64_t numCalls{0};
    uint64_t numSelected{0};
    uint64_t numValid{0};
    uint64_t numExcluded{0};
    uint64_t numOverlapped{0};
    uint64_t numUnsampled{0};
    uint64_t numIncomplete{0};
    uint64_t selectedRead{0};
    uint64_t selectedWrite{0};
    uint64_t selectedNanos{0};
    uint64_t estimatedRead{0};
    uint64_t estimatedWrite{0};
    for (const auto& stratum : listener->strata()) {
      folly::dynamic entry = folly::dynamic::object;
      entry["record"] = "stratum";
      entry["pipeline"] = stratum.pipelineId;
      entry["operator"] = stratum.operatorId;
      entry["method"] = exec::operatorMethodName(stratum.method);
      entry["eligible"] = number(stratum.numEnters);
      entry["selected"] = number(stratum.numSelected);
      entry["valid"] = number(stratum.numValid());
      const auto excluded = stratum.numExits - stratum.certain.numEligible -
          stratum.drawn.numEligible;
      entry["excluded"] = number(excluded);
      entry["overlapped"] = number(stratum.numOverlapped);
      entry["inclusion_probability"] = stratum.inclusionProbability;
      entry["unsampled"] = stratum.unsampled();
      entry["estimate_incomplete"] = !stratum.complete();
      const auto read = stratum.certain.readBytes + stratum.drawn.readBytes;
      const auto written =
          stratum.certain.writeBytes + stratum.drawn.writeBytes;
      entry["selected_read_bytes"] = number(read);
      entry["selected_write_bytes"] = number(written);
      entry["selected_window_ns"] =
          number(stratum.certain.nanos + stratum.drawn.nanos);
      entry["estimated_read_bytes"] =
          number(stratum.estimatedReadBytes(config_.oneIn));
      entry["estimated_write_bytes"] =
          number(stratum.estimatedWriteBytes(config_.oneIn));
      entry["selected_digest"] = fmt::format("{:016x}", stratum.selectedDigest);
      run.strata.push_back(entry);
      numCalls += stratum.numEnters;
      numSelected += stratum.numSelected;
      numValid += stratum.numValid();
      numExcluded += excluded;
      numOverlapped += stratum.numOverlapped;
      numUnsampled += stratum.unsampled();
      numIncomplete += !stratum.complete();
      selectedRead += read;
      selectedWrite += written;
      selectedNanos += stratum.certain.nanos + stratum.drawn.nanos;
      estimatedRead += stratum.estimatedReadBytes(config_.oneIn);
      estimatedWrite += stratum.estimatedWriteBytes(config_.oneIn);
      if (stratum.pipelineId == 0 &&
          payloadValid.count(stratum.operatorId) != 0) {
        payloadValid[stratum.operatorId] += stratum.numValid();
      }
    }
    bool payloadSampled{true};
    for (const auto& [operatorId, valid] : payloadValid) {
      payloadSampled &= valid > 0;
    }
    record["inclusion_probability"] = 1.0 / config_.oneIn;
    record["eligible_calls"] = number(numCalls);
    record["selected_calls"] = number(numSelected);
    record["valid_samples"] = number(numValid);
    record["excluded_calls"] = number(numExcluded);
    record["all_calls_eligible"] = numExcluded == 0;
    record["overlapped_calls"] = number(numOverlapped);
    record["unsampled_strata"] = number(numUnsampled);
    record["missing_draw"] = numUnsampled > 0;
    record["incomplete_strata"] = number(numIncomplete);
    record["selected_read_bytes"] = number(selectedRead);
    record["selected_write_bytes"] = number(selectedWrite);
    record["selected_window_ns"] = number(selectedNanos);
    record["estimated_read_bytes"] = number(estimatedRead);
    record["estimated_write_bytes"] = number(estimatedWrite);
    record["payload_stages_sampled"] = payloadSampled;
    record["records_dropped"] = number(listener->numCallRecordsDropped());
    // The raw counts of the valid selected calls, per group of controllers.
    std::vector<uint64_t> selectedCounts(numCounters_, 0);
    for (uint64_t i = 0; i < listener->numCallRecords(); ++i) {
      if (listener->callRecord(i).outcome !=
          SelectiveTrafficListener::CallOutcome::kValid) {
        continue;
      }
      if (const auto* raw = listener->callRecordCounts(i)) {
        for (auto j = 0; j < numCounters_; ++j) {
          selectedCounts[j] += raw[j];
        }
      }
    }
    record["selected_group_bytes"] = groupBytes(selectedCounts.data());
    return run;
  }

  void evict(const Plan& plan) {
    for (const auto& [address, numBytes] : plan.cold) {
      test::evict(address, numBytes);
    }
  }

  // Writes the record of a run and its strata, and stops the series if the
  // run cannot be trusted.
  void finishRun(QueryRun& run, const folly::dynamic& labels) {
    for (const auto& [key, value] : labels.items()) {
      run.record[key] = value;
    }
    if (imc_ != nullptr && imc_->numFailedSamples() > 0 &&
        run.stopReason.empty()) {
      run.stopReason = fmt::format(
          "{} samples of the counters failed, the last with {}",
          imc_->numFailedSamples(),
          readFailure());
    }
    run.record["valid"] = run.stopReason.empty();
    run.record["stop_reason"] = run.stopReason;
    write(run.record);
    for (auto& stratum : run.strata) {
      for (const auto& [key, value] : labels.items()) {
        if (key != "record") {
          stratum[key] = value;
        }
      }
      write(stratum);
    }
    ++numRuns_;
    if (!run.stopReason.empty()) {
      stop(run.stopReason);
    }
  }

  void runFeatures() {
    uint64_t fresh{0};
    for (const auto& [id, replicate] : order()) {
      if (!wanted(id)) {
        continue;
      }
      const auto* entry = config_.study.find(id);
      auto& plan = plans_.at(id);
      uint64_t base = entry->dSeed;
      if (base == 0) {
        if (fresh == 0) {
          std::random_device device;
          fresh =
              (static_cast<uint64_t>(device()) << 32) ^ device() ^ nowNanos();
        }
        base = fresh ^ std::hash<std::string>()(id);
      }
      const auto seed = mix(
          base + 0x9e3779b97f4a7c15ULL * static_cast<uint64_t>(replicate + 1));
      folly::dynamic labels = folly::dynamic::object;
      labels["record"] = "feature";
      labels["id"] = id;
      labels["replicate"] = replicate;
      labels["run_index"] = numRuns_;
      evict(plan);
      idleWindow(labels, "before");
      auto run = runQuery(plan, true, seed);
      run.record["draw_seed"] = folly::to<std::string>(seed);
      run.record["helper_alive"] = false;
      finishRun(run, labels);
      idleWindow(labels, "after");
    }
  }

  // Runs 'plan' once in 'condition': Q quiet, M next to the helper reading
  // memory, P next to the helper computing. Returns the record it wrote.
  folly::dynamic
  runCondition(Plan& plan, char condition, folly::dynamic labels) {
    labels["condition"] = std::string(1, condition);
    labels["run_index"] = numRuns_;
    evict(plan);
    if (condition != 'Q') {
      startHelper(
          condition == 'M' ? "memory" : "cpu",
          referenceWorkers_,
          referenceBufferKib_);
    }
    idleWindow(labels, "before");
    auto run = runQuery(plan, false, 0);
    idleWindow(labels, "after");
    if (condition != 'Q') {
      const auto output = helper_->stop();
      if (!output.isObject()) {
        stop("The helper left no output");
      }
      run.record["pressure"] =
          pressureStats(output, run.wallStart, run.wallEnd);
      run.record["helper_stop_cause"] = output["stop_cause"];
      for (const auto* gate :
           {"gate_coverage", "gate_busy", "gate_placement"}) {
        noteGate(
            run.record["pressure"][gate] == "PASS",
            fmt::format("{} of run {}", gate, numRuns_));
      }
    } else {
      run.record["pressure"] = nullptr;
    }
    run.record["helper_alive_after"] = helper_->alive();
    finishRun(run, labels);
    return run.record;
  }

  void noteGate(bool pass, const std::string& name) {
    if (!pass) {
      failedGates_.push_back(name);
    }
  }

  // Runs the three conditions in 'order' and writes what they show
  // together. Returns the wall time of each condition.
  std::map<char, double>
  runTriple(Plan& plan, const std::string& order, folly::dynamic labels) {
    labels["triple_order"] = order;
    std::map<char, folly::dynamic> records;
    for (size_t i = 0; i < order.size(); ++i) {
      labels["position"] = i;
      records[order[i]] = runCondition(plan, order[i], labels);
    }
    std::map<char, double> wall;
    for (const auto& [condition, record] : records) {
      wall[condition] = record["wall_ns"].asInt();
    }
    folly::dynamic triple = labels;
    triple.erase("position");
    triple["record"] =
        labels["record"] == "outcome" ? "triple" : "sentinel_triple";
    triple["wall_ns"] =
        folly::dynamic::object("Q", wall['Q'])("M", wall['M'])("P", wall['P']);
    triple["m_over_q"] = wall['M'] / wall['Q'];
    triple["m_over_p"] = wall['M'] / wall['P'];
    triple["p_over_q"] = wall['P'] / wall['Q'];
    const auto busyM =
        records['M']["pressure"]["mean_busy_fraction"].asDouble();
    const auto busyP =
        records['P']["pressure"]["mean_busy_fraction"].asDouble();
    triple["mean_busy_fraction_m"] = busyM;
    triple["mean_busy_fraction_p"] = busyP;
    const bool match = std::abs(busyM - busyP) <= 0.05;
    triple["gate_busy_match"] = gateName(match);
    noteGate(
        match,
        fmt::format("gate_busy_match of the triple before run {}", numRuns_));
    triple["in_run_rate_change_m"] =
        records['M']["pressure"]["in_run_rate_change"];
    write(triple);
    return wall;
  }

  // The helper alone against its frozen reference and against the quiet
  // socket, then the sentinels.
  void checkPressure(const char* when) {
    folly::dynamic windows = folly::dynamic::object;
    folly::dynamic stats = nullptr;
    for (const auto* mode : {"memory", "cpu", "quiet"}) {
      const bool quiet = std::string(mode) == "quiet";
      if (!quiet) {
        startHelper(mode, referenceWorkers_, referenceBufferKib_);
      }
      auto record = timedWindow("a window of the helper");
      if (!quiet) {
        const auto output = helper_->stop();
        if (!output.isObject()) {
          stop("The helper left no output");
        }
        record["pressure"] = pressureStats(
            output,
            record["helper_begin_ns"].asInt(),
            record["helper_end_ns"].asInt());
        if (std::string(mode) == "memory") {
          stats = record["pressure"];
        }
      }
      record["read_bytes_per_s"] = rate(record, "read_bytes");
      record["write_bytes_per_s"] = rate(record, "write_bytes");
      windows[mode] = record;
    }
    folly::dynamic record = folly::dynamic::object;
    record["record"] = "helper_check";
    record["when"] = when;
    record["windows"] = windows;
    const auto logical = stats["logical_bytes_per_s"].asDouble();
    const auto readM = windows["memory"]["read_bytes_per_s"].asDouble();
    const auto readP = windows["cpu"]["read_bytes_per_s"].asDouble();
    const auto readQ = windows["quiet"]["read_bytes_per_s"].asDouble();
    const auto totalM =
        readM + windows["memory"]["write_bytes_per_s"].asDouble();
    const auto totalP = readP + windows["cpu"]["write_bytes_per_s"].asDouble();
    record["logical_bytes_per_s"] = logical;
    record["reference_logical_bytes_per_s"] = referenceLogicalRate_;
    record["logical_over_reference"] = referenceLogicalRate_ > 0
        ? folly::dynamic(logical / referenceLogicalRate_)
        : folly::dynamic(nullptr);
    record["reference_socket_read_bytes_per_s"] = referenceRate_;
    const bool referenceOk =
        referenceRate_ > 0 && readM >= 0.8 * referenceRate_;
    const bool versusCpu = readM >= 5 * readP;
    const bool versusQuiet = readM >= 5 * readQ;
    const bool cpuTraffic = totalP <= 0.1 * totalM;
    record["gate_reference_rate"] = gateName(referenceOk);
    record["gate_read_vs_cpu"] = gateName(versusCpu);
    record["gate_read_vs_quiet"] = gateName(versusQuiet);
    record["gate_cpu_traffic"] = gateName(cpuTraffic);
    record["rule"] =
        "Rates are bytes over the interval of their own two samples. "
        "reference_rate: the socket reads with the memory helper at least "
        "80% as fast as the frozen reference; the helper's own rate over "
        "its reference is recorded and not gated. read_vs_cpu, read_vs_quiet: the socket reads at "
        "least 5 times as fast with the memory helper as with the cpu "
        "helper and as when quiet. cpu_traffic: reads plus writes with the "
        "cpu helper are at most 10% of those with the memory helper.";
    write(record);
    noteGate(referenceOk, fmt::format("gate_reference_rate {}", when));
    noteGate(versusCpu, fmt::format("gate_read_vs_cpu {}", when));
    noteGate(versusQuiet, fmt::format("gate_read_vs_quiet {}", when));
    noteGate(cpuTraffic, fmt::format("gate_cpu_traffic {}", when));

    // The sentinels, each in triples whose order is drawn.
    std::map<std::string, std::vector<std::map<char, double>>> walls;
    for (auto triple = 0; triple < config_.numSentinelTriples; ++triple) {
      for (const auto* name : {"stream", "raw_stream", "register", "cache"}) {
        std::string order{"QMP"};
        for (auto i = 2; i > 0; --i) {
          sentinelState_ += 0x9e3779b97f4a7c15ULL;
          std::swap(order[i], order[mix(seed_ ^ sentinelState_) % (i + 1)]);
        }
        folly::dynamic labels = folly::dynamic::object;
        labels["record"] = "sentinel_run";
        labels["when"] = when;
        labels["sentinel"] = name;
        labels["triple"] = triple;
        walls[name].push_back(runTriple(sentinels_.at(name), order, labels));
      }
    }
    const auto ratio = [&](const char* name, char over, char under) {
      std::vector<double> ratios;
      for (const auto& wall : walls[name]) {
        ratios.push_back(wall.at(over) / wall.at(under));
      }
      return medianOf(ratios);
    };
    folly::dynamic gate = folly::dynamic::object;
    gate["record"] = "sentinel_gate";
    gate["when"] = when;
    gate["triples"] = config_.numSentinelTriples;
    const auto streamQ = ratio("stream", 'M', 'Q');
    const auto streamP = ratio("stream", 'M', 'P');
    const auto registerP = ratio("register", 'M', 'P');
    const auto rawQ = ratio("raw_stream", 'M', 'Q');
    const auto rawP = ratio("raw_stream", 'M', 'P');
    gate["stream_m_over_q"] = streamQ;
    gate["stream_m_over_p"] = streamP;
    gate["raw_stream_m_over_q"] = rawQ;
    gate["raw_stream_m_over_p"] = rawP;
    gate["stream_gate"] = config_.streamGate;
    gate["register_m_over_p"] = registerP;
    gate["cache_m_over_q"] = ratio("cache", 'M', 'Q');
    gate["cache_m_over_p"] = ratio("cache", 'M', 'P');
    const bool raw = config_.streamGate == "raw";
    const bool streamOk =
        (raw ? rawQ : streamQ) >= 1.10 && (raw ? rawP : streamP) >= 1.10;
    gate["gate_stream_if_velox"] = gateName(streamQ >= 1.10 && streamP >= 1.10);
    gate["gate_stream_if_raw"] = gateName(rawQ >= 1.10 && rawP >= 1.10);
    const bool registerOk = registerP >= 0.95 && registerP <= 1.05;
    gate["gate_stream"] = gateName(streamOk);
    gate["gate_register"] = gateName(registerOk);
    gate["rule"] =
        "Medians over the triples of the ratio of wall times. stream: M "
        "over Q and M over P are both at least 1.10, of the sentinel that "
        "stream_gate names: velox is the Velox query that streams a cold "
        "column, raw the summed payload. "
        "What the gate would say of each is in gate_stream_if_velox and "
        "gate_stream_if_raw. register: M over P is within 0.95 to 1.05. "
        "The cache sentinel, which reads one chunk that stays in the last "
        "level cache, has no gate.";
    write(gate);
    noteGate(streamOk, fmt::format("gate_stream {}", when));
    noteGate(registerOk, fmt::format("gate_register {}", when));
  }

  void runOutcomes() {
    checkPressure("pre");
    for (const auto& [id, replicate] : order()) {
      if (!wanted(id)) {
        continue;
      }
      const auto* entry = config_.study.find(id);
      folly::dynamic labels = folly::dynamic::object;
      labels["record"] = "outcome";
      labels["id"] = id;
      labels["replicate"] = replicate;
      runTriple(plans_.at(id), entry->tripleOrders[replicate], labels);
    }
    checkPressure("post");
  }

  const StudyConfig config_;
  memory::MemoryPool* const pool_;
  std::string failure_;
  bool completed_{false};
  std::set<std::string> plannedIds_;
  std::map<std::string, Plan> plans_;
  std::map<std::string, Plan> sentinels_;
  std::vector<std::pair<void*, uint64_t>> mappings_;
  std::shared_ptr<common::testutil::TempDirectoryPath> helperDirectory_;
  std::unique_ptr<HelperProcess> helper_;
  std::vector<int32_t> helperForbidden_;
  folly::dynamic reference_{nullptr};
  int32_t referenceWorkers_{0};
  uint64_t referenceBufferKib_{0};
  // The read rate of the socket the reference froze.
  double referenceRate_{0};
  // The helper's own rate at the reference.
  double referenceLogicalRate_{0};
  uint64_t seed_{0};
  uint64_t sentinelState_{0};
  // Gates of an outcome series that did not pass.
  std::vector<std::string> failedGates_;
  int32_t numRuns_{0};
};

class MemoryTrafficStudyTest : public exec::test::OperatorTestBase {
 protected:
  static constexpr int32_t kNumFakeCounters{8};

  static std::shared_ptr<FakeMemoryTrafficSource> makeSource() {
    return std::make_shared<FakeMemoryTrafficSource>(
        FakeMemoryTrafficSource::Steps{640, 64, 100, 10, kNumFakeCounters});
  }

  static std::string helperPath() {
    if (!FLAGS_memory_traffic_helper_path.empty()) {
      return FLAGS_memory_traffic_helper_path;
    }
    std::error_code error;
    const auto directory =
        std::filesystem::read_symlink("/proc/self/exe", error).parent_path();
    for (const auto* relative :
         {"velox_memtraffic_stress_helper",
          "../tools/velox_memtraffic_stress_helper"}) {
      const auto path = directory / relative;
      if (std::filesystem::exists(path)) {
        return path.string();
      }
    }
    return "";
  }

  // Two CPUs on cores of their own that are not the core of this thread.
  static std::vector<int32_t> spareCpus() {
    std::vector<int32_t> online;
    const auto text = readText("/sys/devices/system/cpu/online");
    if (!text.has_value() || !parseCpuList(*text, online)) {
      return {};
    }
    const auto self = currentCpu();
    std::set<int32_t> taken;
    std::vector<int32_t> result;
    for (const auto cpu : online) {
      std::vector<int32_t> siblings;
      const auto siblingsText = readText(
          fmt::format(
              "/sys/devices/system/cpu/cpu{}/topology/thread_siblings_list",
              cpu));
      if (!siblingsText.has_value() || !parseCpuList(*siblingsText, siblings)) {
        continue;
      }
      bool free{true};
      for (const auto sibling : siblings) {
        free &= sibling != self && taken.count(sibling) == 0;
      }
      if (free && result.size() < 2) {
        result.push_back(cpu);
        taken.insert(siblings.begin(), siblings.end());
      }
    }
    return result.size() == 2 ? result : std::vector<int32_t>{};
  }

  // A study file with two anchors and four holdouts of small queries.
  static folly::dynamic studyJson() {
    folly::dynamic ids = folly::dynamic::array;
    const std::vector<std::string> orders{
        "QMP", "QPM", "MQP", "MPQ", "PQM", "PMQ"};
    const auto add = [&](const char* id,
                         const char* role,
                         const char* label,
                         folly::dynamic config) {
      folly::dynamic entry = folly::dynamic::object;
      entry["id"] = id;
      entry["role"] = role;
      if (*label != '\0') {
        entry["label"] = label;
      }
      entry["config"] = std::move(config);
      entry["buffer_seed"] = 100 + ids.size();
      entry["d_seed"] = 7;
      entry["triple_orders"] =
          folly::dynamic::array(orders.begin(), orders.end());
      ids.push_back(entry);
    };
    add("a1",
        "anchor",
        "streaming",
        folly::dynamic::object("kind", "scan")("rows", 16'384)(
            "batch_size", 256));
    add("a2",
        "anchor",
        "cpu",
        folly::dynamic::object("kind", "stage")("x", "compute")("y", "compute")(
            "batches", 64)("compute_iterations", 200));
    add("h1",
        "holdout",
        "",
        folly::dynamic::object("kind", "stage")("x", "read")("y", "compute")(
            "batches", 64)("chunk_kib", 4)("compute_iterations", 200));
    add("h2",
        "holdout",
        "",
        folly::dynamic::object("kind", "stage")("x", "write")("y", "read")(
            "batches", 64)("chunk_kib", 4));
    add("h3",
        "holdout",
        "",
        folly::dynamic::object("kind", "groupby")("rows", 16'384)(
            "batch_size", 256)("groups", 100));
    add("h4",
        "holdout",
        "",
        folly::dynamic::object("kind", "scan")("rows", 16'384)(
            "batch_size", 256)("expression", "heavy"));
    folly::dynamic order = folly::dynamic::array;
    for (auto replicate = 0; replicate < 6; ++replicate) {
      for (const auto* id : {"h3", "a1", "h1", "a2", "h4", "h2"}) {
        order.push_back(
            folly::dynamic::object("id", id)("replicate", replicate));
      }
    }
    return folly::dynamic::object("schema", 1)("ids", ids)(
        "feature_order", order)("outcome_order", order);
  }

  static StudyConfig baseConfig() {
    StudyConfig config;
    config.idleMillis = 1;
    const auto error = parseStudy(folly::toJson(studyJson()), config.study);
    EXPECT_EQ(error, "");
    config.helperPath = helperPath();
    config.helperCpus = spareCpus();
    config.helperWarmMillis = 30;
    config.helperProgressMillis = 1;
    config.helperWindowMillis = 60;
    config.helperBufferKib = 4'096;
    config.helperWorkers = {1, 2, 4};
    config.numSentinelTriples = 1;
    config.streamSentinel["rows"] = 16'384;
    config.streamSentinel["batch_size"] = 256;
    config.rawStreamSentinel["batches"] = 32;
    config.rawStreamSentinel["chunk_kib"] = 64;
    config.registerSentinel["batches"] = 32;
    config.registerSentinel["compute_iterations"] = 200;
    config.cacheSentinel["batches"] = 32;
    config.cacheSentinel["chunk_kib"] = 64;
    return config;
  }

  // Runs a series over a fake source and returns its records by kind.
  std::map<std::string, std::vector<folly::dynamic>> runCell(
      StudyConfig config,
      bool expectComplete = true) {
    auto directory = common::testutil::TempDirectoryPath::create();
    config.outputPath = directory->getPath() + "/series.jsonl";
    if (config.mode == "pressure_calibration" &&
        config.referenceOutPath.empty()) {
      config.referenceOutPath = directory->getPath() + "/reference.json";
    }
    bool complete;
    std::string failure;
    {
      StudyCell cell(config, makeSource(), pool());
      complete = cell.run();
      failure = cell.failure();
    }
    EXPECT_EQ(complete, expectComplete) << failure;
    std::map<std::string, std::vector<folly::dynamic>> records;
    std::ifstream file(config.outputPath);
    std::string line;
    while (std::getline(file, line)) {
      auto record = folly::parseJson(line);
      records[record["record"].asString()].push_back(std::move(record));
    }
    if (!config.referenceOutPath.empty()) {
      const auto text = readText(config.referenceOutPath);
      if (text.has_value()) {
        records["reference_file"].push_back(folly::parseJson(*text));
      }
    }
    return records;
  }

  static std::vector<folly::dynamic> select(
      const std::vector<folly::dynamic>& records,
      const std::string& key,
      const folly::dynamic& value) {
    std::vector<folly::dynamic> result;
    for (const auto& record : records) {
      if (record.count(key) && record[key] == value) {
        result.push_back(record);
      }
    }
    return result;
  }
};

TEST_F(MemoryTrafficStudyTest, studyFile) {
  {
    StudyFile study;
    EXPECT_EQ(parseStudy(folly::toJson(studyJson()), study), "");
    ASSERT_EQ(study.ids.size(), 6);
    EXPECT_EQ(study.ids[0].label, "streaming");
    EXPECT_EQ(study.ids[2].role, "holdout");
    EXPECT_EQ(study.ids[2].bufferSeed, 102);
    EXPECT_EQ(study.ids[2].dSeed, 7);
    EXPECT_THAT(
        study.ids[2].tripleOrders,
        testing::ElementsAre("QMP", "QPM", "MQP", "MPQ", "PQM", "PMQ"));
    ASSERT_EQ(study.featureOrder.size(), 36);
    EXPECT_EQ(study.featureOrder[0], std::make_pair(std::string("h3"), 0));
    EXPECT_EQ(study.find("h4")->config["expression"], "heavy");
    EXPECT_EQ(study.find("h9"), nullptr);
  }
  const auto broken = [](const std::function<void(folly::dynamic&)>& change) {
    auto json = studyJson();
    change(json);
    StudyFile study;
    return parseStudy(folly::toJson(json), study);
  };
  EXPECT_EQ(
      broken([](auto& json) { json["ids"][5]["triple_orders"][5] = "QMP"; }),
      "An id must have the six orders of Q, M and P, each once: h4");
  EXPECT_EQ(
      broken([](auto& json) { json["ids"][5]["triple_orders"][5] = "QMM"; }),
      "A triple order must hold Q, M and P once each: h4");
  EXPECT_EQ(
      broken([](auto& json) { json["ids"][1]["label"] = "other"; }),
      "The study file must have an anchor labelled streaming and one labelled "
      "cpu");
  EXPECT_EQ(
      broken([](auto& json) { json["ids"][3]["label"] = "streaming"; }),
      "A holdout must not have a label: h2");
  EXPECT_EQ(
      broken([](auto& json) { json["ids"][3]["buffer_seed"] = 102; }),
      "Every id must have a buffer seed of its own that is not zero: h2");
  EXPECT_EQ(
      broken([](auto& json) { json["ids"].erase(json["ids"].begin() + 5); }),
      "The study file must have at least four holdouts: 3");
  EXPECT_EQ(
      broken([](auto& json) {
        json["outcome_order"].erase(json["outcome_order"].begin());
      }),
      "outcome_order must hold every id with every replicate from 0 to 5 "
      "once: 35 of 36 runs");
  EXPECT_EQ(
      broken([](auto& json) { json["feature_order"][0]["replicate"] = 6; }),
      "feature_order names an unknown id, a replicate outside of 0 to 5, or a "
      "run twice: h3 6");
  EXPECT_THAT(
      broken([](auto& json) { json["ids"][0].erase("config"); }),
      testing::StartsWith("The study file lacks a field or has a wrong type"));
  {
    StudyFile study;
    EXPECT_THAT(
        parseStudy("{", study),
        testing::StartsWith("The study file is not JSON"));
  }
}

// What the log of a helper says about a run.
TEST_F(MemoryTrafficStudyTest, pressureStats) {
  // Two workers that log every 10 units from 100 to 300. Worker 0 is fully
  // busy and reads 50 bytes per unit; worker 1 is busy 80% of the time and
  // reads 20.
  const auto helper = [](int64_t strayAt) {
    folly::dynamic workers = folly::dynamic::array;
    for (auto worker = 0; worker < 2; ++worker) {
      folly::dynamic log = folly::dynamic::array;
      for (int64_t time = 100; time <= 300; time += 10) {
        const auto elapsed = time - 100;
        log.push_back(
            folly::dynamic::array(
                time,
                elapsed * (worker == 0 ? 50 : 20),
                elapsed,
                worker == 0 ? elapsed : elapsed * 8 / 10,
                worker == 1 && time == strayAt ? 9 : 4 + worker));
      }
      workers.push_back(
          folly::dynamic::object("cpu", 4 + worker)("stray_cpu", -1)(
              "log", log));
    }
    return folly::dynamic::object("started", true)("ready_ns", 120)(
        "workers", workers);
  };
  {
    const auto stats = pressureStats(helper(-1), 195, 255);
    EXPECT_EQ(stats["workers"], 2);
    EXPECT_EQ(stats["helper_covers_run"], true);
    EXPECT_EQ(stats["gate_coverage"], "PASS");
    // From the entry at 190 to the entry at 260.
    EXPECT_DOUBLE_EQ(stats["busy_fraction"][0].asDouble(), 1.0);
    EXPECT_DOUBLE_EQ(stats["busy_fraction"][1].asDouble(), 0.8);
    EXPECT_DOUBLE_EQ(stats["min_busy_fraction"].asDouble(), 0.8);
    EXPECT_DOUBLE_EQ(stats["mean_busy_fraction"].asDouble(), 0.9);
    EXPECT_EQ(stats["gate_busy"], "FAIL");
    EXPECT_DOUBLE_EQ(stats["logical_bytes_per_s"].asDouble(), 70e9);
    // From the entry at 120, when the helper was ready, to that at 190.
    EXPECT_DOUBLE_EQ(stats["logical_bytes_per_s_before"].asDouble(), 70e9);
    EXPECT_DOUBLE_EQ(stats["in_run_over_before_rate"].asDouble(), 1.0);
    EXPECT_EQ(stats["in_run_rate_change"], false);
    EXPECT_EQ(stats["gate_placement"], "PASS");
  }
  {
    // A run shorter than the period of the log, between the entries at 200
    // and 210.
    const auto stats = pressureStats(helper(-1), 201, 204);
    EXPECT_EQ(stats["gate_coverage"], "PASS");
    EXPECT_DOUBLE_EQ(stats["mean_busy_fraction"].asDouble(), 0.9);
    EXPECT_DOUBLE_EQ(stats["logical_bytes_per_s"].asDouble(), 70e9);
    EXPECT_EQ(pressureStats(helper(210), 201, 204)["gate_placement"], "FAIL");
    EXPECT_EQ(pressureStats(helper(220), 201, 204)["gate_placement"], "PASS");
  }
  {
    // The run ends after the log does.
    const auto stats = pressureStats(helper(-1), 195, 301);
    EXPECT_EQ(stats["helper_covers_run"], false);
    EXPECT_EQ(stats["gate_coverage"], "FAIL");
    EXPECT_EQ(stats["gate_busy"], "FAIL");
  }
  {
    // The run begins before the log does.
    EXPECT_EQ(pressureStats(helper(-1), 99, 250)["gate_coverage"], "FAIL");
  }
  {
    // A worker was on another CPU inside the run, and outside of it.
    EXPECT_EQ(pressureStats(helper(220), 195, 255)["gate_placement"], "FAIL");
    EXPECT_EQ(pressureStats(helper(280), 195, 255)["gate_placement"], "PASS");
  }
  {
    // A helper that did not start.
    const auto stats = pressureStats(
        folly::dynamic::object("started", false)(
            "workers", folly::dynamic::array()),
        1,
        2);
    EXPECT_EQ(stats["gate_coverage"], "FAIL");
    EXPECT_EQ(stats["workers"], 0);
  }
}

TEST_F(MemoryTrafficStudyTest, frozenWorkers) {
  EXPECT_EQ(frozenWorkers({{4, 50.0}, {8, 89.0}, {16, 91.0}, {24, 100.0}}), 16);
  EXPECT_EQ(frozenWorkers({{4, 90.0}, {8, 95.0}, {16, 100.0}}), 4);
  EXPECT_EQ(frozenWorkers({{4, 10.0}, {8, 100.0}, {16, 60.0}}), 8);
  EXPECT_EQ(frozenWorkers({}), 0);
}

// Six quiet runs per id that draw, in the order of the study file, with no
// helper and nothing in the records that tells the queries apart by name.
TEST_F(MemoryTrafficStudyTest, features) {
  auto config = baseConfig();
  config.mode = "features";
  config.oneIn = 4;
  const auto records = runCell(config);
  const auto& header = records.at("header")[0];
  EXPECT_EQ(header["mode"], "features");
  EXPECT_EQ(header["ids"].size(), 6);
  const auto& features = records.at("feature");
  ASSERT_EQ(features.size(), 36);
  EXPECT_EQ(records.at("idle").size(), 72);
  const char* const order[] = {"h3", "a1", "h1", "a2", "h4", "h2"};
  std::map<std::string, std::set<std::string>> seeds;
  for (auto i = 0; i < 36; ++i) {
    const auto& run = features[i];
    SCOPED_TRACE(i);
    EXPECT_EQ(run["id"], order[i % 6]);
    EXPECT_EQ(run["replicate"], i / 6);
    EXPECT_EQ(run["valid"], true);
    EXPECT_EQ(run["result_ok"], true);
    EXPECT_EQ(run["helper_alive"], false);
    EXPECT_EQ(run["listener_valid"], true);
    EXPECT_EQ(run["inclusion_probability"], 0.25);
    EXPECT_EQ(run["all_calls_eligible"], true);
    EXPECT_EQ(run["overlapped_calls"], 0);
    EXPECT_GT(run["selected_calls"].asInt(), 0);
    EXPECT_EQ(run["valid_samples"], run["selected_calls"]);
    // One step of the fake source per valid sample.
    EXPECT_EQ(
        run["selected_read_bytes"].asInt(), 640 * run["valid_samples"].asInt());
    EXPECT_EQ(
        run["estimated_read_bytes"].asInt(),
        4 * run["selected_read_bytes"].asInt());
    EXPECT_EQ(run["payload_stages_sampled"], true);
    EXPECT_EQ(run.count("config"), 0);
    EXPECT_EQ(run.count("kind"), 0);
    seeds[run["id"].asString()].insert(run["draw_seed"].asString());
  }
  for (const auto& [id, perId] : seeds) {
    EXPECT_EQ(perId.size(), 6) << id;
  }
  // The same seeds give the same draws again.
  const auto again = runCell(config);
  for (auto i = 0; i < 36; ++i) {
    EXPECT_EQ(again.at("feature")[i]["draw_seed"], features[i]["draw_seed"]);
    EXPECT_EQ(
        again.at("feature")[i]["selected_calls"],
        features[i]["selected_calls"]);
  }
  // No record says what a query is.
  for (const auto& [kind, all] : records) {
    for (const auto& record : all) {
      const auto text = folly::toJson(record);
      for (const auto* clue :
           {"scan",
            "groupby",
            "warm_read",
            "\"kind\":\"stage\"",
            "Aggregation",
            "FilterProject",
            "chunk_kib"}) {
        EXPECT_EQ(text.find(clue), std::string::npos) << kind << " " << clue;
      }
    }
  }

  {
    // A subset of the ids.
    config.ids = {"a1", "h2"};
    const auto subset = runCell(config);
    EXPECT_EQ(subset.at("feature").size(), 12);
    EXPECT_EQ(subset.at("header")[0]["ids"].size(), 2);
  }
}

// The helper alone at each number of workers, and the reference it freezes.
TEST_F(MemoryTrafficStudyTest, pressureCalibration) {
  auto config = baseConfig();
  if (config.helperPath.empty() || config.helperCpus.empty()) {
    GTEST_SKIP() << "Needs the helper binary and two spare cores.";
  }
  config.mode = "pressure_calibration";
  const auto records = runCell(config);
  const auto& windows = records.at("pressure_window");
  // One and two workers, memory and cpu, three windows each; four workers
  // are more than there are CPUs. Then three quiet windows.
  ASSERT_EQ(windows.size(), 2 * 2 * 3 + 3);
  for (const auto& window : windows) {
    if (window["mode"] == "quiet") {
      EXPECT_EQ(window["workers"], 0);
      continue;
    }
    const auto& pressure = window["pressure"];
    EXPECT_EQ(pressure["workers"], window["workers"]);
    EXPECT_EQ(pressure["gate_coverage"], "PASS");
    EXPECT_EQ(pressure["gate_placement"], "PASS");
    if (window["mode"] == "memory") {
      EXPECT_GT(pressure["logical_bytes_per_s"].asDouble(), 0);
    } else {
      EXPECT_EQ(pressure["logical_bytes_per_s"].asDouble(), 0);
    }
  }
  const auto& reference = records.at("pressure_reference")[0];
  EXPECT_EQ(records.at("reference_file")[0], reference);
  // The fake source counts the same at every number of workers.
  EXPECT_EQ(reference["workers"], 1);
  EXPECT_EQ(reference["reference_socket_read_bytes_per_s"].asDouble(), 6.4e9);
  EXPECT_EQ(reference["median_socket_read_bytes_per_s_by_workers"].size(), 2);
  EXPECT_EQ(reference["cpus"].size(), reference["workers"].asInt());
  EXPECT_EQ(reference["cpus"][0], config.helperCpus[0]);
  EXPECT_EQ(reference["buffer_kib"], 4'096);
  EXPECT_EQ(reference["skipped_workers"], folly::dynamic::array(4));
  EXPECT_GT(reference["reference_logical_bytes_per_s"].asDouble(), 0);
  EXPECT_EQ(reference["median_logical_bytes_per_s_by_workers"].size(), 2);
}

// Checks before and after, the triples in the orders of the study file, and
// a summary that says inconclusive when a control fails, which the fake
// source makes sure of: it does not see the helper.
TEST_F(MemoryTrafficStudyTest, outcomes) {
  auto config = baseConfig();
  if (config.helperPath.empty() || config.helperCpus.empty()) {
    GTEST_SKIP() << "Needs the helper binary and two spare cores.";
  }
  auto directory = common::testutil::TempDirectoryPath::create();
  config.referencePath = directory->getPath() + "/reference.json";
  {
    std::ofstream reference(config.referencePath);
    reference << folly::toJson(
        folly::dynamic::object("schema", 1)("workers", 2)(
            "cpus", numbers(config.helperCpus))("buffer_kib", 4'096)(
            "duty_percent", 100)("reference_logical_bytes_per_s", 1.0)(
            "reference_socket_read_bytes_per_s", 1.0));
  }
  config.mode = "outcomes";
  config.ids = {"a1", "h1"};
  {
    // Runs that last several periods of the helper's progress log.
    auto json = studyJson();
    json["ids"][0]["config"]["rows"] = 4'194'304;
    json["ids"][0]["config"]["batch_size"] = 4'096;
    json["ids"][2]["config"]["compute_iterations"] = 40'000;
    ASSERT_EQ(parseStudy(folly::toJson(json), config.study), "");
  }
  const auto records = runCell(config);
  EXPECT_EQ(records.at("header")[0]["pressure_reference"]["workers"], 2);
  EXPECT_EQ(records.at("header")[0]["helper_cpus"], numbers(config.helperCpus));

  const auto& outcomes = records.at("outcome");
  ASSERT_EQ(outcomes.size(), 2 * 6 * 3);
  const std::vector<std::string> orders{
      "QMP", "QPM", "MQP", "MPQ", "PQM", "PMQ"};
  for (size_t i = 0; i < outcomes.size(); ++i) {
    const auto& run = outcomes[i];
    SCOPED_TRACE(i);
    const auto replicate = i / 6;
    EXPECT_EQ(run["id"], (i / 3) % 2 == 0 ? "a1" : "h1");
    EXPECT_EQ(run["replicate"], static_cast<int64_t>(replicate));
    EXPECT_EQ(run["triple_order"], orders[replicate]);
    EXPECT_EQ(run["condition"], std::string(1, orders[replicate][i % 3]));
    EXPECT_EQ(run["position"], static_cast<int64_t>(i % 3));
    EXPECT_EQ(run["valid"], true);
    EXPECT_EQ(run["snapshots"], 2);
    EXPECT_EQ(run["helper_alive_after"], false);
    EXPECT_EQ(run.count("selected_calls"), 0);
    if (run["condition"] == "Q") {
      EXPECT_TRUE(run["pressure"].isNull());
    } else {
      EXPECT_EQ(run["pressure"]["workers"], 2);
      EXPECT_EQ(run["pressure"]["gate_coverage"], "PASS") << folly::toJson(run);
      EXPECT_EQ(run["pressure"]["gate_placement"], "PASS");
      EXPECT_EQ(run["helper_stop_cause"], "signal");
      EXPECT_EQ(
          run["pressure"]["logical_bytes_per_s"].asDouble() > 0,
          run["condition"] == "M");
    }
  }
  const auto& triples = records.at("triple");
  ASSERT_EQ(triples.size(), 12);
  for (const auto& triple : triples) {
    EXPECT_GT(triple["m_over_q"].asDouble(), 0);
    EXPECT_THAT(
        triple["gate_busy_match"].asString(), testing::AnyOf("PASS", "FAIL"));
    EXPECT_EQ(triple.count("position"), 0);
  }

  // Before and after: the helper alone and one triple of each sentinel.
  const auto& checks = records.at("helper_check");
  ASSERT_EQ(checks.size(), 2);
  EXPECT_EQ(checks[0]["when"], "pre");
  EXPECT_EQ(checks[1]["when"], "post");
  for (const auto& check : checks) {
    // The socket reads faster than one byte per second.
    EXPECT_EQ(check["gate_reference_rate"], "PASS");
    // The fake source counts the same whatever the helper does.
    EXPECT_EQ(check["gate_read_vs_cpu"], "FAIL");
    EXPECT_EQ(check["gate_read_vs_quiet"], "FAIL");
    EXPECT_EQ(check["gate_cpu_traffic"], "FAIL");
    EXPECT_EQ(check["windows"]["memory"]["pressure"]["gate_coverage"], "PASS");
  }
  EXPECT_EQ(records.at("sentinel_run").size(), 2 * 4 * 3);
  EXPECT_EQ(records.at("sentinel_triple").size(), 2 * 4);
  const auto& gates = records.at("sentinel_gate");
  ASSERT_EQ(gates.size(), 2);
  for (const auto& gate : gates) {
    EXPECT_GT(gate["stream_m_over_q"].asDouble(), 0);
    EXPECT_GT(gate["cache_m_over_p"].asDouble(), 0);
    EXPECT_GT(gate["raw_stream_m_over_p"].asDouble(), 0);
    EXPECT_EQ(gate["stream_gate"], "velox");
    EXPECT_EQ(gate["gate_stream"], gate["gate_stream_if_velox"]);
    EXPECT_THAT(gate["gate_stream"].asString(), testing::AnyOf("PASS", "FAIL"));
    EXPECT_THAT(
        gate["gate_register"].asString(), testing::AnyOf("PASS", "FAIL"));
  }

  const auto& summary = records.at("summary")[0];
  EXPECT_EQ(summary["complete"], true);
  EXPECT_EQ(summary["inference"], "inconclusive");
  EXPECT_THAT(
      folly::toJson(summary["failed_gates"]),
      testing::HasSubstr("gate_read_vs_cpu pre"));
  EXPECT_THAT(
      folly::toJson(summary["failed_gates"]),
      testing::HasSubstr("gate_read_vs_cpu post"));
}

TEST_F(MemoryTrafficStudyTest, stops) {
  const auto reason = [&](const StudyConfig& config) {
    const auto records = runCell(config, false);
    EXPECT_EQ(records.at("summary")[0]["complete"], false);
    return records.at("failure")[0]["reason"].asString();
  };
  {
    auto config = baseConfig();
    config.mode = "replay";
    EXPECT_EQ(reason(config), "Unknown series: replay");
  }
  {
    auto config = baseConfig();
    config.mode = "features";
    config.ids = {"h9"};
    EXPECT_EQ(reason(config), "No id of the study file is to be run");
  }
  {
    auto config = baseConfig();
    config.mode = "features";
    config.study.ids[2].config["kind"] = "join";
    EXPECT_EQ(reason(config), "Unknown kind of query: join");
  }
  {
    auto config = baseConfig();
    config.mode = "features";
    config.study.ids[2].config["y"] = "sort";
    EXPECT_EQ(reason(config), "Unknown role of a stage: sort");
  }
  {
    auto config = baseConfig();
    config.mode = "outcomes";
    config.helperCpus = {};
    EXPECT_EQ(
        reason(config),
        "The helper needs its CPUs: --memory_traffic_helper_cpus");
  }
  {
    auto config = baseConfig();
    config.mode = "pressure_calibration";
    config.helperCpus = {1};
    config.helperPath = "/nonexistent/helper";
    EXPECT_EQ(
        reason(config), "The helper is not at its path: /nonexistent/helper");
  }
  {
    auto config = baseConfig();
    if (!config.helperPath.empty() && !config.helperCpus.empty()) {
      config.mode = "outcomes";
      EXPECT_EQ(
          reason(config),
          "An outcome series needs the frozen reference of the helper: "
          "--memory_traffic_pressure_reference");
      // The helper refuses the CPU of the measured thread.
      config.mode = "pressure_calibration";
      config.helperWorkers = {1};
      config.helperCpus = {currentCpu()};
      EXPECT_THAT(
          reason(config),
          testing::StartsWith(
              "The helper refused to start: The mask the helper was started "
              "with holds a forbidden CPU"));
    }
  }
}

// Runs the series the flags describe.
TEST_F(MemoryTrafficStudyTest, cell) {
  if (FLAGS_memory_traffic_study.empty()) {
    GTEST_SKIP() << "Pass --memory_traffic_study to run.";
  }
  StudyConfig config;
  config.mode = FLAGS_memory_traffic_study;
  if (!FLAGS_memory_traffic_study_file.empty()) {
    const auto text = readText(FLAGS_memory_traffic_study_file);
    ASSERT_TRUE(text.has_value())
        << "Cannot read " << FLAGS_memory_traffic_study_file;
    const auto error = parseStudy(*text, config.study);
    ASSERT_EQ(error, "");
    config.studyDigest = fmt::format(
        "{:016x}{:016x}",
        std::hash<std::string>()(*text),
        mix(std::hash<std::string>()(*text) + text->size()));
  }
  if (config.mode == "check") {
    ASSERT_FALSE(FLAGS_memory_traffic_study_file.empty())
        << "Pass --memory_traffic_study_file.";
    std::cout << "The study file is valid: " << config.study.ids.size()
              << " ids, " << config.study.featureOrder.size()
              << " feature runs, " << config.study.outcomeOrder.size()
              << " triples." << std::endl;
    return;
  }
  ASSERT_TRUE(
      config.mode == "pressure_calibration" ||
      !FLAGS_memory_traffic_study_file.empty())
      << "Pass --memory_traffic_study_file.";
  config.sourceName = FLAGS_memory_traffic_study_source;
  {
    std::vector<std::string> ids;
    folly::split(',', FLAGS_memory_traffic_study_ids, ids, true);
    config.ids.insert(ids.begin(), ids.end());
  }
  config.oneIn = FLAGS_memory_traffic_study_sample_one_in;
  config.numSentinelTriples = FLAGS_memory_traffic_study_sentinel_triples;
  config.sentinelSeed = FLAGS_memory_traffic_study_sentinel_seed;
  config.streamSentinel["rows"] = FLAGS_memory_traffic_study_sentinel_rows;
  config.streamGate = FLAGS_memory_traffic_study_stream_gate;
  ASSERT_TRUE(config.streamGate == "velox" || config.streamGate == "raw")
      << "--memory_traffic_study_stream_gate must be 'velox' or 'raw'.";
  config.helperPath = helperPath();
  ASSERT_TRUE(
      FLAGS_memory_traffic_helper_cpus.empty() ||
      parseCpuList(FLAGS_memory_traffic_helper_cpus, config.helperCpus))
      << "--memory_traffic_helper_cpus must be a list of CPUs.";
  {
    std::vector<std::string> workers;
    folly::split(',', FLAGS_memory_traffic_helper_workers, workers, true);
    config.helperWorkers.clear();
    for (const auto& each : workers) {
      config.helperWorkers.push_back(folly::to<int32_t>(each));
    }
  }
  config.helperWindowMillis = FLAGS_memory_traffic_helper_window_ms;
  config.helperWarmMillis = FLAGS_memory_traffic_helper_warm_ms;
  config.helperBufferKib = FLAGS_memory_traffic_helper_buffer_kib;
  config.referenceOutPath = FLAGS_memory_traffic_pressure_reference_out;
  config.referencePath = FLAGS_memory_traffic_pressure_reference;
  config.cpu = FLAGS_memory_traffic_cpu;
  config.node = FLAGS_memory_traffic_node;
  config.packageId = FLAGS_memory_traffic_package_id;
  config.secondScheduler = FLAGS_memory_traffic_second_scheduler;
  config.layout = FLAGS_memory_traffic_layout;
  config.expectImcs = FLAGS_memory_traffic_expect_imcs;
  config.imcGroups = FLAGS_memory_traffic_imc_groups;
  config.idleMillis = FLAGS_memory_traffic_study_idle_ms;
  config.outputPath = FLAGS_memory_traffic_study_output;
  config.numSampleCostIterations =
      FLAGS_memory_traffic_study_sample_cost_iterations;

  ASSERT_TRUE(config.layout == "single" || config.layout == "group")
      << "--memory_traffic_layout must be 'single' or 'group'.";
  std::shared_ptr<MemoryTrafficSource> source;
  if (config.sourceName == "fake") {
    source = makeSource();
  } else {
    ASSERT_EQ(config.sourceName, "imc")
        << "--memory_traffic_study_source must be 'imc' or 'fake'.";
    LinuxImcTrafficSource::Options options;
    if (config.packageId >= 0) {
      options.packageId = config.packageId;
    }
    options.includeSecondScheduler = config.secondScheduler;
    options.layout = config.layout == "group"
        ? LinuxImcTrafficSource::Layout::kGroupPerPmu
        : LinuxImcTrafficSource::Layout::kSingle;
    source = std::make_shared<LinuxImcTrafficSource>(options);
  }
  StudyCell cell(config, source, pool());
  ASSERT_TRUE(cell.run()) << "The series stopped: " << cell.failure();
}

} // namespace
} // namespace facebook::velox::memtraffic::test
