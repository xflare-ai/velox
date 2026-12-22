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

// Matched runs of one query in a serial task driven by Task::next(), to
// compare what sampling the memory controller counters costs and shows under
// four modes that share everything else:
//
//   A  No listener. The counters are open. The harness samples them before
//      and after the run, outside of the primary clock.
//   B  No listener. The harness takes the same two samples inside of the
//      primary clock.
//   C  SelectiveTrafficListener samples around every operator call.
//   D  SelectiveTrafficListener samples around one call in N of each
//      (pipeline, operator, method), drawn at random.
//
// One process measures one cell: one input size, batch size and expression.
// It runs every mode once per block, in an order that changes from block to
// block, and writes one JSON object per line: what was configured, every
// counter, and for every run its clocks, its counter deltas, an idle window
// before and after it, and what the listener kept per stratum. No run is
// dropped or trimmed, whatever its time.
//
// The cell stops, writes a failure record and fails the test when a result
// cannot be trusted: a counter that is missing, shared or stopped, fewer
// memory controllers than expected, a wrong checksum, a thread or input
// pages in the wrong place, or calls that do not balance.
//
// MemoryTrafficMatchedTest.cell runs the cell the flags describe and is
// skipped without --memory_traffic_matched. The other cases run small cells
// over a fake source.

#include <algorithm>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <random>
#include <set>
#include <sstream>
#include <thread>

#include <folly/String.h>
#include <folly/json.h>
#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/common/time/Timer.h"
#include "velox/exec/OperatorCallListener.h"
#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/experimental/memtraffic/LinuxImcTrafficSource.h"
#include "velox/experimental/memtraffic/SelectiveTrafficListener.h"
#include "velox/experimental/memtraffic/tests/FakeMemoryTrafficSource.h"
#include "velox/experimental/memtraffic/tests/TrafficCell.h"

#ifdef __linux__
#include <sched.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

DECLARE_int32(memory_traffic_package_id);
DECLARE_string(memory_traffic_imc_groups);
DEFINE_bool(
    memory_traffic_matched,
    false,
    "Runs MemoryTrafficMatchedTest.cell, which is skipped otherwise.");
DEFINE_string(
    memory_traffic_matched_source,
    "imc",
    "Counters of the cell: 'imc' for the memory controllers of the host, "
    "'fake' for a source that counts its own samples.");
DEFINE_int64(
    memory_traffic_matched_rows,
    134'217'728,
    "Number of input rows, 8 bytes each. Must be even and a multiple of the "
    "batch size.");
DEFINE_int32(
    memory_traffic_matched_batch_size,
    16'384,
    "Number of rows per input batch.");
DEFINE_string(
    memory_traffic_matched_expression,
    "light",
    "'light': y = x + 1. 'heavy': y = x + 1, then y = (17 * y + 3) % 1000003 "
    "eight times.");
DEFINE_string(
    memory_traffic_matched_modes,
    "ABCD",
    "Modes each block runs. Anything but ABCD is an exploratory design.");
DEFINE_int32(
    memory_traffic_matched_sets,
    3,
    "Number of sets of four blocks. Anything but 3 is an exploratory design.");
DEFINE_uint64(
    memory_traffic_matched_block_seed,
    42,
    "Seed of the order of the blocks within each set.");
DEFINE_uint64(
    memory_traffic_matched_seed,
    0,
    "Seed the selection seed of each run of mode D is derived from. Zero "
    "picks a fresh one, which the header record logs.");
DEFINE_int32(
    memory_traffic_matched_sample_one_in,
    64,
    "Mode D samples one call in this many.");
DEFINE_string(
    memory_traffic_matched_diagnostics,
    "",
    "Comma-separated diagnostic modes to run after the blocks: 'counting' "
    "(the listener that only counts calls), 'methods' (every call of "
    "--memory_traffic_matched_methods) and 'first8' (mode D plus the first "
    "eight calls of each stratum).");
DEFINE_string(
    memory_traffic_matched_methods,
    "getOutput,addInput",
    "Operator methods the 'methods' diagnostic samples.");
DEFINE_int32(
    memory_traffic_matched_diagnostic_runs,
    3,
    "Number of runs of each diagnostic mode.");
DEFINE_int32(
    memory_traffic_matched_warmup_runs,
    1,
    "Number of runs of each mode before the first block.");
DEFINE_int32(
    memory_traffic_cpu,
    -1,
    "CPU the cell pins its thread to and checks before and after every run.");
DEFINE_int32(memory_traffic_node, -1, "NUMA node all input pages must be on.");
DEFINE_bool(
    memory_traffic_second_scheduler,
    false,
    "Also counts the second command scheduler of each memory channel.");
DEFINE_string(
    memory_traffic_layout,
    "single",
    "'single': one file descriptor per event. 'group': one group per memory "
    "controller.");
DEFINE_int32(
    memory_traffic_expect_imcs,
    0,
    "Number of memory controller PMUs that must be counted. Zero does not "
    "check.");
DEFINE_int32(
    memory_traffic_matched_idle_ms,
    200,
    "Length of the idle window before and after every run.");
DEFINE_string(
    memory_traffic_matched_output,
    "",
    "File the records are written to. Standard output if empty.");
DEFINE_string(
    memory_traffic_matched_call_records,
    "",
    "Modes, of C and D, whose runs keep a record of every sampled call and "
    "write them to the output file's name plus '.calls.jsonl'. A cell with "
    "only mode D and 'D' here captures a trace of the sampled calls.");
DEFINE_int64(
    memory_traffic_matched_max_call_records,
    65'536,
    "Number of sampled calls a run keeps a record of. Each takes 88 bytes "
    "and 8 per counter, written during the run.");
DEFINE_int32(
    memory_traffic_matched_sample_cost_iterations,
    20'000,
    "Number of samples timed back to back before the first run.");

namespace facebook::velox::memtraffic::test {
namespace {

using exec::OperatorMethod;
using exec::Task;
using Selection = SelectiveTrafficListener::Selection;
using SelectionKind = SelectiveTrafficListener::SelectionKind;

// What one cell measures.
struct CellConfig : TrafficCellConfig {
  int64_t numRows{65'536};
  int32_t batchSize{1'024};
  // "light" or "heavy".
  std::string expression{"light"};
  std::string modes{"ABCD"};
  int32_t numSets{3};
  uint64_t blockSeed{42};
  // Zero picks a fresh one.
  uint64_t seed{0};
  uint32_t oneIn{64};
  std::vector<std::string> diagnostics;
  std::string methods{"getOutput,addInput"};
  int32_t numDiagnosticRuns{3};
  int32_t numWarmupRuns{1};
  // Modes, of C and D, whose runs keep call records.
  std::string callRecordModes;
  int64_t maxCallRecords{65'536};
};

// The order of the modes in each block: the four rows of a Latin square, in
// which every mode takes every position once, in a new random order for
// each set of four blocks. Modes not in 'modes' are left out.
std::vector<std::string>
blockOrders(int32_t numSets, uint64_t seed, const std::string& modes) {
  static const char* const kOrders[] = {"ABDC", "BCAD", "CDBA", "DACB"};
  std::vector<std::string> result;
  uint64_t state{seed};
  for (auto set = 0; set < numSets; ++set) {
    int32_t indices[] = {0, 1, 2, 3};
    for (auto i = 3; i > 0; --i) {
      state += 0x9e3779b97f4a7c15ULL;
      std::swap(indices[i], indices[mix(state) % (i + 1)]);
    }
    for (const auto index : indices) {
      std::string order;
      for (const char mode : std::string(kOrders[index])) {
        if (modes.find(mode) != std::string::npos) {
          order += mode;
        }
      }
      result.push_back(order);
    }
  }
  return result;
}

// Runs one cell. See the comment at the top of the file.
class MatchedCell : public TrafficCell {
 public:
  MatchedCell(
      const CellConfig& config,
      std::shared_ptr<MemoryTrafficSource> source,
      memory::MemoryPool* pool)
      : TrafficCell(config, std::move(source)), config_{config}, pool_{pool} {}

  ~MatchedCell() {
    // The plan holds the input, which must go before the pool.
    plan_.reset();
    batches_.clear();
  }

  // Runs the cell and writes its records. Returns false if it stopped, with
  // the cause in failure().
  bool run() {
    if (!openOutput()) {
      failure_ = "Cannot write the output file: " + config_.outputPath;
      return false;
    }
    try {
      setUp();
      runAll();
    } catch (const CellStop& stop) {
      failure_ = stop.what();
    } catch (const std::exception& e) {
      failure_ = fmt::format("Unexpected error: {}", e.what());
    }
    if (callsFile_.is_open()) {
      // Written once, after the last run: a write between runs leaves pages
      // for the kernel to write back during later runs.
      for (const auto& line : callLines_) {
        callsFile_ << line << '\n';
      }
      callsFile_.flush();
      if (!callsFile_ && failure_.empty()) {
        failure_ = "Cannot write the file of call records: " + callsPath_;
      }
    }
    if (!failure_.empty()) {
      folly::dynamic record = folly::dynamic::object;
      record["record"] = "failure";
      record["reason"] = failure_;
      record["num_runs_written"] = numRuns_;
      write(record);
    }
    writeSummary();
    return failure_.empty();
  }

  const std::string& failure() const {
    return failure_;
  }

 private:
  enum class ModeKind {
    // No listener, samples outside of the primary clock.
    kDetachedOutside,
    // No listener, samples inside of the primary clock.
    kDetachedInside,
    // SelectiveTrafficListener.
    kSelective,
    // CountingOperatorCallListener, samples as kDetachedInside.
    kCounting,
  };

  struct RunSpec {
    // "warmup", "primary" or "diagnostic".
    std::string phase;
    // Negative outside of the blocks.
    int32_t block{-1};
    int32_t position{-1};
    std::string order;
    // "A", "B", "C", "D", "counting", "methods" or "first8".
    std::string mode;
    ModeKind kind{ModeKind::kDetachedOutside};
    Selection selection;
    // The run whose seed this one took, if any.
    std::string seedFrom;
  };

  static uint32_t methodMask(const std::string& methods) {
    std::vector<std::string> names;
    folly::split(',', methods, names, true);
    uint32_t mask{0};
    for (const auto& name : names) {
      bool found{false};
      for (auto method = 0; method < exec::kNumOperatorMethods; ++method) {
        if (name ==
            exec::operatorMethodName(static_cast<OperatorMethod>(method))) {
          mask |= 1u << method;
          found = true;
        }
      }
      if (!found) {
        stop("Unknown operator method: " + name);
      }
    }
    return mask;
  }

  // Validates the configuration, places the thread, makes the input and the
  // plan, describes the counters and times the source. Takes no sample that
  // a run uses.
  void setUp() {
    if (config_.numRows <= 0 || config_.batchSize <= 0 ||
        config_.numRows % 2 != 0 || config_.numRows % config_.batchSize != 0) {
      stop(
          fmt::format(
              "The number of rows must be positive, even and a multiple of "
              "the batch size: {} rows, batches of {}",
              config_.numRows,
              config_.batchSize));
    }
    if (config_.expression != "light" && config_.expression != "heavy") {
      stop("The expression must be 'light' or 'heavy': " + config_.expression);
    }
    if (config_.modes.empty() ||
        config_.modes.find_first_not_of("ABCD") != std::string::npos) {
      stop("The modes must be some of A, B, C and D: " + config_.modes);
    }
    if (config_.callRecordModes.find_first_not_of("CD") != std::string::npos) {
      stop(
          "Call records can be kept in modes C and D only: " +
          config_.callRecordModes);
    }
    if (!config_.callRecordModes.empty()) {
      if (config_.outputPath.empty() || config_.maxCallRecords <= 0) {
        stop(
            "Call records need an output file and a positive number of "
            "records");
      }
      callsPath_ = config_.outputPath + ".calls.jsonl";
      callsFile_.open(callsPath_, std::ios::trunc);
      if (!callsFile_) {
        stop("Cannot write the file of call records: " + callsPath_);
      }
    }
    if (config_.numSets <= 0 || config_.oneIn == 0 || config_.idleMillis < 0 ||
        config_.numWarmupRuns < 0 || config_.numDiagnosticRuns < 0 ||
        config_.numSampleCostIterations <= 0) {
      stop("A count or length of the configuration is out of range");
    }
    for (const auto& diagnostic : config_.diagnostics) {
      if (diagnostic != "counting" && diagnostic != "methods" &&
          diagnostic != "first8") {
        stop("Unknown diagnostic mode: " + diagnostic);
      }
    }
    methodMask_ = methodMask(config_.methods);
    const bool live = config_.sourceName == "imc";
    if (live &&
        (config_.cpu < 0 || config_.node < 0 || config_.packageId < 0)) {
      stop(
          "A cell over the counters of the host must name its CPU, NUMA node "
          "and package: --memory_traffic_cpu, --memory_traffic_node, "
          "--memory_traffic_package_id");
    }
    seed_ = config_.seed;
    if (seed_ == 0) {
      std::random_device device;
      seed_ = (static_cast<uint64_t>(device()) << 32) ^ device() ^ nowNanos();
      if (seed_ == 0) {
        seed_ = 1;
      }
    }
    orders_ = blockOrders(config_.numSets, config_.blockSeed, config_.modes);

    // The counters, which were opened before the cell was made, and the
    // placement, before any input page is touched.
    describeCounters();
    place();
    // The groups are those given. Which controllers serve the node is
    // measured, before the input exists, only to compare with them.
    parseImcGroups();
    const auto imcMap =
        config_.imcGroups.empty() ? folly::dynamic(nullptr) : measureImcMap();

    makeInput();

    folly::dynamic header = folly::dynamic::object;
    header["record"] = "header";
    header["schema"] = 2;
    header["call_record_modes"] = config_.callRecordModes;
    header["max_call_records"] = config_.maxCallRecords;
    header["imc_groups"] = config_.imcGroups.empty()
        ? folly::dynamic(nullptr)
        : folly::dynamic(config_.imcGroups);
    header["imc_map"] = imcMap;
    header["calls_file"] =
        callsPath_.empty() ? folly::dynamic(nullptr) : callsPath_;
    header["call_record_note"] =
        "One line per sampled call of the listed modes. enter_begin_ns to "
        "enter_end_ns is the sample on entry, exit_begin_ns to exit_end_ns "
        "the sample on exit, the operator runs in between. output_produced "
        "says whether a getOutput returned a batch, from the call the driver "
        "made next; it is null for other methods and does not say how much "
        "work a call did. A record does not name its driver: a run whose "
        "sampled calls overlap in time (overlapped_calls) stops the cell. "
        "The file is written when the cell is done.";
    header["rows"] = config_.numRows;
    header["batch_size"] = config_.batchSize;
    header["expression"] = config_.expression;
    header["expected_checksum"] = expectedSum_;
    header["modes"] = config_.modes;
    header["sets"] = config_.numSets;
    header["design"] = designLabel();
    header["block_seed"] = folly::to<std::string>(config_.blockSeed);
    header["seed"] = folly::to<std::string>(seed_);
    header["block_orders"] =
        folly::dynamic::array(orders_.begin(), orders_.end());
    header["sample_one_in"] = config_.oneIn;
    header["diagnostics"] = folly::dynamic::array(
        config_.diagnostics.begin(), config_.diagnostics.end());
    header["diagnostic_methods"] = config_.methods;
    header["diagnostic_runs"] = config_.numDiagnosticRuns;
    header["warmup_runs"] = config_.numWarmupRuns;
    addPlacement(header);
    header["input_pages"] = inputPages_;
    header["input_batches"] = batches_.size();
    header["snapshot_log"] = false;
    header["time_metric"] =
        "selected_inclusive_time_over_inner_wall_time is the time from the "
        "end of the sample on entry to the end of the sample on exit, summed "
        "over the selected calls with a valid sample and not weighted, "
        "divided by inner_wall_ns. It includes the samples on exit. It does "
        "not show what share of the work or of the rows the samples cover.";
    header["rows_note"] =
        "Rows are reported once per operator, in the operators of a run "
        "record. They belong to the operator, not to one of its methods, and "
        "must not be added over strata.";
    {
      folly::dynamic costs = folly::dynamic::object;
      costs["A"] =
          "No listener, so nothing per call. Two boundary samples taken by "
          "the harness outside of the primary clock.";
      costs["B"] =
          "No listener, so nothing per call. Two boundary samples taken by "
          "the harness inside of the primary clock.";
      costs["C"] =
          "Per call: the listener hook, its bookkeeping and two samples. Two "
          "boundary samples inside of the primary clock.";
      costs["D"] =
          "Per call: the listener hook, its bookkeeping and one draw. Per "
          "selected call: two samples. Two boundary samples inside of the "
          "primary clock.";
      costs["counting"] =
          "Diagnostic. Per call: the hook of CountingOperatorCallListener "
          "and one counter, no sample. Boundary samples as B. Differs from B "
          "by the hook alone.";
      costs["methods"] =
          "Diagnostic. As C for the calls of the listed methods; the hook "
          "and bookkeeping alone for the others.";
      costs["first8"] =
          "Diagnostic. As D with the seed of the named D run, and also the "
          "first eight calls of each stratum, each with weight one. The "
          "calls after them are drawn by their own ordinal, so they are the "
          "calls that D run selected past its first eight.";
      header["mode_costs"] = costs;
    }
    write(header);
    writeCounters();

    // Stops that need the records above to be understood.
    checkCounters();
    measureSampleCost();
  }

  std::string designLabel() const {
    return config_.modes == "ABCD" && config_.numSets == 3 &&
            config_.sourceName == "imc"
        ? "primary"
        : "exploratory";
  }

  // Makes x = 0 .. numRows - 1 in batches, on this thread, so that its pages
  // are first touched where the thread is pinned, then the plan and the sum
  // the query must return.
  void makeInput() {
    const auto rowType = ROW("x", BIGINT());
    std::vector<void*> pages;
    const auto pageSize = static_cast<uintptr_t>(sysconf(_SC_PAGESIZE));
    for (int64_t start = 0; start < config_.numRows;
         start += config_.batchSize) {
      auto values = BaseVector::create<FlatVector<int64_t>>(
          BIGINT(), config_.batchSize, pool_);
      auto* raw = values->mutableRawValues();
      for (auto row = 0; row < config_.batchSize; ++row) {
        raw[row] = start + row;
      }
      const auto first = reinterpret_cast<uintptr_t>(raw) & ~(pageSize - 1);
      const auto end = reinterpret_cast<uintptr_t>(raw + config_.batchSize);
      checkedPages_.push_back(reinterpret_cast<void*>(first));
      for (auto page = first; page < end; page += pageSize) {
        pages.push_back(reinterpret_cast<void*>(page));
      }
      batches_.push_back(
          std::make_shared<RowVector>(
              pool_,
              rowType,
              nullptr,
              config_.batchSize,
              std::vector<VectorPtr>{values}));
    }
    inputPages_ = pages.size();
    if (config_.node >= 0 && !config_.skipPageCheck) {
      const auto nodes = pageNodes(pages);
      checkPageNodes(nodes, pages.size(), "at start");
    }

    std::string project{"x + 1"};
    if (config_.expression == "heavy") {
      for (auto i = 0; i < 8; ++i) {
        project = fmt::format("(17 * ({}) + 3) % 1000003", project);
      }
    }
    plan_ = exec::test::PlanBuilder()
                .values(batches_)
                .filter("x % 2 = 0")
                .project({project + " AS y"})
                .singleAggregation({}, {"sum(y)"})
                .planNode();

    // The same sum without Velox.
    int64_t sum{0};
    const bool heavy = config_.expression == "heavy";
    for (int64_t x = 0; x < config_.numRows; x += 2) {
      int64_t y = x + 1;
      if (heavy) {
        for (auto i = 0; i < 8; ++i) {
          y = (17 * y + 3) % 1'000'003;
        }
      }
      sum += y;
    }
    if (!heavy && sum != (config_.numRows / 2) * (config_.numRows / 2)) {
      stop("The expected sum of the light expression is wrong");
    }
    expectedSum_ = sum;
  }

  // The selection seed of mode D in 'block'. Negative blocks are warm-ups.
  uint64_t runSeed(int32_t block) const {
    return mix(
        seed_ + 0x9e3779b97f4a7c15ULL * static_cast<uint64_t>(block + 1'000));
  }

  RunSpec specFor(char mode, int32_t block) const {
    RunSpec spec;
    spec.mode = std::string(1, mode);
    switch (mode) {
      case 'A':
        spec.kind = ModeKind::kDetachedOutside;
        break;
      case 'B':
        spec.kind = ModeKind::kDetachedInside;
        break;
      case 'C':
        spec.kind = ModeKind::kSelective;
        spec.selection.kind = SelectionKind::kAll;
        break;
      case 'D':
        spec.kind = ModeKind::kSelective;
        spec.selection.kind = SelectionKind::kRandom;
        spec.selection.seed = runSeed(block);
        spec.selection.oneIn = config_.oneIn;
        // Never anything but the plain draw.
        spec.selection.certainFirst = 0;
        break;
      default:
        VELOX_UNREACHABLE();
    }
    return spec;
  }

  void runAll() {
    for (auto i = 0; i < config_.numWarmupRuns; ++i) {
      for (const char mode : config_.modes) {
        auto spec = specFor(mode, -1 - i);
        spec.phase = "warmup";
        runOne(spec);
      }
    }
    for (size_t block = 0; block < orders_.size(); ++block) {
      const auto& order = orders_[block];
      for (size_t position = 0; position < order.size(); ++position) {
        auto spec = specFor(order[position], block);
        spec.phase = "primary";
        spec.block = block;
        spec.position = position;
        spec.order = order;
        runOne(spec);
      }
    }
    const bool hasD = config_.modes.find('D') != std::string::npos;
    for (const auto& diagnostic : config_.diagnostics) {
      for (auto i = 0; i < config_.numDiagnosticRuns; ++i) {
        RunSpec spec;
        spec.phase = "diagnostic";
        spec.mode = diagnostic;
        spec.position = i;
        if (diagnostic == "counting") {
          spec.kind = ModeKind::kCounting;
        } else if (diagnostic == "methods") {
          spec.kind = ModeKind::kSelective;
          spec.selection.kind = SelectionKind::kMethods;
          spec.selection.methodMask = methodMask_;
        } else {
          const int32_t block = i % orders_.size();
          spec.kind = ModeKind::kSelective;
          spec.selection.kind = SelectionKind::kRandom;
          spec.selection.seed = runSeed(block);
          spec.selection.oneIn = config_.oneIn;
          spec.selection.certainFirst = 8;
          if (hasD) {
            spec.seedFrom = fmt::format("primary block {} mode D", block);
          }
        }
        runOne(spec);
      }
    }
    completed_ = true;
  }

  void idleWindow(const RunSpec& spec, int32_t runIndex, const char* when) {
    folly::dynamic labels = folly::dynamic::object;
    labels["run_index"] = runIndex;
    labels["phase"] = spec.phase;
    labels["block"] = spec.block;
    labels["position"] = spec.position;
    labels["mode"] = spec.mode;
    TrafficCell::idleWindow(labels, when);
  }

  static folly::dynamic policy(const RunSpec& spec) {
    folly::dynamic result = folly::dynamic::object;
    result["listener"] = "none";
    result["selection"] = "none";
    result["one_in"] = nullptr;
    result["certain_first"] = nullptr;
    result["method_mask"] = nullptr;
    result["seed"] = nullptr;
    if (spec.kind == ModeKind::kCounting) {
      result["listener"] = "CountingOperatorCallListener";
    } else if (spec.kind == ModeKind::kSelective) {
      result["listener"] = "SelectiveTrafficListener";
      switch (spec.selection.kind) {
        case SelectionKind::kNone:
          break;
        case SelectionKind::kAll:
          result["selection"] = "all";
          result["one_in"] = 1;
          break;
        case SelectionKind::kMethods:
          result["selection"] = "methods";
          result["method_mask"] = spec.selection.methodMask;
          break;
        case SelectionKind::kRandom:
          result["selection"] = "random";
          result["one_in"] = spec.selection.oneIn;
          result["certain_first"] = spec.selection.certainFirst;
          result["seed"] = folly::to<std::string>(spec.selection.seed);
          break;
      }
    }
    return result;
  }

  static folly::dynamic sums(const SelectiveTrafficListener::Sums& sums) {
    folly::dynamic result = folly::dynamic::object;
    result["eligible"] = number(sums.numEligible);
    result["selected"] = number(sums.numSelected);
    result["valid"] = number(sums.numSamples);
    result["read_bytes"] = number(sums.readBytes);
    result["write_bytes"] = number(sums.writeBytes);
    result["nanos"] = number(sums.nanos);
    result["enter_sampling_nanos"] = number(sums.enterSamplingNanos);
    result["exit_sampling_nanos"] = number(sums.exitSamplingNanos);
    result["counts"] = numbers(sums.counts);
    return result;
  }

  void runOne(const RunSpec& spec) {
    const auto runIndex = numRuns_;
    idleWindow(spec, runIndex, "before");

    auto task = Task::create(
        fmt::format("memory-traffic-matched-{}", runIndex),
        core::PlanFragment{plan_},
        0,
        core::QueryCtx::create(),
        Task::ExecutionMode::kSerial,
        exec::Consumer{});
    std::shared_ptr<SelectiveTrafficListener> listener;
    std::shared_ptr<exec::CountingOperatorCallListener> counting;
    if (spec.kind == ModeKind::kSelective) {
      SelectiveTrafficListener::Options options;
      options.selection = spec.selection;
      if (spec.mode.size() == 1 &&
          config_.callRecordModes.find(spec.mode) != std::string::npos) {
        options.maxCallRecords = config_.maxCallRecords;
      }
      listener = std::make_shared<SelectiveTrafficListener>(source_, options);
      std::string reason;
      if (!SelectiveTrafficListener::attach(listener, *task, reason)) {
        stop("Cannot attach the listener: " + reason);
      }
    } else if (spec.kind == ModeKind::kCounting) {
      counting = std::make_shared<exec::CountingOperatorCallListener>();
      task->setOperatorCallListener(counting);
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

    // The primary clock runs from 'primaryStart' to 'primaryEnd' and the
    // inner clock, which is the same in every mode, from 'innerStart' to
    // 'innerEnd'.
    uint64_t primaryStart;
    uint64_t primaryEnd;
    uint64_t innerStart;
    uint64_t innerEnd;
    uint64_t cpuStart;
    uint64_t cpuEnd;
    switch (spec.kind) {
      case ModeKind::kDetachedOutside:
        take(start);
        primaryStart = nowNanos();
        cpuStart = threadCpuNanos();
        innerStart = nowNanos();
        drain();
        innerEnd = nowNanos();
        cpuEnd = threadCpuNanos();
        primaryEnd = nowNanos();
        take(finish);
        break;
      case ModeKind::kDetachedInside:
      case ModeKind::kCounting:
        primaryStart = nowNanos();
        cpuStart = threadCpuNanos();
        take(start);
        innerStart = nowNanos();
        drain();
        innerEnd = nowNanos();
        take(finish);
        cpuEnd = threadCpuNanos();
        primaryEnd = nowNanos();
        break;
      case ModeKind::kSelective:
        primaryStart = nowNanos();
        cpuStart = threadCpuNanos();
        listener->startRun();
        if (imc_ != nullptr) {
          start.enabledNanos = imc_->readEnabledNanos();
        }
        innerStart = nowNanos();
        drain();
        innerEnd = nowNanos();
        listener->finishRun();
        if (imc_ != nullptr) {
          finish.enabledNanos = imc_->readEnabledNanos();
        }
        cpuEnd = threadCpuNanos();
        primaryEnd = nowNanos();
        start.sample = listener->runStart();
        start.counts = listener->runStartCounts();
        finish.sample = listener->runFinish();
        finish.counts = listener->runFinishCounts();
        break;
    }

    const auto activityAfter = readActivity();
    const auto placementAfter = checkPlacement("after a run");

    // Everything below is outside of every clock.
    auto record = window(start, finish, "a run");
    record["record"] = "run";
    record["group_bytes"] = groupBytes(record["counts"]);
    record["run_index"] = runIndex;
    record["phase"] = spec.phase;
    record["block"] = spec.block;
    record["position"] = spec.position;
    record["order"] = spec.order;
    record["mode"] = spec.mode;
    record["design"] = designLabel();
    record["policy"] = policy(spec);
    record["seed_from"] =
        spec.seedFrom.empty() ? folly::dynamic(nullptr) : spec.seedFrom;
    record["rows"] = config_.numRows;
    record["batch_size"] = config_.batchSize;
    record["expression"] = config_.expression;
    record["checksum"] = sum;
    record["expected_checksum"] = expectedSum_;
    record["result_rows"] = numResultRows;
    record["primary_wall_ns"] = number(primaryEnd - primaryStart);
    record["inner_wall_ns"] = number(innerEnd - innerStart);
    record["thread_cpu_ns"] = number(cpuEnd - cpuStart);
    record["primary_start_ns"] = number(primaryStart);
    record["primary_end_ns"] = number(primaryEnd);
    record["inner_start_ns"] = number(innerStart);
    record["inner_end_ns"] = number(innerEnd);
    record["boundary_samples_in_primary_clock"] =
        spec.kind != ModeKind::kDetachedOutside;
    record["placement_before"] = placementBefore;
    record["placement_after"] = placementAfter;
    record["cpu_activity"] = activityDelta(activityBefore, activityAfter);
    record["tight_loop_sampling_ns_median"] = number(tightLoopMedianNanos_);

    std::string stopReason;
    if (sum != expectedSum_ || numResultRows != 1) {
      stopReason = fmt::format(
          "Checksum mismatch: {} in {} rows, expected {} in one",
          sum,
          numResultRows,
          expectedSum_);
    } else if (!task->isFinished() || task->numTotalDrivers() != 1) {
      stopReason = "The task did not finish with one driver";
    }

    const auto stats = task->taskStats();
    folly::dynamic operators = folly::dynamic::array;
    std::map<std::pair<int32_t, int32_t>, std::string> operatorTypes;
    // The last operator of each pipeline.
    std::map<int32_t, int32_t> lastOperators;
    for (size_t pipeline = 0; pipeline < stats.pipelineStats.size();
         ++pipeline) {
      for (const auto& operatorStats :
           stats.pipelineStats[pipeline].operatorStats) {
        folly::dynamic entry = folly::dynamic::object;
        entry["pipeline"] = pipeline;
        entry["operator"] = operatorStats.operatorId;
        entry["operator_type"] = operatorStats.operatorType;
        entry["plan_node"] = operatorStats.planNodeId;
        entry["input_rows"] = number(operatorStats.inputPositions);
        entry["output_rows"] = number(operatorStats.outputPositions);
        entry["output_batches"] = number(operatorStats.outputVectors);
        // Velox's own timers, which run in every mode and include the
        // listener's callbacks.
        entry["get_output_wall_ns"] =
            number(operatorStats.getOutputTiming.wallNanos);
        entry["add_input_wall_ns"] =
            number(operatorStats.addInputTiming.wallNanos);
        entry["finish_wall_ns"] = number(operatorStats.finishTiming.wallNanos);
        entry["is_blocked_wall_ns"] =
            number(operatorStats.isBlockedTiming.wallNanos);
        entry["get_output_cpu_ns"] =
            number(operatorStats.getOutputTiming.cpuNanos);
        entry["add_input_cpu_ns"] =
            number(operatorStats.addInputTiming.cpuNanos);
        lastOperators[pipeline] = std::max<int32_t>(
            lastOperators[pipeline], operatorStats.operatorId);
        operators.push_back(entry);
        operatorTypes[{pipeline, operatorStats.operatorId}] =
            operatorStats.operatorType;
      }
    }
    record["operators"] = operators;

    std::vector<folly::dynamic> strata;
    uint64_t numSnapshots{2};
    if (counting != nullptr) {
      const auto totals = counting->totals();
      record["calls"] = number(totals.numEnters);
      if (totals.numEnters != totals.numExits && stopReason.empty()) {
        stopReason = fmt::format(
            "Unbalanced calls: {} entered and {} exited",
            totals.numEnters,
            totals.numExits);
      }
      for (const auto& [key, type] : operatorTypes) {
        for (auto method = 0; method < exec::kNumOperatorMethods; ++method) {
          const auto numEnters = counting
                                     ->counts(
                                         key.first,
                                         key.second,
                                         static_cast<OperatorMethod>(method))
                                     .numEnters;
          if (numEnters > 0) {
            eligible_[{key.first, key.second, method}].insert(numEnters);
          }
        }
      }
    }
    if (listener != nullptr) {
      numSnapshots = listener->numSnapshots();
      const auto check = listener->check();
      if (!check.valid && stopReason.empty()) {
        stopReason = "The listener's run is not valid: " + check.invalidReason;
      }
      record["listener_valid"] = check.valid;
      record["listener_invalid_reason"] = check.invalidReason;
      const uint32_t weight = spec.selection.kind == SelectionKind::kRandom
          ? spec.selection.oneIn
          : 1;
      uint64_t numCalls{0};
      uint64_t numSelected{0};
      uint64_t numValid{0};
      uint64_t numUnsampledStrata{0};
      uint64_t numIncompleteStrata{0};
      uint64_t estimatedReadBytes{0};
      uint64_t estimatedWriteBytes{0};
      uint64_t estimatedNanos{0};
      uint64_t selectedReadBytes{0};
      uint64_t selectedWriteBytes{0};
      uint64_t selectedNanos{0};
      uint64_t enterSamplingNanos{0};
      uint64_t exitSamplingNanos{0};
      for (const auto& stratum : listener->strata()) {
        folly::dynamic entry = folly::dynamic::object;
        entry["record"] = "stratum";
        entry["run_index"] = runIndex;
        entry["phase"] = spec.phase;
        entry["block"] = spec.block;
        entry["position"] = spec.position;
        entry["mode"] = spec.mode;
        entry["pipeline"] = stratum.pipelineId;
        entry["operator"] = stratum.operatorId;
        const auto type =
            operatorTypes.find({stratum.pipelineId, stratum.operatorId});
        entry["operator_type"] =
            type == operatorTypes.end() ? "" : type->second;
        entry["method"] = exec::operatorMethodName(stratum.method);
        entry["eligible"] = number(stratum.numEnters);
        entry["exits"] = number(stratum.numExits);
        entry["throws"] = number(stratum.numThrows);
        entry["selected"] = number(stratum.numSelected);
        entry["valid"] = number(stratum.numValid());
        entry["invalid"] = number(stratum.numInvalid());
        entry["unselected"] = number(stratum.numUnselected);
        // Calls the policy leaves out without a draw: probability zero.
        entry["excluded"] = number(
            stratum.numExits - stratum.certain.numEligible -
            stratum.drawn.numEligible);
        entry["dropped"] = number(stratum.numDropped);
        entry["outside_run"] = number(stratum.numOutsideRun);
        entry["failed_reads"] = number(stratum.numFailedReads);
        entry["backward_counters"] = number(stratum.numBackwardCounters);
        entry["invalid_times"] = number(stratum.numInvalidTimes);
        entry["overlapped"] = number(stratum.numOverlapped);
        entry["inclusion_probability"] = stratum.inclusionProbability;
        entry["tail_weight"] = weight;
        entry["unsampled"] = stratum.unsampled();
        entry["estimate_incomplete"] = !stratum.complete();
        entry["certain"] = sums(stratum.certain);
        entry["tail"] = sums(stratum.drawn);
        if (stratum.unsampled()) {
          // Nothing was selected, so there is nothing to estimate from.
          entry["estimated_read_bytes"] = nullptr;
          entry["estimated_write_bytes"] = nullptr;
          entry["estimated_nanos"] = nullptr;
        } else {
          entry["estimated_read_bytes"] =
              number(stratum.estimatedReadBytes(weight));
          entry["estimated_write_bytes"] =
              number(stratum.estimatedWriteBytes(weight));
          entry["estimated_nanos"] = number(stratum.estimatedNanos(weight));
        }
        entry["first_selected_ordinals"] =
            numbers(stratum.firstSelectedOrdinals);
        entry["selected_digest"] =
            fmt::format("{:016x}", stratum.selectedDigest);
        strata.push_back(entry);

        numCalls += stratum.numEnters;
        numSelected += stratum.numSelected;
        numValid += stratum.numValid();
        numUnsampledStrata += stratum.unsampled();
        numIncompleteStrata += !stratum.complete();
        estimatedReadBytes += stratum.estimatedReadBytes(weight);
        estimatedWriteBytes += stratum.estimatedWriteBytes(weight);
        estimatedNanos += stratum.estimatedNanos(weight);
        selectedReadBytes +=
            stratum.certain.readBytes + stratum.drawn.readBytes;
        selectedWriteBytes +=
            stratum.certain.writeBytes + stratum.drawn.writeBytes;
        selectedNanos += stratum.certain.nanos + stratum.drawn.nanos;
        enterSamplingNanos += stratum.certain.enterSamplingNanos +
            stratum.drawn.enterSamplingNanos;
        exitSamplingNanos +=
            stratum.certain.exitSamplingNanos + stratum.drawn.exitSamplingNanos;
        eligible_[{stratum.pipelineId,
                   stratum.operatorId,
                   static_cast<int32_t>(stratum.method)}]
            .insert(stratum.numEnters);
      }
      record["calls"] = number(numCalls);
      record["selected_calls"] = number(numSelected);
      record["valid_samples"] = number(numValid);
      record["invalid_samples"] = number(numSelected - numValid);
      record["strata"] = strata.size();
      record["unsampled_strata"] = number(numUnsampledStrata);
      record["incomplete_strata"] = number(numIncompleteStrata);
      // A selected call without a valid sample is missing from the sums
      // below. They are not scaled up for it.
      record["estimate_incomplete"] = numIncompleteStrata > 0;
      record["estimated_read_bytes"] = number(estimatedReadBytes);
      record["estimated_write_bytes"] = number(estimatedWriteBytes);
      record["estimated_nanos"] = number(estimatedNanos);
      record["selected_read_bytes"] = number(selectedReadBytes);
      record["selected_write_bytes"] = number(selectedWriteBytes);
      record["selected_inclusive_nanos"] = number(selectedNanos);
      record["selected_inclusive_time_over_inner_wall_time"] =
          static_cast<double>(selectedNanos) / (innerEnd - innerStart);
      record["enter_sampling_nanos"] = number(enterSamplingNanos);
      record["exit_sampling_nanos"] = number(exitSamplingNanos);
      record["in_situ_sampling_ns_mean"] = numValid == 0
          ? folly::dynamic(nullptr)
          : folly::dynamic(
                static_cast<double>(enterSamplingNanos + exitSamplingNanos) /
                (2 * numValid));
      const auto enterHistogram = listener->enterSamplingHistogram();
      const auto exitHistogram = listener->exitSamplingHistogram();
      record["enter_sampling_ns_histogram"] = numbers(trimmed(enterHistogram));
      record["exit_sampling_ns_histogram"] = numbers(trimmed(exitHistogram));
      record["enter_sampling_ns_median"] = quantileBounds(enterHistogram, 0.5);
      record["enter_sampling_ns_p99"] = quantileBounds(enterHistogram, 0.99);
      record["exit_sampling_ns_median"] = quantileBounds(exitHistogram, 0.5);
      record["exit_sampling_ns_p99"] = quantileBounds(exitHistogram, 0.99);

      if (listener->selection().kind != SelectionKind::kNone &&
          callsFile_.is_open() && spec.mode.size() == 1 &&
          config_.callRecordModes.find(spec.mode) != std::string::npos) {
        const auto mismatch =
            writeCallRecords(*listener, spec, runIndex, lastOperators);
        record["call_records"] = number(listener->numCallRecords());
        record["records_dropped"] = number(listener->numCallRecordsDropped());
        record["call_records_digest"] =
            fmt::format("{:016x}", listener->callRecordsDigest());
        record["overlapped_calls"] = number(numOverlappedCalls_);
        record["record_pages_node"] = config_.skipPageCheck || config_.node < 0
            ? folly::dynamic(nullptr)
            : folly::dynamic(config_.node);
        record["call_records_match_strata"] = mismatch.empty();
        if (!mismatch.empty() && stopReason.empty()) {
          stopReason = mismatch;
        }
      }
    }
    record["snapshots"] = number(numSnapshots);

    // A failed read of the host's counters means a missing, shared or
    // stopped event. The run is written with its flags, then the cell
    // stops.
    if (imc_ != nullptr && imc_->numFailedSamples() > 0 && stopReason.empty()) {
      stopReason = fmt::format(
          "{} samples of the counters failed, the last with {}",
          imc_->numFailedSamples(),
          readFailure());
    }
    record["valid"] = stopReason.empty();
    record["stop_reason"] = stopReason;
    write(record);
    for (const auto& entry : strata) {
      write(entry);
    }
    ++numRuns_;
    if (spec.phase != "warmup") {
      ++numRunsByMode_[spec.mode];
    }
    if (!stopReason.empty()) {
      stop(stopReason);
    }
    // Frees the task before the idle window.
    listener.reset();
    counting.reset();
    task.reset();
    idleWindow(spec, runIndex, "after");
  }

  // Writes the call records of a run to the file of call records. Returns
  // an empty string, or what is wrong if the valid records of a stratum do
  // not add up to its sums although none was dropped.
  std::string writeCallRecords(
      const SelectiveTrafficListener& listener,
      const RunSpec& spec,
      int32_t runIndex,
      const std::map<int32_t, int32_t>& lastOperators) {
    struct Total {
      uint64_t numValid{0};
      uint64_t readBytes{0};
      uint64_t writeBytes{0};
      uint64_t nanos{0};
    };
    std::map<std::tuple<int32_t, int32_t, int32_t>, Total> totals;
    folly::json::serialization_opts options;
    options.sort_keys = true;
    const auto numRecords = listener.numCallRecords();
    // A record does not name its driver. With one driver no sampled call
    // starts before the one before it ended.
    uint64_t numOverlapped{0};
    uint64_t previousExitEnd{0};
    for (uint64_t i = 0; i < numRecords; ++i) {
      const auto& call = listener.callRecord(i);
      folly::dynamic entry = folly::dynamic::object;
      entry["record"] = "call";
      entry["run_index"] = runIndex;
      entry["phase"] = spec.phase;
      entry["block"] = spec.block;
      entry["mode"] = spec.mode;
      entry["index"] = number(i);
      entry["pipeline"] = call.pipelineId;
      entry["operator"] = call.operatorId;
      entry["method"] = exec::operatorMethodName(call.method);
      entry["ordinal"] = number(call.ordinal);
      entry["selected_ordinal"] = number(call.selectedOrdinal);
      entry["certain"] = call.certain;
      entry["outcome"] =
          SelectiveTrafficListener::callOutcomeName(call.outcome);
      entry["enter_begin_ns"] = number(call.enterBeginNanos);
      entry["enter_end_ns"] = number(call.enterEndNanos);
      entry["exit_begin_ns"] = number(call.exitBeginNanos);
      entry["exit_end_ns"] = number(call.exitEndNanos);
      entry["read_bytes"] = number(call.readBytes);
      entry["write_bytes"] = number(call.writeBytes);
      folly::dynamic counts = folly::dynamic::array;
      if (const auto* raw = listener.callRecordCounts(i)) {
        for (auto j = 0; j < numCounters_; ++j) {
          counts.push_back(number(raw[j]));
        }
      }
      entry["counts"] = counts;
      if (call.hasNext) {
        entry["next_pipeline"] = call.nextPipelineId;
        entry["next_operator"] = call.nextOperatorId;
        entry["next_method"] = exec::operatorMethodName(call.nextMethod);
      } else {
        entry["next_pipeline"] = nullptr;
        entry["next_operator"] = nullptr;
        entry["next_method"] = nullptr;
      }
      if (call.method == OperatorMethod::kGetOutput) {
        const auto last = lastOperators.find(call.pipelineId);
        entry["output_produced"] = SelectiveTrafficListener::producedOutput(
            call,
            last != lastOperators.end() && last->second == call.operatorId);
      } else {
        entry["output_produced"] = nullptr;
      }
      callLines_.push_back(folly::json::serialize(entry, options));
      if (call.enterBeginNanos < previousExitEnd) {
        ++numOverlapped;
      }
      previousExitEnd = call.exitEndNanos;
      if (call.outcome == SelectiveTrafficListener::CallOutcome::kValid) {
        auto& total = totals[{
            call.pipelineId,
            call.operatorId,
            static_cast<int32_t>(call.method)}];
        ++total.numValid;
        total.readBytes += call.readBytes;
        total.writeBytes += call.writeBytes;
        total.nanos += call.exitEndNanos - call.enterEndNanos;
      }
    }
    numOverlappedCalls_ = numOverlapped;
    if (numRecords > 0) {
      // The arrays the listener wrote during the run.
      checkOnNode(
          &listener.callRecord(0),
          numRecords * sizeof(SelectiveTrafficListener::CallRecord),
          config_.node,
          "the call records");
      if (const auto* raw = listener.callRecordCounts(0)) {
        checkOnNode(
            raw,
            numRecords * numCounters_ * sizeof(uint64_t),
            config_.node,
            "the counts of the call records");
      }
    }
    if (numOverlapped > 0) {
      return fmt::format(
          "Sampled calls overlap in time, which the call records of one "
          "driver cannot: {} calls",
          numOverlapped);
    }
    if (listener.numCallRecordsDropped() > 0) {
      return "";
    }
    for (const auto& stratum : listener.strata()) {
      const auto& total = totals[{
          stratum.pipelineId,
          stratum.operatorId,
          static_cast<int32_t>(stratum.method)}];
      if (total.numValid != stratum.numValid() ||
          total.readBytes !=
              stratum.certain.readBytes + stratum.drawn.readBytes ||
          total.writeBytes !=
              stratum.certain.writeBytes + stratum.drawn.writeBytes ||
          total.nanos != stratum.certain.nanos + stratum.drawn.nanos) {
        return fmt::format(
            "The call records do not add up to the sums of their stratum: "
            "pipeline {} operator {} {}",
            stratum.pipelineId,
            stratum.operatorId,
            exec::operatorMethodName(stratum.method));
      }
    }
    return "";
  }

  void writeSummary() {
    folly::dynamic record = folly::dynamic::object;
    record["record"] = "summary";
    record["complete"] = completed_ && failure_.empty();
    record["failure"] = failure_;
    record["design"] = designLabel();
    record["runs"] = numRuns_;
    folly::dynamic byMode = folly::dynamic::object;
    for (const auto& [mode, count] : numRunsByMode_) {
      byMode[mode] = count;
    }
    record["runs_by_mode"] = byMode;
    // An ordinal names the same call in two runs only if the stratum had
    // the same calls in both.
    folly::dynamic strata = folly::dynamic::array;
    bool allIdentical{true};
    for (const auto& [key, counts] : eligible_) {
      folly::dynamic entry = folly::dynamic::object;
      entry["pipeline"] = std::get<0>(key);
      entry["operator"] = std::get<1>(key);
      entry["method"] = exec::operatorMethodName(
          static_cast<OperatorMethod>(std::get<2>(key)));
      entry["eligible_identical"] = counts.size() == 1;
      entry["eligible_values"] =
          numbers(std::vector<uint64_t>(counts.begin(), counts.end()));
      allIdentical &= counts.size() == 1;
      strata.push_back(entry);
    }
    record["strata"] = strata;
    record["eligible_identical_in_all_listener_runs"] =
        eligible_.empty() ? folly::dynamic(nullptr) : allIdentical;
    write(record);
  }

  const CellConfig config_;
  memory::MemoryPool* const pool_;
  std::string failure_;
  std::string callsPath_;
  std::ofstream callsFile_;
  // The lines of the file of call records, kept until the cell is done.
  std::vector<std::string> callLines_;
  // Sampled calls of the last run with call records that started before
  // the call before them ended.
  uint64_t numOverlappedCalls_{0};
  bool completed_{false};
  uint32_t methodMask_{0};
  uint64_t seed_{0};
  std::vector<std::string> orders_;
  std::vector<RowVectorPtr> batches_;
  uint64_t inputPages_{0};
  core::PlanNodePtr plan_;
  int64_t expectedSum_{0};
  int32_t numRuns_{0};
  std::map<std::string, int32_t> numRunsByMode_;
  // Number of calls each (pipeline, operator, method) had in the runs with a
  // listener, warm-ups included.
  std::map<std::tuple<int32_t, int32_t, int32_t>, std::set<uint64_t>> eligible_;
};

class MemoryTrafficMatchedTest : public exec::test::OperatorTestBase {
 protected:
  static constexpr int32_t kNumFakeCounters{8};

  static std::shared_ptr<FakeMemoryTrafficSource> makeSource(
      std::vector<MemoryTrafficSample> script = {}) {
    return std::make_shared<FakeMemoryTrafficSource>(
        FakeMemoryTrafficSource::Steps{640, 64, 100, 10, kNumFakeCounters},
        std::move(script));
  }

  // Runs a cell over 'source' and returns its records by kind.
  std::map<std::string, std::vector<folly::dynamic>> runCell(
      CellConfig config,
      const std::shared_ptr<MemoryTrafficSource>& source,
      bool expectComplete = true) {
    auto directory = common::testutil::TempDirectoryPath::create();
    config.outputPath = directory->getPath() + "/cell.jsonl";
    bool complete;
    std::string failure;
    {
      MatchedCell cell(config, source, pool());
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
    // The call records, if the cell kept any.
    std::ifstream calls(config.outputPath + ".calls.jsonl");
    while (std::getline(calls, line)) {
      records["call"].push_back(folly::parseJson(line));
    }
    return records;
  }

  static std::vector<folly::dynamic> select(
      const std::vector<folly::dynamic>& records,
      const std::string& key,
      const folly::dynamic& value) {
    std::vector<folly::dynamic> result;
    for (const auto& record : records) {
      if (record[key] == value) {
        result.push_back(record);
      }
    }
    return result;
  }
};

// Every mode takes every position three times, and the order depends on the
// seed alone.
TEST_F(MemoryTrafficMatchedTest, blockOrders) {
  const auto orders = blockOrders(3, 42, "ABCD");
  ASSERT_EQ(orders.size(), 12);
  EXPECT_EQ(orders, blockOrders(3, 42, "ABCD"));
  EXPECT_NE(orders, blockOrders(3, 43, "ABCD"));
  std::map<std::pair<char, int32_t>, int32_t> numAtPosition;
  for (auto set = 0; set < 3; ++set) {
    std::set<std::string> ordersOfSet;
    for (auto i = 0; i < 4; ++i) {
      const auto& order = orders[set * 4 + i];
      ordersOfSet.insert(order);
      for (auto position = 0; position < 4; ++position) {
        ++numAtPosition[{order[position], position}];
      }
    }
    EXPECT_THAT(
        ordersOfSet,
        testing::UnorderedElementsAre("ABDC", "BCAD", "CDBA", "DACB"));
  }
  ASSERT_EQ(numAtPosition.size(), 16);
  for (const auto& [key, count] : numAtPosition) {
    EXPECT_EQ(count, 3) << key.first << " at " << key.second;
  }
  // The sets are not all in one order.
  EXPECT_FALSE(
      std::equal(orders.begin(), orders.begin() + 4, orders.begin() + 4) &&
      std::equal(orders.begin(), orders.begin() + 4, orders.begin() + 8));

  EXPECT_THAT(
      blockOrders(1, 42, "AB"), testing::Each(testing::AnyOf("AB", "BA")));
}

// A whole cell over the fake source, whose counters advance by a fixed step
// per sample, so every delta is the number of samples in between.
TEST_F(MemoryTrafficMatchedTest, cellOverFakeSource) {
  CellConfig config;
  config.seed = 7;
  config.oneIn = 4;
  config.diagnostics = {"counting", "methods", "first8"};
  config.numDiagnosticRuns = 2;
  const auto source = makeSource();
  const auto records = runCell(config, source);

  ASSERT_EQ(records.at("header").size(), 1);
  const auto& header = records.at("header")[0];
  EXPECT_EQ(header["design"], "exploratory");
  EXPECT_EQ(header["seed"], "7");
  EXPECT_EQ(header["block_seed"], "42");
  EXPECT_EQ(header["block_orders"].size(), 12);
  EXPECT_EQ(header["expected_checksum"], 32'768LL * 32'768);
  EXPECT_EQ(header["input_batches"], 64);
  EXPECT_EQ(header["snapshot_log"], false);
  EXPECT_EQ(header["mode_costs"].size(), 7);
  EXPECT_EQ(records.at("counter").size(), kNumFakeCounters);
  ASSERT_EQ(records.at("sample_cost").size(), 1);
  EXPECT_EQ(records.at("sample_cost")[0]["median_ns"], 10);
  ASSERT_EQ(records.at("summary").size(), 1);
  const auto& summary = records.at("summary")[0];
  EXPECT_EQ(summary["complete"], true);
  EXPECT_EQ(summary["eligible_identical_in_all_listener_runs"], true);
  EXPECT_EQ(records.count("failure"), 0);

  const auto& runs = records.at("run");
  // Four warm-ups, twelve blocks of four and two runs of three diagnostics.
  ASSERT_EQ(runs.size(), 4 + 48 + 6);
  EXPECT_EQ(summary["runs"], 58);
  EXPECT_EQ(records.at("idle").size(), 2 * runs.size());
  for (const auto& idle : records.at("idle")) {
    // One step between the two samples of an idle window.
    EXPECT_EQ(idle["read_bytes"], 640);
    EXPECT_EQ(idle["counts"].size(), kNumFakeCounters);
  }
  const auto primary = select(runs, "phase", "primary");
  ASSERT_EQ(primary.size(), 48);
  for (auto block = 0; block < 12; ++block) {
    const auto order = header["block_orders"][block].asString();
    for (auto position = 0; position < 4; ++position) {
      const auto& run = primary[block * 4 + position];
      EXPECT_EQ(run["block"], block);
      EXPECT_EQ(run["position"], position);
      EXPECT_EQ(run["mode"], std::string(1, order[position]));
      EXPECT_EQ(run["order"], order);
    }
  }
  for (const auto& run : runs) {
    EXPECT_EQ(run["valid"], true) << run["stop_reason"];
    EXPECT_EQ(run["checksum"], run["expected_checksum"]);
    EXPECT_GT(run["primary_wall_ns"].asInt(), 0);
    EXPECT_GE(run["primary_wall_ns"].asInt(), run["inner_wall_ns"].asInt());
    EXPECT_EQ(run["operators"].size(), 3);
    // What the counters moved over the run is the number of samples taken
    // after the first boundary sample.
    EXPECT_EQ(run["read_bytes"].asInt(), 640 * (run["snapshots"].asInt() - 1));
    EXPECT_EQ(run["counts"][1].asInt(), 2 * (run["snapshots"].asInt() - 1));
  }

  // A and B have no listener and take two samples. A takes them outside of
  // its clock.
  for (const char* mode : {"A", "B"}) {
    const auto modeRuns = select(primary, "mode", mode);
    ASSERT_EQ(modeRuns.size(), 12);
    for (const auto& run : modeRuns) {
      EXPECT_EQ(run["snapshots"], 2);
      EXPECT_EQ(run["policy"]["listener"], "none");
      EXPECT_EQ(
          run["boundary_samples_in_primary_clock"], std::string(mode) == "B");
      EXPECT_EQ(run.count("calls"), 0);
    }
  }

  // C samples every call.
  const auto allRuns = select(primary, "mode", "C");
  ASSERT_EQ(allRuns.size(), 12);
  const auto numCalls = allRuns[0]["calls"].asInt();
  EXPECT_GT(numCalls, 3 * 64);
  for (const auto& run : allRuns) {
    EXPECT_EQ(run["policy"]["selection"], "all");
    EXPECT_EQ(run["calls"], numCalls);
    EXPECT_EQ(run["selected_calls"], numCalls);
    EXPECT_EQ(run["valid_samples"], numCalls);
    EXPECT_EQ(run["snapshots"], 2 + 2 * numCalls);
    EXPECT_EQ(run["estimate_incomplete"], false);
    EXPECT_EQ(run["estimated_read_bytes"], 640 * numCalls);
    EXPECT_EQ(run["in_situ_sampling_ns_mean"], 10.0);
    EXPECT_EQ(run["enter_sampling_ns_median"], folly::dynamic::array(8, 15));
    EXPECT_EQ(run["exit_sampling_ns_p99"], folly::dynamic::array(8, 15));
  }

  // D draws one call in four with a seed of its own per run, never the
  // first calls with certainty.
  const auto drawnRuns = select(primary, "mode", "D");
  ASSERT_EQ(drawnRuns.size(), 12);
  std::set<std::string> seeds;
  for (const auto& run : drawnRuns) {
    const auto& policy = run["policy"];
    EXPECT_EQ(policy["selection"], "random");
    EXPECT_EQ(policy["one_in"], 4);
    EXPECT_EQ(policy["certain_first"], 0);
    seeds.insert(policy["seed"].asString());
    EXPECT_EQ(run["calls"], numCalls);
    const auto numSelected = run["selected_calls"].asInt();
    EXPECT_GT(numSelected, numCalls / 8);
    EXPECT_LT(numSelected, numCalls / 2);
    EXPECT_EQ(run["snapshots"], 2 + 2 * numSelected);
    EXPECT_EQ(run["estimated_read_bytes"], 4 * 640 * numSelected);
    EXPECT_EQ(run["selected_read_bytes"], 640 * numSelected);

    // The strata of the run add up to it, and their selection is the draw.
    const auto strata =
        select(records.at("stratum"), "run_index", run["run_index"]);
    int64_t numStratumCalls{0};
    int64_t numStratumSelected{0};
    for (const auto& stratum : strata) {
      numStratumCalls += stratum["eligible"].asInt();
      numStratumSelected += stratum["selected"].asInt();
      EXPECT_EQ(stratum["certain"]["eligible"], 0);
      EXPECT_EQ(stratum["tail"]["eligible"], stratum["eligible"]);
      EXPECT_EQ(stratum["tail"]["selected"], stratum["selected"]);
      EXPECT_EQ(stratum["tail"]["valid"], stratum["selected"]);
      EXPECT_EQ(stratum["excluded"], 0);
      EXPECT_EQ(stratum["inclusion_probability"], 0.25);
      EXPECT_EQ(stratum["estimate_incomplete"], false);
      EXPECT_EQ(stratum["unsampled"], stratum["selected"] == 0);
      if (stratum["unsampled"].asBool()) {
        EXPECT_TRUE(stratum["estimated_read_bytes"].isNull());
      }
      uint64_t numDrawn{0};
      for (int64_t ordinal = 0; ordinal < stratum["eligible"].asInt();
           ++ordinal) {
        OperatorMethod method{};
        for (auto i = 0; i < exec::kNumOperatorMethods; ++i) {
          if (stratum["method"] ==
              exec::operatorMethodName(static_cast<OperatorMethod>(i))) {
            method = static_cast<OperatorMethod>(i);
          }
        }
        numDrawn += SelectiveTrafficListener::draw(
            folly::to<uint64_t>(policy["seed"].asString()),
            stratum["pipeline"].asInt(),
            stratum["operator"].asInt(),
            method,
            ordinal,
            4);
      }
      EXPECT_EQ(stratum["selected"], numDrawn);
    }
    EXPECT_EQ(numStratumCalls, numCalls);
    EXPECT_EQ(numStratumSelected, numSelected);
  }
  EXPECT_EQ(seeds.size(), 12);

  // The diagnostics run after the blocks.
  const auto diagnostics = select(runs, "phase", "diagnostic");
  ASSERT_EQ(diagnostics.size(), 6);
  for (const auto& run : select(diagnostics, "mode", "counting")) {
    EXPECT_EQ(run["policy"]["listener"], "CountingOperatorCallListener");
    EXPECT_EQ(run["calls"], numCalls);
    EXPECT_EQ(run["snapshots"], 2);
  }
  for (const auto& run : select(diagnostics, "mode", "methods")) {
    EXPECT_EQ(run["policy"]["selection"], "methods");
    EXPECT_EQ(run["calls"], numCalls);
    EXPECT_GT(run["selected_calls"].asInt(), 0);
    EXPECT_LT(run["selected_calls"].asInt(), numCalls);
    EXPECT_GT(run["unsampled_strata"].asInt(), 0);
    for (const auto& stratum :
         select(records.at("stratum"), "run_index", run["run_index"])) {
      const bool listed =
          stratum["method"] == "getOutput" || stratum["method"] == "addInput";
      EXPECT_EQ(stratum["selected"], listed ? stratum["eligible"] : 0);
      EXPECT_EQ(stratum["excluded"], listed ? 0 : stratum["eligible"]);
    }
  }
  const auto firstEight = select(diagnostics, "mode", "first8");
  ASSERT_EQ(firstEight.size(), 2);
  for (auto i = 0; i < 2; ++i) {
    const auto& run = firstEight[i];
    // The seed of the D run of block i.
    const auto matched = select(drawnRuns, "block", i)[0];
    EXPECT_EQ(run["seed_from"], fmt::format("primary block {} mode D", i));
    EXPECT_EQ(run["policy"]["seed"], matched["policy"]["seed"]);
    EXPECT_EQ(run["policy"]["certain_first"], 8);
    const auto strata =
        select(records.at("stratum"), "run_index", run["run_index"]);
    const auto matchedStrata =
        select(records.at("stratum"), "run_index", matched["run_index"]);
    ASSERT_EQ(strata.size(), matchedStrata.size());
    for (size_t j = 0; j < strata.size(); ++j) {
      const auto numEligible = strata[j]["eligible"].asInt();
      EXPECT_EQ(numEligible, matchedStrata[j]["eligible"].asInt());
      EXPECT_EQ(
          strata[j]["certain"]["eligible"], std::min<int64_t>(8, numEligible));
      EXPECT_EQ(
          strata[j]["certain"]["selected"], strata[j]["certain"]["eligible"]);
      // Past the first eight calls it selects what the D run selected.
      EXPECT_LE(
          strata[j]["tail"]["selected"].asInt(),
          matchedStrata[j]["selected"].asInt());
      EXPECT_GE(
          strata[j]["tail"]["selected"].asInt(),
          matchedStrata[j]["selected"].asInt() - 8);
    }
  }
}

// A smaller design is labelled, and the heavy expression has its own sum.
TEST_F(MemoryTrafficMatchedTest, smallerDesign) {
  CellConfig config;
  config.modes = "AD";
  config.numSets = 1;
  config.expression = "heavy";
  config.numWarmupRuns = 0;
  config.numRows = 8'192;
  config.batchSize = 512;
  const auto records = runCell(config, makeSource());
  const auto& header = records.at("header")[0];
  EXPECT_EQ(header["design"], "exploratory");
  EXPECT_EQ(header["block_orders"].size(), 4);
  // A fresh seed was picked and logged.
  EXPECT_NE(header["seed"], "0");
  int64_t expected{0};
  for (int64_t x = 0; x < 8'192; x += 2) {
    int64_t y = x + 1;
    for (auto i = 0; i < 8; ++i) {
      y = (17 * y + 3) % 1'000'003;
    }
    expected += y;
  }
  EXPECT_EQ(header["expected_checksum"], expected);
  const auto& runs = records.at("run");
  ASSERT_EQ(runs.size(), 8);
  for (const auto& run : runs) {
    EXPECT_EQ(run["checksum"], expected);
    EXPECT_EQ(run["design"], "exploratory");
    EXPECT_THAT(run["mode"].asString(), testing::AnyOf("A", "D"));
  }
  EXPECT_EQ(records.at("summary")[0]["runs_by_mode"]["A"], 4);
}

// The cell stops with a failure record when a result cannot be trusted.
// A cell of mode D alone that keeps call records is a trace of its sampled
// calls: every one with its ordinal and the times of its two samples.
TEST_F(MemoryTrafficMatchedTest, callRecords) {
  CellConfig config;
  config.modes = "CD";
  config.numSets = 1;
  config.numWarmupRuns = 0;
  config.numRows = 65'536;
  config.batchSize = 512;
  config.oneIn = 4;
  config.callRecordModes = "CD";
  const auto records = runCell(config, makeSource());
  const auto& header = records.at("header")[0];
  EXPECT_EQ(header["schema"], 2);
  EXPECT_EQ(header["call_record_modes"], "CD");
  const auto& runs = records.at("run");
  ASSERT_EQ(runs.size(), 8);
  const auto& calls = records.at("call");
  for (const auto& run : runs) {
    SCOPED_TRACE(run["mode"].asString());
    const auto runCalls = select(calls, "run_index", run["run_index"]);
    EXPECT_EQ(run["call_records"], run["selected_calls"]);
    EXPECT_EQ(runCalls.size(), run["selected_calls"].asInt());
    EXPECT_EQ(run["records_dropped"], 0);
    EXPECT_EQ(run["call_records_match_strata"], true);
    EXPECT_EQ(run["overlapped_calls"], 0);
    EXPECT_EQ(run["call_records_digest"].asString().size(), 16);
    int64_t readBytes{0};
    int64_t previousExit{0};
    std::map<std::string, int64_t> numSelected;
    int32_t numEmpty{0};
    int32_t numProduced{0};
    for (const auto& call : runCalls) {
      EXPECT_EQ(call["mode"], run["mode"]);
      EXPECT_EQ(call["outcome"], "valid");
      EXPECT_EQ(call["counts"].size(), kNumFakeCounters);
      readBytes += call["read_bytes"].asInt();
      // The calls of a serial task follow one another.
      EXPECT_GT(call["enter_begin_ns"].asInt(), previousExit);
      EXPECT_LT(call["enter_begin_ns"].asInt(), call["enter_end_ns"].asInt());
      EXPECT_LT(call["enter_end_ns"].asInt(), call["exit_begin_ns"].asInt());
      EXPECT_LT(call["exit_begin_ns"].asInt(), call["exit_end_ns"].asInt());
      previousExit = call["exit_end_ns"].asInt();
      const auto key = fmt::format(
          "{}.{}", call["operator"].asInt(), call["method"].asString());
      EXPECT_EQ(call["selected_ordinal"], numSelected[key]++);
      if (call["method"] == "getOutput") {
        ASSERT_TRUE(call["output_produced"].isBool());
        ++(call["output_produced"].asBool() ? numProduced : numEmpty);
      } else {
        EXPECT_TRUE(call["output_produced"].isNull());
      }
    }
    EXPECT_EQ(readBytes, run["selected_read_bytes"].asInt());
    if (run["mode"] == "C") {
      // 128 batches leave Values and the filter, and one sum the
      // aggregation.
      EXPECT_EQ(numProduced, 2 * 128 + 1);
      EXPECT_GT(numEmpty, 0);
      for (const auto& call : runCalls) {
        EXPECT_EQ(call["ordinal"], call["selected_ordinal"]);
      }
    }
    for (const auto& entry : run["operators"]) {
      EXPECT_TRUE(entry["get_output_wall_ns"].isInt());
      EXPECT_TRUE(entry["output_batches"].isInt());
    }
  }

  {
    // A full buffer drops records, not samples.
    config.modes = "C";
    config.callRecordModes = "C";
    config.maxCallRecords = 100;
    const auto small = runCell(config, makeSource());
    for (const auto& run : small.at("run")) {
      EXPECT_EQ(run["call_records"], 100);
      EXPECT_EQ(
          run["records_dropped"].asInt(), run["selected_calls"].asInt() - 100);
      EXPECT_EQ(run["valid"], true);
      EXPECT_EQ(run["valid_samples"], run["selected_calls"]);
    }
    EXPECT_EQ(small.at("call").size(), 400);
  }

  {
    // Modes without a listener have no calls to record.
    CellConfig bad;
    bad.callRecordModes = "A";
    const auto stopped = runCell(bad, makeSource(), false);
    EXPECT_EQ(
        stopped.at("failure")[0]["reason"],
        "Call records can be kept in modes C and D only: A");
  }
}

TEST_F(MemoryTrafficMatchedTest, stops) {
  const auto failureOf =
      [&](const CellConfig& config,
          const std::shared_ptr<MemoryTrafficSource>& source) {
        const auto records = runCell(config, source, false);
        EXPECT_EQ(records.at("summary")[0]["complete"], false);
        return records.count("failure") == 1
            ? records.at("failure")[0]["reason"].asString()
            : std::string();
      };
  CellConfig config;
  config.numRows = 4'096;
  config.batchSize = 512;
  {
    // A sample that cannot be read.
    MemoryTrafficSample failed;
    failed.timeValid = true;
    EXPECT_EQ(
        failureOf(config, makeSource({failed})),
        "A sample of the tight loop failed: the source returned an invalid "
        "sample");
  }
  {
    // The first sample of a run's idle window cannot be read. The samples
    // before it are those of the tight loop.
    auto small = config;
    small.numSampleCostIterations = 4;
    std::vector<MemoryTrafficSample> script;
    for (auto i = 0; i < MatchedCell::kNumUntimedSamples + 4; ++i) {
      script.push_back(
          FakeMemoryTrafficSource::makeSample(0, 0, 100 * (i + 1), 10));
    }
    MemoryTrafficSample failed;
    failed.timeValid = true;
    script.push_back(failed);
    EXPECT_EQ(
        failureOf(small, makeSource(script)),
        "A boundary sample of the idle window before failed: the source "
        "returned an invalid sample");
  }
  {
    // No counters.
    EXPECT_EQ(
        failureOf(config, FakeMemoryTrafficSource::makeUnavailable("no PMU")),
        "The counters are unavailable: no PMU");
  }
  {
    auto bad = config;
    bad.numRows = 4'097;
    EXPECT_EQ(
        failureOf(bad, makeSource()),
        "The number of rows must be positive, even and a multiple of the "
        "batch size: 4097 rows, batches of 512");
  }
  {
    auto bad = config;
    bad.modes = "ABX";
    EXPECT_EQ(
        failureOf(bad, makeSource()),
        "The modes must be some of A, B, C and D: ABX");
  }
  {
    auto bad = config;
    bad.sourceName = "imc";
    EXPECT_EQ(
        failureOf(bad, makeSource()),
        "A cell over the counters of the host must name its CPU, NUMA node "
        "and package: --memory_traffic_cpu, --memory_traffic_node, "
        "--memory_traffic_package_id");
  }
}

// The thread is pinned before the input is made and must stay off the CPU of
// the counters and off that CPU's sibling.
TEST_F(MemoryTrafficMatchedTest, placement) {
  const auto allowed = affinity();
  if (allowed.empty()) {
    GTEST_SKIP() << "The affinity mask cannot be read.";
  }
  const auto cpu = allowed.back();
  const auto siblingsText = readText(
      fmt::format(
          "/sys/devices/system/cpu/cpu{}/topology/thread_siblings_list", cpu));
  std::vector<int32_t> siblings;
  if (!siblingsText.has_value() || !parseCpuList(*siblingsText, siblings)) {
    GTEST_SKIP() << "The CPU topology cannot be read.";
  }
  CellConfig config;
  config.numRows = 4'096;
  config.batchSize = 512;
  config.modes = "AB";
  config.numSets = 1;
  config.cpu = cpu;
  {
    const auto records = runCell(config, makeSource());
    const auto& header = records.at("header")[0];
    EXPECT_EQ(header["measured_cpu"], cpu);
    EXPECT_EQ(header["initial_affinity"].size(), allowed.size());
    for (const auto& run : records.at("run")) {
      EXPECT_EQ(run["placement_before"]["cpu"], cpu);
      EXPECT_EQ(run["placement_after"]["cpu"], cpu);
      EXPECT_EQ(run["placement_after"]["affinity"], folly::dynamic::array(cpu));
      EXPECT_FALSE(run["cpu_activity"]["measured_cpu"].isNull());
      EXPECT_FALSE(run["cpu_activity"]["package"].isNull());
    }
    // The mask is put back.
    EXPECT_EQ(affinity(), allowed);
  }
  {
    // The counters are read on the measured CPU.
    auto bad = config;
    bad.fakeBoxCpu = cpu;
    const auto records = runCell(bad, makeSource(), false);
    EXPECT_EQ(
        records.at("failure")[0]["reason"],
        fmt::format(
            "The measured thread must not run on the CPU the counters are "
            "read on: CPU {}",
            cpu));
    EXPECT_EQ(affinity(), allowed);
  }
  std::erase(siblings, cpu);
  if (!siblings.empty()) {
    // The counters are read on the sibling of the measured CPU.
    auto bad = config;
    bad.fakeBoxCpu = siblings[0];
    const auto records = runCell(bad, makeSource(), false);
    EXPECT_EQ(
        records.at("failure")[0]["reason"],
        fmt::format(
            "The measured thread must not run on the hyper-thread sibling "
            "of the CPU the counters are read on: CPU {} is a sibling of "
            "CPU {}",
            cpu,
            siblings[0]));
  }
  {
    // A node that does not exist.
    auto bad = config;
    bad.node = 4'000;
    const auto records = runCell(bad, makeSource(), false);
    EXPECT_EQ(
        records.at("failure")[0]["reason"],
        "Cannot read the CPUs of node 4000");
  }
}

// A cell over LinuxImcTrafficSource on a made-up Granite Rapids socket: eight
// memory controllers with both schedulers in groups of four, counted on CPU
// 0, and system calls that always succeed.
TEST_F(MemoryTrafficMatchedTest, cellOverGroups) {
  const auto allowed = affinity();
  if (allowed.empty() || allowed.back() == 0) {
    GTEST_SKIP() << "Needs a CPU other than CPU 0 to run on.";
  }
  const auto cpu = allowed.back();
  auto root = common::testutil::TempDirectoryPath::create();
  const auto write = [&](const std::string& path, const std::string& content) {
    const auto full = root->getPath() + "/" + path;
    std::filesystem::create_directories(
        std::filesystem::path(full).parent_path());
    std::ofstream(full) << content << "\n";
  };
  for (auto i = 0; i < 8; ++i) {
    const auto pmu =
        fmt::format("sys/bus/event_source/devices/uncore_imc_{}/", i);
    write(pmu + "type", std::to_string(80 + i));
    write(pmu + "cpumask", "0");
    write(pmu + "format/event", "config:0-7");
    write(pmu + "format/umask", "config:8-15,32-55");
    write(pmu + "events/cas_count_read", "event=0x05,umask=0xcf");
    write(pmu + "events/cas_count_write", "event=0x05,umask=0xf0");
    for (const auto* event : {"cas_count_read", "cas_count_write"}) {
      write(pmu + fmt::format("events/{}.scale", event), "6.103515625e-5");
      write(pmu + fmt::format("events/{}.unit", event), "MiB");
    }
  }
  // CPU 0 and its sibling 1'000, and the measured CPU, all on package 0.
  const auto packageCpus = fmt::format("0,{},1000", cpu);
  for (const auto each : {0, cpu, 1'000}) {
    const auto topology =
        fmt::format("sys/devices/system/cpu/cpu{}/topology/", each);
    write(topology + "physical_package_id", "0");
    write(topology + "core_siblings_list", packageCpus);
    write(
        topology + "thread_siblings_list",
        each == cpu ? std::to_string(cpu) : "0,1000");
  }
  write("sys/devices/system/node/node0/cpulist", packageCpus);
  write(
      "cpuinfo",
      "processor\t: 0\ncpu family\t: 6\nmodel\t\t: 173\nmodel name\t: Test");
  write(
      "proc/stat",
      fmt::format(
          "cpu  9 9 9 9 9 9 9 9 0 0\ncpu0 1 2 3 4 5 6 7 8 0 0\n"
          "cpu{} 8 7 6 5 4 3 2 1 0 0\ncpu1000 1 1 1 1 1 1 1 1 0 0\n"
          "intr 5\n",
          cpu));
  write(
      "proc/interrupts",
      fmt::format(
          "            CPU0       CPU{}\n  0:         33          0   "
          "IO-APIC    2-edge      timer\nCAL:        777         12   "
          "Function call interrupts\n",
          cpu));

  const auto makeImc =
      [&](std::shared_ptr<CountingPerfEventSyscalls> syscalls) {
        LinuxImcTrafficSource::Options options;
        options.sysfsRoot = root->getPath() + "/sys";
        options.cpuinfoPath = root->getPath() + "/cpuinfo";
        options.syscalls = std::move(syscalls);
        options.packageId = 0;
        options.includeSecondScheduler = true;
        options.layout = LinuxImcTrafficSource::Layout::kGroupPerPmu;
        return std::make_shared<LinuxImcTrafficSource>(options);
      };
  CellConfig config;
  config.sourceName = "imc";
  config.numRows = 8'192;
  config.batchSize = 512;
  config.imcGroups = "G0:2,3,6,7;G1:0,1,4,5";
  config.imcMapBytes = 1 << 20;
  config.cpu = cpu;
  // The pages are wherever the host put them.
  config.node = -1;
  config.packageId = 0;
  config.secondScheduler = true;
  config.layout = "group";
  config.expectImcs = 8;
  config.oneIn = 4;
  config.seed = 3;
  config.diagnostics = {"first8"};
  config.numDiagnosticRuns = 1;
  config.sysfsRoot = root->getPath() + "/sys";
  config.procRoot = root->getPath() + "/proc";
  // A live cell must name its node; this one checks everything else.
  const auto run = [&](const CellConfig& cellConfig,
                       const std::shared_ptr<MemoryTrafficSource>& source,
                       bool expectComplete) {
    auto relaxed = cellConfig;
    relaxed.node = 0;
    relaxed.skipPageCheck = true;
    return runCell(relaxed, source, expectComplete);
  };

  {
    auto syscalls = std::make_shared<CountingPerfEventSyscalls>();
    const auto source = makeImc(syscalls);
    ASSERT_TRUE(source->available()) << source->unavailableReason();
    const auto records = run(config, source, true);
    const auto& header = records.at("header")[0];
    EXPECT_EQ(header["design"], "primary");
    EXPECT_EQ(header["box_cpu"], 0);
    EXPECT_EQ(header["box_cpu_siblings"], folly::dynamic::array(1'000));
    EXPECT_EQ(header["measured_cpu"], cpu);
    EXPECT_EQ(header["measured_cpu_package"], 0);
    EXPECT_EQ(header["num_imcs"], 8);
    EXPECT_EQ(header["num_counters"], 32);
    EXPECT_EQ(header["layout"], "group");
    EXPECT_EQ(header["imc_groups"], "G0:2,3,6,7;G1:0,1,4,5");
    EXPECT_EQ(header["imc_map"]["given_groups"], "G0:2,3,6,7;G1:0,1,4,5");
    for (const auto& run : records.at("run")) {
      EXPECT_GT(run["group_bytes"]["G0"]["read"].asInt(), 0);
      EXPECT_GT(run["group_bytes"]["G1"]["write"].asInt(), 0);
    }
    EXPECT_EQ(header["second_scheduler"], true);

    const auto& counters = records.at("counter");
    ASSERT_EQ(counters.size(), 32);
    const char* const configs[] = {"0xcf05", "0xf005", "0xcf06", "0xf006"};
    for (auto i = 0; i < 32; ++i) {
      SCOPED_TRACE(i);
      const auto& counter = counters[i];
      EXPECT_EQ(counter["index"], i);
      EXPECT_EQ(counter["pmu"], fmt::format("uncore_imc_{}", i / 4));
      EXPECT_EQ(counter["config"], configs[i % 4]);
      EXPECT_EQ(counter["scheduler"], i % 4 / 2);
      EXPECT_EQ(counter["direction"], i % 2 == 0 ? "read" : "write");
      EXPECT_EQ(counter["cpu"], 0);
      EXPECT_EQ(counter["group"], i / 4);
      EXPECT_EQ(counter["group_leader"], i % 4 == 0);
      EXPECT_EQ(counter["bytes_per_count"], 64);
      EXPECT_EQ(counter["opened"], true);
      EXPECT_EQ(counter["raw_encoding"], i % 4 >= 2);
      EXPECT_EQ(
          counter["scale_note"],
          i % 4 >= 2 ? "scale assumed from SCH0" : "scale read from the event");
    }

    EXPECT_EQ(records.at("summary")[0]["complete"], true);
    EXPECT_EQ(
        records.at("summary")[0]["eligible_identical_in_all_listener_runs"],
        true);
    const auto& runs = records.at("run");
    ASSERT_EQ(runs.size(), 4 + 48 + 1);
    for (const auto& record : runs) {
      EXPECT_EQ(record["valid"], true) << record["stop_reason"];
      // Each sample reads every group once, which moves counter i by i + 1
      // and the enabled time of each group by 1'000.
      const auto numSamples = record["snapshots"].asInt() - 1;
      ASSERT_EQ(record["counts"].size(), 32);
      int64_t readBytes{0};
      for (auto i = 0; i < 32; ++i) {
        EXPECT_EQ(record["counts"][i], (i + 1) * numSamples);
        if (i % 2 == 0) {
          readBytes += 64 * (i + 1) * numSamples;
        }
      }
      EXPECT_EQ(record["read_bytes"], readBytes);
      ASSERT_EQ(record["enabled_ns"].size(), 8);
      ASSERT_EQ(record["stopped_ns"].size(), 8);
      for (auto group = 0; group < 8; ++group) {
        EXPECT_EQ(record["enabled_ns"][group], 1'000 * numSamples);
        EXPECT_EQ(
            record["stopped_ns"][group].asInt(),
            record["counter_interval_ns"].asInt() - 1'000 * numSamples);
      }
      const auto& activity = record["cpu_activity"];
      EXPECT_EQ(activity["box_cpu_call_interrupts"], 0);
      EXPECT_EQ(activity["box_cpu"]["cpus"], 1);
      EXPECT_EQ(activity["box_cpu_sibling"]["cpus"], 1);
      EXPECT_EQ(activity["measured_cpu"]["cpus"], 1);
      EXPECT_TRUE(activity["measured_cpu_sibling"].isNull());
      EXPECT_EQ(activity["package"]["cpus"], 3);
      EXPECT_EQ(activity["package"]["busy"], 0);
      if (record["mode"] == "C") {
        EXPECT_EQ(
            record["estimated_read_bytes"], record["selected_read_bytes"]);
        EXPECT_EQ(record["valid_samples"], record["calls"]);
      }
      if (record["mode"] == "D") {
        EXPECT_EQ(
            record["estimated_read_bytes"].asInt(),
            4 * record["selected_read_bytes"].asInt());
      }
    }
    for (const auto& stratum : records.at("stratum")) {
      ASSERT_EQ(stratum["certain"]["counts"].size(), 32);
      EXPECT_EQ(stratum["estimate_incomplete"], false);
    }
    for (const auto& idle : records.at("idle")) {
      EXPECT_EQ(
          idle["enabled_ns"],
          folly::dynamic::array(
              1'000, 1'000, 1'000, 1'000, 1'000, 1'000, 1'000, 1'000));
    }
  }
  {
    // Fewer memory controllers than expected.
    auto partial = config;
    partial.expectImcs = 12;
    const auto records = run(
        partial, makeImc(std::make_shared<CountingPerfEventSyscalls>()), false);
    EXPECT_EQ(
        records.at("failure")[0]["reason"],
        "Partial coverage of the memory controllers: expected 12 PMUs and "
        "48 counters, found 8 and 32");
    EXPECT_EQ(records.at("counter").size(), 32);
  }
  {
    // An event starts to share its counter in the middle of a run of mode
    // C, the first warm-up with a listener. The run is written, flagged,
    // and the cell stops.
    auto syscalls = std::make_shared<CountingPerfEventSyscalls>();
    const auto source = makeImc(syscalls);
    auto shared = config;
    shared.modes = "C";
    shared.numSets = 1;
    shared.numSampleCostIterations = 4;
    // The reads before the run, eight per sample: the check after opening,
    // the tight loop and the idle window. Then the run's start and fifty
    // calls.
    syscalls->shareFromRead(
        8 * (1 + MatchedCell::kNumUntimedSamples + 4 + 2 + 1 + 100) + 1);
    const auto records = run(shared, source, false);
    EXPECT_EQ(
        records.at("failure")[0]["reason"],
        "A boundary sample of a run failed: errno 16: an event shared its "
        "counter (running != enabled)");
    EXPECT_EQ(records.count("run"), 0);
  }
  {
    // The same for one read of one sample around a call.
    auto syscalls = std::make_shared<CountingPerfEventSyscalls>();
    const auto source = makeImc(syscalls);
    auto shared = config;
    shared.modes = "C";
    shared.numSets = 1;
    shared.numSampleCostIterations = 4;
    syscalls->shareFromRead(
        8 * (1 + MatchedCell::kNumUntimedSamples + 4 + 2 + 1 + 100) + 1);
    syscalls->shareUntilRead(
        8 * (1 + MatchedCell::kNumUntimedSamples + 4 + 2 + 1 + 100) + 1);
    const auto records = run(shared, source, false);
    ASSERT_EQ(records.at("run").size(), 1);
    const auto& record = records.at("run")[0];
    EXPECT_EQ(record["valid"], false);
    EXPECT_EQ(record["estimate_incomplete"], true);
    EXPECT_EQ(record["incomplete_strata"], 1);
    EXPECT_EQ(record["invalid_samples"], 1);
    EXPECT_EQ(
        record["stop_reason"],
        "1 samples of the counters failed, the last with errno 16: an event "
        "shared its counter (running != enabled)");
    int32_t numIncomplete{0};
    for (const auto& stratum : records.at("stratum")) {
      if (stratum["estimate_incomplete"].asBool()) {
        ++numIncomplete;
        EXPECT_EQ(stratum["failed_reads"], 1);
        EXPECT_EQ(
            stratum["certain"]["valid"].asInt(),
            stratum["certain"]["selected"].asInt() - 1);
      }
    }
    EXPECT_EQ(numIncomplete, 1);
    EXPECT_EQ(records.at("failure")[0]["reason"], record["stop_reason"]);
  }
}

// Runs the cell the flags describe.
TEST_F(MemoryTrafficMatchedTest, cell) {
  if (!FLAGS_memory_traffic_matched) {
    GTEST_SKIP() << "Pass --memory_traffic_matched to run.";
  }
  CellConfig config;
  config.sourceName = FLAGS_memory_traffic_matched_source;
  config.numRows = FLAGS_memory_traffic_matched_rows;
  config.batchSize = FLAGS_memory_traffic_matched_batch_size;
  config.expression = FLAGS_memory_traffic_matched_expression;
  config.modes = FLAGS_memory_traffic_matched_modes;
  config.numSets = FLAGS_memory_traffic_matched_sets;
  config.blockSeed = FLAGS_memory_traffic_matched_block_seed;
  config.seed = FLAGS_memory_traffic_matched_seed;
  config.oneIn = FLAGS_memory_traffic_matched_sample_one_in;
  folly::split(
      ',', FLAGS_memory_traffic_matched_diagnostics, config.diagnostics, true);
  config.methods = FLAGS_memory_traffic_matched_methods;
  config.numDiagnosticRuns = FLAGS_memory_traffic_matched_diagnostic_runs;
  config.numWarmupRuns = FLAGS_memory_traffic_matched_warmup_runs;
  config.cpu = FLAGS_memory_traffic_cpu;
  config.node = FLAGS_memory_traffic_node;
  config.packageId = FLAGS_memory_traffic_package_id;
  config.secondScheduler = FLAGS_memory_traffic_second_scheduler;
  config.layout = FLAGS_memory_traffic_layout;
  config.expectImcs = FLAGS_memory_traffic_expect_imcs;
  config.imcGroups = FLAGS_memory_traffic_imc_groups;
  config.idleMillis = FLAGS_memory_traffic_matched_idle_ms;
  config.outputPath = FLAGS_memory_traffic_matched_output;
  config.numSampleCostIterations =
      FLAGS_memory_traffic_matched_sample_cost_iterations;
  config.callRecordModes = FLAGS_memory_traffic_matched_call_records;
  config.maxCallRecords = FLAGS_memory_traffic_matched_max_call_records;

  ASSERT_TRUE(config.layout == "single" || config.layout == "group")
      << "--memory_traffic_layout must be 'single' or 'group'.";
  std::shared_ptr<MemoryTrafficSource> source;
  if (config.sourceName == "fake") {
    source = makeSource();
  } else {
    ASSERT_EQ(config.sourceName, "imc")
        << "--memory_traffic_matched_source must be 'imc' or 'fake'.";
    // One layout, opened once, before anything is measured, and open until
    // the cell is done.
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
  MatchedCell cell(config, source, pool());
  ASSERT_TRUE(cell.run()) << "The cell stopped: " << cell.failure();
}

} // namespace
} // namespace facebook::velox::memtraffic::test
