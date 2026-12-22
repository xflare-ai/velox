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
// Matched runs of one TPC-DS statement over Parquet files in a serial task
// driven by Task::next(), to compare what sampling the memory controller
// counters costs and shows under arms that share everything else:
//
//   A  No listener. The counters are open. The harness samples them before
//      and after each execution, outside of the primary clock.
//   B  No listener. The harness takes the same two samples inside of the
//      primary clock.
//   D  SelectiveTrafficListener samples around one call in N of each
//      (pipeline, operator, method), drawn at random with a seed of its own
//      for every execution.
//   C  SelectiveTrafficListener samples around every operator call. A
//      diagnostic, run after the blocks and never inside one.
//
// One process measures one statement. An arm is a fixed number of executions
// of the statement, one after the other, each in a task of its own. A block
// runs every arm once; the blocks cover every order of the arms, in a seeded
// order. The number of executions per arm is calibrated once from arm A so
// that an arm lasts a target time, and is the same in every arm and block.
//
// The Parquet files are read once into anonymous memory of the process and
// served from there by the measured thread alone: no execution reads a file
// from the kernel, uses an I/O executor or a data cache. The input is warm:
// the same compressed bytes are read by every execution, and nothing here
// says which of them come from the caches of the CPU and which from memory.
//
// The rows of every execution are kept while the clocks run and looked at
// after the last boundary sample: counted, turned into text, hashed and
// compared with the first execution and with a reference file. The cell
// writes one JSON object per line: what was configured, the plan, every
// counter, and for every execution its clocks, its counter deltas, what the
// listener kept per stratum and the digests of its rows; next to it the rows
// themselves and the sampled calls. No execution is dropped or trimmed.
//
// The cell stops, writes a failure record and fails the test when a result
// cannot be trusted: a counter that is missing, shared or stopped, fewer
// memory controllers than expected, rows that differ from the reference or
// from the first execution, a split that did not finish, a pipeline with
// more than one driver, a spill, a thread or input pages in the wrong place.
//
// MemoryTrafficTpcdsTest.cell runs the cell the flags describe and is skipped
// without --memory_traffic_tpcds. The other cases run small cells over a
// fake source and files they write.

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <random>
#include <set>
#include <sstream>
#include <type_traits>

#include <folly/String.h>
#include <folly/synchronization/Baton.h>
#include <folly/Optional.h>
#include <folly/json.h>
#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/dwio/parquet/RegisterParquetReader.h"
#include "velox/dwio/parquet/RegisterParquetWriter.h"
#include "velox/dwio/parquet/writer/Writer.h"
#include "velox/exec/OperatorCallListener.h"
#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/experimental/memtraffic/LinuxImcTrafficSource.h"
#include "velox/experimental/memtraffic/SelectiveTrafficListener.h"
#include "velox/experimental/memtraffic/tests/FakeMemoryTrafficSource.h"
#include "velox/experimental/memtraffic/tests/PreloadedFiles.h"
#include "velox/experimental/memtraffic/tests/ResultText.h"
#include "velox/experimental/memtraffic/tests/TpcdsPlans.h"
#include "velox/experimental/memtraffic/tests/TrafficCell.h"

#include <sys/mman.h>
#include <sys/resource.h>
#include "RdpmcControls.h"
#include "velox/experimental/memtraffic/tests/AsyncTraffic.h"
#include "velox/experimental/memtraffic/tests/PairedTraffic.h"
DEFINE_string(memory_traffic_tpcds_rdpmc_events, "88", "88 or R2");
DEFINE_string(
    memory_traffic_c60,
    "off",
    "off, script, rehearsal or live (requires source=r2)");
DEFINE_string(
    memory_traffic_c60_fault,
    "",
    "Test only, inject a failure in first scripted T");
DEFINE_string(memory_traffic_c60_map, "", "Frozen ordinal map");
DEFINE_string(memory_traffic_tpcds_rdpmc, "off", "off, controls, screen or compact");
DEFINE_string(memory_traffic_tpcds_async, "off", "off, fresh or screen");
DEFINE_int32(memory_traffic_tpcds_reader_cpu, 4, "Dedicated collector core");
DEFINE_uint64(
    memory_traffic_tpcds_period_ns,
    0,
    "Minimum sweep period, zero runs freely");

DEFINE_bool(
    memory_traffic_tpcds_b2cmi,
    false,
    "Run the paired 12-block IMC/B2CMI protocol with K=12.");
DECLARE_int32(memory_traffic_package_id);
DECLARE_string(memory_traffic_imc_groups);
DECLARE_int32(memory_traffic_cpu);
DECLARE_int32(memory_traffic_node);
DECLARE_bool(memory_traffic_second_scheduler);
DECLARE_string(memory_traffic_layout);
DECLARE_int32(memory_traffic_expect_imcs);

DEFINE_bool(
    memory_traffic_tpcds,
    false,
    "Runs MemoryTrafficTpcdsTest.cell, which is skipped otherwise.");
DEFINE_string(
    memory_traffic_tpcds_source,
    "imc",
    "Counters of the cell: 'imc' for the memory controllers of the host, "
    "'fake' for synthetic samples or 'r2' for explicit C60 live.");
DEFINE_string(
    memory_traffic_tpcds_data,
    "",
    "Directory with one directory of Parquet files per TPC-DS table.");
DEFINE_string(
    memory_traffic_tpcds_manifest,
    "",
    "File of 'sha256  path' lines the files of the scanned tables must "
    "match, by the last two parts of their path. Not checked if empty.");
DEFINE_string(
    memory_traffic_tpcds_sql,
    "",
    "Directory with the SQL files 1.sql to 99.sql, whose hash and statement "
    "the records carry. Not read if empty.");
DEFINE_string(
    memory_traffic_tpcds_queries,
    "",
    "The statement to measure: a query with one statement ('3') or one "
    "statement of a query ('14.2'). The cell measures exactly one.");
DEFINE_string(
    memory_traffic_tpcds_reference_dir,
    "",
    "Directory with one reference file per statement, <query in two "
    "digits>.<statement>.json, whose rows every execution must return. "
    "Without it the rows are compared with the first execution only.");
DEFINE_string(
    memory_traffic_tpcds_row_counts,
    "",
    "JSONL file with a line per query that holds 'q' and 'rows', a list of "
    "row counts per statement, which every execution must match.");
DEFINE_string(
    memory_traffic_tpcds_plan_dir,
    "",
    "Directory of serialized plans to run in place of the plans written by "
    "hand: Q<query>.json, or Q<query>.<statement>.json for a query with "
    "several statements.");
DEFINE_string(
    memory_traffic_tpcds_input,
    "memory",
    "'memory': the files are read once into memory of the process and "
    "served from there. 'file': Velox reads them from the file system.");
DEFINE_bool(
    memory_traffic_tpcds_data_cache,
    false,
    "Lets the executions share Velox's cache of file data. The first "
    "execution then differs from the others.");
DEFINE_string(
    memory_traffic_tpcds_arms,
    "ABD",
    "Arms each block runs. Anything but ABD is an exploratory design.");
DEFINE_int32(
    memory_traffic_tpcds_sets,
    1,
    "Number of times the blocks cover every order of the arms.");
DEFINE_uint64(
    memory_traffic_tpcds_block_seed,
    42,
    "Seed of the order of the blocks.");
DEFINE_uint64(
    memory_traffic_tpcds_seed,
    0,
    "Root of the selection seeds of arm D. Zero picks a fresh one, which the "
    "header record logs.");
DEFINE_int32(
    memory_traffic_tpcds_sample_one_in,
    64,
    "Arm D samples one call in this many.");
DEFINE_int32(
    memory_traffic_tpcds_repeats,
    0,
    "Executions per arm. Zero calibrates the number from arm A.");
DEFINE_int32(
    memory_traffic_tpcds_target_ms,
    250,
    "Time of query execution an arm must reach, which the calibration turns "
    "into a number of executions.");
DEFINE_int32(
    memory_traffic_tpcds_calibration_runs,
    5,
    "Executions of arm A the calibration takes the median of.");
DEFINE_int32(
    memory_traffic_tpcds_warmup_runs,
    1,
    "Executions of each arm before the calibration.");
DEFINE_string(
    memory_traffic_tpcds_diagnostics,
    "",
    "'C' runs arms that sample every call after the blocks.");
DEFINE_int32(
    memory_traffic_tpcds_diagnostic_arms,
    1,
    "Number of arms of each diagnostic.");
DEFINE_int32(memory_traffic_tpcds_idle_ms, 200, "Length of the idle windows.");
DEFINE_string(
    memory_traffic_tpcds_idle_scope,
    "arm",
    "'arm': an idle window before and after every arm. 'execution': before "
    "and after every execution.");
DEFINE_string(
    memory_traffic_tpcds_output,
    "",
    "File the records are written to. Standard output if empty. The rows go "
    "to this name plus '.results.jsonl' and the sampled calls to this name "
    "plus '.calls.jsonl'.");
DEFINE_string(
    memory_traffic_tpcds_call_records,
    "",
    "Arms, of C and D, whose executions keep a record of every sampled "
    "call.");
DEFINE_int64(
    memory_traffic_tpcds_max_call_records,
    65'536,
    "Number of sampled calls an execution keeps a record of. Each takes 88 "
    "bytes and 8 per counter during the execution, and about 1 KiB of text "
    "until the cell is done.");
DEFINE_string(
    memory_traffic_tpcds_dump_results,
    "all",
    "Executions whose rows are written: 'all', 'first' (the first of each "
    "arm) or 'none'. The digests are computed for every execution.");
DEFINE_int32(
    memory_traffic_tpcds_sample_cost_iterations,
    20'000,
    "Number of samples timed back to back before the first execution.");

namespace facebook::velox::memtraffic::test {
namespace {

using exec::OperatorMethod;
using exec::Task;
using Selection = SelectiveTrafficListener::Selection;
using SelectionKind = SelectiveTrafficListener::SelectionKind;

constexpr uint64_t kGolden{0x9e3779b97f4a7c15ULL};

// Connector of the plans written by hand. It has no I/O executor.
const std::string kConnectorId{"memtraffic-hive"};

// What one cell measures.
struct TpcdsCellConfig : TrafficCellConfig {
  bool paired{false};
  bool screen{false};
  bool rdpmc{false};
  bool compact{false};
  std::string selective{"off"};
  bool r2{false};
  bool controls{false};
  std::string dataPath;
  std::string manifestPath;
  std::string sqlPath;
  std::string referencePath;
  std::string rowCountsPath;
  std::string planPath;
  TpcdsStatement statement;
  // "memory" or "file".
  std::string input{"memory"};
  bool dataCache{false};
  std::string arms{"ABD"};
  int32_t numSets{1};
  uint64_t blockSeed{42};
  // Zero picks a fresh one.
  uint64_t seed{0};
  uint32_t oneIn{64};
  // Zero calibrates.
  int32_t numRepeats{0};
  int64_t targetNanos{250'000'000};
  int32_t numCalibrationRuns{5};
  int32_t numWarmupRuns{1};
  std::vector<std::string> diagnostics;
  int32_t numDiagnosticArms{1};
  // "arm" or "execution".
  std::string idleScope{"arm"};
  // Arms, of C and D, whose executions keep call records.
  std::string callRecordModes;
  int64_t maxCallRecords{65'536};
  // "all", "first" or "none".
  std::string dumpResults{"all"};
};

// The order of the arms in each block: every order of 'arms', 'numSets'
// times, each set shuffled on its own.
std::vector<std::string>
blockOrders(std::string arms, int32_t numSets, uint64_t seed) {
  std::sort(arms.begin(), arms.end());
  std::vector<std::string> orders;
  do {
    orders.push_back(arms);
  } while (std::next_permutation(arms.begin(), arms.end()));
  std::vector<std::string> result;
  uint64_t state{seed};
  for (auto set = 0; set < numSets; ++set) {
    auto shuffled = orders;
    for (auto i = shuffled.size() - 1; i > 0; --i) {
      state += kGolden;
      std::swap(shuffled[i], shuffled[mix(state) % (i + 1)]);
    }
    result.insert(result.end(), shuffled.begin(), shuffled.end());
  }
  return result;
}

// The seed of the arm D of 'block', from the root seed of the cell. Warm-ups
// have negative blocks.
uint64_t armSeed(uint64_t rootSeed, int32_t block) {
  return mix(rootSeed + kGolden * static_cast<uint64_t>(block + 1'000));
}

// The selection seed of execution 'repeat' of an arm.
uint64_t executionSeed(uint64_t armSeed, int32_t repeat) {
  return mix(armSeed + kGolden * static_cast<uint64_t>(repeat + 1));
}

// The number of executions that last 'targetNanos' if one lasts
// 'medianNanos'.
int32_t repeatsFor(uint64_t medianNanos, uint64_t targetNanos) {
  if (medianNanos == 0) {
    return 1;
  }
  return std::max<uint64_t>(1, (targetNanos + medianNanos - 1) / medianNanos);
}

// The rows a statement must return, from a reference file.
struct Reference {
  std::string file;
  std::string id;
  std::string sqlSha256;
  int64_t count{0};
  folly::dynamic columns;
  std::string orderedSha256;
  std::string multisetSha256;
  // The rows in the canonical form of ResultText, without a line end.
  std::vector<std::string> lines;
  // True if the lines hash to the file's own ordered digest.
  bool selfConsistent{false};
};

// Reads a reference file: a JSON object with "id", "count", "columns",
// "rows" (arrays of strings and nulls), "ordered_sha256" and
// "multiset_sha256", and optionally "sql_sha256". Returns false with the
// cause in 'error'.
bool readReference(
    const std::string& path,
    Reference& reference,
    std::string& error) {
  const auto text = readText(path);
  if (!text.has_value()) {
    error = "Cannot read the reference file: " + path;
    return false;
  }
  try {
    const auto json = folly::parseJson(*text);
    reference.file = path;
    reference.id = json["id"].asString();
    reference.count = json["count"].asInt();
    reference.columns = json["columns"];
    reference.orderedSha256 = json["ordered_sha256"].asString();
    reference.multisetSha256 = json["multiset_sha256"].asString();
    if (json.count("sql_sha256") > 0) {
      reference.sqlSha256 = json["sql_sha256"].asString();
    }
    std::string all;
    for (const auto& row : json["rows"]) {
      std::string line{"["};
      for (const auto& value : row) {
        if (line.size() > 1) {
          line += ',';
        }
        if (value.isNull()) {
          line += "null";
        } else {
          appendJsonString(line, value.asString());
        }
      }
      line += ']';
      all += line;
      all += '\n';
      reference.lines.push_back(std::move(line));
    }
    reference.selfConsistent = sha256Hex(all) == reference.orderedSha256 &&
        static_cast<int64_t>(reference.lines.size()) == reference.count;
  } catch (const std::exception& e) {
    error = fmt::format(
        "The reference file cannot be used: {}: {}", path, e.what());
    return false;
  }
  return true;
}

// Returns the number of rows statement 'statement' of 'query' has in a file
// of row counts, or nullopt with the cause in 'error'.
std::optional<int64_t> readRowCount(
    const std::string& path,
    const TpcdsStatement& statement,
    std::string& error) {
  std::ifstream file(path);
  if (!file) {
    error = "Cannot read the file of row counts: " + path;
    return std::nullopt;
  }
  std::string line;
  while (std::getline(file, line)) {
    try {
      const auto json = folly::parseJson(line);
      if (json.count("q") == 0 || json["q"].asInt() != statement.query ||
          json.count("rows") == 0) {
        continue;
      }
      const auto& rows = json["rows"];
      if (static_cast<int32_t>(rows.size()) < statement.statement) {
        error = fmt::format(
            "The file of row counts has {} statements for query {}",
            rows.size(),
            statement.query);
        return std::nullopt;
      }
      return rows[statement.statement - 1].asInt();
    } catch (const std::exception&) {
      continue;
    }
  }
  error = fmt::format(
      "The file of row counts has no line for query {}: {}",
      statement.query,
      path);
  return std::nullopt;
}

// Runs one cell. See the comment at the top of the file.
void faults(rusage* r) {
  if (getrusage(RUSAGE_SELF, r) || getrusage(RUSAGE_THREAD, r + 1)) {
    throw std::runtime_error("getrusage failed");
  }
}

// The listener borrows the group. Even exceptional setup or drain must
// quiesce every driver before the cell inspects rows or destroys the group.
// The launch timeout covers a driver that never returns from an operator.
struct DriverClosure {
  Task* task;

  void finish() {
    if (!task) {
      return;
    }
    if (task->isRunning()) {
      task->requestCancel();
    }
    task->allDriversClosedFuture().wait();
    task = nullptr;
  }

  ~DriverClosure() {
    finish();
  }
};

void deleteFinishedTask(
    std::shared_ptr<Task>& task,
    std::chrono::milliseconds timeout) {
  rd::c60::require(
      task->state() == exec::TaskState::kFinished, "unfinished C60 task");
  auto deleted = task->taskDeletionFuture();
  task.reset();
  rd::c60::require(
      std::move(deleted).within(timeout).wait().hasValue(),
      "C60 task deletion timeout or failure");
}

void setCompactHeader(folly::dynamic& header) {
  header["sets"] = 1;
  header["sample_one_in"] = nullptr;
  header["design"] = "compact";
  header["arms"] = "GMC";
  header["warmup_order"] = rd::kCompactOrders[0];
  header["mode_costs"] = folly::dynamic::object("G", "boundaries")(
      "M", "markers")("C", "counts and digest");
}

class TpcdsCell : public TrafficCell {
 public:
  TpcdsCell(
      const TpcdsCellConfig& config,
      std::shared_ptr<MemoryTrafficSource> source,
      memory::MemoryPool* pool)
      : TrafficCell(config, std::move(source)), config_{config}, pool_{pool} {}

  ~TpcdsCell() {
    plan_ = {};
    for (const auto& id : ownedConnectors_) {
      connector::ConnectorRegistry::global().erase(id);
    }
    if (config_.input == "memory") {
      PreloadedFiles::instance().clear();
    }
  }

  // Runs the cell and writes its records. Returns false if it stopped, with
  // the cause in failure() and its kind in failureCode().
  bool run(std::ostream* testOutput = nullptr) try {
    if (!testOutput && !openOutput()) {
      failureCode_ = "output";
      failure_ = "Cannot write the output file: " + config_.outputPath;
      return false;
    }
    if (config_.rdpmc || config_.selective != "off") {
      checkedOutput_ = testOutput ? testOutput : &file_;
    }
    try {
      if (config_.controls)
        runControls();
      else {
        setUp();
        if (config_.selective != "off")
          runSelective();
        else
          runAll();
      }
    } catch (const CellOutputError&) {
      // Preserve deferred rows even if the main stream has failed.
      writeLines(resultsPath_, resultLines_, "rows");
      throw;
    } catch (const CellStop& stop) {
      failure_ = stop.what();
    } catch (const std::exception& e) {
      failure_ = fmt::format("Unexpected error: {}", e.what());
    }
    if (!failure_.empty() && failureCode_.empty()) {
      failureCode_ = "measurement";
    }
    // Written once, after the last execution: a write between executions
    // leaves pages for the kernel to write back during later ones. Whatever
    // was kept is written when the cell stops, too.
    writeLines(callsPath_, callLines_, "call records");
    writeLines(resultsPath_, resultLines_, "rows");
    if (!failure_.empty()) {
      folly::dynamic record = folly::dynamic::object;
      record["record"] = "failure";
      record["code"] = failureCode_;
      record["reason"] = failure_;
      if (config_.selective != "off")
        record["status"] = failure_.find("UNRESOLVED") != std::string::npos
            ? "UNRESOLVED"
            : "INVALID";
      record["num_executions_written"] = numExecutions_;
      write(record);
    }
    for (const auto& entry : pending_) {
      writePair(entry.first, "missing counterpart");
    }
    writeSummary();
    return failure_.empty();
  } catch (const CellOutputError& error) {
    failureCode_ = "output";
    failure_ = error.what();
    std::cerr << failure_ << std::endl;
    return false;
  }

  const std::string& failure() const {
    return failure_;
  }

  const std::string& failureCode() const {
    return failureCode_;
  }

  // What the first execution returned, for a caller that tries statements.
  int64_t numResultRows() const {
    return numResultRows_;
  }

  int64_t numOperators() const {
    return numOperators_;
  }

  uint64_t firstInnerNanos() const {
    return firstInnerNanos_;
  }

  const std::string& planFingerprint() const {
    return fingerprint_;
  }

  const std::string& planSource() const {
    return plan_.source;
  }

  std::optional<int64_t> referenceRowCount() const {
    return reference_.has_value() ? std::optional<int64_t>(reference_->count)
                                  : rowCount_;
  }

 private:
  enum class ModeKind {
    // No listener, samples outside of the primary clock.
    kDetachedOutside,
    // No listener, samples inside of the primary clock.
    kDetachedInside,
    // SelectiveTrafficListener.
    kSelective,
  };

  // One arm: 'numRepeats' executions of one mode.
  struct ArmSpec {
    // "warmup", "calibration", "primary" or "diagnostic".
    std::string phase;
    // Negative outside of the blocks.
    int32_t block{-1};
    int32_t position{-1};
    std::string order;
    // "A", "B", "C" or "D".
    std::string mode;
    ModeKind kind{ModeKind::kDetachedOutside};
    int32_t numRepeats{1};
    // Seed of the arm, of mode D only.
    uint64_t seed{0};
  };

  // What an execution leaves for its arm.
  struct Execution {
    uint64_t innerNanos{0};
    uint64_t primaryNanos{0};
    uint64_t seed{0};
    // Per stratum of an execution with a listener: the number of selected
    // calls and the digest of their ordinals.
    std::map<
        std::tuple<int32_t, int32_t, int32_t>,
        std::pair<uint64_t, uint64_t>>
        selections;
  };

  // A file of a scanned table.
  struct InputFile {
    std::string table;
    // What the split names.
    std::string path;
    std::string source;
    uint64_t numBytes{0};
    std::string sha256;
    // Null if no manifest was given.
    folly::dynamic manifestMatch{nullptr};
    PreloadedFile* preloaded{nullptr};
  };

  // Stops the cell with a kind of failure a caller can tell apart.
  [[noreturn]] void fail(const std::string& code, const std::string& reason) {
    failureCode_ = code;
    stop(reason);
  }

  void writeLines(
      const std::string& path,
      const std::vector<std::string>& lines,
      const char* what) {
    if (path.empty()) {
      return;
    }
    std::ofstream file(path, std::ios::trunc);
    for (const auto& line : lines) {
      file << line << '\n';
    }
    file.flush();
    if (!file && failure_.empty()) {
      failureCode_ = "output";
      failure_ = fmt::format("Cannot write the file of {}: {}", what, path);
    }
  }

  static bool isPrimaryDesign(const TpcdsCellConfig& config) {
    return config.arms == "ABD" && config.numSets == 1 &&
        config.sourceName == "imc" && config.numRepeats == 0 &&
        config.targetNanos == 250'000'000 && config.input == "memory" &&
        !config.dataCache && config.idleScope == "arm" &&
        config.oneIn == 64 && config.planPath.empty() &&
        !config.referencePath.empty();
  }

  std::string designLabel() const {
    if (config_.selective != "off")
      return "C60";
    if (config_.compact)
      return "compact";
    if (config_.rdpmc)
      return "rdpmc";
    if (config_.screen) return "screen";
    if (paired_) {
      return "paired";
    }
    return isPrimaryDesign(config_) ? "primary" : "exploratory";
  }

  void validate() {
    if (config_.paired && !paired_) {
      stop("Paired protocol requires the paired counter source");
    }
    if (paired_ &&
        (config_.arms != "ABD" || config_.numSets != 1 || config_.oneIn != 64 ||
         config_.numRepeats != 12 || config_.numWarmupRuns != 1 ||
         config_.idleMillis != 200 || config_.targetNanos != 250000000 ||
         config_.idleScope != "arm" || config_.maxCallRecords <= 0 ||
         !config_.imcGroups.empty() || config_.input != "memory" ||
         config_.dataCache || !config_.planPath.empty() ||
         config_.referencePath.empty() || config_.dumpResults != "all" ||
         (config_.sourceName == "imc" &&
          (config_.cpu != 2 || config_.node != 0 || config_.packageId != 0 ||
           config_.expectImcs != 8 || !config_.secondScheduler ||
           config_.layout != "group")))) {
      stop("Incompatible paired TPC-DS flags. Use the frozen protocol.");
    }
    if (config_.arms.empty() ||
        config_.arms.find_first_not_of("ABD") != std::string::npos ||
        std::set<char>(config_.arms.begin(), config_.arms.end()).size() !=
            config_.arms.size()) {
      stop("The arms must be some of A, B and D, each once: " + config_.arms);
    }
    for (const auto& diagnostic : config_.diagnostics) {
      if (diagnostic != "C") {
        stop("Unknown diagnostic: " + diagnostic);
      }
    }
    if (config_.callRecordModes.find_first_not_of(paired_ ? "CDI" : "CD") !=
        std::string::npos) {
      stop(
          "Call records can be kept in arms C and D only: " +
          config_.callRecordModes);
    }
    if (config_.input != "memory" && config_.input != "file") {
      stop("The input must be 'memory' or 'file': " + config_.input);
    }
    if (config_.idleScope != "arm" && config_.idleScope != "execution") {
      stop("The idle scope must be 'arm' or 'execution': " + config_.idleScope);
    }
    if (config_.dumpResults != "all" && config_.dumpResults != "first" &&
        config_.dumpResults != "none") {
      stop(
          "The rows to write must be 'all', 'first' or 'none': " +
          config_.dumpResults);
    }
    if (config_.numSets <= 0 || config_.oneIn == 0 || config_.idleMillis < 0 ||
        config_.numWarmupRuns < 0 || config_.numDiagnosticArms < 0 ||
        config_.numRepeats < 0 || config_.targetNanos <= 0 ||
        config_.numCalibrationRuns <= 0 ||
        config_.numSampleCostIterations <= 0 || config_.maxCallRecords < 0) {
      stop("A count or length of the configuration is out of range");
    }
    if ((!config_.callRecordModes.empty() || config_.dumpResults != "none") &&
        config_.outputPath.empty()) {
      stop("Call records and rows need an output file");
    }
    if (config_.dataPath.empty()) {
      stop("The cell needs the directory of the tables");
    }
    const bool live = config_.sourceName == "imc";
    if (live &&
        (config_.cpu < 0 || config_.node < 0 || config_.packageId < 0)) {
      stop(
          "A cell over the counters of the host must name its CPU, NUMA node "
          "and package: --memory_traffic_cpu, --memory_traffic_node, "
          "--memory_traffic_package_id");
    }
  }

  // Validates the configuration, places the thread, makes the plan, loads
  // the input and the references, describes the counters and times the
  // source. Takes no sample that an execution uses.
  void setUp() {
    validate();
    if (!config_.callRecordModes.empty()) {
      callsPath_ = config_.outputPath + ".calls.jsonl";
    }
    if (config_.dumpResults != "none") {
      resultsPath_ = config_.outputPath + ".results.jsonl";
    }
    rootSeed_ = config_.seed;
    if (rootSeed_ == 0) {
      std::random_device device;
      rootSeed_ =
          (static_cast<uint64_t>(device()) << 32) ^ device() ^ nowNanos();
      if (rootSeed_ == 0) {
        rootSeed_ = 1;
      }
    }
    orders_ = paired_
        ? kPairedOrders
        : blockOrders(config_.arms, config_.numSets, config_.blockSeed);

    if (config_.rdpmc) {
      checkCounters();
      orders_ = {
          "RMG",
          "GMR",
          "MRG",
          "RGM",
          "GRM",
          "MGR",
          "SMG",
          "GMS",
          "MSG",
          "SGM",
          "GSM",
          "MGS"};
      rd_ = std::make_unique<rd::Session>(
          paired_->groups,
          [this](const folly::dynamic& r) { write(r); },
          config_.r2);
      rd_->open(config_.outputPath);
      if (config_.compact) {
        orders_.assign(rd::kCompactOrders + 1, std::end(rd::kCompactOrders));
        rd_->compact = std::make_shared<rd::Compact>();
      }
    }
    if (config_.screen) {
      orders_ = {"MPBF", "BMFP", "FBPM", "PFMB"};
    }
    // The counters, which were opened before the cell was made, and the
    // placement, before any input page is touched.
    if (paired_) {
      describePaired();
    } else if (config_.selective != "live") {
      describeCounters();
    }
    place();
    parseImcGroups();
    const auto imcMap =
        config_.imcGroups.empty() ? folly::dynamic(nullptr) : measureImcMap();

    makePlan();
    readSql();
    readReferences();
    loadInput();

    folly::dynamic header = folly::dynamic::object;
    header["record"] = "header";
    header["schema"] = 3;
    header["cell"] = "tpcds";
    header["query"] = config_.statement.query;
    header["statement"] = config_.statement.statement;
    header["statement_id"] = config_.statement.id();
    header["sql_file"] = sqlFile_.empty() ? folly::dynamic(nullptr) : sqlFile_;
    header["sql_file_sha256"] =
        sqlFileSha256_.empty() ? folly::dynamic(nullptr) : sqlFileSha256_;
    header["sql_statements_in_file"] = numSqlStatements_;
    header["sql_statement_sha256"] = sqlStatementSha256_.empty()
        ? folly::dynamic(nullptr)
        : sqlStatementSha256_;
    header["plan_source"] = plan_.source;
    header["plan_file"] =
        plan_.file.empty() ? folly::dynamic(nullptr) : plan_.file;
    header["plan_fingerprint"] = fingerprint_;
    header["plan_notes"] =
        folly::dynamic::array(plan_.notes.begin(), plan_.notes.end());
    header["execution_mode"] = "serial";
    header["data_path"] = config_.dataPath;
    header["input"] = config_.input;
    header["input_state"] = "warm";
    header["input_note"] =
        "The compressed Parquet files are read into memory of the process "
        "before the first execution and every execution reads the same "
        "bytes. Nothing is evicted between executions, and nothing here says "
        "which reads are served by the caches of the CPU and which by "
        "memory: compare input_bytes with last_level_cache_bytes.";
    header["input_bytes"] = number(inputBytes_);
    header["last_level_cache"] = lastLevelCache_;
    header["last_level_cache_bytes"] = lastLevelCacheBytes_ == 0
        ? folly::dynamic(nullptr)
        : folly::dynamic(number(lastLevelCacheBytes_));
    header["input_files"] = inputRecords_;
    header["input_pages_check"] = inputPagesCheck_;
    header["scan_nodes"] = scanRecords_;
    header["data_cache"] = config_.dataCache;
    {
      folly::dynamic reader = folly::dynamic::object;
      reader["file_format"] = "parquet";
      reader["reader"] = "velox native Parquet reader";
      reader["connector_io_executor"] = nullptr;
      reader["connector_config"] = folly::dynamic::object;
      reader["query_config"] = folly::dynamic::object;
      reader["query_executor"] = nullptr;
      reader["async_data_cache"] = config_.dataCache;
      reader["splits"] = "one per file, the whole file, added before the clock";
      reader["note"] =
          "The connectors of the scans have no I/O executor, so no split is "
          "prepared and no column loaded ahead on another thread. The query "
          "and connector configurations are the defaults: nothing is set. "
          "other_threads_cpu_ns of an execution is the CPU time the other "
          "threads of the process took while it ran.";
      const core::QueryConfig queryConfig{{}};
      reader["preferred_output_batch_bytes"] =
          number(queryConfig.preferredOutputBatchBytes());
      reader["preferred_output_batch_rows"] =
          queryConfig.preferredOutputBatchRows();
      reader["max_output_batch_rows"] = queryConfig.maxOutputBatchRows();
      reader["spill_enabled"] = queryConfig.spillEnabled();
      header["reader"] = reader;
    }
    header["reference"] = referenceRecord();
    header["reference_row_count"] = rowCount_.has_value()
        ? folly::dynamic(*rowCount_)
        : folly::dynamic(nullptr);
    header["row_counts_file"] = config_.rowCountsPath.empty()
        ? folly::dynamic(nullptr)
        : config_.rowCountsPath;
    header["arms"] = config_.arms;
    header["sets"] = config_.numSets;
    header["design"] = designLabel();
    header["block_seed"] = folly::to<std::string>(config_.blockSeed);
    header["block_orders"] =
        folly::dynamic::array(orders_.begin(), orders_.end());
    header["root_seed"] = folly::to<std::string>(rootSeed_);
    header["seed_note"] =
        "Arm D: arm_seed = mix(root_seed + G * (block + 1000)) and d_seed = "
        "mix(arm_seed + G * (repeat + 1)), in 64-bit arithmetic, where G is "
        "0x9e3779b97f4a7c15 and mix is the finalizer of splitmix64. Warm-ups "
        "have blocks below zero, diagnostics blocks from 10000.";
    header["sample_one_in"] = config_.oneIn;
    header["repeats_flag"] = config_.numRepeats;
    header["target_ns"] = config_.targetNanos;
    header["calibration_runs"] = config_.numCalibrationRuns;
    header["warmup_runs"] = config_.numWarmupRuns;
    header["diagnostics"] = folly::dynamic::array(
        config_.diagnostics.begin(), config_.diagnostics.end());
    header["diagnostic_arms"] = config_.numDiagnosticArms;
    header["idle_scope"] = config_.idleScope;
    header["dump_results"] = config_.dumpResults;
    header["results_file"] =
        resultsPath_.empty() ? folly::dynamic(nullptr) : resultsPath_;
    header["call_record_modes"] = config_.callRecordModes;
    header["max_call_records"] = config_.maxCallRecords;
    header["calls_file"] =
        callsPath_.empty() ? folly::dynamic(nullptr) : callsPath_;
    header["imc_groups"] = config_.imcGroups.empty()
        ? folly::dynamic(nullptr)
        : folly::dynamic(config_.imcGroups);
    header["imc_map"] = imcMap;
    addPlacement(header);
    header["clock_note"] =
        "inner_wall_ns runs from before the first Task::next() to after the "
        "one that returns no rows, the same in every arm. primary_wall_ns "
        "also holds the two boundary samples in every arm but A. The task is "
        "made and its splits are added before both clocks; the rows are "
        "counted, hashed and compared after the last boundary sample.";
    header["result_note"] =
        "typed_sha256 hashes the columns and the typed rows; the canonical "
        "digests hash the rows as the reference files write them. See "
        "result_schema in the file of rows.";
    {
      folly::dynamic costs = folly::dynamic::object;
      costs["A"] =
          "No listener, so nothing per call. Two boundary samples per "
          "execution, taken by the harness outside of the primary clock.";
      costs["B"] =
          "No listener, so nothing per call. Two boundary samples per "
          "execution, inside of the primary clock.";
      costs["D"] =
          "Per call: the listener hook, its bookkeeping and one draw. Per "
          "selected call: two samples. Two boundary samples per execution, "
          "inside of the primary clock.";
      costs["C"] =
          "Diagnostic. Per call: the listener hook, its bookkeeping and two "
          "samples. Two boundary samples per execution, inside of the "
          "primary clock.";
      header["mode_costs"] = costs;
    }
    if (paired_) {
      header["schema"] = 4;
      header["arms"] = "ABDI";
      header["sets"] = 3;
      header["block_seed"] = nullptr;
      header["calibration_runs"] = 0;
      header["seed_note"] =
          "D/I share executionSeed(armSeed(root_seed XOR (query << 32), block), repeat)";
      header["boundary_order"] = folly::dynamic::array("imc", "b2cmi");
      header["mode_costs"]["I"] = "Same as D with IMC at selected calls";
      header["num_imcs"] = 8;
      header["num_b2cmis"] = 8;
      header["num_counters"] = 64;
    }
    if (config_.screen) {
      header["schema"] = 5;
      header["design"] = "screen";
      header["marker_capacity"] = config_.maxCallRecords;
      header["sweep_capacity"] = 16384;
      header["arms"] = "BMPF";
      header["sets"] = 1;
      header["num_counters"] = 48;
      header["reader_cpu"] = FLAGS_memory_traffic_tpcds_reader_cpu;
      header["period_ns"] = number(FLAGS_memory_traffic_tpcds_period_ns);
      header["sample_one_in"] = 1;
      header["seed_note"] = "all calls in M and F";
      header["mode_costs"] =
          folly::dynamic::object("B", "direct timed boundaries")(
              "M", "B plus markers")("P", "B plus polling")("F", "B plus both");
      header["clock_note"] =
          "Timed direct boundaries, RAW collector and markers";
      reader_ = std::make_unique<pilot::Collector>(
          paired_->groups,
          FLAGS_memory_traffic_tpcds_reader_cpu,
          FLAGS_memory_traffic_tpcds_period_ns);
      markers_ = std::make_shared<pilot::Markers>(config_.maxCallRecords);
      for (auto* file : {&sweeps_, &marks_})
        file->exceptions(std::ios::failbit | std::ios::badbit);
      sweeps_.open(config_.outputPath + ".sweeps");
      marks_.open(config_.outputPath + ".markers");
    }
    if (rd_) {
      header["schema"] = 6;
      if (config_.r2)
        header["event_set"] = "R2";
      header["arms"] = "GMR/GMS";
      header["num_counters"] = 52;
      header["calls_file"] = config_.outputPath + ".calls";
      header["mode_costs"] = folly::dynamic::object("G", "boundaries")(
          "M", "markers")("R", "all")("S", "one in 64");
      if (config_.compact) {
        setCompactHeader(header);
      }
      header["boundary_order"] = "IMC B2CMI core drain core B2CMI IMC";
      header["seed_note"] = "executionSeed(armSeed(root,execution),0)";
      header["clock_note"] = "CLOCK_MONOTONIC_RAW ns";
    }
    if (config_.selective != "off") {
      header["schema"] = 60;
      header["design"] = "C60";
      header["arms"] = "GCDT";
      header["warmup_runs"] = 8;
      header["repeats_flag"] = 8;
      header["block_orders"] = folly::dynamic::array;
      for (auto& order : rd::c60::orders())
        header["block_orders"].push_back(order);
      header["block_seed"] = folly::dynamic::array(6001, 6002);
      header["sample_one_in"] = nullptr;
      header["clock_note"] = "RAW wall, " + config_.selective + " service";
      header["mode_costs"] = "G detached, C compact, D selected, T trace";
      header["seed_note"] = "C60 SHA256/SplitMix64";
      header["event_set"] = config_.selective == "live" ? "R2" : "fake R2";
      header["num_counters"] = 4;
      header["metadata"] = folly::dynamic::array;
      for (auto& pipeline : rd::c60::metadata)
        for (auto& op : pipeline)
          if (!op.node.empty())
            header["metadata"].push_back(
                folly::dynamic::array(
                    std::string(op.node), std::string(op.type)));
    }
    write(header);
    {
      folly::dynamic record = folly::dynamic::object;
      record["record"] = "plan";
      record["plan_fingerprint"] = fingerprint_;
      record["plan"] = plan_.plan->toString(true, true);
      record["nodes"] = planNodes_;
      write(record);
    }
    if (config_.selective != "off")
      return;
    writeCounters();

    // Stops that need the records above to be understood.
    checkCounters();
    if (rd_)
      return;
    if (paired_) {
      pairedCost();
    } else {
      measureSampleCost();
    }
  }

  static void listNodes(const core::PlanNodePtr& node, folly::dynamic& nodes) {
    folly::dynamic entry = folly::dynamic::object;
    entry["plan_node"] = node->id();
    entry["name"] = std::string(node->name());
    folly::dynamic sources = folly::dynamic::array;
    for (const auto& source : node->sources()) {
      sources.push_back(source->id());
    }
    entry["sources"] = sources;
    nodes.push_back(entry);
    for (const auto& source : node->sources()) {
      listNodes(source, nodes);
    }
  }

  void makePlan() {
    try {
      TpcdsPlans plans(kConnectorId, pool_);
      plans.readTables(config_.dataPath);
      if (!config_.planPath.empty()) {
        plan_ = TpcdsPlans::load(config_.statement, config_.planPath, pool_);
      } else if (!TpcdsPlans::supported(config_.statement)) {
        fail(
            "no_plan",
            "No plan is written for statement: " + config_.statement.id());
      } else {
        plan_ = plans.plan(config_.statement);
      }
      std::sort(
          plan_.scans.begin(),
          plan_.scans.end(),
          [](const auto& a, const auto& b) { return a.id < b.id; });
      std::set<core::PlanNodeId> scanIds;
      for (const auto& scan : plan_.scans) {
        VELOX_USER_CHECK(
            !scan.id.empty() && scanIds.insert(scan.id).second,
            "Missing or duplicate scan ID: {}",
            scan.id);
      }
      fingerprint_ = TpcdsPlans::fingerprint(plan_.plan);
      if (config_.compact && fingerprint_ !=
          "b4097cf1e83ea5844b952a977423949a0f42738a87d912f9c5e4c88cca03dc3d")
        stop("Changed compact plan");
      for (const auto& scan : plan_.scans) {
        tableFiles_[scan.table] = plans.files(scan.table);
      }
    } catch (const VeloxException& e) {
      fail("plan_error", "The plan cannot be made: " + e.message());
    }
    listNodes(plan_.plan, planNodes_);
    for (const auto& scan : plan_.scans) {
      auto connector = connector::ConnectorRegistry::tryGet(scan.connectorId);
      if (connector == nullptr) {
        connector = connector::hive::HiveConnectorFactory().newConnector(
            scan.connectorId,
            std::make_shared<config::ConfigBase>(
                std::unordered_map<std::string, std::string>()));
        connector::ConnectorRegistry::global().insert(
            scan.connectorId, connector);
        ownedConnectors_.insert(scan.connectorId);
      }
      if (connector->ioExecutor() != nullptr) {
        fail(
            "plan_error",
            "The connector of a scan must not have an I/O executor: " +
                scan.connectorId);
      }
    }
  }

  void readSql() {
    if (config_.sqlPath.empty()) {
      return;
    }
    sqlFile_ = fmt::format("{}/{}.sql", config_.sqlPath, config_.statement.query);
    const auto text = readText(sqlFile_);
    if (!text.has_value()) {
      fail("reference_error", "Cannot read the SQL file: " + sqlFile_);
    }
    sqlFileSha256_ = sha256Hex(*text);
    const auto statements = splitSqlStatements(*text);
    numSqlStatements_ = statements.size();
    if (numSqlStatements_ !=
        TpcdsStatement::numStatements(config_.statement.query)) {
      fail(
          "reference_error",
          fmt::format(
              "The SQL file must hold {} statements: {} holds {}",
              TpcdsStatement::numStatements(config_.statement.query),
              sqlFile_,
              numSqlStatements_));
    }
    sqlStatementSha256_ =
        sha256Hex(statements[config_.statement.statement - 1]);
  }

  void readReferences() {
    std::string error;
    if (!config_.referencePath.empty()) {
      Reference reference;
      const auto path = fmt::format(
          "{}/{}.json", config_.referencePath, config_.statement.id());
      if (!readReference(path, reference, error)) {
        fail("reference_error", error);
      }
      if (reference.id != config_.statement.id()) {
        fail(
            "reference_error",
            fmt::format(
                "The reference file must be of statement {}: {} is of {}",
                config_.statement.id(),
                path,
                reference.id));
      }
      if (!reference.selfConsistent) {
        fail(
            "reference_error",
            "The rows of the reference file do not hash to its "
            "ordered_sha256 or do not match its count: " +
                path);
      }
      if (!sqlFileSha256_.empty() && !reference.sqlSha256.empty() &&
          reference.sqlSha256 != sqlFileSha256_) {
        fail(
            "reference_error",
            fmt::format(
                "The reference file was made from another SQL file: it has "
                "sql_sha256 {}, {} has {}",
                reference.sqlSha256,
                sqlFile_,
                sqlFileSha256_));
      }
      reference_ = std::move(reference);
    }
    if (!config_.rowCountsPath.empty()) {
      rowCount_ = readRowCount(config_.rowCountsPath, config_.statement, error);
      if (!rowCount_.has_value()) {
        fail("reference_error", error);
      }
    }
  }

  folly::dynamic referenceRecord() const {
    if (!reference_.has_value()) {
      return nullptr;
    }
    folly::dynamic record = folly::dynamic::object;
    record["file"] = reference_->file;
    record["id"] = reference_->id;
    record["count"] = reference_->count;
    record["columns"] = reference_->columns;
    record["ordered_sha256"] = reference_->orderedSha256;
    record["multiset_sha256"] = reference_->multisetSha256;
    record["sql_sha256"] = reference_->sqlSha256.empty()
        ? folly::dynamic(nullptr)
        : reference_->sqlSha256;
    record["sql_sha256_checked"] =
        !sqlFileSha256_.empty() && !reference_->sqlSha256.empty();
    return record;
  }

  // Reads the manifest into a map from the last two parts of a path to its
  // digest.
  std::map<std::string, std::string> readManifest() {
    std::map<std::string, std::string> manifest;
    if (config_.manifestPath.empty()) {
      return manifest;
    }
    std::ifstream file(config_.manifestPath);
    if (!file) {
      fail("input_error", "Cannot read the manifest: " + config_.manifestPath);
    }
    std::string digest;
    std::string path;
    while (file >> digest >> path) {
      const std::filesystem::path parts(path);
      manifest
          [parts.parent_path().filename().string() + "/" +
           parts.filename().string()] = digest;
    }
    return manifest;
  }

  // Loads the files of the scanned tables, checks their digests and, for
  // input from memory, the node of every page that will be served.
  void loadInput() {
    const auto manifest = readManifest();
    if (config_.input == "memory") {
      PreloadedFiles::registerFileSystem();
    }
    for (const auto& [table, files] : tableFiles_) {
      for (const auto& source : files) {
        InputFile input;
        input.table = table;
        input.source = source;
        const auto name = table + "/" +
            std::filesystem::path(source).filename().string();
        std::string_view bytes;
        std::string content;
        if (config_.input == "memory") {
          input.path = fmt::format("{}/{}", PreloadedFiles::kScheme, name);
          std::string error;
          input.preloaded =
              PreloadedFiles::instance().load(input.path, source, error);
          if (input.preloaded == nullptr) {
            fail("input_error", error);
          }
          bytes = {input.preloaded->data, input.preloaded->size};
        } else {
          input.path = source;
          const auto text = readText(source);
          if (!text.has_value()) {
            fail("input_error", "Cannot read the file: " + source);
          }
          content = std::move(*text);
          bytes = content;
        }
        input.numBytes = bytes.size();
        input.sha256 = sha256Hex(bytes);
        if (!config_.manifestPath.empty()) {
          const auto it = manifest.find(name);
          if (it == manifest.end() || it->second != input.sha256) {
            fail(
                "input_error",
                fmt::format(
                    "The file does not match the manifest: {} has sha256 {}, "
                    "the manifest {}",
                    source,
                    input.sha256,
                    it == manifest.end() ? "no entry" : it->second));
          }
          input.manifestMatch = true;
        }
        inputBytes_ += input.numBytes;
        inputs_.push_back(std::move(input));
      }
    }
    inputPagesCheck_ = folly::dynamic::object;
    inputPagesCheck_["at_start"] = checkInputPages("at start");
    // One page per MiB of every preloaded file is looked up again before and
    // after every execution.
    const auto pageSize = static_cast<uint64_t>(sysconf(_SC_PAGESIZE));
    for (const auto& input : inputs_) {
      if (input.preloaded != nullptr) {
        for (uint64_t offset = 0; offset < input.numBytes; offset += 1 << 20) {
          checkedPages_.push_back(
              input.preloaded->data + (offset & ~(pageSize - 1)));
        }
      }
    }

    if (config_.compact) {
      std::map<std::string, std::string> actual;
      for (const auto& input : inputs_)
        actual.emplace(input.table, input.sha256);
      const std::map<std::string, std::string> expected{
          {"date_dim", "c4979cea2bb0da8fcdb80cfc1dc767a6053dabe1b5a86f8495875e965009351c"},
          {"item", "d85d22763ee74f5477fc3d36561a96749d61f714fb1562653ec061c56ecc349b"},
          {"store_sales", "b287e4ff83589075fcedbfa93ca9b6a1338b660691e02cad112656cb15d9f6f7"}};
      if (inputs_.size() != expected.size() || actual != expected)
        fail("input", "Changed compact SF1 inputs");
    }
    inputRecords_ = folly::dynamic::array;
    for (const auto& input : inputs_) {
      folly::dynamic record = folly::dynamic::object;
      record["table"] = input.table;
      record["path"] = input.path;
      record["source"] = input.source;
      record["bytes"] = number(input.numBytes);
      record["sha256"] = input.sha256;
      record["manifest_match"] = input.manifestMatch;
      inputRecords_.push_back(record);
    }
    scanRecords_ = folly::dynamic::array;
    for (const auto& scan : plan_.scans) {
      folly::dynamic record = folly::dynamic::object;
      record["plan_node"] = scan.id;
      record["table"] = scan.table;
      record["connector"] = scan.connectorId;
      record["splits"] = tableFiles_.at(scan.table).size();
      scanRecords_.push_back(record);
    }

    const auto cpu = config_.cpu >= 0 ? config_.cpu : std::max(0, currentCpu());
    const auto size = readText(
        sysfs(fmt::format("devices/system/cpu/cpu{}/cache/index3/size", cpu)));
    if (size.has_value()) {
      lastLevelCache_ = folly::trimWhitespace(*size).str();
      const auto digits = lastLevelCache_.asString();
      try {
        uint64_t scale{1};
        auto number = digits;
        if (number.ends_with("K")) {
          scale = 1 << 10;
          number.pop_back();
        } else if (number.ends_with("M")) {
          scale = 1 << 20;
          number.pop_back();
        }
        lastLevelCacheBytes_ = folly::to<uint64_t>(number) * scale;
      } catch (const std::exception&) {
        lastLevelCacheBytes_ = 0;
      }
    }
  }

  // Looks up the node of every page of the bytes the preloaded files serve
  // and stops if one is elsewhere. Returns what it checked: null if the
  // input is read from the file system, whose pages belong to the kernel.
  folly::dynamic checkInputPages(const std::string& when) const {
    if (config_.input != "memory") {
      return nullptr;
    }
    folly::dynamic result = folly::dynamic::object;
    const auto pageSize = static_cast<uint64_t>(sysconf(_SC_PAGESIZE));
    uint64_t numPages{0};
    for (const auto& input : inputs_) {
      // The address and size the reader copies from.
      const auto* file = PreloadedFiles::instance().find(input.path);
      VELOX_CHECK_NOT_NULL(file);
      checkOnNode(
          file->data,
          file->size,
          config_.node,
          fmt::format("the preloaded file of {} {}", input.table, when));
      numPages += (file->size + pageSize - 1) / pageSize;
    }
    const bool checked = config_.node >= 0 && !config_.skipPageCheck;
    result["pages"] = number(numPages);
    result["node"] = checked ? folly::dynamic(config_.node) : nullptr;
    result["all_on_node"] = checked ? folly::dynamic(true) : nullptr;
    return result;
  }

  static ModeKind kindOf(char mode) {
    switch (mode) {
      case 'A':
        return ModeKind::kDetachedOutside;
      case 'G':
      case 'R':
      case 'S':
      case 'M':
      case 'P':
      case 'F':
      case 'B':
        return ModeKind::kDetachedInside;
      case 'C':
      case 'I':
      case 'D':
        return ModeKind::kSelective;
      default:
        VELOX_UNREACHABLE();
    }
  }

  ArmSpec armFor(char mode, int32_t block, int32_t numRepeats) const {
    ArmSpec arm;
    arm.mode = std::string(1, mode);
    arm.kind = config_.compact ? ModeKind::kDetachedInside : kindOf(mode);
    arm.block = block;
    arm.numRepeats = numRepeats;
    if (mode == 'D' || mode == 'I') {
      const auto salt =
          paired_ ? static_cast<uint64_t>(config_.statement.query) << 32 : 0;
      arm.seed = armSeed(rootSeed_ ^ salt, block);
    }
    return arm;
  }

  void runControls() {
    using namespace rd;
    validate();
    checkCounters();
    rd_ = std::make_unique<Session>(
        paired_->groups, [this](const D& r) { write(r); }, config_.r2);
    auto& session = *rd_;
    auto& group = session.group;
    describePaired();
    place();
    D header =
        D::object("record", "header")("schema", 6)("design", "controls")(
            "source", config_.sourceName)("measured_cpu", 2)("node", 0)(
            "package", 0)("lines", Kernel::lines)(
            "store_bits", group.fake ? 256 : 512);
    if (config_.r2)
      header["event_set"] = "R2";
    write(header);
    writeCounters();
    std::vector<Snap> snaps(2500);
    for (int round = 0; round < 6; round++) {
      session.check("calibration_before", round);
      size_t n = 0;
      for (auto& x : snaps) {
        x = group.snap();
        ++n;
        if (!x.valid())
          break;
      }
      for (size_t i = 0; i < n; i++) {
        write(
            D::object("record", "calibration")("round", round)("index", i)(
                "core", folly::parseJson(snapshot(group, snaps[i]))));
        if (!snaps[i].valid())
          stop("Calibration read failed");
      }
      session.check("calibration_after", round);
    }
    const auto alloc = rd::now();
    Kernel kernel(group.fake);
    auto* data = kernel.data.get();
    std::fill_n(data, Kernel::lines * 8, 1);
    write(
        D::object("record", "allocation")("begin", alloc)("end", rd::now())(
            "bytes", Kernel::bytes));
    for (int pat = 0; pat < 9; pat++)
      for (int block = 0; block < 6; block++) {
        std::string order = block % 2 ? "RG" : "GR";
        for (char mode : order) {
          int id = numExecutions_;
          D labels = D::object("pattern", patterns[pat])("execution", id)(
              "block", block)("order", order)("mode", std::string(1, mode));
          session.check("arm_before", id);
          armIdle(labels, "before");
          U init = 11 + 2 * id, value = init + 1;
          auto setup = rd::now();
          if (pat < 7) {
            std::fill_n(data, Kernel::lines * 8, init);
            if (pat == 6) {
              if (kernel.work(6, value) != Kernel::expected(6, init))
                stop("Warm priming failed");
            } else
              evict(data, Kernel::bytes);
          }
          auto placed = rd::now();
          checkOnNode(data, Kernel::bytes, 0, "controls");
          auto placedEnd = rd::now();
          auto before = checkPlacement("before control");
          session.check("run_before", id);
          auto activity = readActivity();
          rusage f[2]{}, z[2]{};
          Window w;
          Snap a{}, b{};
          faults(f);
          U process = processCpuNanos(), cpu = threadCpuNanos();
          w.start(session.groups, group);
          if (mode == 'R')
            a = group.snap();
          U sum = kernel.work(pat, value);
          if (mode == 'R')
            b = group.snap();
          w.finish(session.groups, group);
          U cpuEnd = threadCpuNanos(), processEnd = processCpuNanos();
          faults(z);
          auto activityEnd = readActivity();
          auto r = w.describe(group);
          for (const auto& [k, v] : labels.items())
            r[k] = v;
          r["record"] = "control";
          r["setup"] = D::array(setup, placed, placedEnd);
          r["placement_before"] = before;
          r["placement_after"] = checkPlacement("after control");
          r["cpu_activity"] = activityDelta(activity, activityEnd);
          r["thread_cpu_ns"] = cpuEnd - cpu;
          r["process_cpu_ns"] = processEnd - process;
          for (int i : {0, 1})
            r[i ? "thread_faults" : "process_faults"] = D::array(
                z[i].ru_minflt - f[i].ru_minflt,
                z[i].ru_majflt - f[i].ru_majflt);
          if (mode == 'R')
            r["call"] = D::array(
                folly::parseJson(snapshot(group, a)),
                folly::parseJson(snapshot(group, b)));
          auto verifyBegin = rd::now();
          U words = pat >= 3 && pat <= 5 ? Kernel::lines * 8 : 0;
          U match = Kernel::mismatch(data, words, pat == 5, init, value);
          r["verify"] = D::array(verifyBegin, rd::now());
          r["lines"] = Kernel::lines;
          r["payload"] = pat >= 7
              ? 0
              : Kernel::lines * ((pat == 0 || pat == 3 || pat == 4) ? 64 : 8);
          r["initial"] = init;
          r["written"] = value;
          r["sum"] = sum;
          r["expected"] = Kernel::expected(pat, init);
          r["words"] = words;
          r["matched"] = match;
          bool ok = w.valid() && (mode == 'G' || (a.valid() && b.valid())) &&
              words == match && sum == Kernel::expected(pat, init);
          r["valid"] = ok;
          write(r);
          session.check("run_after", id);
          if (!ok)
            stop("Control read or verification failed");
          armIdle(labels, "after");
          session.check("arm_after", id);
          ++numExecutions_;
          ++numArms_;
        }
      }
    completed_ = true;
  }

  void runAll() {
    if (rd_) {
      numRepeats_ = 12;
      for (int series = 0; series < (config_.compact ? 1 : 2); ++series) {
        series_ = series ? "secondary" : "primary";
        for (int block = -1; block < 6; ++block) {
          std::string order = block >= 0
              ? orders_[6 * series + block]
              : (config_.compact ? rd::kCompactOrders[0]
                                 : (series ? "GMS" : "GMR"));
          for (int pos = 0; pos < 3; ++pos) {
            auto arm = armFor(order[pos], block, block < 0 ? 1 : 12);
            arm.phase = block < 0 ? "warmup" : "primary";
            arm.position = pos;
            arm.order = order;
            runArm(arm);
          }
          if (!rd_->traces.empty() || !rd_->markers.empty() ||
              !rd_->counted.empty())
            stop("Missing matched trace");
        }
      }
      inputPagesCheck_["at_end"] = checkInputPages("at end");
      completed_ = true;
      return;
    }
    const auto modes = config_.screen ? "BMPF"
        : paired_                     ? "ABDI"
                                      : config_.arms;
    for (auto i = 0; i < config_.numWarmupRuns; ++i) {
      for (const char mode : modes) {
        auto arm = armFor(mode, -1 - i, 1);
        arm.phase = "warmup";
        arm.block = -1 - i;
        runArm(arm);
      }
    }
    if (paired_) {
      numRepeats_ = 12;
    } else {
      calibrate();
    }
    for (size_t block = 0; block < orders_.size(); ++block) {
      const auto& order = orders_[block];
      for (size_t position = 0; position < order.size(); ++position) {
        auto arm = armFor(order[position], block, numRepeats_);
        arm.phase = "primary";
        arm.position = position;
        arm.order = order;
        runArm(arm);
      }
    }
    for (const auto& diagnostic : config_.diagnostics) {
      for (auto i = 0; i < config_.numDiagnosticArms; ++i) {
        auto arm = armFor(diagnostic[0], 10'000 + i, numRepeats_);
        arm.phase = "diagnostic";
        arm.position = i;
        runArm(arm);
      }
    }
    inputPagesCheck_["at_end"] = checkInputPages("at end");
    completed_ = true;
  }

  // Finds the number of executions per arm: the flag, or from the median
  // time of executions of arm A, or of the first arm if A is not run.
  void calibrate() {
    folly::dynamic record = folly::dynamic::object;
    record["record"] = "calibration";
    record["target_ns"] = config_.targetNanos;
    if (config_.numRepeats > 0) {
      numRepeats_ = config_.numRepeats;
      record["override"] = true;
      record["mode"] = nullptr;
      record["inner_wall_ns"] = folly::dynamic::array;
      record["median_inner_wall_ns"] = nullptr;
    } else {
      const char mode =
          config_.arms.find('A') != std::string::npos ? 'A' : config_.arms[0];
      auto arm = armFor(mode, -100, config_.numCalibrationRuns);
      arm.phase = "calibration";
      auto nanos = runArm(arm);
      record["inner_wall_ns"] = numbers(nanos);
      std::sort(nanos.begin(), nanos.end());
      const auto median = nanos[nanos.size() / 2];
      numRepeats_ = repeatsFor(median, config_.targetNanos);
      record["override"] = false;
      record["mode"] = std::string(1, mode);
      record["median_inner_wall_ns"] = number(median);
    }
    record["repeats"] = numRepeats_;
    record["rule"] =
        "repeats = ceil(target_ns / median_inner_wall_ns), at least 1; the "
        "median is the upper one of an even number of executions";
    write(record);
  }

  folly::dynamic labels(const ArmSpec& arm) const {
    folly::dynamic result = folly::dynamic::object;
    if (rd_)
      result["series"] = series_;
    result["arm_index"] = numArms_;
    result["phase"] = arm.phase;
    result["block"] = arm.block;
    result["position"] = arm.position;
    result["mode"] = arm.mode;
    return result;
  }

  // Runs the executions of 'arm' with its idle windows and writes its
  // record. Returns the inner time of each execution.
  std::vector<uint64_t> runArm(const ArmSpec& arm) {
    if (reader_ && !pilot::topology(reader_->cpu))
      stop("Bad pilot arm placement");
    const bool idlePerArm = config_.idleScope == "arm";
    auto armLabels = labels(arm);
    if (rd_)
      rd_->check("arm_before", numArms_);
    if (idlePerArm) {
      armIdle(armLabels, "before");
    }
    std::map<std::string, rd::Irqs> interrupts;
    if (config_.compact)
      for (auto name : {"interrupts", "softirqs"})
        interrupts[name] = rd::readIrqs(std::string("/proc/") + name);
    std::vector<Execution> executions;
    std::vector<uint64_t> innerNanos;
    const auto firstExecution = numExecutions_;
    for (auto repeat = 0; repeat < arm.numRepeats; ++repeat) {
      if (!idlePerArm) {
        armLabels["execution"] = numExecutions_;
        armIdle(armLabels, "before");
      }
      executions.push_back(runExecution(arm, repeat));
      innerNanos.push_back(executions.back().innerNanos);
      if (!idlePerArm) {
        armIdle(armLabels, "after");
        armLabels.erase("execution");
      }
    }
    folly::dynamic interruptEvidence = folly::dynamic::object;
    for (auto& [name, before] : interrupts) {
      auto after = rd::readIrqs("/proc/" + name);
      if (before.size() != after.size())
        stop("Changed interrupt rows");
      auto& rows = interruptEvidence[name];
      rows = folly::dynamic::object;
      for (auto& [key, a] : before) {
        auto b = after.at(key);
        if (b < a)
          stop("Interrupt count reversal");
        rows[key] = folly::dynamic::array(a, b, b - a);
      }
    }
    if (idlePerArm) {
      armIdle(armLabels, "after");
    }

    if (rd_)
      rd_->check("arm_after", numArms_);
    auto record = labels(arm);
    record["record"] = "arm";
    if (config_.compact)
      record["cpu2"] = std::move(interruptEvidence);
    record["order"] = arm.order;
    record["design"] = designLabel();
    record["repeats"] = arm.numRepeats;
    record["first_execution"] = firstExecution;
    uint64_t totalInner{0};
    uint64_t totalPrimary{0};
    for (const auto& execution : executions) {
      totalInner += execution.innerNanos;
      totalPrimary += execution.primaryNanos;
    }
    record["inner_wall_ns"] = number(totalInner);
    record["primary_wall_ns"] = number(totalPrimary);
    record["reached_target"] =
        totalInner >= static_cast<uint64_t>(config_.targetNanos);
    if (arm.mode == "D" || arm.mode == "I") {
      record["arm_seed"] = folly::to<std::string>(arm.seed);
      folly::dynamic seeds = folly::dynamic::array;
      std::set<uint64_t> distinct;
      for (const auto& execution : executions) {
        seeds.push_back(folly::to<std::string>(execution.seed));
        distinct.insert(execution.seed);
        if (arm.mode == "D") {
          allSeeds_.insert(execution.seed);
        }
      }
      if (arm.mode == "D") {
        numSeeds_ += executions.size();
      }
      record["d_seeds"] = seeds;
      record["d_seeds_distinct"] = distinct.size() == executions.size();
      // Strata in which two executions of the arm selected the same calls
      // although their seeds differ. In a stratum with few calls that is
      // chance and no fault: it is counted, never rejected.
      int64_t numCompared{0};
      int64_t numSame{0};
      int64_t numDiffer{0};
      for (size_t i = 0; i + 1 < executions.size(); ++i) {
        for (size_t j = i + 1; j < executions.size(); ++j) {
          for (const auto& [key, selection] : executions[i].selections) {
            const auto other = executions[j].selections.find(key);
            if (other == executions[j].selections.end()) {
              continue;
            }
            ++numCompared;
            if (selection == other->second) {
              ++numSame;
            } else {
              ++numDiffer;
            }
          }
        }
      }
      record["strata_pairs_compared"] = numCompared;
      record["strata_pairs_with_same_selection"] = numSame;
      record["strata_pairs_with_different_selection"] = numDiffer;
    }
    write(record);
    if (reader_ && !pilot::topology(reader_->cpu))
      stop("Bad pilot arm placement");
    if (config_.compact)
      rd_->finishArm();
    ++numArms_;
    return innerNanos;
  }

  static folly::dynamic policy(const ArmSpec& arm, const Selection& selection) {
    folly::dynamic result = folly::dynamic::object;
    result["listener"] = "none";
    result["selection"] = "none";
    result["one_in"] = nullptr;
    result["certain_first"] = nullptr;
    result["seed"] = nullptr;
    if (arm.kind == ModeKind::kSelective) {
      result["listener"] = "SelectiveTrafficListener";
      if (selection.kind == SelectionKind::kAll) {
        result["selection"] = "all";
        result["one_in"] = 1;
      } else {
        result["selection"] = "random";
        result["one_in"] = selection.oneIn;
        result["certain_first"] = selection.certainFirst;
        result["seed"] = folly::to<std::string>(selection.seed);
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

  static uint64_t processCpuNanos() {
    timespec time;
    if (clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &time) != 0) {
      return 0;
    }
    return time.tv_sec * 1'000'000'000ULL + time.tv_nsec;
  }

  static int64_t numThreads() {
    std::ifstream file("/proc/self/status");
    std::string line;
    while (std::getline(file, line)) {
      if (line.starts_with("Threads:")) {
        return folly::to<int64_t>(folly::trimWhitespace(line.substr(8)));
      }
    }
    return -1;
  }

  struct SelectiveOutput {
    rd::c60::Saved saved;
    rd::Check before{}, afterGroup{};
  };

  // Keep the RAW stamp and all sink setup together for release inspection.
  [[gnu::noinline]] static uint64_t startSelectiveWall(
      folly::Optional<SelectiveOutput>& output) {
    auto begin = rd::now();
    std::atomic_signal_fence(std::memory_order_seq_cst);
    output.emplace();
    return begin;
  }

  // Outside every timed interval. Rehash the actual in-memory files served
  // by the connector. Perf IDs exist only between task-local open and close.
  void recordRegime(int block, const rd::D& groups) {
    using rd::D;
    auto field = [](const std::string& path) {
      auto value = readText(path);
      return value ? folly::trimWhitespace(*value).str() : std::string{};
    };
    auto siblings = cpuList("devices/system/cpu/cpu2/topology/thread_siblings_list");
    D state = D::array;
    for (auto cpu : siblings)
      if (cpu != 2)
        state.push_back(D::array(cpu, field(fmt::format(
            "/sys/devices/system/cpu/cpu{}/online", cpu))));
    std::ifstream sched("/proc/thread-self/sched");
    int64_t migrations = -1;
    for (std::string line; std::getline(sched, line);)
      if (line.starts_with("se.nr_migrations"))
        migrations = folly::to<int64_t>(
            folly::trimWhitespace(line.substr(line.find(':') + 1)));
    D inputs = D::object;
    for (auto& input : inputs_) {
      auto* file = PreloadedFiles::instance().find(input.path);
      VELOX_CHECK_NOT_NULL(file);
      inputs[input.table] = sha256Hex(std::string_view(
          reinterpret_cast<const char*>(file->data), file->size));
    }
    D events = D::array;
    for (int i = 0; i < 4; ++i)
      events.push_back(D::array(i, rd::r2Names[i], rd::r2Config[i], rd::r2Masks[i]));
    auto exe = readText("/proc/self/exe");
    write(D::object("record", "c60_regime")("block", block)(
        "placement", checkPlacement("C60 checkpoint"))("node", config_.node)(
        "siblings", state)("migrations", migrations)("tid", gettid())(
        "clock", "CLOCK_MONOTONIC_RAW")("clocksource", field(
            "/sys/devices/system/clocksource/clocksource0/current_clocksource"))(
        "binary", exe ? sha256Hex(*exe) : "")("inputs", inputs)(
        "events", events)("groups", groups)("raw", rd::now()));
  }

  void runSelective() {
    using namespace rd::c60;
    const bool script = config_.selective == "script";
    const Policy policy(FLAGS_memory_traffic_c60_map);
    std::ofstream binary;
    binary.exceptions(std::ios::badbit | std::ios::failbit);
    binary.open(config_.outputPath + ".bin", std::ios::binary);
    auto schedule = orders();
    unsigned taskId = 0;
    const bool live = config_.selective == "live";
    if (live)
      recordRegime(-2, rd::D::array);
    for (int b = -1; b < 48; b++) {
      rd::D groups = rd::D::array;
      for (char mode : schedule[b + 1]) {
        std::map<std::string, rd::Irqs> irq;
        for (auto name : {"interrupts", "softirqs"})
          irq[name] = rd::readIrqs(std::string("/proc/") + name);
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        for (int repeat = 0; repeat < 8; repeat++) {
          ++taskId;
          const char* stage = "setup";
          const auto inject = [&](const char* name) {
            return script && taskId == 25 &&
                FLAGS_memory_traffic_c60_fault == name;
          };
          folly::Optional<SelectiveOutput> output;
          std::shared_ptr<Listener> listener;
          uint64_t sequence = 0, issued = 0;
          rd::U ids[4];
          bool archived = false;
          try {
            std::vector<RowVectorPtr> results;
            auto placement = checkPlacement("before C60");
            auto activity = readActivity();
            rusage f[2]{}, z[2]{};
            faults(f);
            auto cpu = threadCpuNanos(), process = processCpuNanos();
            require(!inject("setup"), "injected setup");
            auto wall = startSelectiveWall(output);
            auto& [saved, before, afterGroup] = *output;
            require(wall && cpu && process, "UNRESOLVED initial clocks");

            {
              auto name = fmt::format("memory-traffic-tpcds-{}", taskId);
              auto ctx = core::QueryCtx::Builder()
                             .queryId(name)
                             .asyncDataCache(nullptr)
                             .build();
              auto task = Task::create(
                  name,
                  core::PlanFragment{plan_.plan},
                  0,
                  ctx,
                  Task::ExecutionMode::kSerial,
                  exec::Consumer{});
              for (auto& scan : plan_.scans) {
                for (auto& input : inputs_) {
                  if (input.table == scan.table)
                    task->addSplit(
                        scan.id,
                        exec::Split(
                            connector::hive::HiveConnectorSplitBuilder(
                                input.path)
                                .connectorId(scan.connectorId)
                                .fileFormat(dwio::common::FileFormat::PARQUET)
                                .build()));
                }
                task->noMoreSplits(scan.id);
              }

              if (mode != 'G') {
                listener = std::make_shared<Listener>(
                    policy, mode, taskId, b, repeat, script, !live);
                task->setOperatorCallListener(listener);
                if (mode != 'C')
                  require(
                      (before = listener->group.verify()).valid,
                      "before group");
              }
              stage = "drain";
              DriverClosure closure{task.get()};
              while (auto result = task->next()) {
                result->loadedVector();
                require(!inject("drain"), "injected drain");
                results.push_back(BaseVector::copy<RowVector>(*result, pool_));
              }
              stage = "close";
              closure.finish();
              stage = "deletion";
              deleteFinishedTask(task, std::chrono::seconds(2));
              if (listener) {
                // Task deletion can signal before the Task releases its
                // listener. Only accept synchronous destruction by this owner.
                stage = "ownership";
                auto held = inject(stage) ? listener : nullptr;
                require(listener.use_count() == 1, "C60 listener still shared");
                sequence = listener->seq;
                issued = listener->issued;
                stage = "final_group";
                if (mode != 'C') {
                  if (live)
                    std::copy_n(listener->group.ids, 4, ids);
                  afterGroup = listener->group.verify();
                  require(afterGroup.valid && !inject(stage), "after group");
                }
                stage = "publish";
                publish(*listener, saved);
                listener.reset();
              }
            }
            stage = "timing";
            auto end = rd::now();
            auto cpuEnd = threadCpuNanos(), processEnd = processCpuNanos();
            faults(z);
            auto activityEnd = readActivity();
            auto after = checkPlacement("after C60");
            require(wall && end > wall, "UNRESOLVED wall");
            require(
                cpuEnd > cpu && processEnd > process, "UNRESOLVED CPU samples");
            for (int i : {0, 1})
              require(
                  z[i].ru_minflt >= f[i].ru_minflt &&
                      z[i].ru_majflt >= f[i].ru_majflt,
                  "fault reversal");
            stage = "result";
            ResultText text(plan_.plan->outputType());
            for (auto& v : results)
              text.append(v);
            require(
                !inject(stage) && reference_ && text.numRows() == 38 &&
                    text.canonicalLines() == reference_->lines &&
                    text.canonicalOrderedSha256() ==
                        "87070d6c20497ea5578c0156822f73d4f1c3b669184d79e638eda1280709f6f8" &&
                    text.canonicalMultisetSha256() ==
                        "69d56e039ab81f3f6e695e66ddc3fe29a130542543f62799b4a8ac54e65bea02",
                "result");
            stage = "archive";
            if (inject(stage))
              binary.setstate(std::ios::badbit);
            archive(binary, saved);
            binary.flush();
            archived = true;
            stage = "record";
            rd::D record =
                folly::dynamic::object("record", "c60")("task", taskId)(
                    "block", b)("repeat", repeat)("mode", std::string(1, mode))(
                    "clock", config_.selective)(
                    "before", rd::packet(before.packet))(
                    "after", rd::packet(afterGroup.packet))("wall", end - wall)(
                    "raw_begin", wall)("raw_end", end)(
                    "thread_cpu", folly::dynamic::array(cpu, cpuEnd))(
                    "process_cpu", folly::dynamic::array(process, processEnd))(
                    "hash", saved.receipt.hash)("length", saved.receipt.length)(
                    "placement_before", placement)("placement_after", after)(
                    "cpu_activity", activityDelta(activity, activityEnd))(
                    "thread_cpu_ns", cpuEnd - cpu)(
                    "process_cpu_ns", processEnd - process)(
                    "thread_faults",
                    folly::dynamic::array(
                        z[1].ru_minflt - f[1].ru_minflt,
                        z[1].ru_majflt - f[1].ru_majflt))(
                    "process_faults",
                    folly::dynamic::array(
                        z[0].ru_minflt - f[0].ru_minflt,
                        z[0].ru_majflt - f[0].ru_majflt))("result_rows", 38)(
                    "ordered", text.canonicalOrderedSha256())(
                    "multiset", text.canonicalMultisetSha256());
            if (live && (mode == 'D' || mode == 'T')) {
              rd::D perf = rd::D::array;
              for (auto id : ids)
                perf.push_back(number(id));
              groups.push_back(rd::D::array(taskId, perf));
              record["perf_ids"] = perf;
              record["tid"] = gettid();
              record["checks"] = rd::D::array;
              for (auto* check : {&before, &afterGroup})
                record["checks"].push_back(rd::D::array(
                    check->cpu,
                    folly::parseJson(rd::snapshot(ids, check->a)),
                    folly::parseJson(rd::snapshot(ids, check->b))));
            }
            write(record);
            ++numExecutions_;
            ++numExecutionsByMode_[std::string(1, mode)];
            if (taskId == 1) {
              numResultRows_ = text.numRows();
              firstTypedSha256_ = text.typedSha256();
            }
          } catch (...) {
            // A partial primary write is never retried on the same stream.
            // Keep just the populated trace prefix in a separate failure file.
            if (listener && output) {
              auto& saved = output->saved;
              sequence = listener->seq;
              issued = listener->issued;
              if (!listener->trace.empty()) {
                saved.trace = std::move(listener->trace);
                saved.packets = std::move(listener->packets);
                saved.trace.resize(sequence);
                saved.packets.resize(issued);
              }
            }
            std::string location = output ? "primary" : "absent";
            if (output && !archived) {
              std::ofstream failed(
                  config_.outputPath + ".failed.bin", std::ios::binary);
              archive(failed, output->saved);
              failed.close();
              location = failed ? "sidecar" : "lost";
            }
            write(
                folly::dynamic::object("record", "c60_invalid")("task", taskId)(
                    "mode", std::string(1, mode))("stage", std::string(stage))(
                    "completed", numExecutions_)("sequence", sequence)(
                    "issued", issued)(
                    "trace_count", output ? output->saved.trace.size() : 0)(
                    "packet_count", output ? output->saved.packets.size() : 0)(
                    "bytes", output ? output->saved.bytes.size() : 0)(
                    "archive", location)(
                    "before",
                    output ? rd::packet(output->before.packet)
                           : folly::dynamic(nullptr))(
                    "after",
                    output ? rd::packet(output->afterGroup.packet)
                           : folly::dynamic(nullptr)));
            throw;
          }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        folly::dynamic evidence = folly::dynamic::object;
        for (auto& [name, counts] : irq) {
          auto after = rd::readIrqs("/proc/" + name);
          require(counts.size() == after.size(), "interrupt rows");
          evidence[name] = folly::dynamic::object;
          for (auto& [key, value] : counts) {
            require(after.at(key) >= value, "interrupt reversal");
            evidence[name][key] = after.at(key) - value;
          }
        }
        write(
            folly::dynamic::object("record", "c60_arm")("block", b)(
                "mode", std::string(1, mode))("cpu2", evidence));
        ++numArms_;
      }
      if (live)
        recordRegime(b, groups);
    }
    if (live)
      recordRegime(48, rd::D::array);
    inputPagesCheck_["at_end"] = checkInputPages("after C60");
    binary.close();
    numRepeats_ = 8;
    completed_ = true;
  }

  Execution runExecution(const ArmSpec& arm, int32_t repeat) {
    const auto executionIndex = numExecutions_;
    Execution execution;

    Selection selection;
    if (arm.mode == "C") {
      selection.kind = SelectionKind::kAll;
    } else if (arm.mode == "D" || arm.mode == "I") {
      selection.kind = SelectionKind::kRandom;
      selection.seed = executionSeed(arm.seed, repeat);
      selection.oneIn = config_.oneIn;
      // Never anything but the plain draw.
      selection.certainFirst = 0;
      execution.seed = selection.seed;
    }

    // A task and a query context of its own, without an executor and, unless
    // asked for, without a cache of file data.
    auto queryCtx =
        core::QueryCtx::Builder()
            .queryId(fmt::format("memory-traffic-tpcds-{}", executionIndex))
            .asyncDataCache(
                config_.dataCache ? cache::AsyncDataCache::getInstance()
                                  : nullptr)
            .build();
    auto task = Task::create(
        fmt::format("memory-traffic-tpcds-{}", executionIndex),
        core::PlanFragment{plan_.plan},
        0,
        queryCtx,
        Task::ExecutionMode::kSerial,
        exec::Consumer{});
    int64_t numSplits{0};
    for (const auto& scan : plan_.scans) {
      for (const auto& input : inputs_) {
        if (input.table != scan.table) {
          continue;
        }
        task->addSplit(
            scan.id,
            exec::Split(
                connector::hive::HiveConnectorSplitBuilder(input.path)
                    .connectorId(scan.connectorId)
                    .fileFormat(dwio::common::FileFormat::PARQUET)
                    .build()));
        ++numSplits;
      }
      task->noMoreSplits(scan.id);
    }
    for (auto& input : inputs_) {
      if (input.preloaded != nullptr) {
        input.preloaded->numReads = 0;
        input.preloaded->bytesServed = 0;
      }
    }

    std::shared_ptr<SelectiveTrafficListener> listener;
    const bool keepCalls =
        config_.callRecordModes.find(arm.mode) != std::string::npos;
    if (arm.kind == ModeKind::kSelective) {
      SelectiveTrafficListener::Options options;
      options.selection = selection;
      options.maxPipelines = 32;
      options.maxOperators = 64;
      if (keepCalls) {
        options.maxCallRecords = config_.maxCallRecords;
      }
      listener = std::make_shared<SelectiveTrafficListener>(source_, options);
      std::string reason;
      if (!SelectiveTrafficListener::attach(listener, *task, reason)) {
        stop("Cannot attach the listener: " + reason);
      }
    }

    if (paired_) {
      paired_->prepare(
          arm.mode == "I" ? 0 : 1, keepCalls ? config_.maxCallRecords : 0);
    }
    auto start = makeSnapshot();
    auto finish = makeSnapshot();
    std::vector<RowVectorPtr> results;
    results.reserve(64);
    std::string executionError;
    const auto drain = [&]() {
      if (paired_) {
        paired_->inDrain = true;
      }
      try {
        while (auto result = task->next()) {
          // Loads what a scan left to be loaded on first use, inside of the
          // clocks.
          result->loadedVector();
          results.push_back(std::move(result));
        }
      } catch (const std::exception& e) {
        executionError = e.what();
      }
      if (paired_) {
        paired_->inDrain = false;
      }
    };

    DriverClosure closure{rd_ ? task.get() : nullptr};
    std::unique_ptr<rd::Window> rw;
    if (rd_) {
      rw = std::make_unique<rd::Window>();
      execution.seed = executionSeed(armSeed(rootSeed_, executionIndex), 0);
      if (!allSeeds_.insert(execution.seed).second)
        stop("Repeated seed");
      ++numSeeds_;
      rd_->calls->reset(arm.mode[0], execution.seed);
      if (config_.compact && arm.mode == "C") {
        rd_->compact->reset();
        task->setOperatorCallListener(rd_->compact);
      } else if (arm.mode != "G") {
        task->setOperatorCallListener(rd_->calls);
      }
      if (!queryCtx->queryConfig().operatorTrackCpuUsage())
        stop("CPU tracking disabled");
      rd_->check("run_before", executionIndex);
    }
    const bool polling = reader_ && (arm.mode == "F" || arm.mode == "P");
    const bool marking = reader_ && (arm.mode == "F" || arm.mode == "M");
    if (reader_) {
      markers_->reset();
      if (marking)
        task->setOperatorCallListener(markers_);
    }
    pilot::Session session(polling ? reader_.get() : nullptr);
    uint64_t drainBegin{}, drainEnd{};
    const auto placementBefore = checkPlacement("before an execution");
    const auto activityBefore = readActivity();
    const auto numThreadsBefore = numThreads();
    const auto processCpuStart = processCpuNanos();

    // The primary clock runs from 'primaryStart' to 'primaryEnd' and the
    // inner clock, which is the same in every arm, from 'innerStart' to
    // 'innerEnd'.
    uint64_t primaryStart;
    uint64_t primaryEnd;
    uint64_t innerStart;
    uint64_t innerEnd;
    uint64_t cpuStart;
    uint64_t cpuEnd;
    struct rusage before[2]{}, after[2]{};
    if (reader_ || rd_)
      faults(before);
    switch (arm.kind) {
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
        if (rd_) {
          cpuStart = threadCpuNanos();
          rw->start(paired_->groups, rd_->group);
          drain();
          closure.finish();
          rw->finish(paired_->groups, rd_->group);
          cpuEnd = threadCpuNanos();
          primaryStart = rw->wall[0];
          primaryEnd = rw->wall[1];
          innerStart = rw->drain[0];
          innerEnd = rw->drain[1];
          break;
        }
        primaryStart = nowNanos();
        cpuStart = threadCpuNanos();
        take(start);
        if (polling)
          reader_->go = true;
        if (reader_)
          drainBegin = rawTime();
        innerStart = nowNanos();
        drain();
        innerEnd = nowNanos();
        if (reader_)
          drainEnd = rawTime();
        if (polling)
          session.finish();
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

    // Everything below is outside of every clock and after the last
    // boundary sample.
    if (reader_ || rd_)
      faults(after);
    const auto processCpuEnd = processCpuNanos();
    const auto numThreadsAfter = numThreads();
    const auto activityAfter = readActivity();
    const auto placementAfter = checkPlacement("after an execution");
    if (!rd_ && !executionError.empty()) {
      const bool cancelled =
          executionError.find("Cancelled") != std::string::npos ||
          executionError.find("Aborted") != std::string::npos;
      fail(
          cancelled ? "timeout" : "execution_error",
          "The query failed: " + executionError);
    }

    auto record = rd_ ? rw->describe(rd_->group)
        : paired_     ? paired_->boundaries()
                      : window(start, finish, "an execution");
    if (reader_ || rd_) {
      for (int i = 0; i < 2; ++i) {
        auto& f = record[i ? "thread_faults" : "process_faults"];
        f = folly::dynamic::array(
            after[i].ru_minflt - before[i].ru_minflt,
            after[i].ru_majflt - before[i].ru_majflt);
      }
    }
    if (reader_) {
      record["drain"] =
          folly::dynamic::array(number(drainBegin), number(drainEnd));
      record["markers"] = markers_->size;
      record["dropped_markers"] =
          markers_->dropped + markers_->foreign.load() + markers_->outstanding;
      pilot::describeSamples(
          record, polling ? reader_->size : 0, polling ? reader_->dropped : 0);
      if (polling) {
        reader_->save(sweeps_, executionIndex);
        record["overruns"] = reader_->overruns;
        record["reader_cpu_ns"] = number(reader_->cpuNs);
        record["stop_request"] = number(reader_->stopRequest);
        record["quiescent"] = number(reader_->stopped);
        record["handoff"] = number(reader_->handoff);
        record["last_publication"] = reader_->size
            ? number(reader_->history[reader_->size - 1].published)
            : 0;
        if (!reader_->placement)
          stop("Reader placement changed");
      }
      for (size_t j = 0; j < markers_->size; ++j) {
        auto& c = markers_->calls[j];
        marks_ << folly::toJson(
                      folly::dynamic::array(
                          executionIndex,
                          j,
                          number(c.start),
                          number(c.end),
                          c.pipeline,
                          c.op,
                          c.method,
                          c.plan,
                          number(c.ordinal),
                          c.threw))
               << '\n';
      }
      marks_.flush();
    }
    record["record"] = "run";
    if (paired_) {
      record["sample_family"] = listener
          ? folly::dynamic(familyName(paired_->selected))
          : folly::dynamic(nullptr);
    } else {
      record["group_bytes"] = groupBytes(record["counts"]);
    }
    record["execution"] = executionIndex;
    record["arm_index"] = numArms_;
    record["phase"] = arm.phase;
    record["block"] = arm.block;
    record["position"] = arm.position;
    record["order"] = arm.order;
    record["mode"] = arm.mode;
    record["repeat"] = repeat;
    record["repeats"] = arm.numRepeats;
    record["design"] = designLabel();
    record["policy"] = policy(arm, selection);
    if (marking) {
      record["policy"]["listener"] = "markers";
      record["policy"]["selection"] = "all";
      record["policy"]["one_in"] = 1;
    }
    record["root_seed"] = (arm.mode == "D" || arm.mode == "I")
        ? folly::dynamic(folly::to<std::string>(rootSeed_))
        : folly::dynamic(nullptr);
    record["arm_seed"] = (arm.mode == "D" || arm.mode == "I")
        ? folly::dynamic(folly::to<std::string>(arm.seed))
        : folly::dynamic(nullptr);
    record["d_seed"] = (arm.mode == "D" || arm.mode == "I")
        ? folly::dynamic(folly::to<std::string>(selection.seed))
        : folly::dynamic(nullptr);
    record["query"] = config_.statement.query;
    record["statement"] = config_.statement.statement;
    record["plan_fingerprint"] = fingerprint_;
    if (rd_) {
      record["series"] = series_;
      record["root_seed"] = std::to_string(rootSeed_);
      record["arm_seed"] = std::to_string(armSeed(rootSeed_, executionIndex));
      record["d_seed"] = std::to_string(execution.seed);
      record["policy"] = folly::dynamic::object("listener", arm.mode)(
          "one_in",
          arm.mode == "S"       ? 64
              : arm.mode == "R" ? 1
                                : 0);
    }
    record["execution_mode"] = std::string(Task::toName(task->executionMode()));
    record["primary_wall_ns"] = number(primaryEnd - primaryStart);
    record["inner_wall_ns"] = number(innerEnd - innerStart);
    record["thread_cpu_ns"] = number(cpuEnd - cpuStart);
    record["primary_start_ns"] = number(primaryStart);
    record["primary_end_ns"] = number(primaryEnd);
    record["inner_start_ns"] = number(innerStart);
    record["inner_end_ns"] = number(innerEnd);
    record["boundary_samples_in_primary_clock"] =
        arm.kind != ModeKind::kDetachedOutside;
    record["placement_before"] = placementBefore;
    record["placement_after"] = placementAfter;
    record["cpu_activity"] = activityDelta(activityBefore, activityAfter);
    if (paired_) {
      record["tight_loop_sampling_ns_median"] = folly::dynamic::object(
          "imc", number(pairedCosts_[0]))("b2cmi", number(pairedCosts_[1]));
      if (!reader_) record["family_snapshots"] = folly::dynamic::object("imc", 2)("b2cmi", 2);
    } else {
      record["tight_loop_sampling_ns_median"] = number(tightLoopMedianNanos_);
    }
    // Bounds: the process clock is read a little before and after the
    // thread clock, so this holds the harness's own reads of /proc as well.
    record["process_cpu_ns"] = number(processCpuEnd - processCpuStart);
    record["other_threads_cpu_ns"] =
        static_cast<int64_t>(processCpuEnd - processCpuStart) -
        static_cast<int64_t>(cpuEnd - cpuStart);
    record["threads_before"] = numThreadsBefore;
    record["threads_after"] = numThreadsAfter;
    execution.innerNanos = innerEnd - innerStart;
    execution.primaryNanos = primaryEnd - primaryStart;

    std::string stopCode;
    std::string stopReason;
    const auto flag = [&](const std::string& code, const std::string& reason) {
      if (stopReason.empty()) {
        stopCode = code;
        stopReason = reason;
      }
    };

    if (paired_ &&
        (!record["imc"]["valid"].asBool() ||
         !record["b2cmi"]["valid"].asBool())) {
      flag("measurement", "Invalid family boundary interval");
    }
    if (rd_) {
      if (!rd_->save(
              record, executionIndex, arm.block, repeat, task->taskId()) ||
          !rw->valid())
        flag("measurement", "Invalid markers, trace or window");
      if (!executionError.empty())
        flag("execution_error", executionError);
    }
    const auto stats = task->taskStats();
    if (!task->isFinished()) {
      flag("execution_error", "The task did not finish");
    }
    record["task_state"] = std::string(exec::taskStateString(task->state()));
    record["drivers"] = task->numTotalDrivers();
    record["splits"] = numSplits;
    record["splits_total"] = stats.numTotalSplits;
    record["splits_finished"] = stats.numFinishedSplits;
    if (stats.numTotalSplits != numSplits ||
        stats.numFinishedSplits != numSplits) {
      flag(
          "execution_error",
          fmt::format(
              "Every split must finish: {} added, {} known to the task, {} "
              "finished",
              numSplits,
              stats.numTotalSplits,
              stats.numFinishedSplits));
    }
    {
      folly::dynamic reads = folly::dynamic::array;
      for (const auto& input : inputs_) {
        if (input.preloaded == nullptr) {
          continue;
        }
        folly::dynamic entry = folly::dynamic::object;
        entry["table"] = input.table;
        entry["reads"] = number(input.preloaded->numReads);
        entry["bytes"] = number(input.preloaded->bytesServed);
        reads.push_back(entry);
        if (input.preloaded->numReads == 0 && (!config_.dataCache || executionIndex == 0)) {
          flag(
              "execution_error",
              "A preloaded file was not read: " + input.path);
        }
      }
      record["input_reads"] = reads;
    }

    folly::dynamic operators = folly::dynamic::array;
    folly::dynamic pipelines = folly::dynamic::array;
    struct OperatorIdentity {
      std::string type;
      std::string planNode;
    };
    std::map<std::pair<int32_t, int32_t>, OperatorIdentity> identities;
    // The last operator of each pipeline.
    std::map<int32_t, int32_t> lastOperators;
    uint64_t spilledBytes{0};
    for (size_t pipeline = 0; pipeline < stats.pipelineStats.size();
         ++pipeline) {
      int32_t numDrivers{0};
      for (const auto& operatorStats :
           stats.pipelineStats[pipeline].operatorStats) {
        folly::dynamic entry = folly::dynamic::object;
        entry["pipeline"] = pipeline;
        entry["operator"] = operatorStats.operatorId;
        if (rd_) {
          auto& o = operatorStats;
          entry["timing_counts"] = folly::dynamic::array(
              o.isBlockedTiming.count,
              o.getOutputTiming.count,
              o.addInputTiming.count,
              o.finishTiming.count);
          if (pipeline >= 32 || unsigned(o.operatorId) >= 64)
            flag("measurement", "Driver key overflow");
          else if (arm.mode != "G") {
            auto* n = arm.mode == "C"
                ? rd_->compact->ordinal[pipeline][o.operatorId]
                : rd_->calls->ordinal[pipeline][o.operatorId];
            if (n[1] != o.isBlockedTiming.count ||
                n[4] != o.addInputTiming.count ||
                n[5] + n[6] != o.finishTiming.count ||
                n[3] > o.getOutputTiming.count ||
                (o.operatorId != 0 && n[3] != o.getOutputTiming.count))
              flag("measurement", "Driver timing count mismatch");
          }
        }
        entry["operator_type"] = operatorStats.operatorType;
        entry["plan_node"] = operatorStats.planNodeId;
        entry["drivers"] = operatorStats.numDrivers;
        entry["driver"] = 0;
        entry["splits"] = operatorStats.numSplits;
        entry["input_rows"] = number(operatorStats.inputPositions);
        entry["output_rows"] = number(operatorStats.outputPositions);
        entry["output_batches"] = number(operatorStats.outputVectors);
        entry["raw_input_bytes"] = number(operatorStats.rawInputBytes);
        entry["spilled_bytes"] = number(operatorStats.spilledBytes);
        entry["peak_memory_bytes"] =
            number(operatorStats.memoryStats.peakTotalMemoryReservation);
        // Velox's own timers, which run in every arm and include the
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
        numDrivers = std::max<int32_t>(numDrivers, operatorStats.numDrivers);
        spilledBytes += operatorStats.spilledBytes;
        lastOperators[pipeline] = std::max<int32_t>(
            lastOperators[pipeline], operatorStats.operatorId);
        operators.push_back(entry);
        identities[{pipeline, operatorStats.operatorId}] = {
            operatorStats.operatorType, operatorStats.planNodeId};
      }
      folly::dynamic entry = folly::dynamic::object;
      entry["pipeline"] = pipeline;
      entry["drivers"] = numDrivers;
      entry["operators"] = stats.pipelineStats[pipeline].operatorStats.size();
      pipelines.push_back(entry);
      if (numDrivers != 1) {
        flag(
            "execution_error",
            fmt::format(
                "Every pipeline must have one driver: pipeline {} has {}",
                pipeline,
                numDrivers));
      }
    }
    record["operators"] = operators;
    record["pipelines"] = pipelines;
    record["spilled_bytes"] = number(spilledBytes);
    if (spilledBytes > 0) {
      flag("execution_error", "An operator spilled");
    }
    if (task->numTotalDrivers() != stats.pipelineStats.size()) {
      flag(
          "execution_error",
          fmt::format(
              "The task must have one driver per pipeline: {} drivers, {} "
              "pipelines",
              task->numTotalDrivers(),
              stats.pipelineStats.size()));
    }
    numOperators_ = operators.size();

    checkResult(arm, repeat, executionIndex, results, record, flag);
    if (rd_ &&
        (record["result_rows"] != 38 ||
         record["canonical_ordered_sha256"] !=
             "87070d6c20497ea5578c0156822f73d4f1c3b669184d79e638eda1280709f6f8" ||
         record["canonical_multiset_sha256"] !=
             "69d56e039ab81f3f6e695e66ddc3fe29a130542543f62799b4a8ac54e65bea02"))
      flag("result", "Q3.1 digest mismatch");

    std::vector<folly::dynamic> strata;
    uint64_t numSnapshots{2};
    if (listener != nullptr) {
      numSnapshots = listener->numSnapshots();
      const auto check = listener->check();
      if (!check.valid) {
        flag(
            "measurement",
            "The listener's run is not valid: " + check.invalidReason);
      }
      record["listener_valid"] = check.valid;
      record["listener_invalid_reason"] = check.invalidReason;
      const uint32_t weight =
          selection.kind == SelectionKind::kRandom ? selection.oneIn : 1;
      uint64_t numCalls{0};
      uint64_t numSelected{0};
      uint64_t numValid{0};
      uint64_t numUnsampledStrata{0};
      uint64_t numIncompleteStrata{0};
      uint64_t numOverlapped{0};
      uint64_t numDropped{0};
      uint64_t estimatedReadBytes{0};
      uint64_t estimatedWriteBytes{0};
      uint64_t estimatedNanos{0};
      uint64_t selectedReadBytes{0};
      uint64_t selectedWriteBytes{0};
      uint64_t selectedNanos{0};
      uint64_t enterSamplingNanos{0};
      uint64_t exitSamplingNanos{0};
      bool drawsReproduced{true};
      for (const auto& stratum : listener->strata()) {
        folly::dynamic entry = folly::dynamic::object;
        entry["record"] = "stratum";
        if (paired_) {
          entry["family"] = familyName(paired_->selected);
        }
        entry["execution"] = executionIndex;
        entry["arm_index"] = numArms_;
        entry["phase"] = arm.phase;
        entry["block"] = arm.block;
        entry["position"] = arm.position;
        entry["mode"] = arm.mode;
        entry["repeat"] = repeat;
        entry["pipeline"] = stratum.pipelineId;
        entry["operator"] = stratum.operatorId;
        const auto identity =
            identities.find({stratum.pipelineId, stratum.operatorId});
        entry["operator_type"] =
            identity == identities.end() ? "" : identity->second.type;
        entry["plan_node"] =
            identity == identities.end() ? "" : identity->second.planNode;
        entry["method"] = exec::operatorMethodName(stratum.method);
        entry["eligible"] = number(stratum.numEnters);
        entry["exits"] = number(stratum.numExits);
        entry["throws"] = number(stratum.numThrows);
        entry["selected"] = number(stratum.numSelected);
        entry["valid"] = number(stratum.numValid());
        entry["invalid"] = number(stratum.numInvalid());
        entry["unselected"] = number(stratum.numUnselected);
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
        if (selection.kind == SelectionKind::kRandom) {
          // The draws again, from the logged seed alone.
          uint64_t numDrawn{0};
          for (uint64_t ordinal = 0; ordinal < stratum.numEnters; ++ordinal) {
            numDrawn += SelectiveTrafficListener::draw(
                selection.seed,
                stratum.pipelineId,
                stratum.operatorId,
                stratum.method,
                ordinal,
                selection.oneIn);
          }
          entry["selected_from_seed"] = number(numDrawn);
          drawsReproduced &= numDrawn == stratum.numSelected;
        }
        strata.push_back(entry);

        const std::tuple<int32_t, int32_t, int32_t> key{
            stratum.pipelineId,
            stratum.operatorId,
            static_cast<int32_t>(stratum.method)};
        execution.selections[key] = {
            stratum.numSelected, stratum.selectedDigest};
        numCalls += stratum.numEnters;
        numSelected += stratum.numSelected;
        numValid += stratum.numValid();
        numUnsampledStrata += stratum.unsampled();
        numIncompleteStrata += !stratum.complete();
        numOverlapped += stratum.numOverlapped;
        numDropped += stratum.numDropped;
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
        eligible_[key].insert(stratum.numEnters);
      }
      record["calls"] = number(numCalls);
      record["selected_calls"] = number(numSelected);
      record["valid_samples"] = number(numValid);
      record["invalid_samples"] = number(numSelected - numValid);
      record["strata"] = strata.size();
      record["unsampled_strata"] = number(numUnsampledStrata);
      record["incomplete_strata"] = number(numIncompleteStrata);
      record["overlapped_calls_in_strata"] = number(numOverlapped);
      record["dropped_calls"] = number(numDropped);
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
      if (selection.kind == SelectionKind::kRandom) {
        record["draws_reproduced_from_seed"] = drawsReproduced;
        if (!drawsReproduced) {
          flag(
              "measurement",
              "The selected calls are not those the logged seed draws");
        }
      }

      if (keepCalls) {
        const auto mismatch = writeCallRecords(
            *listener, arm, repeat, executionIndex, lastOperators, identities);
        record["call_records"] = number(listener->numCallRecords());
        record["records_dropped"] = number(listener->numCallRecordsDropped());
        record["call_records_digest"] =
            fmt::format("{:016x}", listener->callRecordsDigest());
        record["overlapped_calls"] = number(numOverlappedCalls_);
        record["call_records_match_strata"] = mismatch.empty();
        numCallRecordsDropped_ += listener->numCallRecordsDropped();
        if (!mismatch.empty()) {
          flag("measurement", mismatch);
        }
      }
    }
    if (!reader_) record["snapshots"] = number(numSnapshots);
    if (rd_) {
      record.erase("tight_loop_sampling_ns_median");
      record["snapshots"] = 2 + 2 * rd_->calls->selected;
    }
    if (paired_ && listener) {
      record["family_snapshots"][familyName(paired_->selected)] =
          number(numSnapshots);
    }

    // A failed read of the host's counters means a missing, shared or
    // stopped event. The execution is written with its flags, then the cell
    // stops.
    if (imc_ != nullptr && imc_->numFailedSamples() > 0) {
      flag(
          "measurement",
          fmt::format(
              "{} samples of the counters failed, the last with {}",
              imc_->numFailedSamples(),
              readFailure()));
    }
    if (paired_ && selection.kind == SelectionKind::kRandom) {
      compareDraws(
          arm,
          repeat,
          execution.seed,
          *listener,
          stopReason.empty() && !selection.certainFirst &&
              listener->numCallRecords() == record["selected_calls"].asInt());
    }
    record["valid"] = stopReason.empty();
    record["stop_code"] = stopCode;
    record["stop_reason"] = stopReason;
    write(record);
    for (const auto& entry : strata) {
      write(entry);
    }
    if (rd_)
      rd_->check("run_after", executionIndex);
    ++numExecutions_;
    if (arm.phase == "primary" || arm.phase == "diagnostic") {
      ++numExecutionsByMode_[arm.mode];
    }
    if (!stopReason.empty()) {
      fail(stopCode, stopReason);
    }
    // Frees the rows and the task before the next execution or idle window.
    results.clear();
    listener.reset();
    task.reset();
    queryCtx.reset();
    return execution;
  }

  // Turns the rows of an execution into text, writes them to the file of
  // rows if asked to, and compares them with the first execution, the
  // reference file and the row count. Adds what it found to 'record' and
  // calls 'flag' with what must stop the cell.
  void checkResult(
      const ArmSpec& arm,
      int32_t repeat,
      int32_t executionIndex,
      const std::vector<RowVectorPtr>& results,
      folly::dynamic& record,
      const std::function<void(const std::string&, const std::string&)>&
          flag) {
    const auto type = plan_.plan->outputType();
    std::optional<ResultText> text;
    try {
      text.emplace(type);
      for (const auto& batch : results) {
        text->append(batch);
      }
    } catch (const VeloxException& e) {
      flag("unsupported_result_type", e.message());
      record["result_rows"] = nullptr;
      return;
    }
    const int64_t numRows = text->numRows();
    const auto typedSha256 = text->typedSha256();
    record["result_rows"] = numRows;
    record["result_batches"] = results.size();
    record["typed_sha256"] = typedSha256;
    record["canonical_ordered_sha256"] = text->hasCanonical()
        ? folly::dynamic(text->canonicalOrderedSha256())
        : folly::dynamic(nullptr);
    record["canonical_multiset_sha256"] = text->hasCanonical()
        ? folly::dynamic(text->canonicalMultisetSha256())
        : folly::dynamic(nullptr);

    if (firstTypedSha256_.empty()) {
      firstTypedSha256_ = typedSha256;
      numResultRows_ = numRows;
      firstInnerNanos_ =
          record["inner_wall_ns"].asInt();
      if (!resultsPath_.empty()) {
        folly::dynamic schema = folly::dynamic::object;
        schema["record"] = "result_schema";
        schema["query"] = config_.statement.query;
        schema["statement"] = config_.statement.statement;
        schema["statement_id"] = config_.statement.id();
        schema["sql_file_sha256"] =
            sqlFileSha256_.empty() ? folly::dynamic(nullptr) : sqlFileSha256_;
        schema["plan_source"] = plan_.source;
        schema["plan_fingerprint"] = fingerprint_;
        schema["scan_nodes"] = scanRecords_;
        schema["plan_nodes"] = planNodes_;
        schema["columns"] = text->columns();
        schema["has_canonical"] = text->hasCanonical();
        schema["row_index_origin"] = 0;
        folly::dynamic encoding = folly::dynamic::object;
        encoding["null"] = "JSON null";
        encoding["BOOLEAN"] = "JSON true or false";
        encoding["TINYINT, SMALLINT, INTEGER, BIGINT"] =
            "string of decimal digits";
        encoding["DECIMAL"] =
            "string of the decimal digits of the unscaled integer; precision "
            "and scale are in columns";
        encoding["REAL, DOUBLE"] =
            "string in %.9g or %.17g, or NaN, Infinity, -Infinity";
        encoding["DATE"] = "string YYYY-MM-DD";
        encoding["VARCHAR"] = "JSON string";
        schema["encoding"] = encoding;
        schema["typed_sha256"] =
            "SHA-256 of: columns as compact JSON with sorted keys, a line "
            "feed, then for every row in order its values array exactly as "
            "in the row record and a line feed";
        schema["canonical_ordered_sha256"] =
            "SHA-256 of: for every row in order a compact JSON array of "
            "strings, null bare, integers in decimal digits, DECIMAL in "
            "fixed notation with all digits of its scale, DATE as "
            "YYYY-MM-DD, BOOLEAN as True or False, and a line feed. null "
            "for a result with a REAL or DOUBLE column, which has no "
            "canonical text here";
        schema["canonical_multiset_sha256"] =
            "the same over the lines sorted by their bytes, duplicates kept";
        folly::json::serialization_opts options;
        options.sort_keys = true;
        resultLines_.push_back(folly::json::serialize(schema, options));
      }
    }
    const bool sameAsFirst = typedSha256 == firstTypedSha256_;
    record["rows_match_first_execution"] = sameAsFirst;
    if (!sameAsFirst) {
      flag(
          "result_digest_changed",
          fmt::format(
              "result_digest_changed: execution {} has typed_sha256 {}, the "
              "first execution {}",
              executionIndex,
              typedSha256,
              firstTypedSha256_));
    }

    const bool dump = config_.dumpResults == "all" ||
        (config_.dumpResults == "first" && dumpedModes_.insert(arm.mode).second);
    record["rows_written"] = dump && !resultsPath_.empty();
    if (dump && !resultsPath_.empty()) {
      folly::dynamic result = folly::dynamic::object;
      result["record"] = "result";
      result["execution"] = executionIndex;
      result["phase"] = arm.phase;
      result["block"] = arm.block;
      result["position"] = arm.position;
      result["mode"] = arm.mode;
      result["repeat"] = repeat;
      result["rows"] = numRows;
      result["typed_sha256"] = typedSha256;
      result["canonical_ordered_sha256"] = record["canonical_ordered_sha256"];
      result["canonical_multiset_sha256"] = record["canonical_multiset_sha256"];
      folly::json::serialization_opts options;
      options.sort_keys = true;
      resultLines_.push_back(folly::json::serialize(result, options));
      for (int64_t row = 0; row < numRows; ++row) {
        resultLines_.push_back(
            fmt::format(
                "{{\"execution\":{},\"record\":\"row\",\"row\":{},"
                "\"values\":{}}}",
                executionIndex,
                row,
                text->typedLines()[row]));
      }
    }

    record["reference_row_count"] = rowCount_.has_value()
        ? folly::dynamic(*rowCount_)
        : folly::dynamic(nullptr);
    if (rowCount_.has_value() && *rowCount_ != numRows) {
      flag(
          "wrong_row_count",
          fmt::format(
              "The query returned {} rows, the file of row counts has {}",
              numRows,
              *rowCount_));
    }
    if (!reference_.has_value()) {
      record["reference_check"] = "none";
      return;
    }
    if (reference_->count != numRows) {
      record["reference_check"] = "wrong_row_count";
      flag(
          "wrong_row_count",
          fmt::format(
              "The query returned {} rows, the reference file has {}",
              numRows,
              reference_->count));
      return;
    }
    if (!text->hasCanonical()) {
      // Left to a reader of the rows; the statement is not validated here.
      record["reference_check"] = "not_comparable_float_columns";
      flag(
          "reference_not_comparable",
          "The result has a REAL or DOUBLE column, which this cell cannot "
          "compare with the reference file");
      return;
    }
    const auto columns = text->columns();
    bool sameTypes = columns.size() == reference_->columns.size();
    for (size_t i = 0; sameTypes && i < columns.size(); ++i) {
      auto type = columns[i]["type"].asString();
      std::erase(type, ' ');
      sameTypes = type == reference_->columns[i][1].asString();
    }
    if (!sameTypes) {
      record["reference_check"] = "reference_type_differs";
      flag("reference_type_differs", "Result types differ from the reference");
      return;
    }
    int64_t firstDifferent{-1};
    for (int64_t row = 0; row < numRows; ++row) {
      if (text->canonicalLines()[row] != reference_->lines[row]) {
        firstDifferent = row;
        break;
      }
    }
    const bool ordered =
        firstDifferent < 0 &&
        text->canonicalOrderedSha256() == reference_->orderedSha256;
    const bool multiset =
        text->canonicalMultisetSha256() == reference_->multisetSha256;
    record["reference_ordered_match"] = ordered;
    record["reference_multiset_match"] = multiset;
    record["reference_first_different_row"] =
        firstDifferent < 0 ? folly::dynamic(nullptr) : firstDifferent;
    record["reference_check"] =
        ordered ? "match" : multiset ? "order_differs" : "rows_differ";
    if (ordered && !multiset) {
      flag("reference_error", "Reference multiset digest differs");
    } else if (!ordered) {
      flag(
          "wrong_rows",
          fmt::format(
              "The rows differ from the reference file from row {}: {} "
              "there, {} here{}",
              firstDifferent,
              reference_->lines[firstDifferent],
              text->canonicalLines()[firstDifferent],
              multiset ? " (the same rows in another order)" : ""));
    }
  }

  // Writes the call records of an execution to the lines of the file of
  // call records. Returns an empty string, or what is wrong if sampled calls
  // overlap or the valid records of a stratum do not add up to its sums
  // although none was dropped.
  std::string writeCallRecords(
      const SelectiveTrafficListener& listener,
      const ArmSpec& arm,
      int32_t repeat,
      int32_t executionIndex,
      const std::map<int32_t, int32_t>& lastOperators,
      const auto& identities) {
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
    // A record does not name its driver. The drivers of a serial task run on
    // one thread, so no sampled call starts before the one before it ended.
    uint64_t numOverlapped{0};
    uint64_t previousExitEnd{0};
    for (uint64_t i = 0; i < numRecords; ++i) {
      const auto& call = listener.callRecord(i);
      folly::dynamic entry = folly::dynamic::object;
      entry["record"] = "call";
      if (paired_) {
        paired_->addCall(entry, i);
      }
      entry["execution"] = executionIndex;
      entry["phase"] = arm.phase;
      entry["block"] = arm.block;
      entry["mode"] = arm.mode;
      entry["repeat"] = repeat;
      entry["index"] = number(i);
      entry["pipeline"] = call.pipelineId;
      entry["operator"] = call.operatorId;
      const auto identity = identities.find({call.pipelineId, call.operatorId});
      entry["operator_type"] =
          identity == identities.end() ? "" : identity->second.type;
      entry["plan_node"] =
          identity == identities.end() ? "" : identity->second.planNode;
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
      if (paired_) {
        const auto& calls = paired_->calls();
        checkOnNode(
            calls.data(),
            calls.size() * sizeof(GnrSnapshot),
            config_.node,
            "the paired snapshot records");
      }
      // The arrays the listener wrote during the execution.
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
          "Sampled calls overlap in time, which the calls of one thread "
          "cannot: {} calls",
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

  void describePaired() {
    checkCounters();
    boxCpu_ = 0;
    numCounters_ = 32;
    const auto& groups = paired_->groups;
    const char* labels[] = {
        "sch0_read",
        "sch1_read",
        "sch0_write",
        "sch1_write",
        "read",
        "write",
        "full_write",
        "partial_write"};
    for (int i = 0; i < 64; ++i) {
      if (i % 4 >= groups.width(i / 4))
        continue;
      folly::dynamic counter = folly::dynamic::object;
      counter["record"] = "counter";
      counter["family"] = familyName(i / 32);
      counter["index"] = i % 32;
      counter["group"] = i / 4;
      counter["pmu"] = GnrGroups::name(i / 4);
      counter["event"] = labels[i / 32 * 4 + i % 4];
      counter["type"] = groups.types[i / 4];
      counter["config"] = number(GnrGroups::configs[i / 32][i % 4]);
      counter["id"] = number(groups.ids[i]);
      counter["read_format"] = 15;
      counter["cpu"] = 0;
      counter["bytes_per_count"] = 64;
      counter["unit"] = "64-byte line equivalent";
      counters_.push_back(std::move(counter));
    }
  }

  void pairedCost() {
    if (reader_) {
      exec::OperatorCallInfo info{};
      info.planNodeId = "17";
      std::vector<uint64_t> enters, exits;
      for (int i = 0; i < config_.numSampleCostIterations; ++i) {
        if (markers_->size == markers_->calls.size())
          markers_->reset();
        auto a = rawTime();
        auto token = markers_->onEnter(info);
        auto b = rawTime();
        markers_->onExit(info, token, false);
        auto c = rawTime();
        enters.push_back(b - a);
        exits.push_back(c - b);
      }
      for (auto* v : {&enters, &exits}) {
        std::sort(v->begin(), v->end());
        write(
            folly::dynamic::object("record", "sample_cost")(
                "family", v == &enters ? "entry" : "exit")(
                "iterations", v->size())(
                "median_ns", number(v->at(v->size() / 2)))(
                "p99_ns", number(v->at(v->size() * 99 / 100)))(
                "max_ns", number(v->back())));
      }
    }
    for (int f : {0, 1}) {
      std::vector<uint64_t> costs;
      auto last = paired_->groups.read(f);
      for (int i = 0; i < config_.numSampleCostIterations; ++i) {
        const auto snap = paired_->groups.read(f);
        if (!snap.validSince(last)) {
          write(
              folly::dynamic::object("record", "sample_cost")(
                  "family", familyName(f))(
                  "interval", familyWindow(f, last, snap, paired_->groups.width(8 * f) == 2)));
          stop(
              fmt::format("{} group check failed in cost loop", familyName(f)));
        }
        costs.push_back(snap.sample.monotonicNanos - snap.sample.beginNanos);
        last = snap;
      }
      std::sort(costs.begin(), costs.end());
      pairedCosts_[f] = costs[costs.size() / 2];
      write(
          folly::dynamic::object("record", "sample_cost")(
              "family", familyName(f))("iterations", costs.size())(
              "median_ns", number(pairedCosts_[f]))(
              "p99_ns", number(costs[costs.size() * 99 / 100])));
    }
  }

  void armIdle(const folly::dynamic& labels, const char* when) {
    if (!paired_) {
      idleWindow(labels, when);
      return;
    }
    if (rd_) {
      const auto before = readActivity();
      rd::Window w;
      for (int f : {0, 1})
        w.families[0][f].read(paired_->groups, f);
      std::this_thread::sleep_for(
          std::chrono::milliseconds(config_.idleMillis));
      for (int f : {1, 0})
        w.families[1][f].read(paired_->groups, f);
      const auto after = readActivity();
      auto record = w.uncore();
      for (const auto& [key, value] : labels.items())
        record[key] = value;
      record["record"] = "idle";
      record["when"] = when;
      record["idle_ms"] = config_.idleMillis;
      record["cpu_activity"] = activityDelta(before, after);
      write(record);
      if (!record["imc"]["valid"].asBool() ||
          !record["b2cmi"]["valid"].asBool())
        stop("Invalid idle");
      return;
    }
    paired_->prepare(0, 0);
    const auto before = readActivity();
    paired_->sample();
    std::this_thread::sleep_for(std::chrono::milliseconds(config_.idleMillis));
    paired_->sample();
    const auto after = readActivity();
    auto record = paired_->boundaries();
    for (const auto& [key, value] : labels.items()) {
      record[key] = value;
    }
    record["record"] = "idle";
    record["when"] = when;
    record["idle_ms"] = config_.idleMillis;
    record["cpu_activity"] = activityDelta(before, after);
    write(record);
    if (!record["imc"]["valid"].asBool() ||
        !record["b2cmi"]["valid"].asBool()) {
      stop("Invalid paired idle interval");
    }
  }

  void compareDraws(
      const ArmSpec& arm,
      int repeat,
      uint64_t seed,
      const SelectiveTrafficListener& listener,
      bool valid) {
    PairedDraws draws;
    draws.mode = arm.mode;
    draws.seed = seed;
    draws.valid = valid && !listener.numCallRecordsDropped();
    for (const auto& s : listener.strata()) {
      draws.eligible[{s.pipelineId, s.operatorId, static_cast<int>(s.method)}] =
          s.numEnters;
      draws.valid &= s.numSelected == s.numValid() && !s.numDropped;
    }
    for (uint64_t i = 0; i < listener.numCallRecords(); ++i) {
      const auto& c = listener.callRecord(i);
      draws.ordinals[{c.pipelineId, c.operatorId, static_cast<int>(c.method)}]
          .push_back(c.ordinal);
      draws.valid &= !c.certain;
    }
    const auto key = std::make_pair(arm.block, repeat);
    const auto [it, inserted] = pending_.try_emplace(key, std::move(draws));
    if (!inserted) {
      const auto reason = it->second.mismatch(draws);
      writePair(key, reason);
      pending_.erase(it);
    }
  }

  void writePair(std::pair<int, int> key, const std::string& reason) {
    write(
        folly::dynamic::object("record", "pair")("block", key.first)(
            "repeat", key.second)("valid", reason.empty())("reason", reason));
    failedPairs_ += !reason.empty();
  }

  void writeSummary() {
    folly::dynamic record = folly::dynamic::object;
    record["record"] = "summary";
    if (paired_) {
      record["failed_pairs"] = failedPairs_;
    }
    record["complete"] = completed_ && failure_.empty();
    record["failure"] = failure_;
    record["failure_code"] = failureCode_;
    record["design"] = designLabel();
    record["query"] = config_.statement.query;
    record["statement"] = config_.statement.statement;
    record["plan_fingerprint"] = fingerprint_;
    record["executions"] = numExecutions_;
    record["arms"] = numArms_;
    record["repeats"] = numRepeats_;
    folly::dynamic byMode = folly::dynamic::object;
    for (const auto& [mode, count] : numExecutionsByMode_) {
      byMode[mode] = count;
    }
    record["executions_by_mode"] = byMode;
    record["result_rows"] = numResultRows_;
    record["typed_sha256"] =
        firstTypedSha256_.empty() ? folly::dynamic(nullptr) : firstTypedSha256_;
    record["reference"] = reference_.has_value()
        ? folly::dynamic(reference_->file)
        : folly::dynamic(nullptr);
    record["input_pages_check"] = inputPagesCheck_;
    record["d_seeds"] = numSeeds_;
    record["d_seeds_all_distinct"] = allSeeds_.size() == numSeeds_;
    record["call_records_dropped"] = number(numCallRecordsDropped_);
    // Dropped call records leave the diagnostic without some of its calls.
    record["call_records_complete"] = numCallRecordsDropped_ == 0;
    // An ordinal names the same call in two executions only if the stratum
    // had the same calls in both.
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

  const TpcdsCellConfig config_;
  PairedTraffic* const paired_{
      config_.paired ? dynamic_cast<PairedTraffic*>(source_.get()) : nullptr};
  std::unique_ptr<rd::Session> rd_;
  std::string series_;
  std::unique_ptr<pilot::Collector> reader_;
  std::shared_ptr<pilot::Markers> markers_;
  std::ofstream sweeps_, marks_;
  uint64_t pairedCosts_[2]{};
  std::map<std::pair<int, int>, PairedDraws> pending_;
  int failedPairs_{0};
  memory::MemoryPool* const pool_;
  std::string failure_;
  std::string failureCode_;
  std::string callsPath_;
  std::string resultsPath_;
  // The lines of the two files next to the output, kept until the cell is
  // done.
  std::vector<std::string> callLines_;
  std::vector<std::string> resultLines_;
  // Sampled calls of the last execution with call records that started
  // before the call before them ended.
  uint64_t numOverlappedCalls_{0};
  uint64_t numCallRecordsDropped_{0};
  bool completed_{false};
  uint64_t rootSeed_{0};
  std::vector<std::string> orders_;
  int32_t numRepeats_{0};

  TpcdsPlan plan_;
  std::string fingerprint_;
  folly::dynamic planNodes_{folly::dynamic::array};
  std::set<std::string> ownedConnectors_;
  std::map<std::string, std::vector<std::string>> tableFiles_;
  std::vector<InputFile> inputs_;
  uint64_t inputBytes_{0};
  folly::dynamic inputRecords_{folly::dynamic::array};
  folly::dynamic scanRecords_{folly::dynamic::array};
  folly::dynamic inputPagesCheck_{nullptr};
  folly::dynamic lastLevelCache_{nullptr};
  uint64_t lastLevelCacheBytes_{0};

  std::string sqlFile_;
  std::string sqlFileSha256_;
  std::string sqlStatementSha256_;
  int32_t numSqlStatements_{0};
  std::optional<Reference> reference_;
  std::optional<int64_t> rowCount_;

  std::string firstTypedSha256_;
  int64_t numResultRows_{-1};
  int64_t numOperators_{0};
  uint64_t firstInnerNanos_{0};
  std::set<std::string> dumpedModes_;

  int32_t numExecutions_{0};
  int32_t numArms_{0};
  std::map<std::string, int32_t> numExecutionsByMode_;
  std::set<uint64_t> allSeeds_;
  uint64_t numSeeds_{0};
  // Number of calls each (pipeline, operator, method) had in the executions
  // with a listener, warm-ups included.
  std::map<std::tuple<int32_t, int32_t, int32_t>, std::set<uint64_t>> eligible_;
};

class MemoryTrafficTpcdsTest : public exec::test::OperatorTestBase {
 protected:
  static constexpr int32_t kNumFakeCounters{8};
  static constexpr int32_t kNumSales{400'000};
  static constexpr int32_t kNumItems{400};
  static constexpr int32_t kNumDates{1'095};

  void SetUp() override {
    OperatorTestBase::SetUp();
    filesystems::registerLocalFileSystem();
    dwio::common::registerFileSinks();
    parquet::registerParquetReaderFactory();
  }

  void TearDown() override {
    parquet::unregisterParquetReaderFactory();
    OperatorTestBase::TearDown();
  }

  static std::shared_ptr<FakeMemoryTrafficSource> makeSource() {
    return std::make_shared<FakeMemoryTrafficSource>(
        FakeMemoryTrafficSource::Steps{640, 64, 100, 10, kNumFakeCounters});
  }

  void writeTable(
      const std::string& directory,
      const std::string& table,
      const RowVectorPtr& data) {
    const auto path = fmt::format("{}/{}", directory, table);
    std::filesystem::create_directories(path);
    auto sink = dwio::common::FileSink::create(
        fmt::format("file:{}/part-00000.parquet", path),
        {.pool = rootPool_.get()});
    dwio::common::WriterOptions options;
    options.memoryPool = rootPool_.get();
    parquet::Writer writer(std::move(sink), options, asRowType(data->type()));
    writer.write(data);
    writer.close();
  }

  static std::string brandName(int64_t brandId) {
    // A quote and a character outside of ASCII, to be escaped and copied.
    return fmt::format("brand \"{}\" caf\xc3\xa9", brandId);
  }

  // Writes small tables of the columns query 3 reads, its SQL file, the rows
  // it must return as a reference file, and its row count, all under
  // 'directory'. The rows come from a loop over the same values.
  void writeQuery3Files(const std::string& directory) {
    const auto dataPath = directory + "/data";
    // Three years of 365 days; month 12 is the last 31 days of each.
    const auto year = [](int64_t dateSk) { return 1998 + (dateSk - 1) / 365; };
    const auto month = [](int64_t dateSk) {
      return (dateSk - 1) % 365 >= 334 ? 12 : 1 + ((dateSk - 1) % 365) / 31;
    };
    writeTable(
        dataPath,
        "date_dim",
        makeRowVector(
            {"d_date_sk", "d_year", "d_moy", "d_unused"},
            {makeFlatVector<int64_t>(kNumDates, [](auto row) { return row + 1; }),
             makeFlatVector<int64_t>(
                 kNumDates, [&](auto row) { return year(row + 1); }),
             makeFlatVector<int64_t>(
                 kNumDates, [&](auto row) { return month(row + 1); }),
             makeFlatVector<int64_t>(kNumDates, [](auto row) { return row; })}));
    // Every third item is of manufacturer 436; 134 of them in 134 brands.
    const auto brandId = [](int64_t itemSk) { return 1'000 + itemSk; };
    writeTable(
        dataPath,
        "item",
        makeRowVector(
            {"i_item_sk", "i_brand_id", "i_brand", "i_manufact_id"},
            {makeFlatVector<int64_t>(kNumItems, [](auto row) { return row + 1; }),
             makeFlatVector<int64_t>(
                 kNumItems, [&](auto row) { return brandId(row + 1); }),
             makeFlatVector<std::string>(
                 kNumItems,
                 [&](auto row) { return brandName(brandId(row + 1)); }),
             makeFlatVector<int64_t>(kNumItems, [](auto row) {
               return row % 3 == 0 ? 436 : 7;
             })}));
    const auto saleDate = [](int64_t row) { return 1 + (row * 7) % kNumDates; };
    const auto saleItem = [](int64_t row) { return 1 + (row * 11) % kNumItems; };
    const auto salePrice = [](int64_t row) { return (row * 37) % 100'000 - 500; };
    writeTable(
        dataPath,
        "store_sales",
        makeRowVector(
            {"ss_sold_date_sk", "ss_item_sk", "ss_ext_sales_price"},
            {makeFlatVector<int64_t>(
                 kNumSales, saleDate, [](auto row) { return row % 97 == 0; }),
             makeFlatVector<int64_t>(
                 kNumSales, saleItem, [](auto row) { return row % 89 == 0; }),
             makeFlatVector<int64_t>(
                 kNumSales, salePrice, nullptr, DECIMAL(7, 2))}));

    // The same query with a loop.
    std::map<std::pair<int64_t, int64_t>, int64_t> sums;
    for (int64_t row = 0; row < kNumSales; ++row) {
      if (row % 97 == 0 || row % 89 == 0) {
        continue;
      }
      const auto date = saleDate(row);
      const auto item = saleItem(row);
      if ((item - 1) % 3 != 0 || month(date) != 12) {
        continue;
      }
      sums[{year(date), brandId(item)}] += salePrice(row);
    }
    struct Row {
      int64_t year;
      int64_t brandId;
      int64_t cents;
    };
    std::vector<Row> rows;
    for (const auto& [key, cents] : sums) {
      rows.push_back({key.first, key.second, cents});
    }
    std::sort(rows.begin(), rows.end(), [](const Row& left, const Row& right) {
      return std::make_tuple(left.year, -left.cents, left.brandId) <
          std::make_tuple(right.year, -right.cents, right.brandId);
    });
    ASSERT_GT(rows.size(), 100);
    rows.resize(100);
    expectedRows_ = folly::dynamic::array;
    std::string lines;
    std::vector<std::string> sortedLines;
    for (const auto& row : rows) {
      const auto cents = std::abs(row.cents);
      folly::dynamic values = folly::dynamic::array(
          folly::to<std::string>(row.year),
          folly::to<std::string>(row.brandId),
          brandName(row.brandId),
          fmt::format(
              "{}{}.{:02}", row.cents < 0 ? "-" : "", cents / 100, cents % 100));
      // Written without the helper under test.
      auto line = folly::toJson(values);
      ASSERT_EQ(line.find(' ', line.find("caf")), std::string::npos);
      line += '\n';
      lines += line;
      sortedLines.push_back(line);
      expectedRows_.push_back(values);
    }
    std::sort(sortedLines.begin(), sortedLines.end());

    const std::string sql{"-- A comment\nselect 3 from query;\n\n"};
    std::filesystem::create_directories(directory + "/sql");
    std::ofstream(directory + "/sql/3.sql") << sql;

    folly::dynamic reference = folly::dynamic::object;
    reference["id"] = "03.1";
    reference["sql_sha256"] = sha256Hex(sql);
    reference["count"] = rows.size();
    reference["columns"] = folly::dynamic::array(
        folly::dynamic::array("d_year", "BIGINT"),
        folly::dynamic::array("brand_id", "BIGINT"),
        folly::dynamic::array("brand", "VARCHAR"),
        folly::dynamic::array("sum_agg", "DECIMAL(38,2)"));
    reference["rows"] = expectedRows_;
    reference["ordered_sha256"] = sha256Hex(lines);
    reference["multiset_sha256"] = sha256Hex(folly::join("", sortedLines));
    std::filesystem::create_directories(directory + "/reference");
    std::ofstream(directory + "/reference/03.1.json")
        << folly::toJson(reference) << "\n";
    std::ofstream(directory + "/rows.jsonl")
        << "{\"q\": 1, \"rows\": [5]}\n{\"q\": 3, \"rows\": [" << rows.size()
        << "]}\n";
  }

  // A small exploratory cell over the files of writeQuery3Files().
  static TpcdsCellConfig makeConfig(const std::string& directory) {
    TpcdsCellConfig config;
    config.statement = {3, 1};
    config.dataPath = directory + "/data";
    config.sqlPath = directory + "/sql";
    config.referencePath = directory + "/reference";
    config.rowCountsPath = directory + "/rows.jsonl";
    config.outputPath = directory + "/cell.jsonl";
    config.seed = 7;
    config.oneIn = 4;
    config.numRepeats = 2;
    config.numSampleCostIterations = 100;
    return config;
  }

  // Runs a cell over 'source' and returns its records by kind: those of the
  // output file, the "call" records and the records of the file of rows.
  std::map<std::string, std::vector<folly::dynamic>> runCell(
      const TpcdsCellConfig& config,
      const std::shared_ptr<MemoryTrafficSource>& source,
      bool expectComplete = true) {
    for (const char* suffix : {"", ".calls.jsonl", ".results.jsonl"}) {
      std::filesystem::remove(config.outputPath + suffix);
    }
    bool complete;
    {
      TpcdsCell cell(config, source, pool());
      complete = cell.run();
      failure_ = cell.failure();
      failureCode_ = cell.failureCode();
    }
    EXPECT_EQ(complete, expectComplete) << failure_;
    std::map<std::string, std::vector<folly::dynamic>> records;
    for (const char* suffix : {"", ".calls.jsonl", ".results.jsonl"}) {
      std::ifstream file(config.outputPath + suffix);
      std::string line;
      while (std::getline(file, line)) {
        auto record = folly::parseJson(line);
        records[record["record"].asString()].push_back(std::move(record));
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
      if (record[key] == value) {
        result.push_back(record);
      }
    }
    return result;
  }

  // The rows query 3 must return, as arrays of strings.
  folly::dynamic expectedRows_;
  std::string failure_;
  std::string failureCode_;
};

TEST_F(MemoryTrafficTpcdsTest, c60Deletion) {
  auto batch = makeRowVector({makeFlatVector<int64_t>({1, 2})});
  for (int kind = 0; kind < 3; ++kind) {
    auto task = Task::create(
        fmt::format("c60-delete-{}", kind),
        exec::test::PlanBuilder().values({batch, batch}).planFragment(),
        0,
        core::QueryCtx::create(),
        Task::ExecutionMode::kSerial,
        exec::Consumer{});
    ASSERT_NE(task->next(), nullptr);
    if (kind == 2)
      task->requestCancel().wait();
    else
      while (task->next()) {
      }
    task->allDriversClosedFuture().wait();
    auto held = kind == 1 ? task : nullptr;
    if (kind) {
      EXPECT_THROW(
          deleteFinishedTask(task, std::chrono::milliseconds(10)),
          std::runtime_error);
      EXPECT_EQ(bool(task), kind == 2);
    } else {
      EXPECT_NO_THROW(deleteFinishedTask(task, std::chrono::seconds(1)));
      EXPECT_FALSE(task);
    }
  }
}

TEST_F(MemoryTrafficTpcdsTest, rdpmcDelayedForeignClose) {
  // Simulate failure while consuming a batch. Cancellation on another
  // thread has already stopped the task, but close is still in progress.
  struct Delayed : exec::OperatorCallListener {
    explicit Delayed(rd::ThreadGroup& group) : calls(group, 128) {
      calls.reset('R', 7);
    }
    rd::Calls calls;
    folly::Baton<> closing;
    folly::Baton<> release;

    uint64_t onEnter(const exec::OperatorCallInfo& info) noexcept override {
      if (info.method == OperatorMethod::kClose) {
        closing.post();
        release.wait();
      }
      return calls.onEnter(info);
    }
    void onExit(const exec::OperatorCallInfo& info, uint64_t token, bool threw)
        noexcept override {
      calls.onExit(info, token, threw);
    }
  };
  rd::ThreadGroup group(true);
  group.start();
  auto listener = std::make_shared<Delayed>(group);
  auto batch = makeRowVector({makeFlatVector<int64_t>({1, 2})});
  auto task = Task::create(
      "rdpmc-close",
      exec::test::PlanBuilder().values({batch, batch}).planFragment(),
      0,
      core::QueryCtx::create(),
      Task::ExecutionMode::kSerial,
      exec::Consumer{});
  task->setOperatorCallListener(listener);
  ASSERT_NE(task->next(), nullptr);
  std::thread cancel([&] { task->requestCancel(); });
  const bool closing = listener->closing.try_wait_for(std::chrono::seconds(5));
  EXPECT_TRUE(closing);
  EXPECT_FALSE(task->allDriversClosedFuture().isReady());
  std::thread release([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    listener->release.post();
  });
  try {
    DriverClosure closure{task.get()};
    throw std::runtime_error("injected result load failure");
  } catch (const std::runtime_error&) {
    EXPECT_TRUE(task->allDriversClosedFuture().isReady());
    EXPECT_GT(listener->calls.foreign.load(), 0);
  }
  release.join();
  cancel.join();
  EXPECT_FALSE(listener->calls.valid());
}

TEST_F(MemoryTrafficTpcdsTest, rdpmcMainLogFailure) {
  // Simulate ENOSPC on flush after one complete line. A deliberately invalid
  // configuration writes a failure record followed by the terminal summary.
  struct Full : std::stringbuf {
    int sync() override {
      return ++flushes == 1 ? 0 : -1;
    }
    int flushes{0};
  } buffer;
  std::ostream output(&buffer);
  TpcdsCellConfig config;
  config.rdpmc = config.paired = true;
  TpcdsCell cell(config, makeSource(), pool());
  EXPECT_FALSE(cell.run(&output));
  EXPECT_EQ(cell.failureCode(), "output");
  EXPECT_EQ(buffer.flushes, 2);
  EXPECT_NE(buffer.str().find("\"record\":\"failure\""), std::string::npos);
  EXPECT_NE(buffer.str().find("\"record\":\"summary\""), std::string::npos);
}

TEST_F(MemoryTrafficTpcdsTest, statements) {
  EXPECT_EQ((TpcdsStatement{3, 1}).id(), "03.1");
  EXPECT_EQ((TpcdsStatement{14, 2}).id(), "14.2");
  int32_t numStatements{0};
  for (auto query = 1; query <= 99; ++query) {
    numStatements += TpcdsStatement::numStatements(query);
  }
  EXPECT_EQ(numStatements, 103);

  std::vector<TpcdsStatement> statements;
  std::string error;
  const auto ids = [&](std::string_view text) {
    std::vector<std::string> result;
    EXPECT_TRUE(TpcdsStatement::parseList(text, statements, error)) << error;
    for (const auto& statement : statements) {
      result.push_back(statement.id());
    }
    return result;
  };
  EXPECT_THAT(ids("3"), testing::ElementsAre("03.1"));
  EXPECT_THAT(ids(" 14 "), testing::ElementsAre("14.1", "14.2"));
  EXPECT_THAT(ids("14.2,3"), testing::ElementsAre("14.2", "03.1"));
  EXPECT_THAT(
      ids("22-24, 99"),
      testing::ElementsAre("22.1", "23.1", "23.2", "24.1", "24.2", "99.1"));
  EXPECT_EQ(ids("1-99").size(), 103);

  const auto errorOf = [&](std::string_view text) {
    EXPECT_FALSE(TpcdsStatement::parseList(text, statements, error)) << text;
    return error;
  };
  EXPECT_EQ(errorOf(""), "The list of queries is empty");
  EXPECT_EQ(
      errorOf("3,x"),
      "A query must be a number, a range like 40-45 or a statement like "
      "14.2: 'x'");
  EXPECT_EQ(errorOf("0"), "A query must be 1 to 99: '0'");
  EXPECT_EQ(errorOf("98-100"), "A query must be 1 to 99: '98-100'");
  EXPECT_EQ(errorOf("5-3"), "A query must be 1 to 99: '5-3'");
  EXPECT_EQ(errorOf("3.2"), "Query 3 has 1 statements: '3.2'");
  EXPECT_EQ(errorOf("14.3"), "Query 14 has 2 statements: '14.3'");
  EXPECT_EQ(
      errorOf("3.0"),
      "A query must be a number, a range like 40-45 or a statement like "
      "14.2: '3.0'");
  EXPECT_EQ(errorOf("3,1-5"), "A statement is listed twice: 03.1");

  EXPECT_THAT(
      splitSqlStatements("-- c\nselect 1 ;\n\n select 2;\n ; \n"),
      testing::ElementsAre("-- c\nselect 1", "select 2"));
  EXPECT_THAT(splitSqlStatements(" \n"), testing::IsEmpty());
}

// The two forms of the rows, type by type.
TEST_F(MemoryTrafficTpcdsTest, resultText) {
  const auto data = makeRowVector(
      {"i", "s", "d", "big", "day", "flag", "small"},
      {makeNullableFlatVector<int64_t>({-5, std::nullopt, 9'007'199'254'740'993}),
       makeNullableFlatVector<std::string>(
           {"a\"b\\c\n\x01", std::nullopt, "caf\xc3\xa9/"}),
       makeNullableFlatVector<int64_t>({-5, 0, 123'456}, DECIMAL(7, 2)),
       makeNullableFlatVector<int128_t>(
           {HugeInt::build(1, 0), std::nullopt, -1}, DECIMAL(38, 3)),
       makeNullableFlatVector<int32_t>({0, 10'957, std::nullopt}, DATE()),
       makeNullableFlatVector<bool>({true, false, std::nullopt}),
       makeNullableFlatVector<int32_t>({1, -2, 3})});
  ResultText text(asRowType(data->type()));
  // Dictionary encoding does not change the text.
  auto children = data->children();
  for (auto& child : children) {
    child = wrapInDictionary(makeIndices({0, 1, 2}), 3, child);
  }
  text.append(makeRowVector(asRowType(data->type())->names(), children));
  ASSERT_TRUE(text.hasCanonical());
  EXPECT_THAT(
      text.typedLines(),
      testing::ElementsAre(
          "[\"-5\",\"a\\\"b\\\\c\\n\\u0001\",\"-5\",\"18446744073709551616\","
          "\"1970-01-01\",true,\"1\"]",
          "[null,null,\"0\",null,\"2000-01-01\",false,\"-2\"]",
          "[\"9007199254740993\",\"caf\xc3\xa9/\",\"123456\",\"-1\",null,null,"
          "\"3\"]"));
  EXPECT_THAT(
      text.canonicalLines(),
      testing::ElementsAre(
          "[\"-5\",\"a\\\"b\\\\c\\n\\u0001\",\"-0.05\","
          "\"18446744073709551.616\",\"1970-01-01\",\"True\",\"1\"]",
          "[null,null,\"0.00\",null,\"2000-01-01\",\"False\",\"-2\"]",
          "[\"9007199254740993\",\"caf\xc3\xa9/\",\"1234.56\",\"-0.001\",null,"
          "null,\"3\"]"));

  const auto columns = text.columns();
  ASSERT_EQ(columns.size(), 7);
  EXPECT_EQ(columns[0]["name"], "i");
  EXPECT_EQ(columns[0]["type"], "BIGINT");
  EXPECT_EQ(columns[0]["precision"], nullptr);
  EXPECT_EQ(columns[2]["type"], "DECIMAL(7, 2)");
  EXPECT_EQ(columns[2]["kind"], "BIGINT");
  EXPECT_EQ(columns[2]["precision"], 7);
  EXPECT_EQ(columns[2]["scale"], 2);
  EXPECT_EQ(columns[3]["kind"], "HUGEINT");
  EXPECT_EQ(columns[3]["precision"], 38);
  EXPECT_EQ(columns[4]["type"], "DATE");

  // The digests are those of the lines with a line feed after each.
  std::string canonical;
  std::string typed = folly::json::serialize(
      columns,
      [] {
        folly::json::serialization_opts options;
        options.sort_keys = true;
        return options;
      }());
  typed += '\n';
  for (auto i = 0; i < 3; ++i) {
    canonical += text.canonicalLines()[i] + "\n";
    typed += text.typedLines()[i] + "\n";
  }
  EXPECT_EQ(text.canonicalOrderedSha256(), sha256Hex(canonical));
  EXPECT_EQ(text.typedSha256(), sha256Hex(typed));
  auto sorted = text.canonicalLines();
  std::sort(sorted.begin(), sorted.end());
  EXPECT_EQ(
      text.canonicalMultisetSha256(),
      sha256Hex(sorted[0] + "\n" + sorted[1] + "\n" + sorted[2] + "\n"));
  EXPECT_NE(text.canonicalMultisetSha256(), text.canonicalOrderedSha256());
  // Known values of SHA-256.
  EXPECT_EQ(
      sha256Hex(""),
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
  EXPECT_EQ(
      sha256Hex("[\"1998\",null]\n"),
      "75347d4a61177633595be733fdf7ebbcfba0f79b01b09f7f2b3c20a8b0ddc4f2");

  // A result with floating point columns has typed text only.
  const auto floats = makeRowVector(
      {"x", "y"},
      {makeFlatVector<double>(
           {0.1, 1.0, -1e300, std::numeric_limits<double>::quiet_NaN()}),
       makeNullableFlatVector<float>(
           {0.1f, std::nullopt, std::numeric_limits<float>::infinity(), -2.5f})});
  ResultText floatText(asRowType(floats->type()));
  floatText.append(floats);
  EXPECT_FALSE(floatText.hasCanonical());
  EXPECT_THAT(floatText.canonicalLines(), testing::IsEmpty());
  EXPECT_THAT(
      floatText.typedLines(),
      testing::ElementsAre(
          "[\"0.10000000000000001\",\"0.100000001\"]",
          "[\"1\",null]",
          "[\"-1.0000000000000001e+300\",\"Infinity\"]",
          "[\"NaN\",\"-2.5\"]"));
  EXPECT_EQ(std::stod("0.10000000000000001"), 0.1);

  VELOX_ASSERT_THROW(
      ResultText(ROW({{"a", BIGINT()}, {"b", ARRAY(BIGINT())}})),
      "The type of a result column is not supported: b ARRAY<BIGINT>");
  VELOX_ASSERT_THROW(
      ResultText(ROW("t", TIMESTAMP())),
      "The type of a result column is not supported: t TIMESTAMP");
}

// Every order of the arms once per set, and seeds that never repeat.
TEST_F(MemoryTrafficTpcdsTest, design) {
  const auto orders = blockOrders("ABD", 1, 42);
  EXPECT_THAT(
      orders,
      testing::UnorderedElementsAre("ABD", "ADB", "BAD", "BDA", "DAB", "DBA"));
  EXPECT_EQ(orders, blockOrders("DBA", 1, 42));
  EXPECT_NE(orders, blockOrders("ABD", 1, 43));
  const auto twoSets = blockOrders("ABD", 2, 42);
  ASSERT_EQ(twoSets.size(), 12);
  EXPECT_TRUE(std::equal(orders.begin(), orders.end(), twoSets.begin()));
  EXPECT_THAT(
      std::vector<std::string>(twoSets.begin() + 6, twoSets.end()),
      testing::UnorderedElementsAreArray(orders));
  EXPECT_THAT(blockOrders("AB", 1, 1), testing::UnorderedElementsAre("AB", "BA"));
  EXPECT_THAT(blockOrders("D", 2, 1), testing::ElementsAre("D", "D"));

  std::set<uint64_t> seeds;
  for (uint64_t root : {1ULL, 2ULL, 0xffffffffffffffffULL}) {
    for (auto block = -3; block < 12; ++block) {
      const auto arm = armSeed(root, block);
      EXPECT_EQ(arm, armSeed(root, block));
      seeds.insert(arm);
      for (auto repeat = 0; repeat < 8; ++repeat) {
        EXPECT_EQ(executionSeed(arm, repeat), executionSeed(arm, repeat));
        seeds.insert(executionSeed(arm, repeat));
      }
    }
  }
  EXPECT_EQ(seeds.size(), 3 * 15 * 9);
  // What the header's seed_note says.
  EXPECT_EQ(armSeed(7, 0), mix(7 + 0x9e3779b97f4a7c15ULL * 1'000));
  EXPECT_EQ(executionSeed(5, 0), mix(5 + 0x9e3779b97f4a7c15ULL));

  EXPECT_EQ(repeatsFor(100, 250), 3);
  EXPECT_EQ(repeatsFor(125, 250), 2);
  EXPECT_EQ(repeatsFor(126, 250), 2);
  EXPECT_EQ(repeatsFor(250, 250), 1);
  EXPECT_EQ(repeatsFor(1'000, 250), 1);
  EXPECT_EQ(repeatsFor(0, 250), 1);
}

TEST_F(MemoryTrafficTpcdsTest, pairedProtocol) {
  std::map<std::pair<char, int>, int> positions;
  std::map<std::pair<char, char>, int> edges;
  for (const auto& order : kPairedOrders) {
    for (int i = 0; i < 4; ++i) {
      ++positions[{order[i], i}];
      if (i) {
        ++edges[{order[i - 1], order[i]}];
      }
    }
  }
  EXPECT_EQ(positions.size(), 16);
  EXPECT_EQ(edges.size(), 12);
  for (const auto& e : positions) {
    EXPECT_EQ(e.second, 3);
  }
  for (const auto& e : edges) {
    EXPECT_EQ(e.second, 3);
  }
  EXPECT_EQ(kPairedOrders.size(), 12);
  PairedDraws d{{}, {}, 123, "D", true};
  auto i = d;
  i.mode = "I";
  EXPECT_TRUE(d.mismatch(i).empty());
  i.eligible[{1, 2, 3}] = 4;
  EXPECT_FALSE(d.mismatch(i).empty());
  d.eligible = i.eligible;
  d.ordinals[{1, 2, 3}] = {0, 2};
  i.ordinals[{1, 2, 3}] = {0, 3};
  EXPECT_FALSE(d.mismatch(i).empty());
  for (int f : {0, 1}) {
    PairedTraffic source(true);
    source.prepare(f, 1);
    source.sample();
    source.inDrain = true;
    source.sample();
    source.sample();
    source.inDrain = false;
    source.sample();
    auto record = source.boundaries();
    EXPECT_EQ(record["imc"]["read_count"], (f ? 1 : 3) * 248);
    EXPECT_EQ(record["b2cmi"]["write_count"], (f ? 3 : 1) * 384);
    folly::dynamic call = folly::dynamic::object;
    source.addCall(call, 0);
    EXPECT_EQ(call["family"], familyName(f));
    EXPECT_EQ(call["interval"]["boxes"].size(), 8);
    EXPECT_EQ(call["interval"]["write_bytes"], (f ? 384 : 280) * 64);
  }
}

// A whole cell over the fake source, whose counters advance by a fixed step
// per sample, and over small tables whose rows a loop computed.
TEST_F(MemoryTrafficTpcdsTest, cellOverFakeSource) {
  const auto directory = common::testutil::TempDirectoryPath::create();
  writeQuery3Files(directory->getPath());
  auto config = makeConfig(directory->getPath());
  config.diagnostics = {"C"};
  config.callRecordModes = "CD";
  // The real pages of the preloaded files, on the one node every host has.
  config.node = 0;
  const auto records = runCell(config, makeSource());

  ASSERT_EQ(records.at("header").size(), 1);
  const auto& header = records.at("header")[0];
  gflags::CommandLineFlagInfo pairedFlag;
  ASSERT_TRUE(
      gflags::GetCommandLineFlagInfo(
          "memory_traffic_tpcds_b2cmi", &pairedFlag));
  EXPECT_EQ(pairedFlag.default_value, "false");
  EXPECT_FALSE(config.paired);
  EXPECT_FALSE(header.count("boundary_order"));
  EXPECT_FALSE(records.at("run")[0].count("b2cmi"));
  EXPECT_FALSE(records.at("run")[0].count("family_snapshots"));
  EXPECT_FALSE(records.count("pair"));
  EXPECT_EQ(header["schema"], 3);
  EXPECT_EQ(header["cell"], "tpcds");
  EXPECT_EQ(header["statement_id"], "03.1");
  EXPECT_EQ(header["design"], "exploratory");
  EXPECT_EQ(header["plan_source"], "builder");
  EXPECT_EQ(header["plan_fingerprint"].asString().size(), 64);
  EXPECT_EQ(header["execution_mode"], "serial");
  EXPECT_EQ(header["input"], "memory");
  EXPECT_EQ(header["input_state"], "warm");
  EXPECT_EQ(header["data_cache"], false);
  EXPECT_EQ(header["reader"]["connector_io_executor"], nullptr);
  EXPECT_EQ(header["reader"]["async_data_cache"], false);
  EXPECT_EQ(header["root_seed"], "7");
  EXPECT_EQ(header["block_orders"].size(), 6);
  EXPECT_EQ(header["sql_statements_in_file"], 1);
  EXPECT_EQ(header["sql_statement_sha256"], sha256Hex("-- A comment\nselect 3 from query"));
  EXPECT_EQ(header["reference"]["count"], 100);
  EXPECT_EQ(header["reference"]["sql_sha256_checked"], true);
  EXPECT_EQ(header["reference_row_count"], 100);
  ASSERT_EQ(header["input_files"].size(), 3);
  ASSERT_EQ(header["scan_nodes"].size(), 3);
  int64_t numInputBytes{0};
  for (const auto& file : header["input_files"]) {
    EXPECT_TRUE(
        file["path"].asString().starts_with("memtraffic-preloaded:/"));
    EXPECT_EQ(
        file["sha256"], sha256Hex(*readText(file["source"].asString())));
    EXPECT_EQ(file["manifest_match"], nullptr);
    numInputBytes += file["bytes"].asInt();
  }
  EXPECT_EQ(header["input_bytes"], numInputBytes);
  EXPECT_EQ(header["input_pages_check"]["at_start"]["all_on_node"], true);
  EXPECT_GE(
      header["input_pages_check"]["at_start"]["pages"].asInt(),
      numInputBytes / 4'096);
  std::set<std::string> scanNodes;
  std::set<std::string> tables;
  for (const auto& scan : header["scan_nodes"]) {
    EXPECT_EQ(scan["splits"], 1);
    EXPECT_EQ(scan["connector"], "memtraffic-hive");
    scanNodes.insert(scan["plan_node"].asString());
    tables.insert(scan["table"].asString());
  }
  EXPECT_EQ(scanNodes.size(), 3);
  EXPECT_THAT(
      tables, testing::ElementsAre("date_dim", "item", "store_sales"));

  ASSERT_EQ(records.at("plan").size(), 1);
  const auto& plan = records.at("plan")[0];
  EXPECT_EQ(plan["plan_fingerprint"], header["plan_fingerprint"]);
  EXPECT_THAT(plan["plan"].asString(), testing::HasSubstr("-- TopN"));
  // TopN, Project, Aggregation, two joins and three scans.
  EXPECT_EQ(plan["nodes"].size(), 8);

  EXPECT_EQ(records.at("counter").size(), kNumFakeCounters);
  ASSERT_EQ(records.at("calibration").size(), 1);
  EXPECT_EQ(records.at("calibration")[0]["override"], true);
  EXPECT_EQ(records.at("calibration")[0]["repeats"], 2);
  EXPECT_EQ(records.count("failure"), 0);
  ASSERT_EQ(records.at("summary").size(), 1);
  const auto& summary = records.at("summary")[0];
  EXPECT_EQ(summary["complete"], true);
  EXPECT_EQ(summary["repeats"], 2);
  EXPECT_EQ(summary["result_rows"], 100);
  EXPECT_EQ(summary["eligible_identical_in_all_listener_runs"], true);
  EXPECT_EQ(summary["d_seeds_all_distinct"], true);
  EXPECT_EQ(summary["call_records_complete"], true);
  EXPECT_EQ(summary["input_pages_check"]["at_end"]["all_on_node"], true);

  // Three warm-ups of one execution, 18 arms of two and one diagnostic arm.
  const auto& arms = records.at("arm");
  ASSERT_EQ(arms.size(), 3 + 18 + 1);
  const auto& runs = records.at("run");
  ASSERT_EQ(runs.size(), 3 + 18 * 2 + 2);
  EXPECT_EQ(summary["executions"], 41);
  EXPECT_EQ(summary["executions_by_mode"]["A"], 12);
  EXPECT_EQ(summary["executions_by_mode"]["D"], 12);
  EXPECT_EQ(summary["executions_by_mode"]["C"], 2);
  // One idle window before and one after every arm.
  EXPECT_EQ(records.at("idle").size(), 2 * arms.size());

  const auto primary = select(arms, "phase", "primary");
  ASSERT_EQ(primary.size(), 18);
  for (auto block = 0; block < 6; ++block) {
    const auto order = header["block_orders"][block].asString();
    for (auto position = 0; position < 3; ++position) {
      const auto& arm = primary[block * 3 + position];
      EXPECT_EQ(arm["block"], block);
      EXPECT_EQ(arm["position"], position);
      EXPECT_EQ(arm["order"], order);
      EXPECT_EQ(arm["mode"], std::string(1, order[position]));
      EXPECT_EQ(arm["repeats"], 2);
      const auto executions = select(runs, "arm_index", arm["arm_index"]);
      ASSERT_EQ(executions.size(), 2);
      int64_t innerNanos{0};
      for (auto repeat = 0; repeat < 2; ++repeat) {
        EXPECT_EQ(executions[repeat]["repeat"], repeat);
        EXPECT_EQ(executions[repeat]["mode"], arm["mode"]);
        EXPECT_EQ(
            executions[repeat]["execution"],
            arm["first_execution"].asInt() + repeat);
        innerNanos += executions[repeat]["inner_wall_ns"].asInt();
      }
      EXPECT_EQ(arm["inner_wall_ns"], innerNanos);
    }
  }
  // The diagnostic comes after the last block.
  EXPECT_EQ(arms.back()["phase"], "diagnostic");
  EXPECT_EQ(arms.back()["mode"], "C");
  EXPECT_EQ(runs[runs.size() - 3]["phase"], "primary");

  const auto typedSha256 = summary["typed_sha256"];
  for (const auto& run : runs) {
    SCOPED_TRACE(run["execution"].asInt());
    EXPECT_EQ(run["valid"], true) << run["stop_reason"];
    EXPECT_EQ(run["execution_mode"], "Serial");
    EXPECT_EQ(run["plan_fingerprint"], header["plan_fingerprint"]);
    EXPECT_EQ(run["result_rows"], 100);
    EXPECT_EQ(run["typed_sha256"], typedSha256);
    EXPECT_EQ(run["rows_match_first_execution"], true);
    EXPECT_EQ(run["reference_check"], "match");
    EXPECT_EQ(run["reference_ordered_match"], true);
    EXPECT_EQ(
        run["canonical_ordered_sha256"], header["reference"]["ordered_sha256"]);
    EXPECT_EQ(
        run["canonical_multiset_sha256"],
        header["reference"]["multiset_sha256"]);
    EXPECT_EQ(run["rows_written"], true);
    EXPECT_GT(run["primary_wall_ns"].asInt(), 0);
    EXPECT_GE(run["primary_wall_ns"].asInt(), run["inner_wall_ns"].asInt());
    // One driver in each of the three pipelines, and every split read.
    EXPECT_EQ(run["drivers"], 3);
    ASSERT_EQ(run["pipelines"].size(), 3);
    for (const auto& pipeline : run["pipelines"]) {
      EXPECT_EQ(pipeline["drivers"], 1);
    }
    EXPECT_EQ(run["splits"], 3);
    EXPECT_EQ(run["splits_finished"], 3);
    EXPECT_EQ(run["spilled_bytes"], 0);
    ASSERT_EQ(run["input_reads"].size(), 3);
    for (const auto& reads : run["input_reads"]) {
      EXPECT_GT(reads["reads"].asInt(), 0);
      EXPECT_GT(reads["bytes"].asInt(), 0);
    }
    EXPECT_EQ(run["input_reads"], runs[0]["input_reads"]);
    std::set<std::string> scanned;
    for (const auto& entry : run["operators"]) {
      EXPECT_EQ(entry["drivers"], 1);
      EXPECT_FALSE(entry["plan_node"].asString().empty());
      if (entry["operator_type"] == "TableScan") {
        EXPECT_EQ(entry["splits"], 1);
        scanned.insert(entry["plan_node"].asString());
      }
    }
    EXPECT_EQ(scanned, scanNodes);
    // What the counters moved over the execution is the number of samples
    // taken after the first boundary sample.
    EXPECT_EQ(run["read_bytes"].asInt(), 640 * (run["snapshots"].asInt() - 1));
    EXPECT_EQ(run["boundary_samples_in_primary_clock"], run["mode"] != "A");
    if (run["mode"] == "A" || run["mode"] == "B") {
      EXPECT_EQ(run["snapshots"], 2);
      EXPECT_EQ(run["policy"]["listener"], "none");
      EXPECT_EQ(run["d_seed"], nullptr);
      EXPECT_EQ(run.count("calls"), 0);
    }
  }

  // C samples every call and keeps a record of each.
  const auto allRuns = select(runs, "mode", "C");
  const auto numCalls = allRuns[0]["calls"].asInt();
  EXPECT_GT(numCalls, 200);
  const auto& calls = records.at("call");
  for (const auto& run : allRuns) {
    EXPECT_EQ(run["calls"], numCalls);
    EXPECT_EQ(run["selected_calls"], numCalls);
    EXPECT_EQ(run["valid_samples"], numCalls);
    EXPECT_EQ(run["snapshots"], 2 + 2 * numCalls);
    EXPECT_EQ(run["call_records"], numCalls);
    EXPECT_EQ(run["records_dropped"], 0);
    EXPECT_EQ(run["overlapped_calls"], 0);
    EXPECT_EQ(run["call_records_match_strata"], true);
  }

  // D draws one call in four with a seed of its own per execution.
  const auto drawnRuns = select(runs, "mode", "D");
  ASSERT_EQ(drawnRuns.size(), 1 + 12);
  std::set<std::string> seeds;
  for (const auto& run : drawnRuns) {
    SCOPED_TRACE(run["execution"].asInt());
    const auto& policy = run["policy"];
    EXPECT_EQ(policy["selection"], "random");
    EXPECT_EQ(policy["one_in"], 4);
    EXPECT_EQ(policy["certain_first"], 0);
    EXPECT_EQ(policy["seed"], run["d_seed"]);
    EXPECT_EQ(run["root_seed"], "7");
    const auto block = run["block"].asInt();
    EXPECT_EQ(run["arm_seed"], folly::to<std::string>(armSeed(7, block)));
    EXPECT_EQ(
        run["d_seed"],
        folly::to<std::string>(
            executionSeed(armSeed(7, block), run["repeat"].asInt())));
    seeds.insert(run["d_seed"].asString());
    EXPECT_EQ(run["calls"], numCalls);
    EXPECT_EQ(run["draws_reproduced_from_seed"], true);
    const auto numSelected = run["selected_calls"].asInt();
    EXPECT_GT(numSelected, numCalls / 8);
    EXPECT_LT(numSelected, numCalls / 2);
    EXPECT_EQ(run["snapshots"], 2 + 2 * numSelected);
    EXPECT_EQ(run["estimated_read_bytes"], 4 * 640 * numSelected);
    EXPECT_EQ(run["call_records"], numSelected);
    EXPECT_EQ(
        select(calls, "execution", run["execution"]).size(), numSelected);

    int64_t numStratumCalls{0};
    for (const auto& stratum :
         select(records.at("stratum"), "execution", run["execution"])) {
      numStratumCalls += stratum["eligible"].asInt();
      EXPECT_EQ(stratum["selected_from_seed"], stratum["selected"]);
      EXPECT_EQ(stratum["valid"], stratum["selected"]);
      EXPECT_EQ(stratum["dropped"], 0);
      EXPECT_EQ(stratum["overlapped"], 0);
      EXPECT_EQ(stratum["failed_reads"], 0);
      EXPECT_FALSE(stratum["plan_node"].asString().empty());
      EXPECT_FALSE(stratum["operator_type"].asString().empty());
    }
    EXPECT_EQ(numStratumCalls, numCalls);
  }
  EXPECT_EQ(seeds.size(), 13);

  // A new task does not start the draws of the one before it again: the two
  // executions of an arm select different calls of the scan of store_sales,
  // which has the most.
  for (const auto& arm : select(primary, "mode", "D")) {
    EXPECT_EQ(arm["d_seeds_distinct"], true);
    EXPECT_EQ(arm["d_seeds"].size(), 2);
    EXPECT_GT(arm["strata_pairs_compared"].asInt(), 0);
    EXPECT_GT(arm["strata_pairs_with_different_selection"].asInt(), 0);
    const auto executions = select(drawnRuns, "arm_index", arm["arm_index"]);
    ASSERT_EQ(executions.size(), 2);
    std::map<std::string, std::vector<std::string>> digests;
    for (const auto& run : executions) {
      for (const auto& stratum :
           select(records.at("stratum"), "execution", run["execution"])) {
        if (stratum["eligible"].asInt() >= 40) {
          digests[fmt::format(
                      "{}.{}.{}",
                      stratum["pipeline"].asInt(),
                      stratum["operator"].asInt(),
                      stratum["method"].asString())]
              .push_back(stratum["selected_digest"].asString());
        }
      }
    }
    ASSERT_FALSE(digests.empty());
    for (const auto& [stratum, values] : digests) {
      ASSERT_EQ(values.size(), 2);
      EXPECT_NE(values[0], values[1]) << stratum;
    }
  }

  // The call records name the operator and the plan node of each call.
  for (const auto& call : calls) {
    EXPECT_EQ(call["outcome"], "valid");
    EXPECT_FALSE(call["plan_node"].asString().empty());
    EXPECT_EQ(call["counts"].size(), kNumFakeCounters);
  }

  // The file of rows: the schema, then every execution with its rows.
  ASSERT_EQ(records.at("result_schema").size(), 1);
  const auto& schema = records.at("result_schema")[0];
  EXPECT_EQ(schema["statement_id"], "03.1");
  EXPECT_EQ(schema["plan_fingerprint"], header["plan_fingerprint"]);
  EXPECT_EQ(schema["row_index_origin"], 0);
  EXPECT_EQ(schema["has_canonical"], true);
  ASSERT_EQ(schema["columns"].size(), 4);
  EXPECT_EQ(schema["columns"][0]["name"], "d_year");
  EXPECT_EQ(schema["columns"][1]["name"], "brand_id");
  EXPECT_EQ(schema["columns"][2]["type"], "VARCHAR");
  EXPECT_EQ(schema["columns"][3]["name"], "sum_agg");
  EXPECT_EQ(schema["columns"][3]["type"], "DECIMAL(38, 2)");
  EXPECT_EQ(schema["columns"][3]["precision"], 38);
  EXPECT_EQ(schema["columns"][3]["scale"], 2);
  ASSERT_EQ(records.at("result").size(), runs.size());
  const auto& rows = records.at("row");
  ASSERT_EQ(rows.size(), 100 * runs.size());
  folly::json::serialization_opts sorted;
  sorted.sort_keys = true;
  for (const auto& result : records.at("result")) {
    const auto resultRows = select(rows, "execution", result["execution"]);
    ASSERT_EQ(resultRows.size(), 100);
    std::string typed = folly::json::serialize(schema["columns"], sorted) + "\n";
    for (auto i = 0; i < 100; ++i) {
      const auto& values = resultRows[i]["values"];
      EXPECT_EQ(resultRows[i]["row"], i);
      // The cents of the sum, exactly.
      auto cents = expectedRows_[i][3].asString();
      cents.erase(cents.find('.'), 1);
      EXPECT_EQ(values[0], expectedRows_[i][0]);
      EXPECT_EQ(values[1], expectedRows_[i][1]);
      EXPECT_EQ(values[2], expectedRows_[i][2]);
      EXPECT_EQ(
          folly::to<int64_t>(values[3].asString()), folly::to<int64_t>(cents));
      typed += folly::toJson(values) + "\n";
    }
    EXPECT_EQ(result["typed_sha256"], sha256Hex(typed));
    EXPECT_EQ(result["typed_sha256"], typedSha256);
  }
}

// The number of executions per arm comes from arm A.
TEST_F(MemoryTrafficTpcdsTest, calibration) {
  const auto directory = common::testutil::TempDirectoryPath::create();
  writeQuery3Files(directory->getPath());
  auto config = makeConfig(directory->getPath());
  config.numRepeats = 0;
  config.arms = "AD";
  config.numCalibrationRuns = 3;
  // No execution of this query takes this long, a few take it together.
  config.targetNanos = 30'000'000;
  config.dumpResults = "first";
  config.idleScope = "execution";
  const auto records = runCell(config, makeSource());
  const auto& calibration = records.at("calibration")[0];
  EXPECT_EQ(calibration["override"], false);
  EXPECT_EQ(calibration["mode"], "A");
  ASSERT_EQ(calibration["inner_wall_ns"].size(), 3);
  std::vector<int64_t> nanos;
  for (const auto& value : calibration["inner_wall_ns"]) {
    nanos.push_back(value.asInt());
  }
  std::sort(nanos.begin(), nanos.end());
  EXPECT_EQ(calibration["median_inner_wall_ns"], nanos[1]);
  const auto numRepeats = calibration["repeats"].asInt();
  EXPECT_EQ(numRepeats, (30'000'000 + nanos[1] - 1) / nanos[1]);
  EXPECT_GE(numRepeats, 1);

  const auto& arms = records.at("arm");
  // Two warm-ups, the calibration and two blocks of two arms.
  ASSERT_EQ(arms.size(), 2 + 1 + 4);
  EXPECT_EQ(arms[2]["phase"], "calibration");
  EXPECT_EQ(arms[2]["repeats"], 3);
  for (const auto& arm : select(arms, "phase", "primary")) {
    EXPECT_EQ(arm["repeats"], numRepeats);
  }
  const auto& runs = records.at("run");
  EXPECT_EQ(runs.size(), 2 + 3 + 4 * numRepeats);
  EXPECT_EQ(records.at("summary")[0]["repeats"], numRepeats);
  // An idle window before and after every execution.
  EXPECT_EQ(records.at("idle").size(), 2 * runs.size());
  // The rows of the first execution of each arm only.
  EXPECT_EQ(records.at("result").size(), 2);
  EXPECT_EQ(records.at("row").size(), 200);
  int32_t numWritten{0};
  for (const auto& run : runs) {
    numWritten += run["rows_written"].asBool();
    EXPECT_EQ(run["typed_sha256"], runs[0]["typed_sha256"]);
  }
  EXPECT_EQ(numWritten, 2);
}

// The same root seed gives the same draws in another process; another root
// seed gives others.
TEST_F(MemoryTrafficTpcdsTest, seedsReproduce) {
  const auto directory = common::testutil::TempDirectoryPath::create();
  writeQuery3Files(directory->getPath());
  auto config = makeConfig(directory->getPath());
  config.arms = "D";
  config.numWarmupRuns = 0;
  config.dumpResults = "none";
  const auto digests = [&](uint64_t seed) {
    config.seed = seed;
    const auto records = runCell(config, makeSource());
    std::vector<std::string> result;
    for (const auto& stratum : records.at("stratum")) {
      result.push_back(stratum["selected_digest"].asString());
    }
    EXPECT_EQ(records.count("result_schema"), 0);
    return result;
  };
  const auto first = digests(11);
  EXPECT_EQ(first, digests(11));
  EXPECT_NE(first, digests(12));
}

// A plan read from a file runs as the plan it was written from, and a file
// that does not name its statement is refused.
TEST_F(MemoryTrafficTpcdsTest, planFromJson) {
  const auto directory = common::testutil::TempDirectoryPath::create();
  writeQuery3Files(directory->getPath());
  auto config = makeConfig(directory->getPath());
  config.arms = "A";
  config.numWarmupRuns = 0;
  config.numRepeats = 1;
  const auto built = runCell(config, makeSource());

  const auto planPath = directory->getPath() + "/plans";
  std::filesystem::create_directories(planPath);
  {
    TpcdsPlans plans("memtraffic-hive", pool());
    plans.readTables(config.dataPath);
    const auto plan = plans.plan({3, 1});
    std::ofstream(planPath + "/Q3.json") << TpcdsPlans::toJson(plan.plan);
    // The same plan under the names of a query with two statements.
    std::ofstream(planPath + "/Q14.2.json") << TpcdsPlans::toJson(plan.plan);
    std::ofstream(planPath + "/Q23.json") << TpcdsPlans::toJson(plan.plan);
  }
  config.planPath = planPath;
  const auto loaded = runCell(config, makeSource());
  const auto& header = loaded.at("header")[0];
  EXPECT_EQ(header["plan_source"], "json");
  EXPECT_EQ(header["plan_file"], planPath + "/Q3.json");
  EXPECT_EQ(
      header["plan_fingerprint"], built.at("header")[0]["plan_fingerprint"]);
  EXPECT_EQ(header["scan_nodes"], built.at("header")[0]["scan_nodes"]);
  EXPECT_EQ(loaded.at("run")[0]["reference_check"], "match");
  EXPECT_EQ(
      loaded.at("run")[0]["typed_sha256"], built.at("run")[0]["typed_sha256"]);
  EXPECT_EQ(loaded.at("run")[0]["operators"].size(), built.at("run")[0]["operators"].size());

  const auto loadedPlan = TpcdsPlans::load({14, 2}, planPath, pool());
  EXPECT_EQ(loadedPlan.source, "json");
  EXPECT_EQ(loadedPlan.scans.size(), 3);
  VELOX_ASSERT_THROW(
      TpcdsPlans::load({14, 1}, planPath, pool()),
      "The plan file does not exist: " + planPath + "/Q14.1.json");
  VELOX_ASSERT_THROW(
      TpcdsPlans::load({23, 1}, planPath, pool()),
      "A plan file of a query with several statements must name its "
      "statement, as in Q23.1.json: " +
          planPath + "/Q23.json");
  std::ofstream(planPath + "/Q3.1.json") << "{}";
  VELOX_ASSERT_THROW(
      TpcdsPlans::load({3, 1}, planPath, pool()),
      "Two plan files claim one statement: " + planPath + "/Q3.json and " +
          planPath + "/Q3.1.json");
  runCell(config, makeSource(), false);
  EXPECT_EQ(failureCode_, "plan_error");
  EXPECT_THAT(failure_, testing::HasSubstr("Two plan files claim one statement"));
}

// The cell stops with a failure record and a kind of failure when a result
// cannot be trusted, and keeps what it wrote.
TEST_F(MemoryTrafficTpcdsTest, stops) {
  const auto directory = common::testutil::TempDirectoryPath::create();
  const auto path = directory->getPath();
  writeQuery3Files(path);
  auto config = makeConfig(path);
  config.arms = "AB";
  config.numRepeats = 1;
  const auto referenceFile = path + "/reference/03.1.json";
  const auto reference = folly::parseJson(*readText(referenceFile));
  const auto writeReference = [&](const folly::dynamic& changed) {
    std::ofstream(referenceFile) << folly::toJson(changed) << "\n";
  };
  {
    // No plan for the statement.
    auto other = config;
    other.statement = {14, 2};
    const auto records = runCell(other, makeSource(), false);
    EXPECT_EQ(failureCode_, "no_plan");
    EXPECT_EQ(failure_, "No plan is written for statement: 14.2");
    EXPECT_EQ(records.at("failure")[0]["code"], "no_plan");
    EXPECT_EQ(records.at("summary")[0]["complete"], false);
    EXPECT_EQ(records.count("run"), 0);
  }
  {
    // A reference file whose rows are not those of its digest.
    auto changed = reference;
    changed["rows"][5][3] = "0.01";
    writeReference(changed);
    runCell(config, makeSource(), false);
    EXPECT_EQ(failureCode_, "reference_error");
    EXPECT_EQ(
        failure_,
        "The rows of the reference file do not hash to its ordered_sha256 or "
        "do not match its count: " +
            referenceFile);
  }
  {
    // A reference file of another statement, and of another SQL file.
    auto changed = reference;
    changed["id"] = "03.2";
    writeReference(changed);
    runCell(config, makeSource(), false);
    EXPECT_EQ(
        failure_,
        "The reference file must be of statement 03.1: " + referenceFile +
            " is of 03.2");
    changed = reference;
    changed["sql_sha256"] = sha256Hex("other");
    writeReference(changed);
    runCell(config, makeSource(), false);
    EXPECT_EQ(failureCode_, "reference_error");
    EXPECT_THAT(
        failure_,
        testing::StartsWith(
            "The reference file was made from another SQL file: it has "
            "sql_sha256 " +
                sha256Hex("other")));
  }
  const auto rehash = [&](folly::dynamic& changed) {
    std::string lines;
    std::vector<std::string> sortedLines;
    for (const auto& row : changed["rows"]) {
      lines += folly::toJson(row) + "\n";
      sortedLines.push_back(folly::toJson(row) + "\n");
    }
    std::sort(sortedLines.begin(), sortedLines.end());
    changed["ordered_sha256"] = sha256Hex(lines);
    changed["multiset_sha256"] = sha256Hex(folly::join("", sortedLines));
    changed["count"] = changed["rows"].size();
  };
  {
    auto changed = reference;
    changed["columns"][3][1] = "DECIMAL(17,2)";
    writeReference(changed);
    const auto records = runCell(config, makeSource(), false);
    EXPECT_EQ(failureCode_, "reference_type_differs");
    EXPECT_EQ(records.at("row").size(), 100);
  }
  {
    // One cent off in one row: the first execution is written, flagged, and
    // the cell stops. Its rows are kept.
    auto changed = reference;
    auto cents = changed["rows"][5][3].asString();
    cents.back() = cents.back() == '9' ? '8' : '9';
    changed["rows"][5][3] = cents;
    rehash(changed);
    writeReference(changed);
    const auto records = runCell(config, makeSource(), false);
    EXPECT_EQ(failureCode_, "wrong_rows");
    EXPECT_THAT(
        failure_,
        testing::StartsWith("The rows differ from the reference file from row 5: "));
    ASSERT_EQ(records.at("run").size(), 1);
    const auto& run = records.at("run")[0];
    EXPECT_EQ(run["valid"], false);
    EXPECT_EQ(run["stop_code"], "wrong_rows");
    EXPECT_EQ(run["reference_check"], "rows_differ");
    EXPECT_EQ(run["reference_first_different_row"], 5);
    EXPECT_EQ(run["reference_multiset_match"], false);
    EXPECT_EQ(records.at("failure")[0]["num_executions_written"], 1);
    EXPECT_EQ(records.at("result").size(), 1);
    EXPECT_EQ(records.at("row").size(), 100);
  }
  {
    // The same rows in another order.
    auto changed = reference;
    std::swap(changed["rows"][5], changed["rows"][6]);
    rehash(changed);
    writeReference(changed);
    const auto records = runCell(config, makeSource(), false);
    EXPECT_EQ(failureCode_, "wrong_rows");
    EXPECT_THAT(failure_, testing::EndsWith("(the same rows in another order)"));
    EXPECT_EQ(records.at("run")[0]["reference_check"], "order_differs");
    EXPECT_EQ(records.at("run")[0]["reference_multiset_match"], true);
  }
  {
    // A row less.
    auto changed = reference;
    changed["rows"].erase(changed["rows"].begin());
    rehash(changed);
    writeReference(changed);
    const auto records = runCell(config, makeSource(), false);
    EXPECT_EQ(failureCode_, "wrong_row_count");
    EXPECT_EQ(
        failure_, "The query returned 100 rows, the reference file has 99");
  }
  writeReference(reference);
  {
    // Another count in the file of row counts.
    std::ofstream(path + "/rows.jsonl") << "{\"q\": 3, \"rows\": [38]}\n";
    runCell(config, makeSource(), false);
    EXPECT_EQ(failureCode_, "wrong_row_count");
    EXPECT_EQ(
        failure_,
        "The query returned 100 rows, the file of row counts has 38");
    std::ofstream(path + "/rows.jsonl") << "{\"q\": 4, \"rows\": [38]}\n";
    runCell(config, makeSource(), false);
    EXPECT_EQ(failureCode_, "reference_error");
    EXPECT_EQ(
        failure_,
        "The file of row counts has no line for query 3: " + path +
            "/rows.jsonl");
    std::ofstream(path + "/rows.jsonl") << "{\"q\": 3, \"rows\": [100]}\n";
  }
  {
    // A file that is not the one of the manifest.
    std::ofstream(path + "/manifest")
        << sha256Hex("x") << "  velox-sf1/item/part-00000.parquet\n"
        << sha256Hex("y") << "  velox-sf1/date_dim/part-00000.parquet\n";
    auto checked = config;
    checked.manifestPath = path + "/manifest";
    runCell(checked, makeSource(), false);
    EXPECT_EQ(failureCode_, "input_error");
    EXPECT_THAT(
        failure_,
        testing::MatchesRegex(
            "The file does not match the manifest: .*/data/date_dim/"
            "part-00000.parquet has sha256 [0-9a-f]+, the manifest " +
                sha256Hex("y")));
  }
  {
    // The counters are not available: the header and the plan are written,
    // no execution runs.
    const auto records = runCell(
        config, FakeMemoryTrafficSource::makeUnavailable("no PMU"), false);
    EXPECT_EQ(failure_, "The counters are unavailable: no PMU");
    EXPECT_EQ(failureCode_, "measurement");
    EXPECT_EQ(records.at("header").size(), 1);
    EXPECT_EQ(records.at("plan").size(), 1);
    EXPECT_EQ(records.count("run"), 0);
  }
  {
    // A configuration the cell does not know.
    auto wrong = config;
    wrong.arms = "ABC";
    runCell(wrong, makeSource(), false);
    EXPECT_EQ(
        failure_, "The arms must be some of A, B and D, each once: ABC");
    wrong = config;
    wrong.diagnostics = {"first8"};
    runCell(wrong, makeSource(), false);
    EXPECT_EQ(failure_, "Unknown diagnostic: first8");
    wrong = config;
    wrong.input = "disk";
    runCell(wrong, makeSource(), false);
    EXPECT_EQ(failure_, "The input must be 'memory' or 'file': disk");
  }
  // After all that the cell still runs.
  const auto records = runCell(config, makeSource());
  EXPECT_EQ(records.at("summary")[0]["complete"], true);
}

// The other ways to read the input: from the file system, and with Velox's
// cache of file data.
TEST_F(MemoryTrafficTpcdsTest, inputs) {
  const auto directory = common::testutil::TempDirectoryPath::create();
  writeQuery3Files(directory->getPath());
  auto config = makeConfig(directory->getPath());
  config.arms = "BD";
  config.numRepeats = 1;
  config.numWarmupRuns = 0;
  const auto memory = runCell(config, makeSource());
  {
    auto fromFile = config;
    fromFile.input = "file";
    const auto records = runCell(fromFile, makeSource());
    const auto& header = records.at("header")[0];
    EXPECT_EQ(header["input"], "file");
    EXPECT_EQ(header["input_pages_check"]["at_start"], nullptr);
    EXPECT_EQ(header["input_files"][0]["path"], header["input_files"][0]["source"]);
    EXPECT_EQ(
        header["input_files"][0]["sha256"],
        memory.at("header")[0]["input_files"][0]["sha256"]);
    for (const auto& run : records.at("run")) {
      EXPECT_EQ(run["input_reads"].size(), 0);
      EXPECT_EQ(run["typed_sha256"], memory.at("run")[0]["typed_sha256"]);
      EXPECT_EQ(run["splits_finished"], 3);
    }
  }
  {
    auto cached = config;
    cached.dataCache = true;
    const auto records = runCell(cached, makeSource());
    EXPECT_EQ(records.at("header")[0]["data_cache"], true);
    const auto& runs = records.at("run");
    // The first execution reads the files, the others the cache.
    EXPECT_GT(runs[0]["input_reads"][0]["bytes"].asInt(), 0);
    for (const auto& run : runs) {
      EXPECT_EQ(run["typed_sha256"], memory.at("run")[0]["typed_sha256"]);
    }
  }
}

TEST(RdpmcTest, compactHeader) {
  folly::dynamic header = folly::dynamic::object("sets", 3)("sample_one_in", 64);
  setCompactHeader(header);
  EXPECT_EQ(header.at("design"), "compact");
  EXPECT_EQ(header.at("sets"), 1);
  EXPECT_TRUE(header.at("sample_one_in").isNull());
}

TEST(AsyncPilotTest, boundedHistoryAndMarkers) {
  GnrGroups groups(nullptr, "/sys", "/proc/cpuinfo", GnrGroups::Scope::Screen);
  pilot::Collector reader(groups, 4, 0, 2);
  std::thread writer([&] {
    for (int i = 0; i < 3; ++i)
      reader.sweep();
  });
  writer.join();
  EXPECT_EQ(reader.size, 2);
  EXPECT_EQ(reader.dropped, 1);
  EXPECT_LT(reader.history[0].published, reader.history[1].boxes[0].begin);
  pilot::Markers markers(1);
  exec::OperatorCallInfo info{};
  info.planNodeId = "17";
  auto token = markers.onEnter(info);
  markers.onExit(info, token, true);
  EXPECT_TRUE(markers.calls.front().threw);
  EXPECT_EQ(markers.onEnter(info), 0);
  EXPECT_EQ(markers.dropped, 2);
  markers.reset();
  auto next = markers.onEnter(info);
  EXPECT_NE(next, token);
  markers.onExit(info, token, false);
  EXPECT_EQ(markers.calls.front().end, 0);
  EXPECT_THROW(markers.reset(), std::logic_error);
  markers.onExit(info, next, false);
  std::thread closer([&] { markers.onExit(info, next, false); });
  closer.join();
  EXPECT_EQ(markers.foreign, 1);
  EXPECT_EQ(markers.calls.front().ordinal, 0);
}

TEST(AsyncPilotTest, faultCutoff) {
  rusage endpoint[2]{}, afterParsing[2]{};
  faults(endpoint);
  const auto saved = endpoint[1].ru_minflt;
  auto* page = mmap(
      nullptr,
      4096,
      PROT_READ | PROT_WRITE,
      MAP_PRIVATE | MAP_ANONYMOUS,
      -1,
      0);
  ASSERT_NE(page, MAP_FAILED);
  *static_cast<volatile char*>(page) = std::stoi("17");
  faults(afterParsing);
  EXPECT_EQ(endpoint[1].ru_minflt, saved);
  EXPECT_GT(afterParsing[1].ru_minflt, saved);
  munmap(page, 4096);
}

TEST(AsyncPilotTest, metadata) {
  folly::dynamic record = folly::dynamic::object;
  pilot::describeSamples(record, 1, 0);
  EXPECT_EQ(record["boundary_snapshots"]["b2cmi"], 2);
  EXPECT_EQ(record["attempted_sweeps"], 1);
  EXPECT_EQ(record["sweeps"], 1);
  GnrGroups g(nullptr, "/sys", "/proc/cpuinfo", GnrGroups::Scope::Screen);
  auto a = g.read(1);
  auto b = g.read(1);
  auto window = familyWindow(1, a, b, true);
  EXPECT_FALSE(window.count("full_count"));
  EXPECT_EQ(window["counts"].size(), 2);
}

TEST(AsyncPilotTest, shutdown) {
  static_assert(!std::is_copy_constructible_v<pilot::Session>);
  static_assert(!std::is_copy_assignable_v<pilot::Session>);
  GnrGroups legacy(nullptr);
  EXPECT_THROW((pilot::Collector(legacy, 4, 0)), std::logic_error);
  GnrGroups groups(nullptr, "/sys", "/proc/cpuinfo", GnrGroups::Scope::Screen);
  pilot::Collector c(groups, 4, 0);
  for (int i = 0; i <= 16384; ++i)
    c.sweep();
  EXPECT_EQ(c.dropped, 1);
  EXPECT_EQ(c.size, 16384);
  EXPECT_THROW(c.finish(), std::logic_error);
  if (!pilot::topology(4))
    GTEST_SKIP() << "Requires taskset -c 2 and CPU 4";
  for (bool start : {false, true}) {
    try {
      pilot::Session session(&c);
      c.go = start;
      throw std::runtime_error("injected");
    } catch (const std::runtime_error&) {
      EXPECT_FALSE(c.thread.joinable());
      if (!start) {
        EXPECT_EQ(c.size, 0);
      }
    }
  }
  c.prepare();
  EXPECT_THROW(c.prepare(), std::logic_error);
  c.go = true;
  std::this_thread::sleep_for(std::chrono::milliseconds(1));
  c.finish();
  EXPECT_EQ(c.dropped, 0);
  EXPECT_THROW(c.finish(), std::logic_error);
  c.prepare();
  c.finish();
  EXPECT_EQ(c.size, 0);
}

TEST(AsyncPilotTest, timeout) {
  EXPECT_EXIT(
      pilot::awaitReady([] { return false; }, 100000),
      ::testing::ExitedWithCode(124),
      "ownership timeout");
}

// Runs the cell the flags describe.
TEST_F(MemoryTrafficTpcdsTest, cell) {
  if (!FLAGS_memory_traffic_tpcds) {
    GTEST_SKIP() << "Pass --memory_traffic_tpcds to run.";
  }
  TpcdsCellConfig config;
  std::vector<TpcdsStatement> statements;
  std::string error;
  ASSERT_TRUE(
      TpcdsStatement::parseList(
          FLAGS_memory_traffic_tpcds_queries, statements, error))
      << "--memory_traffic_tpcds_queries: " << error;
  ASSERT_EQ(statements.size(), 1)
      << "--memory_traffic_tpcds_queries must name exactly one statement, "
         "such as 3 or 14.2: "
      << FLAGS_memory_traffic_tpcds_queries;
  config.statement = statements[0];
  config.sourceName = FLAGS_memory_traffic_tpcds_source;
  config.dataPath = FLAGS_memory_traffic_tpcds_data;
  config.manifestPath = FLAGS_memory_traffic_tpcds_manifest;
  config.sqlPath = FLAGS_memory_traffic_tpcds_sql;
  config.referencePath = FLAGS_memory_traffic_tpcds_reference_dir;
  config.rowCountsPath = FLAGS_memory_traffic_tpcds_row_counts;
  config.planPath = FLAGS_memory_traffic_tpcds_plan_dir;
  config.input = FLAGS_memory_traffic_tpcds_input;
  config.dataCache = FLAGS_memory_traffic_tpcds_data_cache;
  config.arms = FLAGS_memory_traffic_tpcds_arms;
  config.numSets = FLAGS_memory_traffic_tpcds_sets;
  config.blockSeed = FLAGS_memory_traffic_tpcds_block_seed;
  config.seed = FLAGS_memory_traffic_tpcds_seed;
  config.oneIn = FLAGS_memory_traffic_tpcds_sample_one_in;
  config.numRepeats = FLAGS_memory_traffic_tpcds_repeats;
  config.targetNanos = FLAGS_memory_traffic_tpcds_target_ms * 1'000'000LL;
  config.numCalibrationRuns = FLAGS_memory_traffic_tpcds_calibration_runs;
  config.numWarmupRuns = FLAGS_memory_traffic_tpcds_warmup_runs;
  folly::split(
      ',', FLAGS_memory_traffic_tpcds_diagnostics, config.diagnostics, true);
  config.numDiagnosticArms = FLAGS_memory_traffic_tpcds_diagnostic_arms;
  config.idleMillis = FLAGS_memory_traffic_tpcds_idle_ms;
  config.idleScope = FLAGS_memory_traffic_tpcds_idle_scope;
  config.outputPath = FLAGS_memory_traffic_tpcds_output;
  config.callRecordModes = FLAGS_memory_traffic_tpcds_call_records;
  config.maxCallRecords = FLAGS_memory_traffic_tpcds_max_call_records;
  config.dumpResults = FLAGS_memory_traffic_tpcds_dump_results;
  config.numSampleCostIterations =
      FLAGS_memory_traffic_tpcds_sample_cost_iterations;
  config.cpu = FLAGS_memory_traffic_cpu;
  config.node = FLAGS_memory_traffic_node;
  config.packageId = FLAGS_memory_traffic_package_id;
  config.secondScheduler = FLAGS_memory_traffic_second_scheduler;
  config.layout = FLAGS_memory_traffic_layout;
  config.expectImcs = FLAGS_memory_traffic_expect_imcs;
  config.imcGroups = FLAGS_memory_traffic_imc_groups;

  ASSERT_TRUE(config.layout == "single" || config.layout == "group")
      << "--memory_traffic_layout must be 'single' or 'group'.";
  std::shared_ptr<MemoryTrafficSource> source;
  const auto mode = FLAGS_memory_traffic_tpcds_async;
  ASSERT_TRUE(mode == "off" || mode == "screen" || mode == "fresh");
  const auto rdMode = FLAGS_memory_traffic_tpcds_rdpmc;
  config.selective = FLAGS_memory_traffic_c60;
  if (config.selective != "off") {
    ASSERT_TRUE(
        (((config.selective == "script" || config.selective == "rehearsal") &&
          config.sourceName == "fake") ||
         (config.selective == "live" && config.sourceName == "r2" &&
          config.node == 0 && config.packageId == 0 && !config.skipPageCheck &&
          config.imcGroups.empty() && FLAGS_memory_traffic_c60_fault.empty())) &&
        config.input == "memory" &&
        !config.dataCache && config.statement.query == 3 &&
        config.statement.statement == 1 && !config.outputPath.empty() &&
        !config.manifestPath.empty() && !config.referencePath.empty() &&
        mode == "off" && rdMode == "off" && !FLAGS_memory_traffic_tpcds_b2cmi &&
        config.cpu == 2);
    config.compact = true;
  }
  config.rdpmc = rdMode != "off";
  config.r2 = FLAGS_memory_traffic_tpcds_rdpmc_events == "R2";
  ASSERT_TRUE(
      FLAGS_memory_traffic_tpcds_rdpmc_events == "88" ||
      (config.r2 && config.rdpmc));
  if (config.rdpmc) {
    config.controls = rdMode == "controls";
    config.compact = rdMode == "compact" && config.r2;
    ASSERT_TRUE(rdMode == "screen" || config.controls || config.compact);
    ASSERT_TRUE(
        mode == "off" && !FLAGS_memory_traffic_tpcds_b2cmi &&
        config.statement.query == 3 && config.statement.statement == 1 &&
        config.cpu == 2 && config.node == 0 && config.packageId == 0 &&
        config.seed == 7 && config.numRepeats == 12 &&
        !config.outputPath.empty() && !config.manifestPath.empty() &&
        !config.sqlPath.empty() && !config.rowCountsPath.empty() &&
        config.expectImcs == 8 && config.secondScheduler &&
        config.layout == "group");
    config.diagnostics.clear();
    config.numDiagnosticArms = 0;
  }
  config.screen = mode == "screen";
  if (mode != "off") {
    ASSERT_TRUE(config.sourceName == "fake" || config.sourceName == "imc");
    ASSERT_TRUE(
        !config.outputPath.empty() && config.cpu == 2 && config.node == 0 &&
        config.packageId == 0);
    ASSERT_TRUE(pilot::topology(FLAGS_memory_traffic_tpcds_reader_cpu));
    if (mode == "fresh") {
      ASSERT_EQ(FLAGS_memory_traffic_tpcds_period_ns, 0);
      GnrGroups groups(
          config.sourceName == "fake" ? nullptr : PerfEventSyscalls::system(),
          "/sys",
          "/proc/cpuinfo",
          GnrGroups::Scope::Fresh);
      pilot::fresh(
          groups, FLAGS_memory_traffic_tpcds_reader_cpu, config.outputPath);
      return;
    }
    ASSERT_EQ(config.statement.query, 3);
    ASSERT_EQ(config.statement.statement, 1);
    config.diagnostics.clear();
    config.numDiagnosticArms = 0;
  }
  config.paired =
      FLAGS_memory_traffic_tpcds_b2cmi || config.screen || config.rdpmc;
  if (config.paired) {
    ASSERT_TRUE(config.sourceName == "imc" || config.sourceName == "fake");
    if (!config.numRepeats) {
      config.numRepeats = 12;
    }
    config.callRecordModes = (config.screen || config.rdpmc) ? "" : "CDI";
    source = std::make_shared<PairedTraffic>(
        config.sourceName == "fake",
        (config.screen || config.rdpmc) ? GnrGroups::Scope::Screen
                                        : GnrGroups::Scope::Legacy);
  } else if (config.selective == "live") {
    // The listener owns the only counters, for the duration of D/T.
    source.reset();
  } else if (config.sourceName == "fake") {
    source = makeSource();
  } else {
    ASSERT_EQ(config.sourceName, "imc")
        << "--memory_traffic_tpcds_source must be 'imc' or 'fake'.";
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
  TpcdsCell cell(config, source, pool());
  ASSERT_TRUE(cell.run()) << "The cell stopped: " << cell.failure();
}

} // namespace
} // namespace facebook::velox::memtraffic::test
