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

// Runs one serial query whose memory transfer can be moved from one operator
// to another without changing the plan, the calls or the rows, to see
// whether sampled calls attribute the transfer to the operator that made it.
//
//   Values -> Project X -> Project Y -> Filter -> Aggregation
//
// X and Y each call a function of this file that returns its input. What the
// function does besides is set per run:
//
//   xt  X moves the payload (one cold chunk per batch, read or written with
//       non-temporal stores), Y computes in registers for as long.
//   yt  The same with X and Y swapped.
//   eq  Each moves half of every chunk and computes half as long.
//   kk  Both compute, nothing is moved.
//
// The filter drops every second batch whole, so half of its calls and of the
// calls after it carry no rows.
//
// One process measures one direction of transfer. A block runs every variant
// without a listener (mode A) and with SelectiveTrafficListener drawing one
// call in N per stratum (mode D), in an order that changes from block to
// block, and then each stage's work alone, outside of Velox, between two
// samples of the counters. All D runs of a block draw with the same seed,
// and so sample the same calls of every stratum. Every run logs what each
// stage did by its own count. Nothing is subtracted for idle traffic and no
// run is left out; checks that failed are logged as gates.
//
// MemoryTrafficStageTest.cell runs the cell the flags describe and is
// skipped without --memory_traffic_stage. The other cases run small cells
// over a fake source.

#include <algorithm>
#include <cstring>
#include <fstream>
#include <map>
#include <random>
#include <set>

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

DECLARE_int32(memory_traffic_cpu);
DECLARE_int32(memory_traffic_node);
DECLARE_int32(memory_traffic_package_id);
DECLARE_bool(memory_traffic_second_scheduler);
DECLARE_string(memory_traffic_layout);
DECLARE_int32(memory_traffic_expect_imcs);
DECLARE_string(memory_traffic_imc_groups);

DEFINE_bool(
    memory_traffic_stage,
    false,
    "Runs MemoryTrafficStageTest.cell, which is skipped otherwise.");
DEFINE_string(
    memory_traffic_stage_source,
    "imc",
    "Counters of the cell: 'imc' for the memory controllers of the host, "
    "'fake' for a source that counts its own samples.");
DEFINE_string(
    memory_traffic_stage_direction,
    "read",
    "What the payload is: 'read' for cold reads, 'write' for non-temporal "
    "stores.");
DEFINE_int32(
    memory_traffic_stage_batches,
    8'192,
    "Number of batches the query runs, each a call of every stage. A "
    "multiple of 16.");
DEFINE_int32(
    memory_traffic_stage_chunk_kib,
    512,
    "Size of the chunk of the payload one batch moves, in KiB.");
DEFINE_int32(memory_traffic_stage_batch_size, 1'024, "Rows per batch.");
DEFINE_int32(memory_traffic_stage_blocks, 6, "Number of blocks.");
DEFINE_string(
    memory_traffic_stage_modes,
    "AD",
    "Modes every variant runs in each block: A without a listener, D with "
    "a listener that draws.");
DEFINE_uint64(
    memory_traffic_stage_order_seed,
    7'301,
    "Seed of the order of the runs of every block.");
DEFINE_uint64(
    memory_traffic_stage_seed,
    0,
    "Seed of the seeds of the draws and of the content of the payload. Zero "
    "picks a fresh one.");
DEFINE_uint32(
    memory_traffic_stage_sample_one_in,
    64,
    "Mode D samples one call in this many per stratum.");
DEFINE_uint64(
    memory_traffic_stage_compute_iterations,
    0,
    "Steps a computing stage takes per batch. Zero times the payload and "
    "the step before the first run and takes as many steps as last as long "
    "as moving one chunk.");
DEFINE_bool(
    memory_traffic_stage_isolated,
    true,
    "Runs each stage's work alone after the runs of every block.");
DEFINE_int32(
    memory_traffic_stage_idle_ms,
    200,
    "Length of the idle window before and after every run.");
DEFINE_int64(
    memory_traffic_stage_max_call_records,
    65'536,
    "Number of sampled calls a D run keeps a record of.");
DEFINE_string(
    memory_traffic_stage_output,
    "",
    "File the records are written to. The sampled calls go to its name plus "
    "'.calls.jsonl'.");
DEFINE_int32(
    memory_traffic_stage_sample_cost_iterations,
    20'000,
    "Number of samples timed back to back before the first run.");

namespace facebook::velox::memtraffic::test {
namespace {

using exec::OperatorMethod;
using exec::Task;
using SelectionKind = SelectiveTrafficListener::SelectionKind;

constexpr const char* kStageNames[] = {"X", "Y"};
constexpr const char* kVariants[] = {"xt", "yt", "eq", "kk"};

// What a cell measures. See the flags.
struct StageConfig : TrafficCellConfig {
  std::string direction{"read"};
  int32_t numBatches{64};
  uint64_t chunkBytes{4'096};
  int32_t batchSize{64};
  int32_t numBlocks{6};
  std::string modes{"AD"};
  uint64_t orderSeed{7'301};
  uint64_t seed{0};
  uint32_t oneIn{64};
  uint64_t computeIterations{0};
  bool isolated{true};
  int64_t maxCallRecords{65'536};
};

// One run of a block: a variant in a mode, or the work of one stage alone.
struct BlockRun {
  std::string variant;
  // "A", "D" or "isolated".
  std::string mode;
  // The stage of an isolated run, otherwise negative.
  int32_t stage{-1};

  bool operator==(const BlockRun& other) const = default;
};

// The runs of each block in their order: every variant in every mode,
// shuffled, with xt before yt in one block of every two and yt before xt in
// the other, then the isolated runs, shuffled.
std::vector<std::vector<BlockRun>> blockRuns(
    int32_t numBlocks,
    const std::string& modes,
    bool isolated,
    uint64_t seed) {
  uint64_t state{seed};
  const auto shuffle = [&](auto& values) {
    for (auto i = values.size() - 1; i > 0; --i) {
      state += 0x9e3779b97f4a7c15ULL;
      std::swap(values[i], values[mix(state) % (i + 1)]);
    }
  };
  // Which blocks xt leads: one of every two blocks, at random.
  std::vector<char> xtLeads(numBlocks);
  for (auto i = 0; i < numBlocks; i += 2) {
    state += 0x9e3779b97f4a7c15ULL;
    xtLeads[i] = mix(state) % 2;
    if (i + 1 < numBlocks) {
      xtLeads[i + 1] = !xtLeads[i];
    }
  }
  std::vector<std::vector<BlockRun>> result;
  for (auto block = 0; block < numBlocks; ++block) {
    std::vector<BlockRun> runs;
    for (const auto* variant : kVariants) {
      for (const auto mode : modes) {
        runs.push_back({variant, std::string(1, mode), -1});
      }
    }
    shuffle(runs);
    const auto first = std::find_if(runs.begin(), runs.end(), [](auto& run) {
      return run.variant == "xt" || run.variant == "yt";
    });
    if ((first->variant == "xt") != (xtLeads[block] != 0)) {
      for (auto& run : runs) {
        if (run.variant == "xt") {
          run.variant = "yt";
        } else if (run.variant == "yt") {
          run.variant = "xt";
        }
      }
    }
    if (isolated) {
      std::vector<BlockRun> alone;
      for (const auto* variant : kVariants) {
        for (auto stage = 0; stage < 2; ++stage) {
          alone.push_back({variant, "isolated", stage});
        }
      }
      shuffle(alone);
      runs.insert(runs.end(), alone.begin(), alone.end());
    }
    result.push_back(std::move(runs));
  }
  return result;
}

// Runs one cell. See the comment at the top of the file.
class StageCell : public TrafficCell {
 public:
  StageCell(
      const StageConfig& config,
      std::shared_ptr<MemoryTrafficSource> source,
      memory::MemoryPool* pool)
      : TrafficCell(config, std::move(source)), config_{config}, pool_{pool} {}

  ~StageCell() {
    activeWork[0] = nullptr;
    activeWork[1] = nullptr;
    if (payload_ != nullptr) {
      munmap(payload_, payloadBytes_);
    }
  }

  // Runs the cell and writes its records. Returns false if it stopped, with
  // the cause in failure().
  bool run() {
    if (config_.outputPath.empty() || !openOutput()) {
      failure_ = "Cannot write the output file: " + config_.outputPath;
      return false;
    }
    callsPath_ = config_.outputPath + ".calls.jsonl";
    try {
      setUp();
      runAll();
    } catch (const CellStop& stop) {
      failure_ = stop.what();
    } catch (const std::exception& e) {
      failure_ = fmt::format("Unexpected error: {}", e.what());
    }
    activeWork[0] = nullptr;
    activeWork[1] = nullptr;
    {
      // Written once, after the last run: a write between runs leaves pages
      // for the kernel to write back during later runs.
      std::ofstream callsFile(callsPath_, std::ios::trunc);
      for (const auto& line : callLines_) {
        callsFile << line << '\n';
      }
      if (!callsFile && failure_.empty()) {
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
    folly::dynamic summary = folly::dynamic::object;
    summary["record"] = "summary";
    summary["complete"] = completed_ && failure_.empty();
    summary["failure"] = failure_;
    summary["runs"] = numRuns_;
    summary["blocks_written"] = numBlocksWritten_;
    summary["failed_block_gates"] = numFailedBlockGates_;
    summary["calls_written"] = callLines_.size();
    write(summary);
    return failure_.empty();
  }

  const std::string& failure() const {
    return failure_;
  }

 private:
  struct RunSpec {
    // "warmup" or "primary".
    std::string phase;
    int32_t block{-1};
    int32_t position{-1};
    BlockRun run;
    uint64_t seed{0};
  };

  // What a D run drew, to compare with the other D runs of its block.
  struct Draws {
    int32_t runIndex{0};
    std::string variant;
    // Per stratum: calls entered, calls selected and the digest of the
    // selected ordinals.
    std::map<std::tuple<int32_t, int32_t, int32_t>, std::string> strata;
  };

  bool writes() const {
    return config_.direction == "write";
  }

  uint64_t payloadPerRun() const {
    return config_.chunkBytes * config_.numBatches;
  }

  void setUp() {
    if (config_.direction != "read" && config_.direction != "write") {
      stop("The direction must be 'read' or 'write': " + config_.direction);
    }
    if (config_.numBatches <= 0 || config_.numBatches % 16 != 0) {
      stop(
          fmt::format(
              "The number of batches must be a positive multiple of 16: {}",
              config_.numBatches));
    }
    if (config_.chunkBytes == 0 ||
        config_.chunkBytes % (2 * kCacheLineBytes) != 0) {
      stop(
          fmt::format(
              "The chunk must be a positive multiple of two cache lines: {} "
              "bytes",
              config_.chunkBytes));
    }
    if (config_.modes.empty() ||
        config_.modes.find_first_not_of("AD") != std::string::npos ||
        (config_.modes.size() == 2 && config_.modes[0] == config_.modes[1]) ||
        config_.modes.size() > 2) {
      stop("The modes must be A, D or both: " + config_.modes);
    }
    if (config_.batchSize <= 0 || config_.numBlocks <= 0 ||
        config_.oneIn == 0 || config_.idleMillis < 0 ||
        config_.maxCallRecords <= 0 || config_.numSampleCostIterations <= 0) {
      stop("A count or length of the configuration is out of range");
    }
    if (config_.sourceName == "imc" &&
        (config_.cpu < 0 || config_.node < 0 || config_.packageId < 0)) {
      stop(
          "A cell over the counters of the host must name its CPU, NUMA node "
          "and package: --memory_traffic_cpu, --memory_traffic_node, "
          "--memory_traffic_package_id");
    }
    parseImcGroups();
    seed_ = config_.seed;
    if (seed_ == 0) {
      std::random_device device;
      seed_ = (static_cast<uint64_t>(device()) << 32) ^ device() ^ nowNanos();
      if (seed_ == 0) {
        seed_ = 1;
      }
    }
    registerStageFunctions();
    blockRuns_ = blockRuns(
        config_.numBlocks, config_.modes, config_.isolated, config_.orderSeed);

    describeCounters();
    place();
    payloadBytes_ = payloadPerRun();
    const auto memory = checkMemory(
        payloadBytes_ +
        (imc_ != nullptr && !config_.imcGroups.empty() ? config_.imcMapBytes
                                                       : 0));
    const auto imcMap =
        config_.imcGroups.empty() ? folly::dynamic(nullptr) : measureImcMap();
    makePayload();
    makeInput();
    calibrateCompute();

    uint64_t llcBytes{0};
    if (config_.cpu >= 0) {
      const auto text = readText(sysfs(
          fmt::format(
              "devices/system/cpu/cpu{}/cache/index3/size", config_.cpu)));
      if (text.has_value()) {
        llcBytes = std::strtoull(text->c_str(), nullptr, 10) * 1'024;
      }
    }

    folly::dynamic header = folly::dynamic::object;
    header["record"] = "header";
    header["kind"] = "stage";
    header["schema"] = 1;
    header["direction"] = config_.direction;
    header["batches"] = config_.numBatches;
    header["batch_size"] = config_.batchSize;
    header["chunk_bytes"] = number(config_.chunkBytes);
    header["payload_bytes"] = number(payloadBytes_);
    header["llc_bytes"] =
        llcBytes == 0 ? folly::dynamic(nullptr) : number(llcBytes);
    header["gate_payload_size"] = llcBytes == 0
        ? folly::dynamic(nullptr)
        : folly::dynamic(payloadBytes_ >= 8 * llcBytes ? "PASS" : "FAIL");
    header["blocks"] = config_.numBlocks;
    header["modes"] = config_.modes;
    header["order_seed"] = folly::to<std::string>(config_.orderSeed);
    header["seed"] = folly::to<std::string>(seed_);
    header["sample_one_in"] = config_.oneIn;
    header["isolated"] = config_.isolated;
    header["max_call_records"] = config_.maxCallRecords;
    header["compute_iterations"] = number(computeIterations_);
    header["compute_iterations_from"] =
        config_.computeIterations > 0 ? "flag" : "timed";
    header["timed_transfer_ns_per_call"] = number(transferNanosPerCall_);
    header["timed_compute_ns_per_1000_iterations"] =
        number(computeNanosPerThousand_);
    header["expected_sum"] = expectedSum_;
    header["calls_file"] = callsPath_;
    header["memory"] = memory;
    header["imc_groups"] = config_.imcGroups.empty()
        ? folly::dynamic(nullptr)
        : folly::dynamic(config_.imcGroups);
    header["imc_map"] = imcMap;
    {
      folly::dynamic orders = folly::dynamic::array;
      for (const auto& runs : blockRuns_) {
        orders.push_back(orderName(runs));
      }
      header["block_orders"] = orders;
    }
    addPlacement(header);
    header["plan"] =
        "Values (16 batches, repeated) -> Project X -> Project Y -> Filter "
        "(drops every second batch) -> Aggregation sum, serial";
    {
      folly::dynamic variants = folly::dynamic::object;
      variants["xt"] = "X moves a chunk per call, Y computes";
      variants["yt"] = "Y moves a chunk per call, X computes";
      variants["eq"] =
          "X moves the first half of the chunk, Y the second; each computes "
          "half as long";
      variants["kk"] = "X and Y compute; nothing is moved";
      header["variants"] = variants;
    }
    header["raw_note"] =
        "Every value is as measured. Nothing is subtracted for idle or "
        "background traffic and no correction is applied. The gates are "
        "checks that are logged; no run or block is left out for failing "
        "one.";
    header["isolated_note"] =
        "An isolated run calls the work of one stage of a variant once per "
        "batch outside of Velox, between two samples of the counters.";
    write(header);
    writeCounters();
    checkCounters();
    measureSampleCost();
  }

  static std::string orderName(const std::vector<BlockRun>& runs) {
    std::vector<std::string> names;
    for (const auto& run : runs) {
      names.push_back(
          run.stage < 0
              ? run.variant + run.mode
              : fmt::format("{}i{}", run.variant, kStageNames[run.stage]));
    }
    return folly::join(",", names);
  }

  // Maps and fills the payload on this thread and checks its node.
  void makePayload() {
    void* address = mmap(
        nullptr,
        payloadBytes_,
        PROT_READ | PROT_WRITE,
        MAP_PRIVATE | MAP_ANONYMOUS,
        -1,
        0);
    if (address == MAP_FAILED) {
      stop(fmt::format("Cannot map {} bytes", payloadBytes_));
    }
    payload_ = static_cast<uint64_t*>(address);
    fillPayload();
    checkOnNode(payload_, payloadBytes_, config_.node, "the payload");
    checkedPages_.push_back(payload_);
  }

  // Writes the content a reading stage sums, and the sums of the first and
  // of the second halves of the chunks.
  void fillPayload() {
    const auto wordsPerChunk = config_.chunkBytes / 8;
    halfSums_[0] = 0;
    halfSums_[1] = 0;
    for (uint64_t i = 0; i < payloadBytes_ / 8; ++i) {
      payload_[i] = mix(seed_ + i);
      halfSums_[(i % wordsPerChunk) >= wordsPerChunk / 2] += payload_[i];
    }
  }

  // Sixteen batches of two columns: a value, and a key that is the same in
  // all rows of a batch and zero in every second batch.
  void makeInput() {
    const auto rowType = ROW({"c0", "k"}, BIGINT());
    int64_t sum{0};
    for (auto batch = 0; batch < 16; ++batch) {
      auto values = BaseVector::create<FlatVector<int64_t>>(
          BIGINT(), config_.batchSize, pool_);
      auto keys = BaseVector::create<FlatVector<int64_t>>(
          BIGINT(), config_.batchSize, pool_);
      for (auto row = 0; row < config_.batchSize; ++row) {
        const int64_t value = batch * 1'000'003LL + row;
        values->set(row, value);
        keys->set(row, batch % 2);
        if (batch % 2 == 0) {
          sum += value;
        }
      }
      checkedPages_.push_back(values->mutableRawValues());
      batches_.push_back(
          std::make_shared<RowVector>(
              pool_,
              rowType,
              nullptr,
              config_.batchSize,
              std::vector<VectorPtr>{values, keys}));
    }
    expectedSum_ = sum * (config_.numBatches / 16);
    plan_ = exec::test::PlanBuilder()
                .values(batches_, false, config_.numBatches / 16)
                .project({"memtraffic_stage_x(c0) AS c0", "k"})
                .capturePlanNodeId(stageNodes_[0])
                .project({"memtraffic_stage_y(c0) AS c0", "k"})
                .capturePlanNodeId(stageNodes_[1])
                .filter("k = 0")
                .capturePlanNodeId(filterNode_)
                .singleAggregation({}, {"sum(c0)"})
                .planNode();
  }

  // Sets the steps of a computing stage: those of the flag, or as many as
  // last as long as moving one chunk of the payload cold.
  void calibrateCompute() {
    uint64_t best{~0ULL};
    constexpr uint64_t kSteps{1'000'000};
    for (auto i = 0; i < 5; ++i) {
      const auto begin = nowNanos();
      sink_ += computeChain(kSteps, i);
      best = std::min(best, nowNanos() - begin);
    }
    computeNanosPerThousand_ = std::max<uint64_t>(1, best / 1'000);
    StageWork work = transferWork(0, 1);
    evict(payload_, payloadBytes_);
    for (auto i = 0; i < config_.numBatches; ++i) {
      runStage(work);
    }
    transferNanosPerCall_ = work.wallNanos / config_.numBatches;
    if (writes()) {
      fillPayload();
    }
    computeIterations_ = config_.computeIterations > 0
        ? config_.computeIterations
        : std::max<uint64_t>(
              2, transferNanosPerCall_ * 1'000 / computeNanosPerThousand_);
  }

  // The work of a stage that moves part 'part' of 'numParts' equal parts of
  // every chunk.
  StageWork transferWork(int32_t part, int32_t numParts) const {
    StageWork work;
    const auto wordsPerChunk = config_.chunkBytes / 8;
    work.wordsPerCall = wordsPerChunk / numParts;
    work.strideWords = wordsPerChunk;
    work.words = payload_ + part * work.wordsPerCall;
    work.write = writes();
    return work;
  }

  // The work of 'stage' in 'variant'. A writing stage of run 'runIndex'
  // writes words no other run or stage writes.
  StageWork workFor(const std::string& variant, int32_t stage, int32_t runIndex)
      const {
    StageWork work;
    if (variant == "eq") {
      work = transferWork(stage, 2);
      work.computeIterations = computeIterations_ / 2;
    } else if (
        (variant == "xt" && stage == 0) || (variant == "yt" && stage == 1)) {
      work = transferWork(0, 1);
    } else {
      work.computeIterations = computeIterations_;
    }
    work.writeFirst = (static_cast<uint64_t>(runIndex + 1) << 44) |
        (static_cast<uint64_t>(stage) << 43);
    return work;
  }

  static const char* roleName(const StageWork& work) {
    if (work.wordsPerCall == 0) {
      return "compute";
    }
    if (work.computeIterations > 0) {
      return work.write ? "half_transfer_write_half_compute"
                        : "half_transfer_read_half_compute";
    }
    return work.write ? "transfer_write" : "transfer_read";
  }

  // The seed of the draws of every D run of 'block'. Negative blocks are
  // warm-ups.
  uint64_t blockSeed(int32_t block) const {
    return mix(
        seed_ + 0x9e3779b97f4a7c15ULL * static_cast<uint64_t>(block + 1'000));
  }

  void runAll() {
    // Every variant once, with a listener if any run has one.
    for (const auto* variant : kVariants) {
      RunSpec spec;
      spec.phase = "warmup";
      spec.run = {
          variant,
          config_.modes.find('D') != std::string::npos ? "D" : "A",
          -1};
      spec.seed = blockSeed(-1);
      runOne(spec);
    }
    for (auto block = 0; block < config_.numBlocks; ++block) {
      blockDraws_.clear();
      for (size_t i = 0; i < blockRuns_[block].size(); ++i) {
        RunSpec spec;
        spec.phase = "primary";
        spec.block = block;
        spec.position = i;
        spec.run = blockRuns_[block][i];
        spec.seed = blockSeed(block);
        runOne(spec);
      }
      writeBlock(block);
    }
    completed_ = true;
  }

  // What the D runs of a block show together: whether every stratum drew
  // the same calls in all of them, and which stage led.
  void writeBlock(int32_t block) {
    folly::dynamic record = folly::dynamic::object;
    record["record"] = "block";
    record["block"] = block;
    record["order"] = orderName(blockRuns_[block]);
    for (const auto& run : blockRuns_[block]) {
      if (run.variant == "xt" || run.variant == "yt") {
        record["leads"] = run.variant;
        break;
      }
    }
    record["draw_seed"] = folly::to<std::string>(blockSeed(block));
    folly::dynamic runs = folly::dynamic::array;
    bool same{true};
    for (const auto& draws : blockDraws_) {
      runs.push_back(draws.runIndex);
      same &= draws.strata == blockDraws_.front().strata;
    }
    record["d_runs"] = runs;
    if (blockDraws_.size() < 2) {
      record["gate_matched_draws"] = nullptr;
    } else {
      record["gate_matched_draws"] = same ? "PASS" : "FAIL";
      numFailedBlockGates_ += !same;
    }
    record["matched_draws_note"] =
        "PASS: every stratum entered and selected the same number of calls "
        "with the same digest of selected ordinals in all D runs of the "
        "block.";
    write(record);
    ++numBlocksWritten_;
  }

  void runOne(const RunSpec& spec) {
    const auto runIndex = numRuns_;
    const bool isolated = spec.run.stage >= 0;
    const bool drawn = spec.run.mode == "D";
    folly::dynamic labels = folly::dynamic::object;
    labels["run_index"] = runIndex;
    labels["phase"] = spec.phase;
    labels["block"] = spec.block;
    labels["position"] = spec.position;
    labels["variant"] = spec.run.variant;
    labels["mode"] = spec.run.mode;
    labels["isolated_stage"] = isolated
        ? folly::dynamic(kStageNames[spec.run.stage])
        : folly::dynamic(nullptr);

    StageWork works[2];
    for (auto stage = 0; stage < 2; ++stage) {
      works[stage] = workFor(spec.run.variant, stage, runIndex);
    }
    const bool moves = isolated
        ? works[spec.run.stage].wordsPerCall > 0
        : works[0].wordsPerCall + works[1].wordsPerCall > 0;
    // Evicted before the idle window, so that the window shows what the
    // eviction still moves.
    const auto evictStart = nowNanos();
    if (moves) {
      evict(payload_, payloadBytes_);
    }
    const auto evictNanos = nowNanos() - evictStart;
    idleWindow(labels, "before");

    std::shared_ptr<Task> task;
    std::shared_ptr<SelectiveTrafficListener> listener;
    if (!isolated) {
      task = Task::create(
          fmt::format("memory-traffic-stage-{}", runIndex),
          core::PlanFragment{plan_},
          0,
          core::QueryCtx::create(),
          Task::ExecutionMode::kSerial,
          exec::Consumer{});
      if (drawn) {
        SelectiveTrafficListener::Options options;
        options.selection.kind = SelectionKind::kRandom;
        options.selection.seed = spec.seed;
        options.selection.oneIn = config_.oneIn;
        options.selection.certainFirst = 0;
        options.maxCallRecords = config_.maxCallRecords;
        listener = std::make_shared<SelectiveTrafficListener>(source_, options);
        std::string reason;
        if (!SelectiveTrafficListener::attach(listener, *task, reason)) {
          stop("Cannot attach the listener: " + reason);
        }
      }
    }

    auto start = makeSnapshot();
    auto finish = makeSnapshot();
    int64_t sum{0};
    int64_t numResultRows{0};
    const auto placementBefore = checkPlacement("before a run");
    const auto activityBefore = readActivity();
    uint64_t wallStart;
    uint64_t wallEnd;
    uint64_t cpuStart;
    uint64_t cpuEnd;
    if (isolated) {
      auto& work = works[spec.run.stage];
      const auto numBatches = config_.numBatches;
      take(start);
      wallStart = nowNanos();
      cpuStart = threadCpuNanos();
      for (auto i = 0; i < numBatches; ++i) {
        runStage(work);
      }
      cpuEnd = threadCpuNanos();
      wallEnd = nowNanos();
      take(finish);
    } else {
      activeWork[0] = &works[0];
      activeWork[1] = &works[1];
      const auto drain = [&]() {
        while (auto result = task->next()) {
          const auto* values = result->childAt(0)->asFlatVector<int64_t>();
          for (auto row = 0; row < result->size(); ++row) {
            sum += values->valueAt(row);
          }
          numResultRows += result->size();
        }
      };
      if (drawn) {
        wallStart = nowNanos();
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
        wallEnd = nowNanos();
        start.sample = listener->runStart();
        start.counts = listener->runStartCounts();
        finish.sample = listener->runFinish();
        finish.counts = listener->runFinishCounts();
      } else {
        take(start);
        wallStart = nowNanos();
        cpuStart = threadCpuNanos();
        drain();
        cpuEnd = threadCpuNanos();
        wallEnd = nowNanos();
        take(finish);
      }
      activeWork[0] = nullptr;
      activeWork[1] = nullptr;
    }
    const auto activityAfter = readActivity();
    const auto placementAfter = checkPlacement("after a run");

    // Everything below is outside of the run.
    auto record = window(start, finish, "a run");
    for (const auto& [key, value] : labels.items()) {
      record[key] = value;
    }
    record["record"] = "run";
    record["direction"] = config_.direction;
    record["group_bytes"] = groupBytes(record["counts"]);
    record["wall_ns"] = number(wallEnd - wallStart);
    record["thread_cpu_ns"] = number(cpuEnd - cpuStart);
    record["wall_start_ns"] = number(wallStart);
    record["wall_end_ns"] = number(wallEnd);
    record["evict_ns"] = number(evictNanos);
    record["placement_before"] = placementBefore;
    record["placement_after"] = placementAfter;
    record["cpu_activity"] = activityDelta(activityBefore, activityAfter);
    record["draw_seed"] = drawn
        ? folly::dynamic(folly::to<std::string>(spec.seed))
        : folly::dynamic(nullptr);

    std::string stopReason;
    // What each stage did, against what its variant says.
    uint64_t expectedPayload{0};
    folly::dynamic stages = folly::dynamic::object;
    for (auto stage = 0; stage < 2; ++stage) {
      const auto& work = works[stage];
      const bool ran = !isolated || spec.run.stage == stage;
      const uint64_t expectedCalls = ran ? config_.numBatches : 0;
      const uint64_t expectedBytes = expectedCalls * work.wordsPerCall * 8;
      expectedPayload += expectedBytes;
      folly::dynamic entry = folly::dynamic::object;
      entry["role"] = roleName(work);
      entry["ran"] = ran;
      entry["invocations"] = number(work.numCalls);
      entry["expected_invocations"] = number(expectedCalls);
      entry["bytes"] = number(work.bytes);
      entry["expected_bytes"] = number(expectedBytes);
      entry["compute_iterations_per_call"] = number(work.computeIterations);
      entry["compute_sum"] = fmt::format("{:016x}", work.computeSum);
      entry["work_wall_ns"] = number(work.wallNanos);
      uint64_t expectedChecksum{0};
      if (ran && work.wordsPerCall > 0 && !work.write) {
        expectedChecksum = spec.run.variant == "eq"
            ? halfSums_[stage]
            : halfSums_[0] + halfSums_[1];
      }
      entry["checksum"] = fmt::format("{:016x}", work.checksum);
      entry["expected_checksum"] = fmt::format("{:016x}", expectedChecksum);
      stages[kStageNames[stage]] = entry;
      if (stopReason.empty() &&
          (work.numCalls != expectedCalls || work.bytes != expectedBytes ||
           work.checksum != expectedChecksum)) {
        stopReason = fmt::format(
            "Stage {} did not do the work of its variant: {} calls and {} "
            "bytes, expected {} and {}, checksum {}",
            kStageNames[stage],
            work.numCalls,
            work.bytes,
            expectedCalls,
            expectedBytes,
            work.checksum == expectedChecksum ? "right" : "wrong");
      }
    }
    record["expected_read_bytes"] = number(writes() ? 0 : expectedPayload);
    record["expected_write_bytes"] = number(writes() ? expectedPayload : 0);
    if (!counterGroup_.empty() && record["group_bytes"].isObject()) {
      // The payload is on the node of G0.
      const auto other =
          record["group_bytes"]["G1"][writes() ? "write" : "read"].asInt();
      record["g1_payload_direction_bytes"] = other;
      if (expectedPayload > 0) {
        const auto share = static_cast<double>(other) / expectedPayload;
        record["g1_over_expected_payload"] = share;
        record["gate_g1_no_payload"] = share <= 0.1 ? "PASS" : "FAIL";
      }
    }

    std::map<std::pair<int32_t, int32_t>, std::string> operatorNodes;
    int32_t stageOperators[2]{-1, -1};
    std::map<int32_t, int32_t> lastOperators;
    if (!isolated) {
      record["checksum"] = sum;
      record["expected_checksum"] = expectedSum_;
      record["result_rows"] = numResultRows;
      if (stopReason.empty() && (sum != expectedSum_ || numResultRows != 1)) {
        stopReason = fmt::format(
            "Checksum mismatch: {} in {} rows, expected {} in one",
            sum,
            numResultRows,
            expectedSum_);
      } else if (
          stopReason.empty() &&
          (!task->isFinished() || task->numTotalDrivers() != 1)) {
        stopReason = "The task did not finish with one driver";
      }
      const auto stats = task->taskStats();
      folly::dynamic operators = folly::dynamic::array;
      for (size_t pipeline = 0; pipeline < stats.pipelineStats.size();
           ++pipeline) {
        for (const auto& operatorStats :
             stats.pipelineStats[pipeline].operatorStats) {
          folly::dynamic entry = folly::dynamic::object;
          entry["pipeline"] = pipeline;
          entry["operator"] = operatorStats.operatorId;
          entry["operator_type"] = operatorStats.operatorType;
          entry["plan_node"] = operatorStats.planNodeId;
          folly::dynamic stageName = nullptr;
          for (auto stage = 0; stage < 2; ++stage) {
            if (operatorStats.planNodeId == stageNodes_[stage]) {
              stageName = kStageNames[stage];
              stageOperators[stage] = operatorStats.operatorId;
            }
          }
          entry["stage"] = stageName;
          entry["input_rows"] = number(operatorStats.inputPositions);
          entry["output_rows"] = number(operatorStats.outputPositions);
          entry["output_batches"] = number(operatorStats.outputVectors);
          entry["get_output_wall_ns"] =
              number(operatorStats.getOutputTiming.wallNanos);
          entry["add_input_wall_ns"] =
              number(operatorStats.addInputTiming.wallNanos);
          entry["get_output_cpu_ns"] =
              number(operatorStats.getOutputTiming.cpuNanos);
          entry["add_input_cpu_ns"] =
              number(operatorStats.addInputTiming.cpuNanos);
          lastOperators[pipeline] = std::max<int32_t>(
              lastOperators[pipeline], operatorStats.operatorId);
          operatorNodes[{pipeline, operatorStats.operatorId}] =
              operatorStats.planNodeId;
          operators.push_back(entry);
        }
      }
      record["operators"] = operators;
      record["x_operator"] = stageOperators[0];
      record["y_operator"] = stageOperators[1];
      const bool distinct = stageOperators[0] >= 0 && stageOperators[1] >= 0 &&
          stageOperators[0] != stageOperators[1];
      record["gate_distinct_stages"] = distinct ? "PASS" : "FAIL";
      if (!distinct && stopReason.empty()) {
        stopReason = fmt::format(
            "Stages X and Y are not two operators: operators {} and {}",
            stageOperators[0],
            stageOperators[1]);
      }
    }

    std::vector<folly::dynamic> strata;
    if (listener != nullptr) {
      const auto check = listener->check();
      record["listener_valid"] = check.valid;
      record["listener_invalid_reason"] = check.invalidReason;
      record["snapshots"] = number(listener->numSnapshots());
      if (!check.valid && stopReason.empty()) {
        stopReason = "The listener's run is not valid: " + check.invalidReason;
      }
      Draws draws;
      draws.runIndex = runIndex;
      draws.variant = spec.run.variant;
      uint64_t numCalls{0};
      uint64_t numSelected{0};
      uint64_t numValid{0};
      uint64_t estimatedReadBytes{0};
      uint64_t estimatedWriteBytes{0};
      // Per stage: selected calls, valid samples, their raw bytes and time,
      // and the estimates for all calls.
      uint64_t stageSums[2][8]{};
      for (const auto& stratum : listener->strata()) {
        folly::dynamic entry = folly::dynamic::object;
        for (const auto& [key, value] : labels.items()) {
          entry[key] = value;
        }
        entry["record"] = "stratum";
        entry["pipeline"] = stratum.pipelineId;
        entry["operator"] = stratum.operatorId;
        const auto node =
            operatorNodes.find({stratum.pipelineId, stratum.operatorId});
        entry["plan_node"] = node == operatorNodes.end() ? "" : node->second;
        int32_t stage{-1};
        for (auto i = 0; i < 2; ++i) {
          if (stratum.pipelineId == 0 &&
              stratum.operatorId == stageOperators[i]) {
            stage = i;
          }
        }
        entry["stage"] = stage < 0 ? folly::dynamic(nullptr)
                                   : folly::dynamic(kStageNames[stage]);
        entry["method"] = exec::operatorMethodName(stratum.method);
        entry["eligible"] = number(stratum.numEnters);
        entry["exits"] = number(stratum.numExits);
        entry["selected"] = number(stratum.numSelected);
        entry["valid"] = number(stratum.numValid());
        entry["invalid"] = number(stratum.numInvalid());
        entry["overlapped"] = number(stratum.numOverlapped);
        entry["inclusion_probability"] = stratum.inclusionProbability;
        entry["tail_weight"] = config_.oneIn;
        entry["unsampled"] = stratum.unsampled();
        entry["estimate_incomplete"] = !stratum.complete();
        const auto selectedRead =
            stratum.certain.readBytes + stratum.drawn.readBytes;
        const auto selectedWrite =
            stratum.certain.writeBytes + stratum.drawn.writeBytes;
        const auto selectedNanos = stratum.certain.nanos + stratum.drawn.nanos;
        entry["selected_read_bytes"] = number(selectedRead);
        entry["selected_write_bytes"] = number(selectedWrite);
        entry["selected_window_ns"] = number(selectedNanos);
        if (stratum.unsampled()) {
          entry["estimated_read_bytes"] = nullptr;
          entry["estimated_write_bytes"] = nullptr;
          entry["estimated_window_ns"] = nullptr;
        } else {
          entry["estimated_read_bytes"] =
              number(stratum.estimatedReadBytes(config_.oneIn));
          entry["estimated_write_bytes"] =
              number(stratum.estimatedWriteBytes(config_.oneIn));
          entry["estimated_window_ns"] =
              number(stratum.estimatedNanos(config_.oneIn));
        }
        entry["first_selected_ordinals"] =
            numbers(stratum.firstSelectedOrdinals);
        entry["selected_digest"] =
            fmt::format("{:016x}", stratum.selectedDigest);
        strata.push_back(entry);
        draws.strata[{
            stratum.pipelineId,
            stratum.operatorId,
            static_cast<int32_t>(stratum.method)}] =
            fmt::format(
                "{}/{}/{:016x}",
                stratum.numEnters,
                stratum.numSelected,
                stratum.selectedDigest);
        numCalls += stratum.numEnters;
        numSelected += stratum.numSelected;
        numValid += stratum.numValid();
        estimatedReadBytes += stratum.estimatedReadBytes(config_.oneIn);
        estimatedWriteBytes += stratum.estimatedWriteBytes(config_.oneIn);
        if (stage >= 0) {
          auto* sums = stageSums[stage];
          sums[0] += stratum.numSelected;
          sums[1] += stratum.numValid();
          sums[2] += selectedRead;
          sums[3] += selectedWrite;
          sums[4] += selectedNanos;
          sums[5] += stratum.estimatedReadBytes(config_.oneIn);
          sums[6] += stratum.estimatedWriteBytes(config_.oneIn);
          sums[7] += stratum.estimatedNanos(config_.oneIn);
        }
      }
      record["calls"] = number(numCalls);
      record["selected_calls"] = number(numSelected);
      record["valid_samples"] = number(numValid);
      record["estimated_read_bytes"] = number(estimatedReadBytes);
      record["estimated_write_bytes"] = number(estimatedWriteBytes);
      for (auto stage = 0; stage < 2; ++stage) {
        auto& entry = stages[kStageNames[stage]];
        const auto* sums = stageSums[stage];
        entry["selected_calls"] = number(sums[0]);
        entry["valid_samples"] = number(sums[1]);
        entry["selected_read_bytes"] = number(sums[2]);
        entry["selected_write_bytes"] = number(sums[3]);
        entry["selected_window_ns"] = number(sums[4]);
        entry["estimated_read_bytes"] = number(sums[5]);
        entry["estimated_write_bytes"] = number(sums[6]);
        entry["estimated_window_ns"] = number(sums[7]);
      }
      const auto mismatch =
          keepCalls(*listener, labels, lastOperators, stageOperators);
      record["call_records"] = number(listener->numCallRecords());
      record["records_dropped"] = number(listener->numCallRecordsDropped());
      record["overlapped_calls"] = number(numOverlappedCalls_);
      if (!mismatch.empty() && stopReason.empty()) {
        stopReason = mismatch;
      }
      if (spec.phase == "primary") {
        blockDraws_.push_back(std::move(draws));
      }
    } else {
      record["snapshots"] = 2;
    }
    record["stages"] = stages;

    if (imc_ != nullptr && imc_->numFailedSamples() > 0 && stopReason.empty()) {
      stopReason = fmt::format(
          "{} samples of the counters failed, the last with {}",
          imc_->numFailedSamples(),
          readFailure());
    }
    record["valid"] = stopReason.empty();
    record["stop_reason"] = stopReason;
    write(record);
    for (const auto& stratum : strata) {
      write(stratum);
    }
    ++numRuns_;
    if (!stopReason.empty()) {
      stop(stopReason);
    }
    listener.reset();
    task.reset();
    idleWindow(labels, "after");

    if (writes() && moves) {
      // Read back after the idle window, so that it shows the run alone.
      for (auto stage = 0; stage < 2; ++stage) {
        const auto& work = works[stage];
        if (work.wordsPerCall == 0 || work.numCalls == 0) {
          continue;
        }
        for (uint64_t call = 0; call < work.numCalls; ++call) {
          const auto* words = work.words + call * work.strideWords;
          const auto first = work.writeFirst + (call << 20);
          if (words[0] != first ||
              words[work.wordsPerCall - 1] != first + work.wordsPerCall - 1) {
            stop("A writing stage left a chunk with wrong content");
          }
        }
      }
    }
  }

  // Keeps one line per sampled call of a D run. Returns an empty string, or
  // what is wrong with the records.
  std::string keepCalls(
      const SelectiveTrafficListener& listener,
      const folly::dynamic& labels,
      const std::map<int32_t, int32_t>& lastOperators,
      const int32_t* stageOperators) {
    folly::json::serialization_opts options;
    options.sort_keys = true;
    const auto numRecords = listener.numCallRecords();
    uint64_t numOverlapped{0};
    uint64_t previousExitEnd{0};
    for (uint64_t i = 0; i < numRecords; ++i) {
      const auto& call = listener.callRecord(i);
      folly::dynamic entry = folly::dynamic::object;
      for (const auto& [key, value] : labels.items()) {
        entry[key] = value;
      }
      entry["record"] = "call";
      entry["index"] = number(i);
      entry["pipeline"] = call.pipelineId;
      entry["operator"] = call.operatorId;
      folly::dynamic stageName = nullptr;
      for (auto stage = 0; stage < 2; ++stage) {
        if (call.pipelineId == 0 && call.operatorId == stageOperators[stage]) {
          stageName = kStageNames[stage];
        }
      }
      entry["stage"] = stageName;
      entry["method"] = exec::operatorMethodName(call.method);
      entry["ordinal"] = number(call.ordinal);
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
        entry["group_bytes"] = groupBytes(raw);
      }
      entry["counts"] = counts;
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
    }
    numOverlappedCalls_ = numOverlapped;
    if (numRecords > 0) {
      checkOnNode(
          &listener.callRecord(0),
          numRecords * sizeof(SelectiveTrafficListener::CallRecord),
          config_.node,
          "the call records");
    }
    if (numOverlapped > 0) {
      return fmt::format(
          "Sampled calls overlap in time, which the call records of one "
          "driver cannot: {} calls",
          numOverlapped);
    }
    return "";
  }

  const StageConfig config_;
  memory::MemoryPool* const pool_;
  std::string callsPath_;
  // The lines of the file of call records, kept until the cell is done.
  std::vector<std::string> callLines_;
  std::string failure_;
  bool completed_{false};
  uint64_t seed_{0};
  std::vector<std::vector<BlockRun>> blockRuns_;
  uint64_t* payload_{nullptr};
  uint64_t payloadBytes_{0};
  // Sums of the words of the first and of the second halves of the chunks.
  uint64_t halfSums_[2]{};
  std::vector<RowVectorPtr> batches_;
  core::PlanNodePtr plan_;
  core::PlanNodeId stageNodes_[2];
  core::PlanNodeId filterNode_;
  int64_t expectedSum_{0};
  uint64_t computeIterations_{0};
  uint64_t transferNanosPerCall_{0};
  uint64_t computeNanosPerThousand_{0};
  uint64_t sink_{0};
  // The D runs of the block that is on.
  std::vector<Draws> blockDraws_;
  uint64_t numOverlappedCalls_{0};
  int32_t numRuns_{0};
  int32_t numBlocksWritten_{0};
  int32_t numFailedBlockGates_{0};
};

class MemoryTrafficStageTest : public exec::test::OperatorTestBase {
 protected:
  static constexpr int32_t kNumFakeCounters{8};

  static std::shared_ptr<FakeMemoryTrafficSource> makeSource() {
    return std::make_shared<FakeMemoryTrafficSource>(
        FakeMemoryTrafficSource::Steps{640, 64, 100, 10, kNumFakeCounters});
  }

  // Runs a cell over a fake source and returns its records by kind, those
  // of the file of call records included.
  std::map<std::string, std::vector<folly::dynamic>> runCell(
      StageConfig config,
      bool expectComplete = true) {
    auto directory = common::testutil::TempDirectoryPath::create();
    config.outputPath = directory->getPath() + "/cell.jsonl";
    bool complete;
    std::string failure;
    {
      StageCell cell(config, makeSource(), pool());
      complete = cell.run();
      failure = cell.failure();
    }
    EXPECT_EQ(complete, expectComplete) << failure;
    std::map<std::string, std::vector<folly::dynamic>> records;
    for (const auto* suffix : {"", ".calls.jsonl"}) {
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
};

TEST_F(MemoryTrafficStageTest, blockRuns) {
  const auto blocks = blockRuns(6, "AD", true, 7'301);
  ASSERT_EQ(blocks.size(), 6);
  int32_t numXtLeads{0};
  std::set<std::string> orders;
  for (const auto& runs : blocks) {
    ASSERT_EQ(runs.size(), 16);
    std::set<std::string> seen;
    std::string lead;
    for (auto i = 0; i < 16; ++i) {
      const auto& run = runs[i];
      // The isolated runs follow the others.
      EXPECT_EQ(run.mode == "isolated", i >= 8);
      EXPECT_EQ(run.stage >= 0, i >= 8);
      seen.insert(fmt::format("{}{}{}", run.variant, run.mode, run.stage));
      if (lead.empty() && (run.variant == "xt" || run.variant == "yt")) {
        lead = run.variant;
      }
    }
    EXPECT_EQ(seen.size(), 16);
    numXtLeads += lead == "xt";
    std::string order;
    for (const auto& run : runs) {
      order += run.variant + run.mode;
    }
    orders.insert(order);
  }
  EXPECT_EQ(numXtLeads, 3);
  for (auto pair = 0; pair < 6; pair += 2) {
    const auto lead = [&](int32_t block) {
      for (const auto& run : blocks[block]) {
        if (run.variant == "xt" || run.variant == "yt") {
          return run.variant;
        }
      }
      return std::string();
    };
    EXPECT_NE(lead(pair), lead(pair + 1));
  }
  EXPECT_GT(orders.size(), 1);
  EXPECT_EQ(blockRuns(6, "AD", true, 7'301), blocks);
  EXPECT_NE(blockRuns(6, "AD", true, 7'302), blocks);
  EXPECT_EQ(blockRuns(2, "D", false, 1)[0].size(), 4);
}

// The work of a stage by its own count.
TEST_F(MemoryTrafficStageTest, stageWork) {
  std::vector<uint64_t> words(64);
  for (auto i = 0; i < 64; ++i) {
    words[i] = i;
  }
  {
    // The second half of each chunk of 16 words.
    StageWork work;
    work.words = words.data() + 8;
    work.wordsPerCall = 8;
    work.strideWords = 16;
    for (auto i = 0; i < 4; ++i) {
      runStage(work);
    }
    EXPECT_EQ(work.numCalls, 4);
    EXPECT_EQ(work.bytes, 4 * 64);
    // Words 8 to 15, 24 to 31, 40 to 47 and 56 to 63.
    EXPECT_EQ(work.checksum, 92 + 220 + 348 + 476);
    EXPECT_EQ(work.computeSum, 0);
  }
  {
    StageWork work;
    work.words = words.data();
    work.wordsPerCall = 16;
    work.strideWords = 16;
    work.write = true;
    work.writeFirst = 1ULL << 44;
    for (auto i = 0; i < 4; ++i) {
      runStage(work);
    }
    EXPECT_EQ(work.bytes, 4 * 128);
    EXPECT_EQ(work.checksum, 0);
    EXPECT_EQ(words[0], 1ULL << 44);
    EXPECT_EQ(words[15], (1ULL << 44) + 15);
    EXPECT_EQ(words[48], (1ULL << 44) + (3ULL << 20));
  }
  {
    StageWork work;
    work.computeIterations = 1'000;
    runStage(work);
    runStage(work);
    EXPECT_EQ(work.bytes, 0);
    EXPECT_EQ(work.computeSum, computeChain(1'000, 0) + computeChain(1'000, 1));
    EXPECT_NE(computeChain(1'000, 0), computeChain(1'001, 0));
  }
}

// A whole cell over a fake source: every variant in both modes and alone,
// what each stage did, and what the D runs of a block drew.
TEST_F(MemoryTrafficStageTest, cellOverFakeSource) {
  StageConfig config;
  config.numBatches = 256;
  config.numBlocks = 2;
  config.oneIn = 4;
  config.seed = 11;
  config.idleMillis = 1;
  const auto records = runCell(config);
  const auto& header = records.at("header")[0];
  EXPECT_EQ(header["kind"], "stage");
  EXPECT_EQ(header["direction"], "read");
  EXPECT_EQ(header["payload_bytes"], 256 * 4'096);
  EXPECT_EQ(header["compute_iterations_from"], "timed");
  EXPECT_GE(header["compute_iterations"].asInt(), 2);
  EXPECT_EQ(header["block_orders"].size(), 2);
  EXPECT_EQ(records.at("summary")[0]["complete"], true);
  EXPECT_EQ(records.at("summary")[0]["failed_block_gates"], 0);

  const auto& runs = records.at("run");
  // Four warm-up runs, then two blocks of eight runs and eight isolated.
  ASSERT_EQ(runs.size(), 4 + 2 * 16);
  EXPECT_EQ(records.at("idle").size(), 2 * runs.size());
  const auto iterations = header["compute_iterations"].asInt();
  for (const auto& run : runs) {
    const auto variant = run["variant"].asString();
    const auto mode = run["mode"].asString();
    SCOPED_TRACE(
        fmt::format("{} {} {}", run["run_index"].asInt(), variant, mode));
    EXPECT_EQ(run["valid"], true);
    const bool isolated = mode == "isolated";
    for (const auto* name : {"X", "Y"}) {
      const auto& stage = run["stages"][name];
      const bool ran = !isolated || run["isolated_stage"] == name;
      EXPECT_EQ(stage["ran"], ran);
      EXPECT_EQ(stage["invocations"], ran ? 256 : 0);
      const bool isX = std::string(name) == "X";
      int64_t bytes{0};
      int64_t steps{iterations};
      std::string role{"compute"};
      if (variant == "eq") {
        bytes = 256 * 2'048;
        steps = iterations / 2;
        role = "half_transfer_read_half_compute";
      } else if ((variant == "xt" && isX) || (variant == "yt" && !isX)) {
        bytes = 256 * 4'096;
        steps = 0;
        role = "transfer_read";
      }
      EXPECT_EQ(stage["role"], role);
      EXPECT_EQ(stage["bytes"], ran ? bytes : 0);
      EXPECT_EQ(stage["expected_bytes"], ran ? bytes : 0);
      EXPECT_EQ(stage["compute_iterations_per_call"], steps);
      EXPECT_EQ(stage["checksum"], stage["expected_checksum"]);
    }
    EXPECT_EQ(
        run["expected_read_bytes"].asInt(),
        run["stages"]["X"]["expected_bytes"].asInt() +
            run["stages"]["Y"]["expected_bytes"].asInt());
    EXPECT_EQ(run["expected_write_bytes"], 0);
    if (isolated) {
      EXPECT_EQ(run.count("operators"), 0);
      EXPECT_EQ(run["snapshots"], 2);
      // Only the two samples of the cell: one step of the fake source.
      EXPECT_EQ(run["read_bytes"], 640);
      continue;
    }
    EXPECT_EQ(run["checksum"], header["expected_sum"]);
    EXPECT_EQ(run["gate_distinct_stages"], "PASS");
    EXPECT_EQ(run["x_operator"], 1);
    EXPECT_EQ(run["y_operator"], 2);
    ASSERT_EQ(run["operators"].size(), 5);
    EXPECT_EQ(run["operators"][1]["stage"], "X");
    EXPECT_EQ(run["operators"][2]["stage"], "Y");
    // The filter drops every second batch.
    EXPECT_EQ(run["operators"][3]["input_rows"], 256 * 64);
    EXPECT_EQ(run["operators"][3]["output_rows"], 128 * 64);
    EXPECT_EQ(run["operators"][3]["output_batches"], 128);
    if (mode == "A") {
      EXPECT_EQ(run["snapshots"], 2);
      EXPECT_EQ(run.count("selected_calls"), 0);
    } else {
      EXPECT_EQ(run["listener_valid"], true);
      EXPECT_EQ(run["overlapped_calls"], 0);
      EXPECT_EQ(run["records_dropped"], 0);
      EXPECT_EQ(run["call_records"], run["selected_calls"]);
      const auto strata =
          select(records.at("stratum"), "run_index", run["run_index"]);
      int64_t selectedX{0};
      for (const auto& stratum : strata) {
        if (stratum["stage"] == "X") {
          selectedX += stratum["selected"].asInt();
          if (stratum["method"] == "addInput") {
            EXPECT_EQ(stratum["eligible"], 256);
          }
        }
      }
      EXPECT_EQ(run["stages"]["X"]["selected_calls"], selectedX);
      EXPECT_GT(selectedX, 0);
      // One step of the fake source per valid sample.
      EXPECT_EQ(
          run["stages"]["X"]["selected_read_bytes"].asInt(),
          640 * run["stages"]["X"]["valid_samples"].asInt());
    }
  }

  // All D runs of a block drew the same calls; the two blocks did not.
  const auto& blocks = records.at("block");
  ASSERT_EQ(blocks.size(), 2);
  std::set<std::string> leads;
  for (const auto& block : blocks) {
    EXPECT_EQ(block["gate_matched_draws"], "PASS");
    EXPECT_EQ(block["d_runs"].size(), 4);
    leads.insert(block["leads"].asString());
  }
  EXPECT_THAT(leads, testing::UnorderedElementsAre("xt", "yt"));
  EXPECT_NE(blocks[0]["draw_seed"], blocks[1]["draw_seed"]);
  const auto drawn = select(select(runs, "phase", "primary"), "mode", "D");
  ASSERT_EQ(drawn.size(), 8);
  std::map<int64_t, std::set<std::string>> digests;
  for (const auto& run : drawn) {
    std::string all;
    for (const auto& stratum :
         select(records.at("stratum"), "run_index", run["run_index"])) {
      all += stratum["selected_digest"].asString();
    }
    digests[run["block"].asInt()].insert(all);
  }
  EXPECT_EQ(digests[0].size(), 1);
  EXPECT_EQ(digests[1].size(), 1);
  EXPECT_NE(*digests[0].begin(), *digests[1].begin());

  // The sampled calls: a getOutput of the filter says whether it returned a
  // batch, and both answers occur.
  const auto& calls = records.at("call");
  std::set<bool> produced;
  for (const auto& call : calls) {
    EXPECT_EQ(call["outcome"], "valid");
    if (call["operator"] == 3 && call["method"] == "getOutput") {
      produced.insert(call["output_produced"].asBool());
    }
  }
  EXPECT_THAT(produced, testing::UnorderedElementsAre(false, true));
  EXPECT_EQ(records.at("summary")[0]["calls_written"].asInt(), calls.size());
}

// Writes with non-temporal stores, mode D only, a set number of steps.
TEST_F(MemoryTrafficStageTest, write) {
  StageConfig config;
  config.direction = "write";
  config.numBatches = 32;
  config.numBlocks = 1;
  config.modes = "D";
  config.isolated = false;
  config.computeIterations = 500;
  config.oneIn = 2;
  config.idleMillis = 1;
  const auto records = runCell(config);
  EXPECT_EQ(records.at("header")[0]["compute_iterations"], 500);
  EXPECT_EQ(records.at("header")[0]["compute_iterations_from"], "flag");
  const auto& runs = records.at("run");
  ASSERT_EQ(runs.size(), 4 + 4);
  for (const auto& run : runs) {
    const auto variant = run["variant"].asString();
    EXPECT_EQ(run["expected_read_bytes"], 0);
    EXPECT_EQ(run["expected_write_bytes"], variant == "kk" ? 0 : 32 * 4'096);
    if (variant == "xt") {
      EXPECT_EQ(run["stages"]["X"]["role"], "transfer_write");
      EXPECT_EQ(run["stages"]["Y"]["role"], "compute");
    } else if (variant == "eq") {
      EXPECT_EQ(run["stages"]["Y"]["role"], "half_transfer_write_half_compute");
      EXPECT_EQ(run["stages"]["Y"]["compute_iterations_per_call"], 250);
    }
  }
  EXPECT_EQ(records.at("block")[0]["gate_matched_draws"], "PASS");
}

TEST_F(MemoryTrafficStageTest, stops) {
  const auto reason = [&](const StageConfig& config) {
    const auto records = runCell(config, false);
    EXPECT_EQ(records.at("summary")[0]["complete"], false);
    return records.at("failure")[0]["reason"].asString();
  };
  {
    StageConfig config;
    config.direction = "copy";
    EXPECT_EQ(reason(config), "The direction must be 'read' or 'write': copy");
  }
  {
    StageConfig config;
    config.numBatches = 40;
    EXPECT_EQ(
        reason(config),
        "The number of batches must be a positive multiple of 16: 40");
  }
  {
    StageConfig config;
    config.chunkBytes = 64;
    EXPECT_EQ(
        reason(config),
        "The chunk must be a positive multiple of two cache lines: 64 bytes");
  }
  {
    StageConfig config;
    config.modes = "AC";
    EXPECT_EQ(reason(config), "The modes must be A, D or both: AC");
  }
  {
    StageConfig config;
    config.sourceName = "imc";
    EXPECT_THAT(
        reason(config),
        testing::StartsWith(
            "A cell over the counters of the host must name its CPU"));
  }
}

// Runs the cell the flags describe.
TEST_F(MemoryTrafficStageTest, cell) {
  if (!FLAGS_memory_traffic_stage) {
    GTEST_SKIP() << "Pass --memory_traffic_stage to run.";
  }
  StageConfig config;
  config.sourceName = FLAGS_memory_traffic_stage_source;
  config.direction = FLAGS_memory_traffic_stage_direction;
  config.numBatches = FLAGS_memory_traffic_stage_batches;
  config.chunkBytes =
      static_cast<uint64_t>(FLAGS_memory_traffic_stage_chunk_kib) * 1'024;
  config.batchSize = FLAGS_memory_traffic_stage_batch_size;
  config.numBlocks = FLAGS_memory_traffic_stage_blocks;
  config.modes = FLAGS_memory_traffic_stage_modes;
  config.orderSeed = FLAGS_memory_traffic_stage_order_seed;
  config.seed = FLAGS_memory_traffic_stage_seed;
  config.oneIn = FLAGS_memory_traffic_stage_sample_one_in;
  config.computeIterations = FLAGS_memory_traffic_stage_compute_iterations;
  config.isolated = FLAGS_memory_traffic_stage_isolated;
  config.maxCallRecords = FLAGS_memory_traffic_stage_max_call_records;
  config.cpu = FLAGS_memory_traffic_cpu;
  config.node = FLAGS_memory_traffic_node;
  config.packageId = FLAGS_memory_traffic_package_id;
  config.secondScheduler = FLAGS_memory_traffic_second_scheduler;
  config.layout = FLAGS_memory_traffic_layout;
  config.expectImcs = FLAGS_memory_traffic_expect_imcs;
  config.imcGroups = FLAGS_memory_traffic_imc_groups;
  config.idleMillis = FLAGS_memory_traffic_stage_idle_ms;
  config.outputPath = FLAGS_memory_traffic_stage_output;
  config.numSampleCostIterations =
      FLAGS_memory_traffic_stage_sample_cost_iterations;

  ASSERT_TRUE(config.layout == "single" || config.layout == "group")
      << "--memory_traffic_layout must be 'single' or 'group'.";
  std::shared_ptr<MemoryTrafficSource> source;
  if (config.sourceName == "fake") {
    source = makeSource();
  } else {
    ASSERT_EQ(config.sourceName, "imc")
        << "--memory_traffic_stage_source must be 'imc' or 'fake'.";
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
  StageCell cell(config, source, pool());
  ASSERT_TRUE(cell.run()) << "The cell stopped: " << cell.failure();
}

} // namespace
} // namespace facebook::velox::memtraffic::test
