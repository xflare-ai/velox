#include <folly/json.h>
#include <gtest/gtest.h>
#include "Panel.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/dwio/parquet/RegisterParquetReader.h"
#include "velox/exec/OperatorCallListener.h"
#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/experimental/memtraffic/tests/PreloadedFiles.h"
#include "velox/experimental/memtraffic/tests/ResultText.h"
#include "velox/experimental/memtraffic/tests/TpcdsPlans.h"

namespace facebook::velox::memtraffic::test {
namespace {
using namespace opraw;

struct Borrowed final : exec::OperatorCallListener {
  Capture& capture;
  const std::string& name;
  Borrowed(Capture& c, const std::string& n) : capture(c), name(n) {}
  Key key(const exec::OperatorCallInfo& i) const noexcept {
    return {
        U(i.pipelineId),
        U(i.operatorId),
        U(i.method),
        i.planNodeId,
        i.operatorType,
        i.taskId == name && i.splitGroupId == UINT32_MAX && !i.driverId};
  }
  U onEnter(const exec::OperatorCallInfo& i) noexcept override {
    return capture.enter(key(i));
  }
  void onExit(const exec::OperatorCallInfo& i, U t, bool threw) noexcept
      override {
    capture.leave(key(i), t, threw);
  }
};
struct Close {
  exec::Task* t;
  void finish() {
    if (!t)
      return;
    if (t->isRunning())
      t->requestCancel();
    t->allDriversClosedFuture().wait();
    t = nullptr;
  }
  ~Close() {
    finish();
  }
};
class RawPanel : public exec::test::OperatorTestBase {};
TEST_F(RawPanel, ExplicitOnly) {
  if (getenv("C68B_GOLDEN")) {
    golden();
    return;
  }
  ASSERT_TRUE(authorize()) << "C68B interlock refused";
  const std::string id = "memtraffic-hive";
  filesystems::registerLocalFileSystem();
  parquet::registerParquetReaderFactory();
  PreloadedFiles::registerFileSystem();
  auto hive = connector::hive::HiveConnectorFactory().newConnector(
      id,
      std::make_shared<config::ConfigBase>(
          std::unordered_map<std::string, std::string>()));
  ASSERT_EQ(hive->ioExecutor(), nullptr);
  connector::ConnectorRegistry::global().insert(id, hive);
  SCOPE_EXIT {
    connector::ConnectorRegistry::global().erase(id);
    PreloadedFiles::instance().clear();
    parquet::unregisterParquetReaderFactory();
  };
  TpcdsPlans builder(id, pool());
  builder.readTables(getenv("C68B_DATA"));
  auto plan = builder.plan({3, 1});
  ASSERT_EQ(
      TpcdsPlans::fingerprint(plan.plan),
      "b4097cf1e83ea5844b952a977423949a0f42738a87d912f9c5e4c88cca03dc3d");
  std::sort(plan.scans.begin(), plan.scans.end(), [](auto& a, auto& b) {
    return a.id < b.id;
  });
  std::map<std::string, std::string> paths;
  for (auto& scan : plan.scans) {
    auto& files = builder.files(scan.table);
    ASSERT_EQ(files.size(), 1);
    std::string error;
    auto& path = paths[scan.table];
    path = fmt::format("{}/{}", PreloadedFiles::kScheme, scan.table);
    ASSERT_TRUE(PreloadedFiles::instance().load(path, files.front(), error))
        << error;
  }
  panel(TpcdsPlans::toJson(plan.plan), [&](Capture& capture, U generation) {
    auto name = fmt::format("memory-traffic-tpcds-{}", generation);
    auto ctx =
        core::QueryCtx::Builder().queryId(name).asyncDataCache(nullptr).build();
    auto task = exec::Task::create(
        name,
        core::PlanFragment{plan.plan},
        0,
        ctx,
        exec::Task::ExecutionMode::kSerial,
        exec::Consumer{});
    Close close{task.get()};
    for (auto& scan : plan.scans) {
      task->addSplit(
          scan.id,
          exec::Split(
              connector::hive::HiveConnectorSplitBuilder(paths.at(scan.table))
                  .connectorId(scan.connectorId)
                  .fileFormat(dwio::common::FileFormat::PARQUET)
                  .build()));
      task->noMoreSplits(scan.id);
    }
    auto listener = std::make_shared<Borrowed>(capture, name);
    task->setOperatorCallListener(listener);
    std::vector<RowVectorPtr> copies;
    while (auto result = task->next()) {
      result->loadedVector();
      copies.push_back(BaseVector::copy<RowVector>(*result, pool()));
    }
    close.finish();
    VELOX_CHECK(task->state() == exec::TaskState::kFinished);
    auto deleted = task->taskDeletionFuture();
    task.reset();
    VELOX_CHECK(
        std::move(deleted).within(std::chrono::seconds(2)).wait().hasValue());
    capture.deleted();
    VELOX_CHECK(listener.use_count() == 1);
    listener.reset();
    capture.released();
    if (!capture.resultsReady())
      return std::vector<std::string>{};
    ResultText text(plan.plan->outputType());
    for (auto& copy : copies)
      text.append(copy);
    VELOX_CHECK(
        text.numRows() == 38 &&
        text.canonicalOrderedSha256() ==
            "87070d6c20497ea5578c0156822f73d4f1c3b669184d79e638eda1280709f6f8" &&
        text.canonicalMultisetSha256() ==
            "69d56e039ab81f3f6e695e66ddc3fe29a130542543f62799b4a8ac54e65bea02");
    std::vector<std::string> rows;
    for (auto& line : text.canonicalLines()) {
      auto cells = folly::parseJson(line);
      std::string row;
      auto append = [&](uint32_t n) {
        row.append(reinterpret_cast<char*>(&n), 4);
      };
      append(cells.size());
      for (auto& cell : cells) {
        std::string s = cell.isNull() ? "N" : "V" + cell.asString();
        append(s.size());
        row += s;
      }
      rows.push_back(std::move(row));
    }
    return rows;
  });
}
} // namespace
} // namespace facebook::velox::memtraffic::test
