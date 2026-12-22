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
#include "velox/experimental/memtraffic/tests/TpcdsPlans.h"

#include <filesystem>
#include <mutex>

#include <folly/String.h>
#include <folly/json.h>

#include "velox/common/file/FileSystems.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/dwio/common/BufferedInput.h"
#include "velox/dwio/common/ReaderFactory.h"
#include "velox/exec/PartitionFunction.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/VeloxPlanLoader.h"
#include "velox/experimental/memtraffic/tests/ResultText.h"

namespace facebook::velox::memtraffic::test {

std::string TpcdsStatement::id() const {
  return fmt::format("{:02}.{}", query, statement);
}

// static
int32_t TpcdsStatement::numStatements(int32_t query) {
  return query == 14 || query == 23 || query == 24 || query == 39 ? 2 : 1;
}

namespace {

bool parseNumber(std::string_view text, int32_t& number) {
  if (text.empty() || text.size() > 3 ||
      text.find_first_not_of("0123456789") != std::string::npos) {
    return false;
  }
  number = folly::to<int32_t>(text);
  return true;
}

} // namespace

// static
bool TpcdsStatement::parseList(
    std::string_view text,
    std::vector<TpcdsStatement>& statements,
    std::string& error) {
  statements.clear();
  std::vector<std::string> items;
  if (!text.empty()) {
    folly::split(',', text, items);
  }
  for (const auto& rawItem : items) {
    const auto item = folly::trimWhitespace(rawItem);
    int32_t first{0};
    int32_t last;
    int32_t statement{0};
    const auto dash = item.find('-');
    const auto dot = item.find('.');
    bool valid;
    if (dash != std::string::npos) {
      valid = parseNumber(item.subpiece(0, dash), first) &&
          parseNumber(item.subpiece(dash + 1), last);
    } else if (dot != std::string::npos) {
      valid = parseNumber(item.subpiece(0, dot), first) &&
          parseNumber(item.subpiece(dot + 1), statement) && statement >= 1;
      last = first;
    } else {
      valid = parseNumber(item, first);
      last = first;
    }
    if (!valid) {
      error = fmt::format(
          "A query must be a number, a range like 40-45 or a statement like "
          "14.2: '{}'",
          item);
      return false;
    }
    if (first < 1 || last > 99 || first > last) {
      error = fmt::format("A query must be 1 to 99: '{}'", item);
      return false;
    }
    for (auto query = first; query <= last; ++query) {
      const auto numStatements = TpcdsStatement::numStatements(query);
      if (statement > numStatements) {
        error = fmt::format(
            "Query {} has {} statements: '{}'", query, numStatements, item);
        return false;
      }
      for (auto i = 1; i <= numStatements; ++i) {
        if (statement != 0 && statement != i) {
          continue;
        }
        const TpcdsStatement entry{query, i};
        if (std::find(statements.begin(), statements.end(), entry) !=
            statements.end()) {
          error = fmt::format("A statement is listed twice: {}", entry.id());
          return false;
        }
        statements.push_back(entry);
      }
    }
  }
  if (statements.empty()) {
    error = "The list of queries is empty";
    return false;
  }
  return true;
}

std::vector<std::string> splitSqlStatements(std::string_view text) {
  std::vector<std::string> pieces;
  folly::split(';', text, pieces);
  std::vector<std::string> statements;
  for (const auto& piece : pieces) {
    const auto trimmed = folly::trimWhitespace(piece);
    if (!trimmed.empty()) {
      statements.push_back(trimmed.str());
    }
  }
  return statements;
}

TpcdsPlans::TpcdsPlans(std::string connectorId, memory::MemoryPool* pool)
    : connectorId_{std::move(connectorId)}, pool_{pool} {}

void TpcdsPlans::readTables(const std::string& dataPath) {
  namespace fs = std::filesystem;
  tables_.clear();
  std::error_code error;
  for (const auto& tableEntry : fs::directory_iterator{dataPath, error}) {
    const auto name = tableEntry.path().filename().string();
    if (!tableEntry.is_directory() || name.starts_with(".")) {
      continue;
    }
    Table table;
    for (const auto& fileEntry : fs::directory_iterator{tableEntry.path()}) {
      if (fileEntry.is_regular_file() &&
          !fileEntry.path().filename().string().starts_with(".")) {
        table.files.push_back(fileEntry.path().string());
      }
    }
    if (table.files.empty()) {
      continue;
    }
    std::sort(table.files.begin(), table.files.end());

    dwio::common::ReaderOptions options(pool_, nullptr);
    options.setFileFormat(dwio::common::FileFormat::PARQUET);
    std::shared_ptr<ReadFile> file =
        filesystems::getFileSystem(table.files[0], nullptr)
            ->openFileForRead(table.files[0]);
    auto input = std::make_unique<dwio::common::BufferedInput>(
        file, FileIoContext{.pool = pool_});
    table.type =
        dwio::common::getReaderFactory(dwio::common::FileFormat::PARQUET)
            ->createReader(std::move(input), options)
            ->rowType();
    tables_[name] = std::move(table);
  }
  VELOX_USER_CHECK(
      !tables_.empty(), "The data path has no table directory: {}", dataPath);
}

const TpcdsPlans::Table& TpcdsPlans::table(const std::string& name) const {
  const auto it = tables_.find(name);
  VELOX_USER_CHECK(
      it != tables_.end(), "The data path has no files of table: {}", name);
  return it->second;
}

const std::vector<std::string>& TpcdsPlans::files(
    const std::string& table) const {
  return this->table(table).files;
}

namespace {

using exec::test::PlanBuilder;

// Builds the plans of one statement: the scans share one generator of plan
// node ids and are listed as they are made.
class StatementBuilder {
 public:
  StatementBuilder(
      const std::string& connectorId,
      const std::function<RowTypePtr(const std::string&)>& tableType,
      memory::MemoryPool* pool)
      : connectorId_{connectorId}, tableType_{tableType}, pool_{pool} {}

  // Starts a plan with a scan of 'columns' of 'table'. 'filters' are
  // conjuncts over single columns, which need not be in 'columns'; the scan
  // applies them while it reads.
  PlanBuilder scan(
      const std::string& table,
      const std::vector<std::string>& columns,
      const std::vector<std::string>& filters = {}) {
    const auto type = tableType_(table);
    std::vector<TypePtr> types;
    for (const auto& column : columns) {
      types.push_back(type->findChild(column));
    }
    PlanBuilder builder(ids_, pool_);
    core::PlanNodeId id;
    builder.startTableScan()
        .connectorId(connectorId_)
        .tableName(table)
        .outputType(ROW(std::vector<std::string>(columns), std::move(types)))
        .dataColumns(type)
        .subfieldFilters(filters)
        .endTableScan()
        .capturePlanNodeId(id);
    scans_.push_back({id, table, connectorId_});
    return builder;
  }

  TpcdsPlan finish(PlanBuilder& builder, std::vector<std::string> notes) {
    TpcdsPlan plan;
    plan.plan = builder.planNode();
    plan.scans = std::move(scans_);
    plan.source = "builder";
    plan.notes = std::move(notes);
    return plan;
  }

 private:
  const std::string& connectorId_;
  const std::function<RowTypePtr(const std::string&)>& tableType_;
  memory::MemoryPool* const pool_;
  const std::shared_ptr<core::PlanNodeIdGenerator> ids_{
      std::make_shared<core::PlanNodeIdGenerator>()};
  std::vector<TpcdsScan> scans_;
};

const char* const kCommonNotes[] = {
    "Single-column predicates are applied by the scans.",
    "store_sales is the probe side of both joins, first with item, then with "
    "date_dim; the SQL text fixes no join order.",
    "One aggregation step, as the task has one driver.",
    "ORDER BY with LIMIT is one TopN; nulls sort last.",
};

std::vector<std::string> commonNotes() {
  return {std::begin(kCommonNotes), std::end(kCommonNotes)};
}

// select dt.d_year, item.i_brand_id brand_id, item.i_brand brand,
//        sum(ss_ext_sales_price) sum_agg
// from date_dim dt, store_sales, item
// where dt.d_date_sk = store_sales.ss_sold_date_sk
//   and store_sales.ss_item_sk = item.i_item_sk
//   and item.i_manufact_id = 436 and dt.d_moy = 12
// group by dt.d_year, item.i_brand, item.i_brand_id
// order by dt.d_year, sum_agg desc, brand_id
// limit 100
TpcdsPlan query3(StatementBuilder& statement) {
  auto item = statement
                  .scan(
                      "item",
                      {"i_item_sk", "i_brand_id", "i_brand"},
                      {"i_manufact_id = 436"})
                  .planNode();
  auto dates =
      statement.scan("date_dim", {"d_date_sk", "d_year"}, {"d_moy = 12"})
          .planNode();
  auto plan = statement
                  .scan(
                      "store_sales",
                      {"ss_sold_date_sk", "ss_item_sk", "ss_ext_sales_price"})
                  .hashJoin(
                      {"ss_item_sk"},
                      {"i_item_sk"},
                      item,
                      "",
                      {"ss_sold_date_sk",
                       "ss_ext_sales_price",
                       "i_brand_id",
                       "i_brand"})
                  .hashJoin(
                      {"ss_sold_date_sk"},
                      {"d_date_sk"},
                      dates,
                      "",
                      {"d_year", "i_brand_id", "i_brand", "ss_ext_sales_price"})
                  .singleAggregation(
                      {"d_year", "i_brand", "i_brand_id"},
                      {"sum(ss_ext_sales_price) AS sum_agg"})
                  .project(
                      {"d_year",
                       "i_brand_id AS brand_id",
                       "i_brand AS brand",
                       "sum_agg"})
                  .topN({"d_year", "sum_agg DESC", "brand_id"}, 100, false);
  return statement.finish(plan, commonNotes());
}

// Q42.1
// select  dt.d_year
// ,item.i_category_id
// ,item.i_category
// ,sum(ss_ext_sales_price)
// from 	date_dim dt
// ,store_sales
// ,item
// where dt.d_date_sk = store_sales.ss_sold_date_sk
// and store_sales.ss_item_sk = item.i_item_sk
// and item.i_manager_id = 1
// and dt.d_moy=12
// and dt.d_year=1998
// group by 	dt.d_year
// ,item.i_category_id
// ,item.i_category
// order by       sum(ss_ext_sales_price) desc,dt.d_year
// ,item.i_category_id
// ,item.i_category
// limit 100 ;
// Q52.1
// select  dt.d_year
// ,item.i_brand_id brand_id
// ,item.i_brand brand
// ,sum(ss_ext_sales_price) ext_price
// from date_dim dt
// ,store_sales
// ,item
// where dt.d_date_sk = store_sales.ss_sold_date_sk
// and store_sales.ss_item_sk = item.i_item_sk
// and item.i_manager_id = 1
// and dt.d_moy=12
// and dt.d_year=1998
// group by dt.d_year
// ,item.i_brand
// ,item.i_brand_id
// order by dt.d_year
// ,ext_price desc
// ,brand_id
// limit 100 ;
// Q55.1
// select  i_brand_id brand_id, i_brand brand,
// sum(ss_ext_sales_price) ext_price
// from date_dim, store_sales, item
// where d_date_sk = ss_sold_date_sk
// and ss_item_sk = i_item_sk
// and i_manager_id=36
// and d_moy=12
// and d_year=2001
// group by i_brand, i_brand_id
// order by ext_price desc, i_brand_id
// limit 100 ;
TpcdsPlan managerSales(StatementBuilder& statement, int32_t query) {
  const bool category = query == 42;
  const bool includeYear = query != 55;
  const std::string id = category ? "i_category_id" : "i_brand_id";
  const std::string name = category ? "i_category" : "i_brand";
  auto item = statement.scan(
      "item", {"i_item_sk", id, name},
      {includeYear ? "i_manager_id = 1" : "i_manager_id = 36"}).planNode();
  auto dates = statement.scan(
      "date_dim", {"d_date_sk", "d_year"},
      {"d_moy = 12", includeYear ? "d_year = 1998" : "d_year = 2001"}).planNode();
  auto plan = statement.scan(
      "store_sales", {"ss_sold_date_sk", "ss_item_sk", "ss_ext_sales_price"})
      .hashJoin({"ss_item_sk"}, {"i_item_sk"}, item, "",
                {"ss_sold_date_sk", "ss_ext_sales_price", id, name})
      .hashJoin({"ss_sold_date_sk"}, {"d_date_sk"}, dates, "",
                {"d_year", id, name, "ss_ext_sales_price"});
  auto notes = commonNotes();
  if (category) {
    plan.singleAggregation({"d_year", id, name},
                           {"sum(ss_ext_sales_price) AS ext_price"})
        .topN({"ext_price DESC", "d_year", id, name}, 100, false);
    notes.push_back("The unnamed SUM is called ext_price.");
  } else {
    std::vector<std::string> keys{name, id};
    std::vector<std::string> outputs{
        "i_brand_id AS brand_id", "i_brand AS brand", "ext_price"};
    std::vector<std::string> order{"ext_price DESC", "brand_id"};
    if (includeYear) {
      keys.insert(keys.begin(), "d_year");
      outputs.insert(outputs.begin(), "d_year");
      order.insert(order.begin(), "d_year");
    }
    plan.singleAggregation(keys, {"sum(ss_ext_sales_price) AS ext_price"})
        .project(outputs)
        .topN(order, 100, false);
  }
  return statement.finish(plan, std::move(notes));
}

void registerSerDe() {
  static std::once_flag once;
  std::call_once(once, [] {
    Type::registerSerDe();
    common::Filter::registerSerDe();
    connector::hive::HiveConnector::registerSerDe();
    core::PlanNode::registerSerDe();
    core::ITypedExpr::registerSerDe();
    exec::registerPartitionFunctionSerDe();
  });
}

} // namespace

// static
bool TpcdsPlans::supported(const TpcdsStatement& statement) {
  return statement.statement == 1 &&
      (statement.query == 3 || statement.query == 42 ||
       statement.query == 52 || statement.query == 55);
}

TpcdsPlan TpcdsPlans::plan(const TpcdsStatement& statement) const {
  VELOX_USER_CHECK(
      supported(statement),
      "No plan is written for statement: {}",
      statement.id());
  const std::function<RowTypePtr(const std::string&)> tableType =
      [&](const std::string& name) { return table(name).type; };
  StatementBuilder builder(connectorId_, tableType, pool_);
  switch (statement.query) {
    case 3:
      return query3(builder);
    case 42:
    case 52:
    case 55:
      return managerSales(builder, statement.query);
    default:
      VELOX_UNREACHABLE();
  }
}

// static
TpcdsPlan TpcdsPlans::load(
    const TpcdsStatement& statement,
    const std::string& planDirectory,
    memory::MemoryPool* pool) {
  namespace fs = std::filesystem;
  registerSerDe();
  const auto plain = fmt::format("{}/Q{}.json", planDirectory, statement.query);
  const auto numbered = fmt::format(
      "{}/Q{}.{}.json", planDirectory, statement.query, statement.statement);
  const bool hasPlain = fs::exists(plain);
  const bool hasNumbered = fs::exists(numbered);
  std::string path;
  if (TpcdsStatement::numStatements(statement.query) > 1) {
    VELOX_USER_CHECK(
        !hasPlain,
        "A plan file of a query with several statements must name its "
        "statement, as in Q{}.{}.json: {}",
        statement.query,
        statement.statement,
        plain);
    path = numbered;
  } else {
    VELOX_USER_CHECK(
        !(hasPlain && hasNumbered),
        "Two plan files claim one statement: {} and {}",
        plain,
        numbered);
    path = hasNumbered ? numbered : plain;
  }
  VELOX_USER_CHECK(fs::exists(path), "The plan file does not exist: {}", path);

  TpcdsPlan plan;
  plan.plan = exec::test::VeloxPlanLoader(planDirectory, pool).loadPlan(path).plan;
  for (const auto& scan :
       exec::test::VeloxPlanLoader::collectTableScanNodes(plan.plan)) {
    const auto& name = scan->tableHandle()->name();
    const auto dot = name.rfind('.');
    plan.scans.push_back(
        {scan->id(),
         dot == std::string::npos ? name : name.substr(dot + 1),
         scan->tableHandle()->connectorId()});
  }
  plan.source = "json";
  plan.file = path;
  plan.notes = {"Loaded from a file; nothing here checked it against the SQL."};
  return plan;
}

// static
std::string TpcdsPlans::toJson(const core::PlanNodePtr& plan) {
  folly::json::serialization_opts options;
  options.sort_keys = true;
  // TableScan serializes an unordered map as an array. Only sort that
  // metadata, preserving the order of children and output columns.
  auto json = plan->serialize();
  const auto normalize = [](auto& self, folly::dynamic& node) -> void {
    if (node.count("assignments") && node.count("tableHandle")) {
      auto& entries = node["assignments"];
      std::sort(entries.begin(), entries.end(), [](const auto& a, const auto& b) {
        return a["assign"].asString() < b["assign"].asString();
      });
    }
    if (node.count("sources")) {
      for (auto& child : node["sources"]) {
        self(self, child);
      }
    }
  };
  normalize(normalize, json);
  return folly::json::serialize(json, options);
}

// static
std::string TpcdsPlans::fingerprint(const core::PlanNodePtr& plan) {
  return sha256Hex(toJson(plan));
}

} // namespace facebook::velox::memtraffic::test
