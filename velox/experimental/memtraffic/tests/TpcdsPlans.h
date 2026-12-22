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

#include <map>

#include "velox/core/PlanNode.h"
#include "velox/dwio/common/Options.h"

namespace facebook::velox::memtraffic::test {

/// One statement of the SQL file of a TPC-DS query. The files of queries 14,
/// 23, 24 and 39 hold two statements, the others one.
struct TpcdsStatement {
  /// 1 to 99.
  int32_t query{0};
  /// From 1, in the order of the file.
  int32_t statement{1};

  /// Returns the query in two digits, a dot and the statement: "03.1".
  std::string id() const;

  bool operator==(const TpcdsStatement& other) const = default;

  /// Returns the number of statements in the SQL file of 'query'.
  static int32_t numStatements(int32_t query);

  /// Parses a comma-separated list of queries ("3"), ranges of queries
  /// ("40-45") and single statements ("14.2") into 'statements', in the order
  /// given. A query without a statement stands for all its statements.
  /// Returns false with the cause in 'error' for anything else, a query
  /// outside of 1 to 99, a statement the file does not have, or a statement
  /// listed twice.
  static bool parseList(
      std::string_view text,
      std::vector<TpcdsStatement>& statements,
      std::string& error);
};

/// The statements of the text of a SQL file: the text between semicolons,
/// trimmed, without the empty ones.
std::vector<std::string> splitSqlStatements(std::string_view text);

/// One table scan of a plan.
struct TpcdsScan {
  core::PlanNodeId id;
  /// Name of the table without a schema: "store_sales".
  std::string table;
  std::string connectorId;
};

/// The plan of one statement.
struct TpcdsPlan {
  core::PlanNodePtr plan;
  std::vector<TpcdsScan> scans;
  /// "builder" for a plan written by hand in TpcdsPlans, "json" for one
  /// loaded from a file.
  std::string source;
  /// File a "json" plan was loaded from.
  std::string file;
  /// What the plan chose that the SQL text leaves open, and where it departs
  /// from the text.
  std::vector<std::string> notes;
};

/// Plans of TPC-DS statements over Parquet files, one directory per table,
/// written by hand with PlanBuilder. A plan is faithful to its statement: the
/// same tables, join pairs and join types, predicates, grouping keys,
/// aggregates, ORDER BY, LIMIT and output columns in the same order. Sort
/// keys put nulls last. Each plan lists what it chose on its own in
/// TpcdsPlan::notes.
class TpcdsPlans {
 public:
  /// 'connectorId' is the Hive connector the scans name.
  TpcdsPlans(std::string connectorId, memory::MemoryPool* pool);

  /// Reads the schema of every table from the first file of its directory
  /// under 'dataPath' and lists the files of each. Throws if 'dataPath' has
  /// no table.
  void readTables(const std::string& dataPath);

  /// Returns the files of 'table', sorted. Throws if there is none.
  const std::vector<std::string>& files(const std::string& table) const;

  /// Returns true if plan() has a plan for 'statement'.
  static bool supported(const TpcdsStatement& statement);

  /// Returns the plan written by hand for 'statement'. Throws if there is
  /// none.
  TpcdsPlan plan(const TpcdsStatement& statement) const;

  /// Loads the plan of 'statement' from 'planDirectory', where the plan of a
  /// query with one statement is Q<query>.json and that of a query with two
  /// is Q<query>.<statement>.json. Throws if the file is missing, or if the
  /// directory holds a file that does not say which statement it is: a
  /// Q<query>.json for a query with two statements, or both spellings.
  static TpcdsPlan load(
      const TpcdsStatement& statement,
      const std::string& planDirectory,
      memory::MemoryPool* pool);

  /// Returns the SHA-256 of the serialized 'plan' as compact JSON with sorted
  /// keys: its nodes with their ids, expressions, types and table handles.
  /// It holds no file and nothing of a run.
  static std::string fingerprint(const core::PlanNodePtr& plan);

  /// Returns the serialized 'plan' as compact JSON with sorted keys, which
  /// load() reads back.
  static std::string toJson(const core::PlanNodePtr& plan);

 private:
  struct Table {
    RowTypePtr type;
    std::vector<std::string> files;
  };

  const Table& table(const std::string& name) const;

  const std::string connectorId_;
  memory::MemoryPool* const pool_;
  std::map<std::string, Table> tables_;
};

} // namespace facebook::velox::memtraffic::test
