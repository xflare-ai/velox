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

#include <fstream>
#include <map>
#include <sstream>
#include "RdpmcTraffic.h"

namespace facebook::velox::memtraffic::test::rd {
inline constexpr const char* kCompactOrders[] = {
#include "../tools/compact_schedule.inc"
};
static_assert(std::size(kCompactOrders) == 7);

struct Identity {
  unsigned split, driver, pipeline, op, method, ordinal, depth;

  void feed(U& digest, unsigned tag) const noexcept {
    for (unsigned word : {tag, split, driver, pipeline, op, method, ordinal, depth})
      digest = (digest ^ word) * 1099511628211ULL;
  }
};
inline constexpr U kOffset = 14695981039346656037ULL;

struct Compact final : exec::OperatorCallListener {
  struct Frame {
    U token;
    Identity id;
  };
  const std::thread::id owner = std::this_thread::get_id();
  std::atomic<bool> foreign{false};
  static_assert(std::atomic<bool>::is_always_lock_free);
  unsigned ordinal[32][64][8]{};
  Frame stack[64]{};
  unsigned generation{}, size{}, exits{}, depth{}, peak{}, errors{}, throws{};
  U digest{kOffset};

  void reset() {
    if (!owned() || foreign || depth || generation == UINT32_MAX)
      throw std::runtime_error("Unsafe compact reset");
    ++generation;
    size = exits = depth = peak = errors = throws = 0;
    digest = kOffset;
    memset(ordinal, 0, sizeof ordinal);
  }

  bool owned() noexcept {
    if (owner == std::this_thread::get_id())
      return true;
    foreign = true;
    return false;
  }

  U onEnter(const exec::OperatorCallInfo& i) noexcept override {
    if (!owned())
      return 0;
    unsigned p = i.pipelineId, o = i.operatorId, m = unsigned(i.method);
    if (errors || depth == 64 || size == 65536 || p >= 32 || o >= 64 ||
        m >= 8 || i.driverId < 0 || !generation) {
      errors = 1;
      return 0;
    }
    auto& frame = stack[depth];
    frame.token = (U(generation) << 32) | ++size;
    frame.id = {i.splitGroupId, unsigned(i.driverId), p, o, m,
                ordinal[p][o][m]++, depth};
    frame.id.feed(digest, 1);
    peak = std::max(peak, ++depth);
    return frame.token;
  }

  void onExit(const exec::OperatorCallInfo& i, U token, bool threw)
      noexcept override {
    if (!owned())
      return;
    if (!depth || stack[depth - 1].token != token) {
      errors = 1;
      return;
    }
    const auto& id = stack[--depth].id;
    if (id.split != i.splitGroupId || id.driver != unsigned(i.driverId) ||
        id.pipeline != unsigned(i.pipelineId) || id.op != unsigned(i.operatorId) ||
        id.method != unsigned(i.method))
      errors = 1;
    id.feed(digest, threw ? 3 : 2);
    ++exits;
    throws += threw;
  }

  bool valid() const {
    return !errors && !foreign && !throws && !depth && size == exits;
  }
};
static_assert(sizeof(Compact::Frame) == 40);

// Called after the timed window and only after checking M's trace.
inline std::pair<U, unsigned> replayMarkers(const Calls& calls) {
  std::vector<const Call*> events(2 * calls.size);
  for (unsigned i = 0; i < calls.size; ++i) {
    const auto& c = calls.rows[i];
    for (auto seq : {c.entry, c.exit}) {
      auto& event = events.at(seq - 1);
      if (event)
        throw std::runtime_error("Duplicate marker sequence");
      event = &c;
    }
  }
  U digest = kOffset;
  unsigned peak = 0, seq = 0;
  std::vector<const Call*> stack;
  for (auto c : events) {
    bool enter = c->entry == ++seq;
    if (enter) {
      if (stack.size() != c->depth)
        throw std::runtime_error("Marker depth");
      stack.push_back(c);
      peak = std::max(peak, c->depth + 1);
    } else {
      if (stack.empty() || stack.back() != c)
        throw std::runtime_error("Marker order");
      stack.pop_back();
    }
    Identity id{c->split, c->driver, c->pipeline, c->op, c->method,
                c->ordinal, c->depth};
    id.feed(digest, enter ? 1 : (c->threw ? 3 : 2));
  }
  return {digest, peak};
}

using Irqs = std::map<std::string, U>;
inline Irqs readIrqs(const std::string& path) {
  std::ifstream in(path);
  std::string line, label;
  std::getline(in, line);
  std::istringstream header(line);
  unsigned column = 0;
  while (header >> label && label != "CPU2")
    ++column;
  if (label != "CPU2")
    throw std::runtime_error("Missing CPU2 in " + path);
  Irqs counts;
  while (std::getline(in, line)) {
    std::istringstream row(line);
    if (!(row >> label) || label.back() != ':')
      throw std::runtime_error("Invalid interrupt label");
    if (label == "ERR:" || label == "MIS:")
      continue; // Global totals.
    U count;
    for (unsigned i = 0; i <= column; ++i)
      if (!(row >> count))
        throw std::runtime_error("Missing interrupt count " + label);
    if (!counts.emplace(label, count).second)
      throw std::runtime_error("Duplicate interrupt label");
  }
  if (in.bad() || counts.empty())
    throw std::runtime_error("Missing interrupt rows");
  return counts;
}
} // namespace facebook::velox::memtraffic::test::rd
