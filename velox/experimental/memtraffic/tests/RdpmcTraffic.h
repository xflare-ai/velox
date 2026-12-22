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
#include <optional>
#include "RdpmcGroup.h"
#include "velox/experimental/memtraffic/SelectiveTrafficListener.h"
namespace facebook::velox::memtraffic::test::rd {
struct Endpoint {
  U begin{}, copyBegin{}, copyEnd{}, end{};
  Snap snap{};
};
struct Call {
  unsigned split{}, driver{}, pipeline{}, op{}, method{}, ordinal{}, depth{},
      entry{}, exit{};
  int parent{-1};
  char plan[48]{}, type[96]{};
  bool selected{}, threw{};
  Endpoint endpoints[2];
};
using Counts = std::array<U, 4>;
struct Calls final : exec::OperatorCallListener {
  ThreadGroup& group;
  std::vector<Call> rows;
  explicit Calls(ThreadGroup& g, size_t capacity = 65536)
      : group(g), rows(capacity) {}
  unsigned ordinal[32][64][8]{}, stack[64]{}, generation{}, depth{}, size{},
      seq{}, lost{}, throws{}, selected{}, errors{};
  std::atomic<unsigned> foreign{};
  U seed{};
  char mode{};
  void reset(char m, U s) {
    if (std::this_thread::get_id() != group.owner || foreign || depth ||
        ++generation == 0)
      throw std::runtime_error("Unsafe listener reset");
    mode = m;
    seed = s;
    size = seq = lost = throws = selected = errors = 0;
    memset(ordinal, 0, sizeof ordinal);
  }
  bool owned() noexcept {
    if (group.owner == std::this_thread::get_id())
      return true;
    ++foreign;
    return false;
  }
  void capture(Call& c, int side, U start) noexcept {
    Snap s{};
    if (c.selected)
      s = group.snap();
    else {
      s.begin = now();
      s.end = now();
    }
    auto& e = c.endpoints[side];
    e.begin = start;
    e.copyBegin = now();
    e.snap = s;
    // Keep identical stores for marker and sampled rows.
    std::atomic_signal_fence(std::memory_order_seq_cst);
    e.copyEnd = now();
    if (!start || start > s.begin || s.end < s.begin || s.end > e.copyBegin ||
        e.copyBegin > e.copyEnd || (c.selected && !s.valid()))
      ++errors;
    e.end = now();
    if (!e.end || e.end < e.copyEnd)
      ++errors;
  }
  U onEnter(const exec::OperatorCallInfo& info) noexcept override {
    if (!owned())
      return 0;
    U start = now();
    unsigned p = info.pipelineId, o = info.operatorId,
             m = unsigned(info.method);
    if (size == rows.size() || depth == 64 || p >= 32 || o >= 64 || m >= 8 ||
        info.planNodeId.size() >= 48 || info.operatorType.size() >= 96) {
      ++lost;
      return 0;
    }
    auto& c = rows[size];
    c.split = info.splitGroupId;
    c.driver = info.driverId;
    c.pipeline = p;
    c.op = o;
    c.method = m;
    c.ordinal = ordinal[p][o][m]++;
    c.depth = depth;
    c.entry = ++seq;
    c.exit = 0;
    c.threw = false;
    c.parent = depth ? int(stack[depth - 1]) : -1;
    c.plan[info.planNodeId.copy(c.plan, 47)] = 0;
    c.type[info.operatorType.copy(c.type, 95)] = 0;
    c.selected = mode == 'R' ||
        (mode == 'S' &&
         SelectiveTrafficListener::draw(
             seed, p, o, info.method, c.ordinal, 64));
    selected += c.selected;
    stack[depth++] = size++;
    U token = (U(generation) << 32) | size;
    capture(c, 0, start);
    return token;
  }
  void onExit(const exec::OperatorCallInfo& info, U token, bool threw) noexcept
      override {
    if (!owned())
      return;
    U start = now();
    if (!depth || token >> 32 != generation ||
        unsigned(token) != stack[depth - 1] + 1) {
      ++lost;
      return;
    }
    auto& c = rows[stack[--depth]];
    if (c.pipeline != unsigned(info.pipelineId) ||
        c.op != unsigned(info.operatorId) ||
        c.method != unsigned(info.method) || c.split != info.splitGroupId ||
        c.driver != unsigned(info.driverId) || info.planNodeId != c.plan ||
        info.operatorType != c.type)
      ++errors;
    c.exit = ++seq;
    c.threw = threw;
    throws += threw;
    capture(c, 1, start);
    if (c.endpoints[0].end > start)
      ++errors;
  }
  // Reverse entry order lets each child debit only its immediate parent.
  inline std::vector<std::optional<Counts>> exclusive() const {
    if (!valid())
      throw std::runtime_error("Cannot reduce a failed trace");
    const auto n = size;
    std::vector<std::optional<Counts>> result(n);
    std::vector<Counts> children(n);
    std::vector<bool> unknown(n);
    for (size_t k = n; k-- > 0;) {
      auto& c = rows.at(k);
      if (!c.exit || c.threw || c.parent >= int(k))
        throw std::runtime_error("Unbalanced calls");
      if (!c.selected) {
        if (c.parent >= 0)
          unknown[c.parent] = true;
        continue;
      }
      Counts out{};
      for (int i = 0; i < 4; i++) {
        U a = c.endpoints[0].snap.slots[i].value,
          b = c.endpoints[1].snap.slots[i].value;
        if (b < a || b - a < children[k][i])
          throw std::runtime_error("Child count underflow");
        out[i] = b - a - children[k][i];
        if (c.parent >= 0) {
          auto& total = children[c.parent][i];
          if (UINT64_MAX - total < b - a)
            throw std::runtime_error("Child overflow");
          total += b - a;
        }
      }
      if (!unknown[k])
        result[k] = out;
    }
    return result;
  }
  bool valid() const {
    for (size_t i = 0; i < size; i++) {
      auto& c = rows[i];
      for (auto& e : c.endpoints) {
        if (!e.begin || e.begin > e.snap.begin || e.snap.begin > e.snap.end ||
            e.snap.end > e.copyBegin || e.copyBegin > e.copyEnd ||
            e.copyEnd > e.end || (c.selected && !e.snap.valid()))
          return false;
      }
    }
    return !lost && !foreign && !depth && !throws && !errors && seq == 2 * size;
  }
};
} // namespace facebook::velox::memtraffic::test::rd
