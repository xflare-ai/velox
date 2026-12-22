#pragma once
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

namespace opraw {
using U = uint64_t;
struct Key {
  U pipeline, op, method;
  std::string_view node, type;
  bool valid;
  bool operator==(const Key&) const = default;
};
struct Capture {
  virtual U enter(Key) noexcept = 0;
  virtual void leave(Key, U, bool) noexcept = 0;
  virtual void deleted() = 0;
  virtual void released() = 0;
  virtual bool resultsReady() const noexcept = 0;
  virtual ~Capture() = default;
};
using Query = std::function<std::vector<std::string>(Capture&, U)>;
bool authorize();
void panel(std::string_view builder, const Query&);
void golden();
} // namespace opraw
