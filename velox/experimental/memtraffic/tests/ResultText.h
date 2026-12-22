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

#include <algorithm>
#include <cmath>

#include <folly/json.h>
#include <folly/ssl/OpenSSLHash.h>

#include "velox/type/DecimalUtil.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::memtraffic::test {

/// Returns the SHA-256 of 'text' as 64 lower-case hexadecimal digits.
inline std::string sha256Hex(std::string_view text) {
  uint8_t digest[32];
  folly::ssl::OpenSSLHash::sha256(
      folly::MutableByteRange(digest, sizeof(digest)),
      folly::ByteRange(
          reinterpret_cast<const uint8_t*>(text.data()), text.size()));
  std::string hex;
  for (const auto byte : digest) {
    hex += fmt::format("{:02x}", byte);
  }
  return hex;
}

/// Appends 'text' to 'out' as a JSON string: quotes, backslashes and the
/// characters below 0x20 are escaped (\b, \f, \n, \r, \t, \u00XX for the
/// others); every other byte is copied, so UTF-8 stays UTF-8. This is what
/// Python's json.dumps(text, ensure_ascii=False) writes.
inline void appendJsonString(std::string& out, std::string_view text) {
  out += '"';
  for (const char c : text) {
    switch (c) {
      case '"':
        out += "\\\"";
        break;
      case '\\':
        out += "\\\\";
        break;
      case '\b':
        out += "\\b";
        break;
      case '\f':
        out += "\\f";
        break;
      case '\n':
        out += "\\n";
        break;
      case '\r':
        out += "\\r";
        break;
      case '\t':
        out += "\\t";
        break;
      default:
        if (static_cast<unsigned char>(c) < 0x20) {
          out += fmt::format("\\u{:04x}", static_cast<unsigned char>(c));
        } else {
          out += c;
        }
    }
  }
  out += '"';
}

/// The rows of one result as text, in the order the query returned them, in
/// two forms with one line per row and no line end:
///
/// The typed form is a compact JSON array with one element per column. null
/// is null. BOOLEAN is true or false. TINYINT to BIGINT are strings of
/// decimal digits. DECIMAL is the unscaled integer as a string of decimal
/// digits, whose precision and scale are in columns(). REAL and DOUBLE are
/// strings in %.9g and %.17g, which read back to the same value, or "NaN",
/// "Infinity", "-Infinity". DATE is "YYYY-MM-DD". VARCHAR is a JSON string.
///
/// The canonical form is a compact JSON array of strings with a bare null:
/// integers in decimal digits, DECIMAL in fixed notation with all digits of
/// its scale, DATE as "YYYY-MM-DD", BOOLEAN as "True" or "False", VARCHAR as
/// it is. It has no text for REAL and DOUBLE: a result with such a column has
/// no canonical form here (hasCanonical() is false) and is left to a reader
/// of the typed form.
///
/// Other types are not supported: the constructor throws.
class ResultText {
 public:
  explicit ResultText(const RowTypePtr& type) : type_{type} {
    for (size_t i = 0; i < type->size(); ++i) {
      const auto& child = type->childAt(i);
      const bool supported = child->isDecimal() || child->isDate() ||
          *child == *BOOLEAN() || *child == *TINYINT() ||
          *child == *SMALLINT() || *child == *INTEGER() ||
          *child == *BIGINT() || *child == *REAL() || *child == *DOUBLE() ||
          *child == *VARCHAR();
      VELOX_USER_CHECK(
          supported,
          "The type of a result column is not supported: {} {}",
          type->nameOf(i),
          child->toString());
      hasFloat_ |= child->isDouble() || child->isReal();
    }
  }

  /// One entry per column: "name", "type" (the Velox type as text), "kind"
  /// (the physical kind), and for a DECIMAL "precision" and "scale", null
  /// otherwise.
  folly::dynamic columns() const {
    folly::dynamic columns = folly::dynamic::array;
    for (size_t i = 0; i < type_->size(); ++i) {
      const auto& child = type_->childAt(i);
      folly::dynamic column = folly::dynamic::object;
      column["name"] = type_->nameOf(i);
      column["type"] = child->toString();
      column["kind"] = std::string(TypeKindName::toName(child->kind()));
      if (child->isDecimal()) {
        const auto [precision, scale] = getDecimalPrecisionScale(*child);
        column["precision"] = precision;
        column["scale"] = scale;
      } else {
        column["precision"] = nullptr;
        column["scale"] = nullptr;
      }
      columns.push_back(column);
    }
    return columns;
  }

  /// False if a column is REAL or DOUBLE.
  bool hasCanonical() const {
    return !hasFloat_;
  }

  /// Appends the rows of 'batch', whose type is that of the constructor.
  void append(const RowVectorPtr& batch) {
    VELOX_CHECK(*batch->type() == *type_);
    std::vector<DecodedVector> decoded(type_->size());
    const SelectivityVector rows(batch->size());
    for (size_t i = 0; i < type_->size(); ++i) {
      decoded[i].decode(*batch->childAt(i), rows);
    }
    for (vector_size_t row = 0; row < batch->size(); ++row) {
      std::string typed{"["};
      std::string canonical{"["};
      for (size_t i = 0; i < type_->size(); ++i) {
        if (i > 0) {
          typed += ',';
          canonical += ',';
        }
        appendValue(*type_->childAt(i), decoded[i], row, typed, canonical);
      }
      typed += ']';
      canonical += ']';
      typed_.push_back(std::move(typed));
      if (!hasFloat_) {
        canonical_.push_back(std::move(canonical));
      }
    }
  }

  size_t numRows() const {
    return typed_.size();
  }

  const std::vector<std::string>& typedLines() const {
    return typed_;
  }

  /// Empty for a result without a canonical form.
  const std::vector<std::string>& canonicalLines() const {
    return canonical_;
  }

  /// SHA-256 of the columns() as compact JSON with sorted keys and a line
  /// feed, followed by every typed line and a line feed, in order. It takes
  /// in the names and types of the columns and the typed values, and nothing
  /// of the run that produced them.
  std::string typedSha256() const {
    folly::json::serialization_opts options;
    options.sort_keys = true;
    std::string text = folly::json::serialize(columns(), options);
    text += '\n';
    for (const auto& line : typed_) {
      text += line;
      text += '\n';
    }
    return sha256Hex(text);
  }

  /// SHA-256 of every canonical line and a line feed, in order.
  std::string canonicalOrderedSha256() const {
    VELOX_CHECK(hasCanonical());
    std::string text;
    for (const auto& line : canonical_) {
      text += line;
      text += '\n';
    }
    return sha256Hex(text);
  }

  /// The same over the lines sorted by their bytes, duplicates kept.
  std::string canonicalMultisetSha256() const {
    VELOX_CHECK(hasCanonical());
    auto lines = canonical_;
    std::sort(lines.begin(), lines.end());
    std::string text;
    for (const auto& line : lines) {
      text += line;
      text += '\n';
    }
    return sha256Hex(text);
  }

 private:
  static std::string floatText(double value, int32_t digits) {
    if (std::isnan(value)) {
      return "NaN";
    }
    if (std::isinf(value)) {
      return value > 0 ? "Infinity" : "-Infinity";
    }
    return fmt::format("{:.{}g}", value, digits);
  }

  void appendValue(
      const Type& type,
      const DecodedVector& decoded,
      vector_size_t row,
      std::string& typed,
      std::string& canonical) const {
    if (decoded.isNullAt(row)) {
      typed += "null";
      canonical += "null";
      return;
    }
    std::string text;
    if (type.isDecimal()) {
      const int128_t unscaled = type.isShortDecimal()
          ? static_cast<int128_t>(decoded.valueAt<int64_t>(row))
          : decoded.valueAt<int128_t>(row);
      appendJsonString(typed, fmt::format("{}", unscaled));
      appendJsonString(canonical, DecimalUtil::toString(unscaled, type));
      return;
    }
    if (type.isDate()) {
      text = DateType::toIso8601(decoded.valueAt<int32_t>(row));
      appendJsonString(typed, text);
      appendJsonString(canonical, text);
      return;
    }
    switch (type.kind()) {
      case TypeKind::BOOLEAN: {
        const bool value = decoded.valueAt<bool>(row);
        typed += value ? "true" : "false";
        appendJsonString(canonical, value ? "True" : "False");
        return;
      }
      case TypeKind::TINYINT:
        text = fmt::format("{}", decoded.valueAt<int8_t>(row));
        break;
      case TypeKind::SMALLINT:
        text = fmt::format("{}", decoded.valueAt<int16_t>(row));
        break;
      case TypeKind::INTEGER:
        text = fmt::format("{}", decoded.valueAt<int32_t>(row));
        break;
      case TypeKind::BIGINT:
        text = fmt::format("{}", decoded.valueAt<int64_t>(row));
        break;
      case TypeKind::REAL:
        appendJsonString(typed, floatText(decoded.valueAt<float>(row), 9));
        return;
      case TypeKind::DOUBLE:
        appendJsonString(typed, floatText(decoded.valueAt<double>(row), 17));
        return;
      case TypeKind::VARCHAR:
        text = decoded.valueAt<StringView>(row).str();
        break;
      default:
        VELOX_UNREACHABLE();
    }
    appendJsonString(typed, text);
    appendJsonString(canonical, text);
  }

  const RowTypePtr type_;
  bool hasFloat_{false};
  std::vector<std::string> typed_;
  std::vector<std::string> canonical_;
};

} // namespace facebook::velox::memtraffic::test
