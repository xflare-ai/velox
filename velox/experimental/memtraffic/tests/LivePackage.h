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

#include <string>

#include "velox/experimental/memtraffic/LinuxImcTrafficSource.h"

namespace facebook::velox::memtraffic::test {

/// Applies --memory_traffic_package_id to the sources that open the counters
/// of the host, so that a run on a host with one booked socket takes no
/// counter on another.
class LivePackage {
 public:
  /// Returns the options of a live source for 'packageId', the value of the
  /// flag: negative counts on every package.
  static LinuxImcTrafficSource::Options options(
      int32_t packageId,
      LinuxImcTrafficSource::Options options = {}) {
    if (packageId >= 0) {
      options.packageId = packageId;
    }
    return options;
  }

  /// Returns what the output lines print for 'packageId': its number, or
  /// "all" if negative.
  static std::string label(int32_t packageId) {
    return packageId >= 0 ? std::to_string(packageId) : "all";
  }
};

} // namespace facebook::velox::memtraffic::test
