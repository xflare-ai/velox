# Copyright (c) Facebook, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Attributes the traffic of host-wide memory counters to the operator calls of
# a task, through the operator call listener of velox_exec. Nothing in Velox
# calls into this library.
velox_add_library(
  velox_experimental_memtraffic
  LinuxImcTrafficSource.cpp
  MemoryTrafficListener.cpp
  SelectiveTrafficListener.cpp
  HEADERS
  LinuxImcTrafficSource.h
  MemoryTrafficListener.h
  MemoryTrafficSource.h
  SelectiveTrafficListener.h
)

velox_link_libraries(
  velox_experimental_memtraffic
  velox_exec
  velox_exception
  velox_time
  Folly::folly
  fmt::fmt
)

if(VELOX_BUILD_TESTING)
  add_subdirectory(tests)
endif()

# perf_event_open and non-temporal stores.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
  add_subdirectory(tools)
endif()
