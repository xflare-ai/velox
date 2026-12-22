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

add_executable(
  velox_experimental_memtraffic_test
  LinuxImcTrafficSourceTest.cpp
  Main.cpp
  RdpmcTest.cpp
  MemoryTrafficCalibrationTest.cpp
  MemoryTrafficListenerTest.cpp
  MemoryTrafficMatchedTest.cpp
  MemoryTrafficSmokeTest.cpp
  MemoryTrafficStageTest.cpp
  MemoryTrafficStudyTest.cpp
  MemoryTrafficTpcdsTest.cpp
  SelectiveTrafficListenerTest.cpp
  TpcdsPlans.cpp
)

add_test(NAME velox_experimental_memtraffic_test COMMAND velox_experimental_memtraffic_test)

target_link_libraries(
  velox_experimental_memtraffic_test
  PRIVATE
    velox_experimental_memtraffic
    velox_exec
    velox_exec_test_lib
    velox_dwio_parquet_reader
    velox_dwio_parquet_writer
    velox_functions_prestosql
    velox_memory
    velox_test_util
    Folly::folly
    fmt::fmt
    gflags::gflags
    glog::glog
    GTest::gmock
    GTest::gtest
)
