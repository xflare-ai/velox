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

# Standalone: depends on nothing but libc and libstdc++, which are linked
# statically so that the binary runs on a host without this toolchain. The
# same file builds without CMake:
#   g++ -std=c++17 -O2 -static -o imc_read_bench ImcReadBench.cpp
add_executable(velox_memtraffic_imc_read_bench ImcReadBench.cpp)
target_link_options(velox_memtraffic_imc_read_bench PRIVATE -static-libstdc++ -static-libgcc)

if(VELOX_BUILD_TESTING)
  add_test(
    NAME velox_memtraffic_imc_read_bench_test
    COMMAND
      ${CMAKE_CURRENT_SOURCE_DIR}/imc_read_bench_test.sh
      $<TARGET_FILE:velox_memtraffic_imc_read_bench>
  )
endif()

# Standalone as well:
#   g++ -std=c++17 -O2 -pthread -o stress_helper StressHelper.cpp
add_executable(velox_memtraffic_stress_helper StressHelper.cpp)
target_link_options(velox_memtraffic_stress_helper PRIVATE -static-libstdc++ -static-libgcc -pthread)

if(VELOX_BUILD_TESTING)
  add_test(
    NAME velox_memtraffic_stress_helper_test
    COMMAND
      ${CMAKE_CURRENT_SOURCE_DIR}/stress_helper_test.sh
      $<TARGET_FILE:velox_memtraffic_stress_helper>
  )
endif()

if(VELOX_BUILD_TESTING)
  add_test(
    NAME velox_memtraffic_export_study_test
    COMMAND
      ${CMAKE_CURRENT_SOURCE_DIR}/export_study_test.sh
      ${CMAKE_CURRENT_SOURCE_DIR}/export_study.py
  )
endif()
