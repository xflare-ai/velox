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
#include "RdpmcSession.h"
namespace facebook::velox::memtraffic::test::rd {
inline constexpr const char* patterns[] = {
    "dense",
    "line",
    "permute",
    "nt64",
    "cached",
    "nt8",
    "warm",
    "register",
    "zero"};
struct Kernel {
  static constexpr U lines = 1ULL << 24, bytes = lines * 64;
  std::unique_ptr<U, decltype(&free)> data{
      static_cast<U*>(aligned_alloc(4096, bytes)),
      free};
  bool fake;
  explicit Kernel(bool fake) : fake(fake) {
    if (!data || !hasFlushOpt() ||
        (!fake && !__builtin_cpu_supports("avx512f")))
      throw std::runtime_error("Missing buffer or instructions");
  }
  __attribute__((target("avx512f"), noinline)) static void
  store(U* p, U value, bool nt) {
    auto v = _mm512_set1_epi64(value);
    if (nt) {
      for (U i = 0; i < lines; i++)
        _mm512_stream_si512(reinterpret_cast<__m512i*>(p + i * 8), v);
      _mm_sfence();
    } else {
      for (U i = 0; i < lines; i++)
        _mm512_store_si512(p + i * 8, v);
      _mm_mfence();
      evict(p, bytes);
    }
  }
  __attribute__((noinline)) U work(int mode, U value) {
    U* a = data.get();
    volatile U* v = a;
    U sum = 0;
    switch (mode) {
      case 0:
        for (U i = 0; i < lines * 8; i++)
          sum += v[i];
        break;
      case 1:
        for (U i = 0; i < lines; i++)
          sum += v[i * 8];
        break;
      case 2:
        for (U i = 0; i < lines; i++)
          sum += v[((i * 104729) & (lines - 1)) * 8];
        break;
      case 3:
      case 4:
        if (!fake)
          store(a, value, mode == 3);
        else {
          auto x = _mm256_set1_epi64x(value);
          for (U i = 0; i < lines * 8; i += 4) {
            if (mode == 3)
              _mm256_stream_si256(reinterpret_cast<__m256i*>(a + i), x);
            else
              _mm256_store_si256(reinterpret_cast<__m256i*>(a + i), x);
          }
          _mm_mfence();
          if (mode == 4)
            evict(a, bytes);
        }
        break;
      case 5:
        for (U i = 0; i < lines; i++)
          _mm_stream_si64(reinterpret_cast<long long*>(a + i * 8), value);
        _mm_sfence();
        break;
      case 6:
        for (U i = 0; i < lines; i++)
          sum += v[(i & ((1 << 18) - 1)) * 8];
        break;
      case 7:
        for (U i = 0; i < lines; i++) {
          sum += i;
          asm volatile("" : "+r"(sum));
        }
        break;
      case 8:
        break;
    }
    return sum;
  }
  static U expected(int mode, U initial) {
    if (mode == 7)
      return lines * (lines - 1) / 2;
    if (mode == 0)
      return initial * lines * 8;
    return mode == 1 || mode == 2 || mode == 6 ? initial * lines : 0;
  }
  static U
  mismatch(const U* data, U words, bool partial, U initial, U written) {
    for (U i = 0; i < words; i++)
      if (data[i] != (partial && i % 8 ? initial : written))
        return i;
    return words;
  }
};
} // namespace facebook::velox::memtraffic::test::rd
