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

#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>

#include <map>
#include <mutex>

#include "velox/common/base/Exceptions.h"
#include "velox/common/file/File.h"
#include "velox/common/file/FileSystems.h"

namespace facebook::velox::memtraffic::test {

/// The bytes of one file, read once into anonymous memory of this process,
/// and how much of them was served since the counts were last reset. The
/// counts are plain integers: a file is read from one thread.
struct PreloadedFile {
  /// Start of the mapping, which is page aligned.
  char* data{nullptr};
  uint64_t size{0};
  /// File on disk the bytes were read from.
  std::string source;
  uint64_t numReads{0};
  uint64_t bytesServed{0};
};

/// Serves a PreloadedFile to a reader. Every read copies from the preloaded
/// bytes on the calling thread and makes no system call.
class PreloadedReadFile final : public ReadFile {
 public:
  PreloadedReadFile(std::string name, PreloadedFile* file)
      : name_{std::move(name)}, file_{file} {}

  std::string_view pread(
      uint64_t offset,
      uint64_t length,
      void* buffer,
      const FileIoContext& /* context */ = {}) const override {
    VELOX_CHECK_LE(offset, file_->size);
    VELOX_CHECK_LE(length, file_->size - offset);
    memcpy(buffer, file_->data + offset, length);
    ++file_->numReads;
    file_->bytesServed += length;
    return {static_cast<char*>(buffer), length};
  }

  bool shouldCoalesce() const override {
    return false;
  }

  uint64_t size() const override {
    return file_->size;
  }

  uint64_t memoryUsage() const override {
    return file_->size;
  }

  std::string getName() const override {
    return name_;
  }

  uint64_t getNaturalReadSize() const override {
    return 1 << 20;
  }

 private:
  const std::string name_;
  PreloadedFile* const file_;
};

/// The files a cell preloaded, by the path a split names them with. The
/// paths start with kScheme, which a file system registered by
/// registerFileSystem() serves from here. One registry per process.
class PreloadedFiles {
 public:
  static constexpr std::string_view kScheme{"memtraffic-preloaded:"};

  static PreloadedFiles& instance() {
    static PreloadedFiles files;
    return files;
  }

  /// Makes paths that start with kScheme readable. Safe to call again.
  static void registerFileSystem();

  /// Reads the file at 'source' into new anonymous memory on the calling
  /// thread, which decides the NUMA node of the pages, and serves it as
  /// 'path'. Returns the file, or nullptr with the cause in 'error'.
  PreloadedFile* load(
      const std::string& path,
      const std::string& source,
      std::string& error) {
    VELOX_CHECK(path.starts_with(kScheme));
    const int fd = ::open(source.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
      error = fmt::format("Cannot open {}: {}", source, strerror(errno));
      return nullptr;
    }
    const auto end = ::lseek(fd, 0, SEEK_END);
    if (end <= 0) {
      ::close(fd);
      error = fmt::format("The file is empty or has no size: {}", source);
      return nullptr;
    }
    const uint64_t size = end;
    auto* data = static_cast<char*>(::mmap(
        nullptr,
        size,
        PROT_READ | PROT_WRITE,
        MAP_PRIVATE | MAP_ANONYMOUS,
        -1,
        0));
    if (data == MAP_FAILED) {
      ::close(fd);
      error = fmt::format("Cannot map {} bytes: {}", size, strerror(errno));
      return nullptr;
    }
    uint64_t offset{0};
    while (offset < size) {
      const auto numRead = ::pread(fd, data + offset, size - offset, offset);
      if (numRead <= 0) {
        ::close(fd);
        ::munmap(data, size);
        error = fmt::format("Cannot read {}: {}", source, strerror(errno));
        return nullptr;
      }
      offset += numRead;
    }
    ::close(fd);
    std::lock_guard<std::mutex> lock(mutex_);
    auto& file = files_[path];
    if (file.data != nullptr) {
      ::munmap(file.data, file.size);
    }
    file = PreloadedFile{data, size, source, 0, 0};
    return &file;
  }

  /// Returns the file served as 'path', or nullptr.
  PreloadedFile* find(std::string_view path) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = files_.find(std::string(path));
    return it == files_.end() ? nullptr : &it->second;
  }

  /// Frees every file. No reader may be open.
  void clear() {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto& [_, file] : files_) {
      ::munmap(file.data, file.size);
    }
    files_.clear();
  }

 private:
  std::mutex mutex_;
  // A map, whose nodes do not move, as readers hold pointers to the files.
  std::map<std::string, PreloadedFile> files_;
};

namespace detail {

class PreloadedFileSystem final : public filesystems::FileSystem {
 public:
  PreloadedFileSystem() : FileSystem(nullptr) {}

  std::string name() const override {
    return "Preloaded files";
  }

  std::unique_ptr<ReadFile> openFileForRead(
      std::string_view path,
      const filesystems::FileOptions& /* options */ = {}) override {
    auto* file = PreloadedFiles::instance().find(path);
    VELOX_USER_CHECK_NOT_NULL(file, "The file was not preloaded: {}", path);
    return std::make_unique<PreloadedReadFile>(std::string(path), file);
  }

  std::unique_ptr<WriteFile> openFileForWrite(
      std::string_view /* path */,
      const filesystems::FileOptions& /* options */ = {}) override {
    VELOX_UNSUPPORTED("Preloaded files cannot be written");
  }

  void remove(std::string_view /* path */) override {
    VELOX_UNSUPPORTED("Preloaded files cannot be removed");
  }

  void rename(
      std::string_view /* oldPath */,
      std::string_view /* newPath */,
      bool /* overwrite */) override {
    VELOX_UNSUPPORTED("Preloaded files cannot be renamed");
  }

  bool exists(std::string_view path) override {
    return PreloadedFiles::instance().find(path) != nullptr;
  }

  std::vector<std::string> list(std::string_view /* path */) override {
    VELOX_UNSUPPORTED("Preloaded files cannot be listed");
  }

  void mkdir(
      std::string_view /* path */,
      const filesystems::DirectoryOptions& /* options */ = {}) override {
    VELOX_UNSUPPORTED("Preloaded files have no directories");
  }

  void rmdir(std::string_view /* path */) override {
    VELOX_UNSUPPORTED("Preloaded files have no directories");
  }
};

} // namespace detail

inline void PreloadedFiles::registerFileSystem() {
  static std::once_flag once;
  std::call_once(once, [] {
    filesystems::registerFileSystem(
        [](std::string_view path) { return path.starts_with(kScheme); },
        [](std::shared_ptr<const config::ConfigBase> /* config */,
           std::string_view /* path */) {
          static const auto fileSystem =
              std::make_shared<detail::PreloadedFileSystem>();
          return std::static_pointer_cast<filesystems::FileSystem>(fileSystem);
        });
  });
}

} // namespace facebook::velox::memtraffic::test
