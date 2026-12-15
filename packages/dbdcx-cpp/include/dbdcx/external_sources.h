#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <utility>

#include "dbdcx/buffer.h"
#include "dbdcx/future.h"

// External sources (runtime contract, External Sources): files that a call got as an argument. The host reads them and
// keeps their credentials.
namespace dbdcx {

/// An external source of the call site, from `Metadata::external_sources`.
struct ExternalSource {
    uint32_t binding;
    uint32_t index;
    /// Where the source is, without credentials: tells its format and names it in messages, but cannot fetch it.
    std::string path;
    /// In bytes, if the host knows it already; otherwise ask `ExternalSourceReader::size`.
    std::optional<uint64_t> size;
    /// Whether the source can be read with an `ExternalSourceReader`; every source can with an `ExternalSourceStream`.
    bool random_access;
};

namespace detail {

/// Owns a resource of the host, and the path of its source for errors.
class SourceHandle {
   public:
    SourceHandle(uint32_t handle, void (*drop)(uint32_t), std::string path)
        : handle_(handle), drop_(drop), path_(std::move(path)) {}
    SourceHandle(SourceHandle&& other) noexcept
        : handle_(other.handle_), drop_(std::exchange(other.drop_, nullptr)), path_(std::move(other.path_)) {}
    SourceHandle& operator=(SourceHandle&& other) noexcept {
        std::swap(handle_, other.handle_);
        std::swap(drop_, other.drop_);
        std::swap(path_, other.path_);
        return *this;
    }
    ~SourceHandle() {
        if (drop_) drop_(handle_);
    }

    uint32_t handle() const { return handle_; }
    const std::string& path() const { return path_; }
    /// Waits until something happened to the resource.
    Suspension changed() const { return Suspension({{Wait::ExternalSource, handle_}}); }

   private:
    uint32_t handle_;
    /// Null if it was moved
    void (*drop_)(uint32_t);
    std::string path_;
};

}  // namespace detail

/// The longest range that one read can have.
inline constexpr uint32_t MAX_READ = 8 << 20;

/// A range that the host reads while the function goes on. Destroying it cancels it.
class ExternalSourceRead {
   public:
    explicit ExternalSourceRead(detail::SourceHandle read) : read_(std::move(read)) {}
    /// Waits for the bytes.
    Future<Buffer> finish();

   private:
    detail::SourceHandle read_;
};

/// Reads any range of a source.
class ExternalSourceReader {
   public:
    explicit ExternalSourceReader(detail::SourceHandle reader) : reader_(std::move(reader)) {}
    /// The size of the source in bytes.
    Future<uint64_t> size();
    /// The bytes of a range of at most `MAX_READ` bytes; fewer if the source ends before. A range that begins at the
    /// end is empty, one that begins behind it an error.
    Future<Buffer> read(uint64_t offset, uint32_t length);
    /// Like `read`, but returns at once, e.g. to read ahead: the host reads while the function goes on. The bytes count
    /// against the memory of the query until the read is destroyed.
    ExternalSourceRead start_read(uint64_t offset, uint32_t length);

   private:
    detail::SourceHandle reader_;
};

/// Reads a source from its beginning to its end.
class ExternalSourceStream {
   public:
    explicit ExternalSourceStream(detail::SourceHandle stream) : stream_(std::move(stream)) {}
    /// The next bytes, at most 64 KiB; none at the end of the source.
    Future<std::optional<Buffer>> next();
    /// Leaves out the next bytes and returns their number, which is smaller only at the end of the source.
    Future<uint64_t> skip(uint64_t length);

   private:
    detail::SourceHandle stream_;
};

namespace detail {

Future<ExternalSourceReader> open_reader(ExternalSource source);
Future<ExternalSourceStream> open_stream(ExternalSource source);

}  // namespace detail
}  // namespace dbdcx
