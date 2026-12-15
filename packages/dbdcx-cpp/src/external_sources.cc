#include "dbdcx/external_sources.h"

#include "bindings.h"
#include "lower.h"

namespace dbdcx {
namespace {

constexpr size_t CHUNK = 65'536;

std::unexpected<Error> failed(const std::string& path, dbdcx_runtime_external_sources_source_error_t error) {
    switch (error) {
        case DBDCX_RUNTIME_EXTERNAL_SOURCES_SOURCE_ERROR_NOT_FOUND:
            return fail("the source " + path + " does not exist");
        case DBDCX_RUNTIME_EXTERNAL_SOURCES_SOURCE_ERROR_OUT_OF_RANGE:
            return fail("the read begins behind the end of the source " + path);
        case DBDCX_RUNTIME_EXTERNAL_SOURCES_SOURCE_ERROR_UNAVAILABLE:
            return fail("the source " + path + " cannot be read yet");
        case DBDCX_RUNTIME_EXTERNAL_SOURCES_SOURCE_ERROR_UNSUPPORTED:
            return fail("the source " + path + " has no random access");
        case DBDCX_RUNTIME_EXTERNAL_SOURCES_SOURCE_ERROR_INVALID:
            return fail("invalid use of the source " + path);
        default:
            return fail("reading the source " + path + " failed");
    }
}

// The bindings have a type per resource, which is its handle
using Reader = dbdcx_runtime_external_sources_borrow_random_reader_t;
using Read = dbdcx_runtime_external_sources_borrow_pending_read_t;
using Stream = dbdcx_runtime_external_sources_borrow_stream_reader_t;
using Skip = dbdcx_runtime_external_sources_borrow_pending_skip_t;

template <typename T> T borrow(const detail::SourceHandle& resource) {
    return {static_cast<int32_t>(resource.handle())};
}

template <typename Own, void (*DROP)(Own)> detail::SourceHandle own(Own resource, std::string path) {
    auto drop = [](uint32_t handle) { DROP(Own{static_cast<int32_t>(handle)}); };
    return {static_cast<uint32_t>(resource.__handle), drop, std::move(path)};
}

/// Waits until a reader or a stream is open.
template <typename T>
Future<void> wait_until_open(const detail::SourceHandle& resource,
                             void (*opened)(T, dbdcx_runtime_external_sources_open_state_t*)) {
    for (;;) {
        dbdcx_runtime_external_sources_open_state_t state;
        opened(borrow<T>(resource), &state);
        if (state.tag == DBDCX_RUNTIME_EXTERNAL_SOURCES_OPEN_STATE_OPEN) co_return;
        if (state.tag == DBDCX_RUNTIME_EXTERNAL_SOURCES_OPEN_STATE_FAILED) {
            co_await failed(resource.path(), state.val.failed);
        }
        co_await resource.changed();
    }
}

}  // namespace

Future<ExternalSourceReader> detail::open_reader(ExternalSource source) {
    auto reader =
        own<dbdcx_runtime_external_sources_own_random_reader_t, dbdcx_runtime_external_sources_random_reader_drop_own>(
            dbdcx_runtime_external_sources_open_random_reader(source.binding, source.index), source.path);
    co_await wait_until_open(reader, dbdcx_runtime_external_sources_method_random_reader_opened);
    co_return ExternalSourceReader(std::move(reader));
}

Future<ExternalSourceStream> detail::open_stream(ExternalSource source) {
    auto stream =
        own<dbdcx_runtime_external_sources_own_stream_reader_t, dbdcx_runtime_external_sources_stream_reader_drop_own>(
            dbdcx_runtime_external_sources_open_stream_reader(source.binding, source.index), source.path);
    co_await wait_until_open(stream, dbdcx_runtime_external_sources_method_stream_reader_opened);
    co_return ExternalSourceStream(std::move(stream));
}

Future<uint64_t> ExternalSourceReader::size() {
    for (;;) {
        dbdcx_runtime_external_sources_size_state_t state;
        dbdcx_runtime_external_sources_method_random_reader_size(borrow<Reader>(reader_), &state);
        if (state.tag == DBDCX_RUNTIME_EXTERNAL_SOURCES_SIZE_STATE_KNOWN) co_return state.val.known;
        if (state.tag == DBDCX_RUNTIME_EXTERNAL_SOURCES_SIZE_STATE_FAILED) {
            co_return failed(reader_.path(), state.val.failed);
        }
        co_await reader_.changed();
    }
}

ExternalSourceRead ExternalSourceReader::start_read(uint64_t offset, uint32_t length) {
    auto read = dbdcx_runtime_external_sources_method_random_reader_start_read(borrow<Reader>(reader_), offset, length);
    return ExternalSourceRead(
        own<dbdcx_runtime_external_sources_own_pending_read_t, dbdcx_runtime_external_sources_pending_read_drop_own>(
            read, reader_.path()));
}

Future<Buffer> ExternalSourceReader::read(uint64_t offset, uint32_t length) {
    auto read = start_read(offset, length);
    co_return co_await read.finish();
}

Future<Buffer> ExternalSourceRead::finish() {
    // Empty until the host has the bytes: many calls wait at the same time
    std::vector<uint8_t> bytes;
    for (;;) {
        auto into = detail::lower(bytes);
        dbdcx_runtime_external_sources_read_state_t state;
        dbdcx_runtime_external_sources_method_pending_read_get(borrow<Read>(read_), &into, &state);
        switch (state.tag) {
            case DBDCX_RUNTIME_EXTERNAL_SOURCES_READ_STATE_READ:
                bytes.resize(state.val.read);
                co_return Buffer(std::move(bytes));
            case DBDCX_RUNTIME_EXTERNAL_SOURCES_READ_STATE_TOO_SMALL:
                if (state.val.too_small <= bytes.size()) {
                    co_return failed(read_.path(), DBDCX_RUNTIME_EXTERNAL_SOURCES_SOURCE_ERROR_FAILED);
                }
                bytes.resize(state.val.too_small);
                break;
            case DBDCX_RUNTIME_EXTERNAL_SOURCES_READ_STATE_FAILED:
                co_return failed(read_.path(), state.val.failed);
            default:
                co_await read_.changed();
        }
    }
}

Future<std::optional<Buffer>> ExternalSourceStream::next() {
    for (;;) {
        // Many calls wait at the same time: they keep no buffers
        {
            std::vector<uint8_t> piece(CHUNK);
            auto into = detail::lower(piece);
            dbdcx_runtime_external_sources_next_state_t state;
            dbdcx_runtime_external_sources_method_stream_reader_next(borrow<Stream>(stream_), &into, &state);
            switch (state.tag) {
                case DBDCX_RUNTIME_EXTERNAL_SOURCES_NEXT_STATE_READ:
                    piece.resize(state.val.read);
                    co_return Buffer(std::move(piece));
                case DBDCX_RUNTIME_EXTERNAL_SOURCES_NEXT_STATE_END:
                    co_return std::nullopt;
                case DBDCX_RUNTIME_EXTERNAL_SOURCES_NEXT_STATE_FAILED:
                    co_return failed(stream_.path(), state.val.failed);
                default:
                    break;
            }
        }
        co_await stream_.changed();
    }
}

Future<uint64_t> ExternalSourceStream::skip(uint64_t length) {
    auto skip =
        own<dbdcx_runtime_external_sources_own_pending_skip_t, dbdcx_runtime_external_sources_pending_skip_drop_own>(
            dbdcx_runtime_external_sources_method_stream_reader_start_skip(borrow<Stream>(stream_), length),
            stream_.path());
    for (;;) {
        dbdcx_runtime_external_sources_skip_state_t state;
        dbdcx_runtime_external_sources_method_pending_skip_get(borrow<Skip>(skip), &state);
        if (state.tag == DBDCX_RUNTIME_EXTERNAL_SOURCES_SKIP_STATE_SKIPPED) co_return state.val.skipped;
        if (state.tag == DBDCX_RUNTIME_EXTERNAL_SOURCES_SKIP_STATE_FAILED) {
            co_return failed(stream_.path(), state.val.failed);
        }
        co_await skip.changed();
    }
}

}  // namespace dbdcx
