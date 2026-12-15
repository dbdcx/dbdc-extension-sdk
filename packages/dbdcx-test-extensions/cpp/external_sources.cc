// Functions that read external sources.

#include <algorithm>
#include <charconv>

#include "common.h"

using namespace dbdcx;

namespace {

/// The bytes of a read of read_external_sources: no divisor of the sizes in the tests.
constexpr uint32_t PIECE = 30'011;

Future<std::string> read_stream(const HostContext& cx, const ExternalSource& source) {
    auto stream = co_await cx.stream_external_source(source);
    std::string content;
    while (auto piece = co_await stream.next()) content += piece->text();
    co_return content;
}

/// Reads a source in pieces, always one ahead.
Future<std::string> read_pieces(const HostContext& cx, const ExternalSource& source) {
    auto reader = co_await cx.open_external_source(source);
    auto size = co_await reader.size();
    if (source.size && *source.size != size) co_return fail("the metadata have another size than the reader");
    std::string content;
    auto next = reader.start_read(0, PIECE);
    for (uint64_t offset = 0; offset < size;) {
        offset = std::min(offset + PIECE, size);
        auto piece = std::exchange(next, reader.start_read(offset, PIECE));
        content += (co_await piece.finish()).text();
    }
    if (!(co_await next.finish()).empty()) co_return fail("there are bytes behind the end");
    co_return content;
}

/// Gets the metadata of the call; a morsel is the number of a source.
Future<Buffer> read_sources(const Buffer& state, Worker& worker) {
    auto metadata = co_await Metadata::parse(state);
    auto column = metadata.plan_data();
    if (!column) co_return fail("the plan data is missing");
    auto sources = co_await metadata.external_sources(0);
    while (auto morsel = co_await worker.next_morsel()) {
        auto [number] = co_await from_bytes<1>(*morsel);
        if (number >= sources.size()) co_return fail("there is no such source");
        const auto& source = sources[number];
        auto content = co_await read_stream(worker, source);
        if (source.random_access && co_await read_pieces(worker, source) != content) {
            co_return fail("the reader and the stream return different bytes");
        }
        auto row = source.path + ": " + content;
        co_await worker.emit_rows(co_await strings(std::string(column->text()), {row}));
        worker.progress(1);
    }
    co_return Buffer();
}

/// One row `<path>: <content>` per source, which is a morsel. Reads sources with random access in both ways. The name
/// of the column is the first line of the first source, which planning reads.
struct ReadExternalSources {
    static Future<Description> describe_call(const Metadata& metadata, const HostContext& cx) {
        auto sources = co_await metadata.external_sources(0);
        if (sources.empty()) co_return fail("there are no sources");
        Buffer head;
        if (sources[0].random_access) {
            auto reader = co_await cx.open_external_source(sources[0]);
            head = co_await reader.read(0, 64);
        } else {
            auto stream = co_await cx.stream_external_source(sources[0]);
            head = (co_await stream.next()).value_or(Buffer());
        }
        std::string column(head.text().substr(0, head.text().find('\n')));
        auto description = co_await Description::from_fields({{column, NANOARROW_TYPE_STRING, false}});
        description.plan_data = column;
        description.progress = Unit::Items;
        co_return description;
    }

    static TaskGenerator run(const Metadata& metadata, Scheduler& scheduler) {
        auto sources = (co_await metadata.external_sources(0)).size();
        scheduler.estimate(sources);
        co_yield Task(read_sources)
            .produces_output()
            .constant_state(metadata.bytes())
            .consumes_morsels(number_morsels(sources));
    }
};

template <typename T> Result<T> number(const std::string& text) {
    T number;
    auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), number);
    if (error != std::errc() || end != text.data() + text.size()) return fail("an argument is no number");
    return number;
}

Future<Buffer> read_range(const Buffer& state, Worker& worker) {
    auto metadata = co_await Metadata::parse(state);
    auto sources = co_await metadata.external_sources(0);
    if (sources.empty()) co_return fail("there are no sources");
    auto offset = co_await number<uint64_t>(co_await metadata.string_argument(2));
    auto length = co_await number<uint32_t>(co_await metadata.string_argument(3));
    std::string range;
    if (co_await metadata.string_argument(1) == "random") {
        auto reader = co_await worker.open_external_source(sources[0]);
        range = (co_await reader.read(offset, length)).text();
    } else {
        auto stream = co_await worker.stream_external_source(sources[0]);
        range = std::to_string(co_await stream.skip(offset)) + ":";
        range += (co_await stream.next()).value_or(Buffer()).text();
    }
    co_await worker.emit_rows(co_await strings("range", {range}));
    co_return Buffer();
}

/// One row with a range of the first source in its first argument. The others are strings: `random` or `stream`, the
/// offset, and the length, which only `random` uses. A stream skips to the offset, and returns how many bytes it
/// skipped and its next piece: `<skipped>:<piece>`.
struct ReadExternalRange {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::from_fields({{"range", NANOARROW_TYPE_STRING, false}});
    }

    static TaskGenerator run(const Metadata& metadata, Scheduler&) {
        co_yield Task(read_range).produces_output().constant_state(metadata.bytes());
    }
};

}  // namespace

DBDCX_TABLE("read_external_sources", ReadExternalSources)
DBDCX_TABLE("read_external_range", ReadExternalRange)
