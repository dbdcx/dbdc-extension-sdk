// Functions that read string arguments.

#include "common.h"

using namespace dbdcx;

namespace {

Future<Buffer> emit_value(const Buffer& value, Worker& worker) {
    co_await worker.emit_rows(co_await strings("value", {value.text(), std::nullopt}, true));
    co_return Buffer();
}

/// Emits two rows: its argument and a NULL.
struct Echo {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::from_fields({{"value", NANOARROW_TYPE_STRING}});
    }

    static WorkGenerator run(const Metadata& metadata, RunContext&) {
        auto value = co_await metadata.string_argument(0);
        co_yield TableWork(emit_value).produces_output().constant_state(std::move(value));
    }
};

/// The text of each row between a prefix and a suffix, which are constants; a NULL suffix is none.
struct Affix {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::scalar(NANOARROW_TYPE_STRING);
    }

    static Future<void> run(const Metadata& metadata, ScalarRunContext& cx) {
        auto prefix = co_await metadata.string_argument(1);
        auto suffix = co_await metadata.optional_string_argument(2);
        // The prefix byte length, followed by the prefix and suffix.
        auto size = static_cast<uint64_t>(prefix.size());
        std::string state(reinterpret_cast<const char*>(&size), sizeof(size));
        state.append(prefix);
        if (suffix) state.append(*suffix);
        co_await cx.yield_work(ScalarWork::from_worker<affix>().constant_state(std::move(state)));
    }

    static Future<Buffer> affix(const Buffer& state, ScalarWorker& worker) {
        uint64_t size;
        if (state.size() < sizeof(size)) co_return fail("the affix state has no prefix length");
        std::memcpy(&size, state.data(), sizeof(size));
        const auto affixes = state.text().substr(sizeof(size));
        if (size > affixes.size()) co_return fail("the affix state has a truncated prefix");
        const auto prefix = affixes.substr(0, size);
        const auto suffix = affixes.substr(size);
        co_await worker.map_batches([&](const Array& batch, Reporter&) -> Future<Array> {
            if (batch.columns() != 1)
                co_return fail("the input has " + std::to_string(batch.columns()) + " columns, not 1");
            const auto* texts = batch.column(0);
            if (texts->storage_type != NANOARROW_TYPE_STRING) co_return fail("the text is no string");
            ArrayBuilder affixed(NANOARROW_TYPE_STRING);
            for (int64_t row = 0; row < batch.length(); row++) {
                if (ArrowArrayViewIsNull(texts, row)) {
                    affixed.values().append_null();
                    continue;
                }
                auto text = ArrowArrayViewGetStringUnsafe(texts, row);
                auto result = std::string(prefix);
                result.append(text.data, static_cast<size_t>(text.size_bytes)).append(suffix);
                affixed.values().append(result);
            }
            co_return co_await affixed.finish();
        });
        co_return Buffer();
    }
};

}  // namespace

DBDCX_TABLE("echo", Echo)
DBDCX_SCALAR("affix", Affix)
