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

    static TaskGenerator run(const Metadata& metadata, Scheduler&) {
        auto value = co_await metadata.string_argument(0);
        co_yield Task(emit_value).produces_output().constant_state(std::move(value));
    }
};

/// The text of each row between a prefix and a suffix, which are constants; a NULL suffix is none.
struct Affix : ScalarFunction {
    std::string prefix, suffix;

    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::scalar(NANOARROW_TYPE_STRING);
    }

    static Future<Affix> prepare_evaluator(const Metadata& metadata, const Buffer&, const HostContext&) {
        auto prefix = co_await metadata.string_argument(1);
        auto suffix = co_await metadata.optional_string_argument(2);
        co_return Affix{.prefix = std::move(prefix), .suffix = suffix.value_or("")};
    }

    Future<Array> evaluate(const Array& batch, Reporter&) {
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
            affixed.values().append(prefix + std::string(text.data, static_cast<size_t>(text.size_bytes)) + suffix);
        }
        co_return co_await affixed.finish();
    }
};

}  // namespace

DBDCX_TABLE("echo", Echo)
DBDCX_SCALAR("affix", Affix)
