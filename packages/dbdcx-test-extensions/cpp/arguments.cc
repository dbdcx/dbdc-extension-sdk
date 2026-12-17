// A function that reads a string argument.

#include "common.h"

using namespace dbdcx;

namespace {

Future<Buffer> emit_value(const Buffer& value, Worker& worker) {
    co_await worker.emit_rows(co_await strings("value", {value.text(), std::nullopt}));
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

}  // namespace

DBDCX_TABLE("echo", Echo)
