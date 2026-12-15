// A function that reads a setting.

#include "common.h"

using namespace dbdcx;

namespace {

Future<Buffer> emit_value(const Buffer& value, Worker& worker) {
    co_await worker.emit_rows(co_await strings("value", {value.text(), std::nullopt}));
    co_return Buffer();
}

/// Reads the setting named in its first argument, and emits two rows: the value and a NULL.
struct ReadSetting {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::from_fields({{"value", NANOARROW_TYPE_STRING}});
    }

    static TaskGenerator run(const Metadata& metadata, Scheduler&) {
        auto name = co_await metadata.string_argument(0);
        auto value = metadata.setting(name.c_str());
        if (!value) co_await fail("the setting " + name + " is not set");
        co_yield Task(emit_value).produces_output().constant_state(std::move(*value));
    }
};

}  // namespace

DBDCX_TABLE("read_setting", ReadSetting)
