// A function that reads a field of a secret.

#include "common.h"

using namespace dbdcx;

namespace {

Future<Buffer> emit_value(const Buffer& value, Worker& worker) {
    co_await worker.emit_rows(co_await strings("value", {value.text(), std::nullopt}));
    co_return Buffer();
}

/// Reads the field in its first argument, of the secret of type `credentials` for the URL in its second, and emits two
/// rows: the value and a NULL.
struct ReadSecret {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::from_fields({{"value", NANOARROW_TYPE_STRING}});
    }

    static TaskGenerator run(const Metadata& metadata, Scheduler& scheduler) {
        auto field = co_await metadata.string_argument(0);
        auto url = co_await metadata.string_argument(1);
        auto binding = metadata.secret("credentials");
        if (!binding) co_await fail("the call has no credentials");
        co_yield Task(emit_value)
            .produces_output()
            .constant_state(co_await scheduler.read_secret(*binding, field, url));
    }
};

}  // namespace

DBDCX_TABLE("read_secret", ReadSecret)
