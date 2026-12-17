// Describe a table or query. Echo the execution request so the host can check what arrived.

#include <format>

#include "common.h"

using namespace dbdcx;

namespace {

struct RemoteQuery {
    static Future<Description> describe_call(const Metadata& metadata, const HostContext&) {
        if (auto request = metadata.federation()) {
            auto name = std::move(request->table_name);
            if (!name.database) name.database = metadata.setting("database");
            auto result = co_await Description::from_fields(
                {{"text", NANOARROW_TYPE_STRING, false, {{NATIVE_TYPE, "VARCHAR(40)"}}}});
            result.federation = FederationDescription{"postgresql_15", std::move(name)};
            co_return result;
        }

        auto sql = co_await metadata.string_argument(0);
        if (sql.empty()) co_return fail("missing SQL");
        auto result = co_await text_column();
        result.federation = FederationDescription{"postgresql_15"};
        co_return result;
    }

    static TaskGenerator run(const Metadata& metadata, Scheduler&) {
        auto sql = co_await metadata.string_argument(0);
        auto database = metadata.setting("database").value_or("");
        auto schema = metadata.result_schema();
        auto text = std::format("{} | {} | {}", database, sql, schema ? schema->size() : 0);
        co_yield Task(emit_state).produces_output().constant_state(std::move(text));
    }
};

}  // namespace

DBDCX_TABLE("remote_query", RemoteQuery)
