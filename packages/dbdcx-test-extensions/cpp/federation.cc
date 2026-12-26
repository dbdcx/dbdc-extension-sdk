// Describe sources separately, then check what the host sent to the executor.

#include "common.h"
#include "nanoarrow/nanoarrow_ipc.hpp"

using namespace dbdcx;

namespace {

Result<nanoarrow::UniqueSchema> projection() {
    return make_schema({{"order_text", NANOARROW_TYPE_STRING, false}, {"customer_text", NANOARROW_TYPE_STRING, false}});
}

Result<bool> empty_projection(const Buffer& stream) {
    nanoarrow::ipc::UniqueDecoder decoder;
    nanoarrow::UniqueSchema schema;
    ArrowError error{};
    std::vector<uint8_t> aligned(stream.data(), stream.data() + stream.size());
    ArrowBufferView bytes{{aligned.data()}, static_cast<int64_t>(aligned.size())};
    if (ArrowIpcDecoderInit(decoder.get()) || ArrowIpcDecoderVerifyHeader(decoder.get(), bytes, &error) ||
        ArrowIpcDecoderDecodeHeader(decoder.get(), bytes, &error) ||
        ArrowIpcDecoderDecodeSchema(decoder.get(), schema.get(), &error)) {
        return fail("invalid projection");
    }
    if (schema->n_children == 0) return true;
    auto expected = projection();
    if (!expected || schema->n_children != 2) return fail("unexpected projection");
    for (int i = 0; i < 2; ++i) {
        const auto* field = schema->children[i];
        if (!field->name || std::string_view(field->name) != (*expected)->children[i]->name ||
            std::string_view(field->format) != (*expected)->children[i]->format ||
            (field->flags & ARROW_FLAG_NULLABLE)) {
            return fail("unexpected projection");
        }
    }
    return false;
}

Future<Buffer> emit_join(const Buffer& sql, Worker& worker) {
    ArrayBuilder batch(co_await projection());
    batch.column(0).append(sql.text());
    batch.column(1).append("customer");
    co_await worker.emit_rows(co_await batch.finish());
    co_return Buffer();
}

struct RemoteQuery {
    static Future<Description> describe_call(const Metadata& metadata, const HostContext&) {
        auto request = metadata.federation();
        const bool is_public = metadata.name() == "public_query";
        // Only this literal query is known to be independent of the source defaults.
        bool independent = request.has_value();
        if (!request) independent = (co_await metadata.string_argument(0)) == "SELECT 'constant' AS text";
        auto schema = (co_await metadata.optional_string_argument(is_public ? 1 : 4)).value_or("public");
        std::string prefix;
        std::vector<std::string> target;
        if (!is_public) {
            co_await metadata.string_argument(1);
            prefix = co_await metadata.string_argument(2);
            co_await metadata.string_argument(3);
            target = {"connection_url", "token"};
        }
        FederationDescription source{"postgresql_15"};
        if (independent) source.target_properties = std::move(target);
        Description result;
        if (request) {
            auto name = std::move(request->table_name);
            if (!name.schema) name.schema = std::move(schema);
            name.table.insert(0, prefix);
            result = co_await Description::from_fields(
                {{"text", NANOARROW_TYPE_STRING, false, {{NATIVE_TYPE, "VARCHAR(40)"}}}});
            result.plan_data = Buffer(name.table);
            source.qualified_name = std::move(name);
        } else {
            result = co_await text_column();
        }
        result.federation = std::move(source);
        co_return result;
    }

    static WorkGenerator run(const Metadata& metadata, RunContext&) {
        auto sql = co_await metadata.string_argument(0);
        bool is_public = metadata.name() == "public_query";
        if (!is_public) {
            auto url = co_await metadata.string_argument(1);
            auto token = co_await metadata.string_argument(3);
            if (url != "mock://warehouse" || token != "test-token") co_await fail("unexpected credentials");
        }
        if (auto bytes = metadata.result_schema()) {
            if (metadata.federation() || metadata.plan_data()) co_await fail("source data reached execution");
            if (co_await empty_projection(*bytes)) co_return;
            co_yield TableWork(emit_join).produces_output().constant_state(std::move(sql));
        } else {
            auto schema = (co_await metadata.optional_string_argument(is_public ? 1 : 4)).value_or("public");
            std::string prefix;
            if (!is_public) prefix = co_await metadata.string_argument(2);
            co_yield TableWork(emit_state).produces_output().constant_state(schema + " | " + prefix + " | " + sql);
        }
    }
};

}  // namespace

DBDCX_TABLE("remote_query", RemoteQuery)
DBDCX_TABLE("public_query", RemoteQuery)
