// Scalar functions, and a table function without inputs, with Arrow outputs.

#include "common.h"

using namespace dbdcx;

namespace {

/// The column of BigInts that the functions have as their argument.
Result<const ArrowArrayView*> argument(const Array& batch) {
    if (batch.columns() == 0 || batch.column(0)->storage_type != NANOARROW_TYPE_INT64) {
        return fail("the argument is no BigInt");
    }
    return batch.column(0);
}

/// A value of a column; none if it is NULL.
std::optional<int64_t> value(const ArrowArrayView* column, int64_t row) {
    if (ArrowArrayViewIsNull(column, row)) return std::nullopt;
    return ArrowArrayViewGetIntUnsafe(column, row);
}

/// Twice the argument, and no result for a negative one, which the SDK must reject.
struct Double {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::scalar(NANOARROW_TYPE_INT64);
    }

    static Future<void> run(const Metadata&, ScalarRunContext& cx) {
        co_await cx.yield_work(ScalarWork::map<evaluate>());
    }

    static Future<Array> evaluate(const Array& batch, Reporter&) {
        const auto* numbers = co_await argument(batch);
        ArrayBuilder results(NANOARROW_TYPE_INT64);
        for (int64_t row = 0; row < batch.length(); row++) {
            auto number = value(numbers, row);
            if (number && *number < 0) continue;
            results.values().append(number.transform([](int64_t number) { return 2 * number; }));
        }
        co_return co_await results.finish();
    }
};

/// The length of `http://mock/pages/<argument>`.
struct PageLength {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::scalar(NANOARROW_TYPE_INT64);
    }

    static Future<void> run(const Metadata&, ScalarRunContext& cx) {
        co_await cx.yield_work(ScalarWork::map<evaluate>());
    }

    static Future<Array> evaluate(const Array& batch, Reporter& cx) {
        const auto* pages = co_await argument(batch);
        ArrayBuilder lengths(NANOARROW_TYPE_INT64);
        for (int64_t row = 0; row < batch.length(); row++) {
            auto page = co_await fetch_page(cx, static_cast<uint64_t>(ArrowArrayViewGetIntUnsafe(pages, row)));
            lengths.values().append(page.size());
        }
        co_return co_await lengths.finish();
    }
};

/// The number of the batch, starting from 0, for every row. The function is serial, so one worker counts every batch.
struct BatchNumber {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await Description::scalar(NANOARROW_TYPE_INT64);
        description.inputs = {InputDescriptor::pipelined().serial()};
        co_return description;
    }

    static Future<void> run(const Metadata&, ScalarRunContext& cx) {
        co_await cx.yield_work(ScalarWork::from_worker<number_batches>());
    }

    static Future<Buffer> number_batches(const Buffer&, ScalarWorker& worker) {
        int64_t next = 0;
        co_await worker.map_batches([&](const Array& batch, Reporter&) -> Future<Array> {
            ArrayBuilder numbers(NANOARROW_TYPE_INT64);
            for (int64_t row = 0; row < batch.length(); row++) numbers.values().append(next);
            next++;
            co_return co_await numbers.finish();
        });
        co_return Buffer();
    }
};

/// Metric of number_json: the rows, reported at the end of a worker.
constexpr uint32_t ROWS = 1;

/// The argument as JSON, `{"<key>": <argument>}`. The type of the result needs field metadata. Planning chooses the key
/// and leaves it as plan data for `run` to send to the workers.
struct NumberJson {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await Description::from_fields(
            {{.name = "result", .type = NANOARROW_TYPE_STRING, .metadata = {{"dbdcx:type", "JSON"}}}});
        description.metrics = {{ROWS, "rows", "rows", functions::MetricKind::Counter}};
        description.plan_data = "number";
        co_return description;
    }

    static Future<void> run(const Metadata& metadata, ScalarRunContext& cx) {
        auto key = metadata.plan_data();
        if (!key) co_await fail("the plan data is missing");
        co_await cx.yield_work(ScalarWork::from_worker<number_json>().constant_state(*key));
    }

    static Future<Buffer> number_json(const Buffer& state, ScalarWorker& worker) {
        const std::string key(state.text());
        uint64_t rows = 0;
        co_await worker.map_batches([&](const Array& batch, Reporter& cx) -> Future<Array> {
            const auto* numbers = co_await argument(batch);
            auto count = static_cast<uint64_t>(batch.length());
            rows += count;
            cx.progress(count);
            ArrayBuilder results(NANOARROW_TYPE_STRING);
            for (int64_t row = 0; row < batch.length(); row++) {
                results.values().append(value(numbers, row).transform([&](int64_t number) {
                    return "{\"" + key + "\": " + std::to_string(number) + "}";
                }));
            }
            co_return co_await results.finish();
        });
        worker.add_metric(ROWS, rows);
        co_return Buffer();
    }
};

Future<Buffer> emit_integers(const Buffer&, Worker& worker) {
    while (auto range = co_await worker.next_morsel()) {
        auto [first, end] = co_await from_bytes<2>(*range);
        ArrayBuilder batch(co_await make_schema({{"value", NANOARROW_TYPE_INT64, false}}));
        for (uint64_t number = first; number < end; number++) batch.column(0).append(number);
        worker.progress(end - first);
        co_await worker.yield_rows(co_await batch.finish());
    }
    co_return Buffer();
}

/// The first `count` integers from 0, in batches of 4, each a morsel.
struct Integers {
    static constexpr uint64_t BATCH = 4;

    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await Description::from_fields({{"value", NANOARROW_TYPE_INT64, false}});
        description.progress = Unit::Rows;
        co_return description;
    }

    static WorkGenerator run(const Metadata& metadata, RunContext& run) {
        auto count = co_await number(metadata, 0);
        run.estimate(count);
        std::vector<Buffer> ranges;
        for (uint64_t first = 0; first < count; first += BATCH) {
            ranges.push_back(to_bytes(first, std::min(count, first + BATCH)));
        }
        co_await run.yield_work(Work(emit_integers).produces_output().consumes_morsels(std::move(ranges)));
    }
};

/// A struct of an integer and its text.
void append_pair(ArrayBuilder::Appender pair, uint64_t number) {
    pair.child(0).append(number);
    pair.child(1).append(std::to_string(number));
    pair.finish_element();
}

/// The columns of `structs`.
std::vector<Field> struct_columns() {
    std::vector<Field> pair = {{"number", NANOARROW_TYPE_INT64, false}, {"name", NANOARROW_TYPE_STRING, false}};
    Field element = {.name = "element", .type = NANOARROW_TYPE_STRUCT, .nullable = false, .children = pair};
    return {
        {.name = "pair", .type = NANOARROW_TYPE_STRUCT, .children = pair},
        {.name = "pairs", .type = NANOARROW_TYPE_LIST, .nullable = false, .children = {element}},
    };
}

Future<Buffer> emit_structs(const Buffer& state, Worker& worker) {
    auto [count] = co_await from_bytes<1>(state);
    ArrayBuilder batch(co_await make_schema(struct_columns()));
    for (uint64_t number = 0; number < count; number++) {
        if (number == 0) {
            batch.column(0).append_null();
        } else {
            append_pair(batch.column(0), number);
        }
        for (uint64_t before = 0; before < number; before++) append_pair(batch.column(1).child(0), before);
        batch.column(1).finish_element();
    }
    co_await worker.yield_rows(co_await batch.finish());
    co_return Buffer();
}

/// A row for each integer n from 0: a struct of it, which is NULL for 0, and an array of the structs of those before.
struct Structs {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::from_fields(struct_columns());
    }

    static WorkGenerator run(const Metadata& metadata, RunContext& run) {
        auto count = co_await number(metadata, 0);
        co_await run.yield_work(Work(emit_structs).constant_state(to_bytes(count)).produces_output());
    }
};

}  // namespace

DBDCX_SCALAR("double", Double)
DBDCX_SCALAR("page_length", PageLength)
DBDCX_SCALAR("batch_number", BatchNumber)
DBDCX_SCALAR("number_json", NumberJson)
DBDCX_TABLE("integers", Integers)
DBDCX_TABLE("structs", Structs)
