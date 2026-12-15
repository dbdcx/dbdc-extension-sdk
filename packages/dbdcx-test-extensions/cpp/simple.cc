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

/// Twice the argument. Setting: `drop_rows`, how many results to leave out, which the SDK must reject.
struct Double : ScalarFunction {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::scalar(NANOARROW_TYPE_INT64);
    }

    static Future<Double> prepare_evaluator(const Metadata& metadata, const Buffer&, const HostContext&) {
        Double evaluator;
        evaluator.drop_rows = static_cast<int64_t>(co_await setting(metadata, "drop_rows"));
        co_return evaluator;
    }

    Future<Array> evaluate(const Array& batch, Reporter&) {
        const auto* numbers = co_await argument(batch);
        ArrayBuilder results(NANOARROW_TYPE_INT64);
        for (int64_t row = drop_rows; row < batch.length(); row++) {
            results.values().append(value(numbers, row).transform([](int64_t number) { return 2 * number; }));
        }
        co_return co_await results.finish();
    }

    int64_t drop_rows = 0;
};

/// The length of `http://mock/pages/<argument>`.
struct PageLength : ScalarFunction {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::scalar(NANOARROW_TYPE_INT64);
    }

    static Future<PageLength> prepare_evaluator(const Metadata&, const Buffer&, const HostContext&) {
        co_return PageLength();
    }

    Future<Array> evaluate(const Array& batch, Reporter& cx) {
        const auto* pages = co_await argument(batch);
        ArrayBuilder lengths(NANOARROW_TYPE_INT64);
        for (int64_t row = 0; row < batch.length(); row++) {
            auto page = co_await fetch_page(cx, static_cast<uint64_t>(ArrowArrayViewGetIntUnsafe(pages, row)));
            lengths.values().append(page.size());
        }
        co_return co_await lengths.finish();
    }
};

/// The number of the batch among those of its evaluator, for every row: an evaluator counts from the setting `first`.
/// The function is serial, so one evaluator counts every batch.
struct BatchNumber : ScalarFunction {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await Description::scalar(NANOARROW_TYPE_INT64);
        description.inputs = {InputDescriptor::pipelined().serial()};
        co_return description;
    }

    static Future<BatchNumber> prepare_evaluator(const Metadata& metadata, const Buffer&, const HostContext&) {
        BatchNumber evaluator;
        evaluator.next = static_cast<int64_t>(co_await setting(metadata, "first"));
        co_return evaluator;
    }

    Future<Array> evaluate(const Array& batch, Reporter&) {
        ArrayBuilder numbers(NANOARROW_TYPE_INT64);
        for (int64_t row = 0; row < batch.length(); row++) numbers.values().append(next);
        next++;
        co_return co_await numbers.finish();
    }

    int64_t next = 0;
};

/// Metric of number_json: the rows, reported at the end of an evaluator.
constexpr uint32_t ROWS = 1;

/// The argument as JSON, `{"<key>": <argument>}`. The type of the result needs field metadata. Planning chooses the key
/// and leaves it to the execution as plan data, from which the evaluators get it.
struct NumberJson : ScalarFunction {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await Description::from_fields(
            {{.name = "result", .type = NANOARROW_TYPE_STRING, .metadata = {{"dbdcx:type", "JSON"}}}});
        description.metrics = {{ROWS, "rows", "rows", functions::MetricKind::Counter}};
        description.plan_data = "number";
        co_return description;
    }

    static Future<Buffer> prepare_call(const Metadata& metadata, const HostContext&) {
        auto key = metadata.plan_data();
        if (!key) co_return fail("the plan data is missing");
        co_return *key;
    }

    static Future<NumberJson> prepare_evaluator(const Metadata&, const Buffer& prepared, const HostContext&) {
        NumberJson evaluator;
        evaluator.key = prepared.text();
        co_return evaluator;
    }

    Future<Array> evaluate(const Array& batch, Reporter& cx) {
        const auto* numbers = co_await argument(batch);
        rows += static_cast<uint64_t>(batch.length());
        cx.progress(static_cast<uint64_t>(batch.length()));
        ArrayBuilder results(NANOARROW_TYPE_STRING);
        for (int64_t row = 0; row < batch.length(); row++) {
            results.values().append(value(numbers, row).transform([&](int64_t number) {
                return "{\"" + key + "\": " + std::to_string(number) + "}";
            }));
        }
        co_return co_await results.finish();
    }

    Future<void> finish_evaluator(Reporter& cx) {
        cx.add_metric(ROWS, rows);
        co_return;
    }

    std::string key;
    /// The rows of this evaluator
    uint64_t rows = 0;
};

Future<Buffer> emit_integers(const Buffer&, Worker& worker) {
    while (auto range = co_await worker.next_morsel()) {
        auto [first, end] = co_await from_bytes<2>(*range);
        ArrayBuilder batch(co_await make_schema({{"value", NANOARROW_TYPE_INT64, false}}));
        for (uint64_t number = first; number < end; number++) batch.column(0).append(number);
        worker.progress(end - first);
        co_await worker.emit_rows(co_await batch.finish());
    }
    co_return Buffer();
}

/// The integers from 0 in batches of 4, each a morsel. Setting: `count`.
struct Integers {
    static constexpr uint64_t BATCH = 4;

    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await Description::from_fields({{"value", NANOARROW_TYPE_INT64, false}});
        description.progress = Unit::Rows;
        co_return description;
    }

    static TaskGenerator run(const Metadata& metadata, Scheduler& scheduler) {
        auto count = co_await setting(metadata, "count");
        scheduler.estimate(count);
        std::vector<Buffer> ranges;
        for (uint64_t first = 0; first < count; first += BATCH) {
            ranges.push_back(to_bytes(first, std::min(count, first + BATCH)));
        }
        co_yield Task(emit_integers).produces_output().consumes_morsels(std::move(ranges));
    }
};

}  // namespace

DBDCX_SCALAR("double", Double)
DBDCX_SCALAR("page_length", PageLength)
DBDCX_SCALAR("batch_number", BatchNumber)
DBDCX_SCALAR("number_json", NumberJson)
DBDCX_TABLE("integers", Integers)
