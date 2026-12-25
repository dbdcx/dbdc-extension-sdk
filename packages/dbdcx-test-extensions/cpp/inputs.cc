// Table functions with table inputs. Every input has one BigInt column; the outputs are text.

#include <algorithm>
#include <set>

#include "common.h"

using namespace dbdcx;

namespace {

/// The values of an input batch, which are never NULL.
Result<std::span<const int64_t>> values(const Array& batch) {
    if (batch.columns() == 0 || batch.column(0)->storage_type != NANOARROW_TYPE_INT64) {
        return fail("the input has no BigInt column");
    }
    const auto* column = batch.column(0);
    return std::span(column->buffer_views[1].data.as_int64 + column->offset, static_cast<size_t>(column->length));
}

/// The totals of one reader. The sum can be negative: it wraps around like that of signed numbers.
Future<Buffer> sum_input(const Buffer& emit_early, Worker& worker) {
    if ((co_await from_bytes<1>(emit_early))[0] == 1) co_await emit_text(worker, "too early");
    uint64_t sum = 0, rows = 0, batches = 0;
    while (auto batch = co_await worker.next_input()) {
        for (auto value : co_await values(*batch)) sum += static_cast<uint64_t>(value);
        rows += static_cast<uint64_t>(batch->length());
        batches++;
        worker.progress(static_cast<uint64_t>(batch->length()));
    }
    co_return to_bytes(sum, rows, batches);
}

/// Adds up its breaking input, with as many readers as the host wants, and emits `sum <s>, <n> rows, <n> batches`.
/// Arguments: `serial`, 1 for one reader; `emit_early`, 1 to emit before the end of the input, which is a mistake.
struct SumRows {
    static Future<Description> describe_call(const Metadata& metadata, const HostContext&) {
        auto description = co_await text_column();
        auto input = InputDescriptor::breaking();
        input.is_serial = co_await number(metadata, 0) == 1;
        description.inputs = {input};
        co_return description;
    }

    static WorkGenerator run(const Metadata& metadata, RunContext&) {
        auto emit_early = co_await number(metadata, 1);
        TableWork parts = TableWork(sum_input).consumes_input(0).constant_state(to_bytes(emit_early));
        if (emit_early == 1) parts.produces_output();
        auto results = co_yield std::move(parts);
        uint64_t sum = 0, rows = 0, batches = 0;
        for (const auto& result : results) {
            auto part = co_await from_bytes<3>(result);
            sum += part[0];
            rows += part[1];
            batches += part[2];
        }
        co_yield TableWork(emit_state)
            .produces_output()
            .constant_state("sum " + std::to_string(static_cast<int64_t>(sum)) + ", " + std::to_string(rows) +
                            " rows, " + std::to_string(batches) + " batches");
    }
};

/// The values of an input.
Future<Buffer> collect(const Buffer&, Worker& worker) {
    std::vector<int64_t> collected;
    while (auto batch = co_await worker.next_input()) {
        auto column = co_await values(*batch);
        collected.insert(collected.end(), column.begin(), column.end());
    }
    co_return collected;
}

/// Searches the set in place: it is a sorted array.
Future<Buffer> probe(const Buffer& state, Worker& worker) {
    auto set = state.values<int64_t>();
    while (auto batch = co_await worker.next_input()) {
        for (auto value : co_await values(*batch)) {
            if (std::ranges::binary_search(set, value)) co_await emit_text(worker, std::to_string(value));
        }
    }
    co_return Buffer();
}

/// A build and a probe side: collects the breaking input 1, and emits every value of the pipelined input 0 that is
/// among its values. Argument: `probe_first`, 1 to read input 0 before the end of input 1, which is a mistake.
struct EnrichRows {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await text_column();
        description.inputs = {InputDescriptor::pipelined(), InputDescriptor::breaking()};
        co_return description;
    }

    static WorkGenerator run(const Metadata& metadata, RunContext&) {
        if (co_await number(metadata, 0) == 1) co_yield TableWork(probe).produces_output().consumes_input(0);
        auto build = co_yield TableWork(collect).consumes_input(1);
        std::set<int64_t> set;
        for (const auto& part : build) set.insert_range(part.values<int64_t>());
        co_yield TableWork(probe).produces_output().consumes_input(0).constant_state(
            std::vector(set.begin(), set.end()));
    }
};

Future<Buffer> fetch_rows(const Buffer&, Worker& worker) {
    while (auto batch = co_await worker.next_input()) {
        for (auto value : co_await values(*batch)) {
            if (value < 0) co_return fail("there is no page " + std::to_string(value));
            auto page = co_await fetch_page(worker, static_cast<uint64_t>(value));
            co_await emit_text(worker, std::to_string(value) + ": " + page);
        }
        worker.progress(static_cast<uint64_t>(batch->length()));
    }
    co_return Buffer();
}

/// Pipelined: fetches `http://mock/pages/<value>` for every value and emits `<value>: <body>`.
struct FetchRows {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await text_column();
        description.inputs = {InputDescriptor::pipelined()};
        co_return description;
    }

    static WorkGenerator run(const Metadata&, RunContext&) {
        co_yield TableWork(fetch_rows).produces_output().consumes_input(0);
    }
};

/// Only for planning: describes a serial breaking input, a serial pipelined input and a parallel pipelined input.
struct DescribeInputs {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await text_column();
        description.inputs = {InputDescriptor::breaking().serial(), InputDescriptor::pipelined().serial(),
                              InputDescriptor::pipelined()};
        co_return description;
    }

    static WorkGenerator run(const Metadata&, RunContext&) { co_return; }
};

}  // namespace

DBDCX_TABLE("sum_rows", SumRows)
DBDCX_TABLE("enrich_rows", EnrichRows)
DBDCX_TABLE("fetch_rows", FetchRows)
DBDCX_TABLE("describe_inputs", DescribeInputs)
