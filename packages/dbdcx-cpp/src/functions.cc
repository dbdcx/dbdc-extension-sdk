#include "dbdcx/functions.h"

#include <algorithm>
#include <cstddef>

#include "bindings.h"
#include "lower.h"
#include "memory.h"

namespace dbdcx {

using detail::Suspension;
using detail::Wait;

bool HostContext::should_yield() const { return dbdcx_runtime_scheduler_should_yield(); }

Future<void> HostContext::yield_now() const { co_await Suspension({{Wait::Turn}}); }

// ---------------------------------------------------------------------------------------------------------------------
// Reports

uint64_t& Reporter::metric(uint32_t id) {
    for (auto& metric : next_.metrics) {
        if (metric.id == id) return metric.value;
    }
    return next_.metrics.emplace_back(id, 0).value;
}

void Reporter::report() {
    if (next_.empty()) return;
    Report sent = std::exchange(next_, {});
    static_assert(sizeof(Metric) == sizeof(dbdcx_functions_types_metric_t) &&
                  offsetof(Metric, value) == offsetof(dbdcx_functions_types_metric_t, value));
    auto* metrics = reinterpret_cast<dbdcx_functions_types_metric_t*>(sent.metrics.data());
    dbdcx_functions_types_report_t report{
        .progress = sent.progress,
        .estimated_total = {sent.estimated_total.has_value(), sent.estimated_total.value_or(0)},
        .metrics = {metrics, sent.metrics.size()},
        .status = {sent.status.has_value(), detail::lower_text(sent.status ? std::string_view(*sent.status) : "")},
    };
    dbdcx_functions_execution_report_metrics(&report);
}

// ---------------------------------------------------------------------------------------------------------------------
// Workers

Future<void> detail::Exchange::offer(Buffer bytes) {
    co_await taken_by_host();
    offered_ = std::move(bytes);
}

Future<void> detail::Exchange::taken_by_host() {
    while (offered_) {
        // Without a reason: the call hands the bytes over
        co_await Suspension({});
    }
}

std::optional<Buffer> detail::Exchange::hand_over() { return std::exchange(offered_, std::nullopt); }

Future<std::optional<Buffer>> Worker::next_morsel() {
    report();
    for (;;) {
        dbdcx_runtime_work_morsel_state_t state;
        dbdcx_runtime_work_produce_morsel(&state);
        if (state.tag == DBDCX_RUNTIME_WORK_MORSEL_STATE_END) co_return std::nullopt;
        if (state.tag == DBDCX_RUNTIME_WORK_MORSEL_STATE_READY) co_return detail::take(state.val.ready);
        co_await Suspension({{Wait::Morsel}});
    }
}

Future<std::optional<Array>> Worker::next_input() {
    auto stream = co_await next_morsel();
    if (!stream) co_return std::nullopt;
    co_return co_await Array::from_stream(std::move(*stream));
}

Future<void> Worker::emit_stream(Buffer stream) {
    if (stream.empty()) co_await fail("output must not be empty");
    report();
    co_await exchange_.offer(std::move(stream));
}

Future<void> Worker::emit_rows(Array batch) { co_await emit_stream(co_await batch.to_stream()); }

// ---------------------------------------------------------------------------------------------------------------------
// Morsel generators

Future<void> MorselGenerator::yield_morsel(Buffer morsel) {
    report();
    co_await exchange_.offer(std::move(morsel));
    co_await exchange_.taken_by_host();
}

Buffer detail::list_of_morsels(const std::vector<Buffer>& morsels) {
    std::vector<uint8_t> list;
    for (const auto& morsel : morsels) {
        auto length = static_cast<uint32_t>(morsel.size());
        auto* bytes = reinterpret_cast<const uint8_t*>(&length);
        list.insert(list.end(), bytes, bytes + sizeof(length));
        list.insert(list.end(), morsel.data(), morsel.data() + morsel.size());
    }
    return list;
}

Future<void> detail::each_of_list(const Buffer& list, MorselGenerator& generator) {
    for (size_t at = 0; at < list.size();) {
        uint32_t length = 0;
        if (list.size() - at < sizeof(length)) co_await fail("the list of morsels is cut off");
        std::memcpy(&length, list.data() + at, sizeof(length));
        at += sizeof(length);
        if (list.size() - at < length) co_await fail("the list of morsels is cut off");
        co_await generator.yield_morsel(list.slice(at, length));
        at += length;
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Work

Future<std::vector<Buffer>> RunContext::yield_work(TableWork work) {
    if (work_) co_await fail("a table function can yield only one work submission at a time");
    report();
    /// Takes the work back if `run` does not wait for it anymore.
    struct Scheduled {
        RunContext& cx;
        ~Scheduled() { cx.work_ = nullptr; }
    };
    work_ = &work;
    results_.reset();
    Scheduled scheduled{*this};
    // Without a reason: the call returns the work
    while (!results_) co_await Suspension({});
    co_return std::move(*results_);
}

Future<std::vector<Buffer>> ScalarRunContext::yield_work(ScalarWork work) {
    if (std::exchange(submitted_, true)) co_await fail("a scalar function can evaluate its input only once");
    report();
    auto results =
        co_await cx_.yield_work(std::move(work.work_).constant_state(detail::join_state(work.work_.state_, result_)));
    finished_ = true;
    co_return results;
}

// ---------------------------------------------------------------------------------------------------------------------
// Scalar functions

Buffer detail::join_state(const Buffer& state, const Buffer& tail) {
    auto begin = static_cast<uint32_t>(state.size());
    std::vector<uint8_t> joined(state.size() + tail.size() + sizeof(begin));
    // The tail need not be aligned here, see split_state
    auto* end = std::copy_n(state.data(), state.size(), joined.data());
    end = std::copy_n(tail.data(), tail.size(), end);
    std::memcpy(end, &begin, sizeof(begin));
    return joined;
}

Result<std::pair<Buffer, Buffer>> detail::split_state(const Buffer& joined) {
    uint32_t begin = 0;
    if (joined.size() < sizeof(begin)) return fail("the state of a scalar worker is invalid");
    size_t end = joined.size() - sizeof(begin);
    std::memcpy(&begin, joined.data() + end, sizeof(begin));
    if (begin > end) return fail("the state of a scalar worker is invalid");
    // Copied, so that it is aligned like the state
    std::vector<uint8_t> tail(joined.data() + begin, joined.data() + end);
    return std::pair(joined.slice(0, begin), Buffer(std::move(tail)));
}

Result<Array> detail::one_column(const Array& results, int64_t rows, const ArrowSchema* result) {
    if (results.length() != rows) {
        return fail("the function returned " + std::to_string(results.length()) + " results for " +
                    std::to_string(rows) + " rows");
    }
    const bool typed = result->release && result->n_children == 1;
    return results.as_column(RESULT, typed ? result->children[0]->metadata : nullptr);
}

const detail::Registration*& detail::Registration::first() {
    static const Registration* first = nullptr;
    return first;
}

}  // namespace dbdcx
