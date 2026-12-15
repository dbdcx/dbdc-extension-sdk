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

Result<std::string> HostContext::read_secret(uint32_t binding, std::string_view field, std::string_view url) const {
    auto field_name = detail::lower_text(field);
    auto for_url = detail::lower_text(url);
    for (std::vector<uint8_t> value(4096);;) {
        auto into = detail::lower(value);
        dbdcx_runtime_secrets_value_t state;
        dbdcx_runtime_secrets_read(binding, &field_name, &for_url, &into, &state);
        if (state.tag == DBDCX_RUNTIME_SECRETS_VALUE_READ) {
            return std::string(reinterpret_cast<const char*>(value.data()), state.val.read);
        }
        if (state.tag != DBDCX_RUNTIME_SECRETS_VALUE_TOO_SMALL || state.val.too_small <= value.size()) {
            return fail("the field " + std::string(field) + " of the secret for " + std::string(url) +
                        " cannot be read");
        }
        value.resize(state.val.too_small);
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Reports

uint64_t& Reporter::metric(uint32_t id) {
    for (auto& metric : next_.metrics) {
        if (metric.id == id) return metric.value;
    }
    return next_.metrics.emplace_back(id, 0).value;
}

void Reporter::start_report() {
    if (sent_ || next_.empty()) return;
    sent_ = std::exchange(next_, {});
    static_assert(sizeof(Metric) == sizeof(dbdcx_functions_types_metric_t) &&
                  offsetof(Metric, value) == offsetof(dbdcx_functions_types_metric_t, value));
    auto* metrics = reinterpret_cast<dbdcx_functions_types_metric_t*>(sent_->metrics.data());
    dbdcx_functions_types_report_t report{
        .progress = sent_->progress,
        .estimated_total = {sent_->estimated_total.has_value(), sent_->estimated_total.value_or(0)},
        .metrics = {metrics, sent_->metrics.size()},
        .status = {sent_->status.has_value(),
                   detail::lower_text(sent_->status ? std::string_view(*sent_->status) : "")},
    };
    if (dbdcx_functions_execution_report_metrics(&report) == DBDCX_FUNCTIONS_EXECUTION_CALL_STATE_DONE) sent_.reset();
}

void Reporter::resume_report() {
    if (sent_ && dbdcx_functions_execution_report_metrics_resume() == DBDCX_FUNCTIONS_EXECUTION_CALL_STATE_DONE) {
        sent_.reset();
    }
}

Future<void> Reporter::settle_report() {
    while (sent_) {
        co_await Suspension({{Wait::Metrics}});
        resume_report();
    }
}

Future<void> Reporter::report() {
    co_await settle_report();
    start_report();
    co_await settle_report();
}

Future<void> Reporter::wait(Wait::Reason reason) {
    std::vector<Wait> waits{{reason}};
    if (sent_) waits.push_back({Wait::Metrics});
    co_await Suspension(std::move(waits));
    resume_report();
}

// ---------------------------------------------------------------------------------------------------------------------
// Workers

Future<std::optional<Buffer>> Worker::take_morsel() {
    start_report();
    for (;;) {
        dbdcx_runtime_tasks_morsel_state_t state;
        dbdcx_runtime_tasks_take_morsel(&state);
        if (state.tag == DBDCX_RUNTIME_TASKS_MORSEL_STATE_END) co_return std::nullopt;
        if (state.tag == DBDCX_RUNTIME_TASKS_MORSEL_STATE_READY) {
            co_return co_await detail::take_allocation(state.val.ready);
        }
        co_await wait(Wait::Morsel);
    }
}

Future<std::optional<Array>> Worker::produce_input_batch() {
    start_report();
    dbdcx_functions_execution_batch_state_t state;
    if (std::exchange(asked_, true))
        dbdcx_functions_execution_produce_batch_resume(&state);
    else
        dbdcx_functions_execution_produce_batch(&state);
    while (state.tag == DBDCX_FUNCTIONS_EXECUTION_BATCH_STATE_PENDING) {
        co_await wait(Wait::Input);
        dbdcx_functions_execution_produce_batch_resume(&state);
    }
    asked_ = false;
    if (state.tag == DBDCX_FUNCTIONS_EXECUTION_BATCH_STATE_END) co_return std::nullopt;
    co_return co_await Array::from_stream(co_await detail::take_allocation(state.val.ready));
}

Future<void> Worker::consume_output(Buffer stream) {
    if (stream.empty()) co_await fail("output must not be empty");
    co_await settle_output();
    start_report();
    offered_ = std::move(stream);
    auto batch = detail::lower(offered_);
    if (dbdcx_functions_execution_consume_batch(&batch) == DBDCX_FUNCTIONS_EXECUTION_CALL_STATE_DONE) offered_ = {};
    co_await settle_output();
}

Future<void> Worker::consume_output_batch(Array batch) { co_await consume_output(co_await batch.to_stream()); }

Future<void> Worker::settle_output() {
    while (!offered_.empty()) {
        co_await wait(Wait::Output);
        if (dbdcx_functions_execution_consume_batch_resume() == DBDCX_FUNCTIONS_EXECUTION_CALL_STATE_DONE) {
            offered_ = {};
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Tasks

Future<void> Scheduler::schedule(Task& task) {
    co_await report();
    /// Takes the task back if `run` does not wait for it anymore.
    struct Scheduled {
        Scheduler& scheduler;
        ~Scheduled() { scheduler.task_ = nullptr; }
    };
    task_ = &task;
    finished_ = false;
    Scheduled scheduled{*this};
    // Without a reason: the call returns the task
    while (!finished_) co_await Suspension({});
}

// ---------------------------------------------------------------------------------------------------------------------
// Scalar functions

Buffer detail::join_state(const Buffer& prepared, const Metadata& metadata) {
    auto begin = static_cast<uint32_t>(prepared.size());
    std::vector<uint8_t> state(prepared.size() + metadata.bytes().size() + sizeof(begin));
    // The metadata need not be aligned here, see split_state
    auto* end = std::copy_n(prepared.data(), prepared.size(), state.data());
    end = std::copy_n(metadata.bytes().data(), metadata.bytes().size(), end);
    std::memcpy(end, &begin, sizeof(begin));
    return state;
}

Result<std::pair<Buffer, Metadata>> detail::split_state(const Buffer& state) {
    uint32_t begin = 0;
    if (state.size() < sizeof(begin)) return fail("the state of an evaluator is invalid");
    size_t end = state.size() - sizeof(begin);
    std::memcpy(&begin, state.data() + end, sizeof(begin));
    if (begin > end) return fail("the state of an evaluator is invalid");
    std::vector<uint8_t> bytes(state.data() + begin, state.data() + end);
    return Metadata::parse(std::move(bytes)).transform([&](Metadata metadata) {
        return std::pair(state.slice(0, begin), std::move(metadata));
    });
}

Result<Array> detail::one_column(const Array& results, int64_t rows) {
    if (results.length() != rows) {
        return fail("the function returned " + std::to_string(results.length()) + " results for " +
                    std::to_string(rows) + " rows");
    }
    return results.as_column(RESULT);
}

const detail::Registration*& detail::Registration::first() {
    static const Registration* first = nullptr;
    return first;
}

}  // namespace dbdcx
