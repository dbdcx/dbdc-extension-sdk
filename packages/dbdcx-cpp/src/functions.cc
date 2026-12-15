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

Future<void> detail::Exchange::offer(Buffer bytes) {
    co_await taken_by_host();
    offered_ = std::move(bytes);
}

Future<void> detail::Exchange::taken_by_host() {
    while (offered_) {
        blocked_ = true;
        // Without a reason: the call hands the bytes over
        co_await Suspension({});
    }
}

const Buffer* detail::Exchange::hand_over(bool& blocked) {
    if (!offered_ || handed_) return nullptr;
    handed_ = true;
    blocked = std::exchange(blocked_, false);
    return &*offered_;
}

void detail::Exchange::called() {
    if (std::exchange(handed_, false)) offered_.reset();
}

Result<void> detail::Exchange::deliver(std::optional<Buffer> morsel) {
    if (morsel_ || ended_) return fail("the host gave a morsel that the worker did not ask for");
    if (morsel) {
        morsel_ = std::move(morsel);
    } else {
        ended_ = true;
    }
    return {};
}

std::optional<std::optional<Buffer>> detail::Exchange::take_morsel() {
    if (morsel_) return std::optional<Buffer>(*std::exchange(morsel_, std::nullopt));
    if (ended_) return std::optional<Buffer>();
    return std::nullopt;
}

Future<std::optional<Buffer>> Worker::next_morsel() {
    start_report();
    for (;;) {
        if (auto morsel = exchange_.take_morsel()) co_return std::move(*morsel);
        co_await wait(Wait::Morsel);
    }
}

Future<std::optional<Array>> Worker::next_input() {
    auto stream = co_await next_morsel();
    if (!stream) co_return std::nullopt;
    co_return co_await Array::from_stream(std::move(*stream));
}

Future<void> Worker::emit_stream(Buffer stream) {
    if (stream.empty()) co_await fail("output must not be empty");
    start_report();
    co_await exchange_.offer(std::move(stream));
}

Future<void> Worker::emit_rows(Array batch) { co_await emit_stream(co_await batch.to_stream()); }

// ---------------------------------------------------------------------------------------------------------------------
// Morsel generators

Future<void> MorselGenerator::yield_morsel(Buffer morsel) {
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
