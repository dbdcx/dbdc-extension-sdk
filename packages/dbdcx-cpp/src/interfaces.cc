// The interfaces that every extension exports: `scalar-function`, `table-function` and `task-execution`. Destroying a
// resource cancels its call.

#include <cstdlib>
#include <cstring>
#include <optional>
#include <type_traits>
#include <utility>
#include <variant>

#include "bindings.h"
#include "dbdcx/functions.h"
#include "lower.h"
#include "memory.h"

namespace dbdcx {
namespace {

using Waits = decltype(dbdcx_functions_types_described_t::val.waiting);
using HostBuffer = dbdcx_runtime_types_buffer_t;

/// What a result owns is freed by `cabi_post_…` with `free`.
template <typename T> T* allocate(size_t count) {
    auto* values = static_cast<T*>(std::malloc(count * sizeof(T)));
    if (!values && count > 0) std::abort();
    return values;
}

Waits lower_waits(const detail::Waiting& waits) {
    Waits lowered{allocate<dbdcx_runtime_types_wait_t>(waits.size()), waits.size()};
    for (size_t i = 0; i < waits.size(); i++) {
        lowered.ptr[i] = {.tag = waits[i].reason, .val = {.http = waits[i].id}};
    }
    return lowered;
}

bindings_string_t lower_error(const Error& error) {
    bindings_string_t lowered{allocate<uint8_t>(error.message.size()), error.message.size()};
    std::memcpy(lowered.ptr, error.message.data(), error.message.size());
    return lowered;
}

/// The metadata of a call and the function that it names.
Result<std::pair<Metadata, const detail::Registration*>> find_function(HostBuffer buffer, bool is_scalar) {
    auto bytes = detail::find_allocation(buffer);
    if (!bytes) return std::unexpected(std::move(bytes.error()));
    auto metadata = Metadata::parse(std::move(*bytes));
    if (!metadata) return std::unexpected(std::move(metadata.error()));
    for (const auto* function = detail::Registration::first(); function; function = function->next) {
        if (function->is_scalar == is_scalar && function->name == metadata->name()) {
            return std::pair(std::move(*metadata), function);
        }
    }
    return fail(std::string("no ") + (is_scalar ? "scalar" : "table") + " function named \"" +
                std::string(metadata->name()) + "\"");
}

}  // namespace

/// Puts the task of a scheduler into the result of the call, and takes the results of its workers.
struct TaskLowering {
    /// Whether `run` yielded a task in the call that ends now.
    static bool take_task(Scheduler& scheduler, dbdcx_functions_types_task_t& lowered) {
        if (!scheduler.task_ || scheduler.running_) return false;
        scheduler.running_ = true;
        const Task& task = *scheduler.task_;
        lowered.body = detail::address(reinterpret_cast<const void*>(task.body_));
        lowered.state = detail::lower(task.state_);
        lowered.produces_output = task.output_;
        lowered.max_workers = task.max_workers_;
        switch (task.work_) {
            case Task::Work::Once:
                lowered.work.tag = DBDCX_FUNCTIONS_TYPES_WORK_ONCE;
                break;
            case Task::Work::Morsels:
                lowered.work.tag = DBDCX_FUNCTIONS_TYPES_WORK_MORSELS;
                lowered.work.val.morsels = {
                    .body = detail::address(reinterpret_cast<const void*>(task.generator_)),
                    .state = detail::lower(task.generator_state_),
                };
                break;
            case Task::Work::Input:
                lowered.work.tag = DBDCX_FUNCTIONS_TYPES_WORK_INPUT;
                lowered.work.val.input = task.input_;
                break;
        }
        return true;
    }

    /// The host resumes the call when the task is finished.
    static Result<void> finish_task(Scheduler& scheduler) {
        if (!std::exchange(scheduler.running_, false)) return {};
        std::vector<Buffer> results;
        for (HostBuffer buffer; dbdcx_runtime_tasks_take_result(&buffer);) {
            auto result = detail::take_allocation(buffer);
            if (!result) return std::unexpected(std::move(result.error()));
            results.push_back(std::move(*result));
        }
        scheduler.task_->results_ = std::move(results);
        scheduler.finished_ = true;
        return {};
    }
};

namespace {

template <bool IS_SCALAR> class Planner {
   public:
    explicit Planner(HostBuffer metadata) : metadata_(metadata) {}

    void start(dbdcx_functions_types_described_t* result) { describe(call_.start(describe_call(metadata_)), result); }
    void resume(dbdcx_functions_types_described_t* result) { describe(call_.resume(), result); }

   private:
    static Future<Buffer> describe_call(HostBuffer buffer) {
        auto [metadata, function] = co_await find_function(buffer, IS_SCALAR);
        HostContext cx;
        co_return detail::encode(co_await function->describe_call(metadata, cx));
    }

    void describe(detail::Progress<Buffer> progress, dbdcx_functions_types_described_t* result) {
        if (auto* done = std::get_if<detail::Done<Buffer>>(&progress)) {
            description_ = std::move(done->value);
            result->tag = DBDCX_FUNCTIONS_TYPES_DESCRIBED_DONE;
            result->val.done = detail::lower(description_);
        } else if (auto* waiting = std::get_if<detail::Waiting>(&progress)) {
            result->tag = DBDCX_FUNCTIONS_TYPES_DESCRIBED_WAITING;
            result->val.waiting = lower_waits(*waiting);
        } else {
            result->tag = DBDCX_FUNCTIONS_TYPES_DESCRIBED_FAILED;
            result->val.failed = lower_error(std::get<Error>(progress));
        }
    }

    HostBuffer metadata_;
    detail::Call<Buffer> call_;
    /// Until the planner is dropped
    Buffer description_;
};

template <bool IS_SCALAR> class Executor {
   public:
    explicit Executor(HostBuffer metadata) : metadata_(metadata) {}

    void start(dbdcx_functions_types_run_result_t* result) { ran(call_.start(run(metadata_, scheduler_)), result); }
    /// `run` goes on, after it waited or because its task is finished.
    void resume(dbdcx_functions_types_run_result_t* result) {
        auto finished = TaskLowering::finish_task(scheduler_);
        ran(finished ? call_.resume() : std::move(finished.error()), result);
    }

   private:
    static Future<void> run(HostBuffer buffer, Scheduler& scheduler) {
        auto [metadata, function] = co_await find_function(buffer, IS_SCALAR);
        co_await function->run(metadata, scheduler);
        co_await scheduler.report();
    }

    void ran(detail::Progress<void> progress, dbdcx_functions_types_run_result_t* result) {
        if (std::holds_alternative<detail::Done<void>>(progress)) {
            result->tag = DBDCX_FUNCTIONS_TYPES_RUN_RESULT_DONE;
        } else if (auto* waiting = std::get_if<detail::Waiting>(&progress)) {
            // Also if `run` waits for something else at the same time: it looks for that when the task is finished
            if (TaskLowering::take_task(scheduler_, result->val.task)) {
                result->tag = DBDCX_FUNCTIONS_TYPES_RUN_RESULT_TASK;
            } else {
                result->tag = DBDCX_FUNCTIONS_TYPES_RUN_RESULT_WAITING;
                result->val.waiting = lower_waits(*waiting);
            }
        } else {
            result->tag = DBDCX_FUNCTIONS_TYPES_RUN_RESULT_FAILED;
            result->val.failed = lower_error(std::get<Error>(progress));
        }
    }

    HostBuffer metadata_;
    Scheduler scheduler_;
    detail::Call<void> call_;
};

}  // namespace
}  // namespace dbdcx

namespace dbdcx {
namespace {

using WorkerResult = exports_dbdcx_runtime_task_execution_worker_result_t;
using GeneratorResult = exports_dbdcx_runtime_task_execution_morsel_generator_result_t;

/// A worker or a morsel generator, as the host sees it.
template <typename T, typename Handle> struct Running {
    using Body = Future<T> (*)(const Buffer& state, Handle& handle);

    uint32_t body;
    HostBuffer state;
    detail::Exchange exchange;
    detail::Call<T> call;

    Running(uint32_t body, HostBuffer state) : body(body), state(state) {}

    /// What the host passes on is what `TaskLowering` gave it, and every instance has the same functions.
    static Future<T> run(uint32_t address, HostBuffer buffer, detail::Exchange& exchange) {
        auto body = reinterpret_cast<Body>(static_cast<uintptr_t>(address));
        Buffer state = buffer.length ? co_await detail::find_allocation(buffer) : Buffer();
        Handle handle(exchange);
        if constexpr (std::is_void_v<T>) {
            co_await body(state, handle);
            co_await handle.report();
        } else {
            T result = co_await body(state, handle);
            co_await handle.report();
            co_await exchange.taken_by_host();
            co_return result;
        }
    }

    detail::Progress<T> start() { return call.start(run(body, state, exchange)); }
    detail::Progress<T> resume() {
        exchange.called();
        return call.resume();
    }
};

}  // namespace
}  // namespace dbdcx

struct exports_dbdcx_runtime_task_execution_worker_t : dbdcx::Running<dbdcx::Buffer, dbdcx::Worker> {
    using Running::Running;
    /// Until the host dropped the worker
    dbdcx::Buffer result;

    void finish(dbdcx::detail::Progress<dbdcx::Buffer> progress, dbdcx::WorkerResult* lowered) {
        if (auto* done = std::get_if<dbdcx::detail::Done<dbdcx::Buffer>>(&progress)) {
            result = std::move(done->value);
            lowered->tag = EXPORTS_DBDCX_RUNTIME_TASK_EXECUTION_WORKER_RESULT_DONE;
            lowered->val.done = {!result.empty(), dbdcx::detail::lower(result)};
        } else if (auto* waiting = std::get_if<dbdcx::detail::Waiting>(&progress)) {
            bool blocked = false;
            const auto* batch = exchange.hand_over(blocked);
            auto waits = dbdcx::lower_waits(blocked ? dbdcx::detail::Waiting() : *waiting);
            if (batch) {
                lowered->tag = EXPORTS_DBDCX_RUNTIME_TASK_EXECUTION_WORKER_RESULT_OUTPUT;
                lowered->val.output = {dbdcx::detail::lower(*batch), {waits.ptr, waits.len}};
            } else {
                lowered->tag = EXPORTS_DBDCX_RUNTIME_TASK_EXECUTION_WORKER_RESULT_WAITING;
                lowered->val.waiting = {waits.ptr, waits.len};
            }
        } else {
            lowered->tag = EXPORTS_DBDCX_RUNTIME_TASK_EXECUTION_WORKER_RESULT_FAILED;
            lowered->val.failed = dbdcx::lower_error(std::get<dbdcx::Error>(progress));
        }
    }
};

struct exports_dbdcx_runtime_task_execution_morsel_generator_t : dbdcx::Running<void, dbdcx::MorselGenerator> {
    using Running::Running;

    void finish(dbdcx::detail::Progress<void> progress, dbdcx::GeneratorResult* lowered) {
        if (std::holds_alternative<dbdcx::detail::Done<void>>(progress)) {
            lowered->tag = EXPORTS_DBDCX_RUNTIME_TASK_EXECUTION_MORSEL_GENERATOR_RESULT_DONE;
        } else if (auto* waiting = std::get_if<dbdcx::detail::Waiting>(&progress)) {
            bool blocked = false;
            if (const auto* morsel = exchange.hand_over(blocked)) {
                lowered->tag = EXPORTS_DBDCX_RUNTIME_TASK_EXECUTION_MORSEL_GENERATOR_RESULT_MORSEL;
                lowered->val.morsel = dbdcx::detail::lower(*morsel);
            } else {
                auto waits = dbdcx::lower_waits(*waiting);
                lowered->tag = EXPORTS_DBDCX_RUNTIME_TASK_EXECUTION_MORSEL_GENERATOR_RESULT_WAITING;
                lowered->val.waiting = {waits.ptr, waits.len};
            }
        } else {
            lowered->tag = EXPORTS_DBDCX_RUNTIME_TASK_EXECUTION_MORSEL_GENERATOR_RESULT_FAILED;
            lowered->val.failed = dbdcx::lower_error(std::get<dbdcx::Error>(progress));
        }
    }
};

extern "C" {

exports_dbdcx_runtime_task_execution_own_worker_t exports_dbdcx_runtime_task_execution_constructor_worker(
    uint32_t body, exports_dbdcx_runtime_task_execution_buffer_t* state) {
    return exports_dbdcx_runtime_task_execution_worker_new(
        new exports_dbdcx_runtime_task_execution_worker_t(body, *state));
}
void exports_dbdcx_runtime_task_execution_method_worker_run(exports_dbdcx_runtime_task_execution_borrow_worker_t self,
                                                            dbdcx::WorkerResult* result) {
    self->finish(self->start(), result);
}
void exports_dbdcx_runtime_task_execution_method_worker_run_resume(
    exports_dbdcx_runtime_task_execution_borrow_worker_t self, dbdcx::WorkerResult* result) {
    self->finish(self->resume(), result);
}
void exports_dbdcx_runtime_task_execution_method_worker_consume(
    exports_dbdcx_runtime_task_execution_borrow_worker_t self, exports_dbdcx_runtime_task_execution_buffer_t* morsel,
    dbdcx::WorkerResult* result) {
    std::optional<dbdcx::Buffer> given;
    if (morsel) {
        auto taken = dbdcx::detail::take_allocation(*morsel);
        if (!taken) return self->finish(std::move(taken.error()), result);
        given = std::move(*taken);
    }
    auto delivered = self->exchange.deliver(std::move(given));
    if (!delivered) return self->finish(std::move(delivered.error()), result);
    self->finish(self->resume(), result);
}
void exports_dbdcx_runtime_task_execution_worker_destructor(exports_dbdcx_runtime_task_execution_worker_t* self) {
    delete self;
}

exports_dbdcx_runtime_task_execution_own_morsel_generator_t
exports_dbdcx_runtime_task_execution_constructor_morsel_generator(
    uint32_t body, exports_dbdcx_runtime_task_execution_buffer_t* state) {
    return exports_dbdcx_runtime_task_execution_morsel_generator_new(
        new exports_dbdcx_runtime_task_execution_morsel_generator_t(body, *state));
}
void exports_dbdcx_runtime_task_execution_method_morsel_generator_run(
    exports_dbdcx_runtime_task_execution_borrow_morsel_generator_t self, dbdcx::GeneratorResult* result) {
    self->finish(self->start(), result);
}
void exports_dbdcx_runtime_task_execution_method_morsel_generator_run_resume(
    exports_dbdcx_runtime_task_execution_borrow_morsel_generator_t self, dbdcx::GeneratorResult* result) {
    self->finish(self->resume(), result);
}
void exports_dbdcx_runtime_task_execution_morsel_generator_destructor(
    exports_dbdcx_runtime_task_execution_morsel_generator_t* self) {
    delete self;
}

}  // extern "C"

/// Both kinds of functions have the same interface.
#define DBDCX_EXPORT_KIND(KIND, IS_SCALAR)                                                                             \
    struct exports_dbdcx_functions_##KIND##_planner_t : dbdcx::Planner<IS_SCALAR> {                                    \
        using Planner::Planner;                                                                                        \
    };                                                                                                                 \
    struct exports_dbdcx_functions_##KIND##_executor_t : dbdcx::Executor<IS_SCALAR> {                                  \
        using Executor::Executor;                                                                                      \
    };                                                                                                                 \
    extern "C" {                                                                                                       \
    exports_dbdcx_functions_##KIND##_own_planner_t exports_dbdcx_functions_##KIND##_constructor_planner(               \
        exports_dbdcx_functions_##KIND##_buffer_t* metadata) {                                                         \
        return exports_dbdcx_functions_##KIND##_planner_new(                                                           \
            new exports_dbdcx_functions_##KIND##_planner_t(*metadata));                                                \
    }                                                                                                                  \
    void exports_dbdcx_functions_##KIND##_method_planner_describe(                                                     \
        exports_dbdcx_functions_##KIND##_borrow_planner_t self, dbdcx_functions_types_described_t* result) {           \
        self->start(result);                                                                                           \
    }                                                                                                                  \
    void exports_dbdcx_functions_##KIND##_method_planner_describe_resume(                                              \
        exports_dbdcx_functions_##KIND##_borrow_planner_t self, dbdcx_functions_types_described_t* result) {           \
        self->resume(result);                                                                                          \
    }                                                                                                                  \
    void exports_dbdcx_functions_##KIND##_planner_destructor(exports_dbdcx_functions_##KIND##_planner_t* self) {       \
        delete self;                                                                                                   \
    }                                                                                                                  \
    exports_dbdcx_functions_##KIND##_own_executor_t exports_dbdcx_functions_##KIND##_constructor_executor(             \
        exports_dbdcx_functions_##KIND##_buffer_t* metadata) {                                                         \
        return exports_dbdcx_functions_##KIND##_executor_new(                                                          \
            new exports_dbdcx_functions_##KIND##_executor_t(*metadata));                                               \
    }                                                                                                                  \
    void exports_dbdcx_functions_##KIND##_method_executor_run(exports_dbdcx_functions_##KIND##_borrow_executor_t self, \
                                                              dbdcx_functions_types_run_result_t* result) {            \
        self->start(result);                                                                                           \
    }                                                                                                                  \
    void exports_dbdcx_functions_##KIND##_method_executor_run_resume(                                                  \
        exports_dbdcx_functions_##KIND##_borrow_executor_t self, dbdcx_functions_types_run_result_t* result) {         \
        self->resume(result);                                                                                          \
    }                                                                                                                  \
    void exports_dbdcx_functions_##KIND##_executor_destructor(exports_dbdcx_functions_##KIND##_executor_t* self) {     \
        delete self;                                                                                                   \
    }                                                                                                                  \
    }

DBDCX_EXPORT_KIND(scalar_function, true)
DBDCX_EXPORT_KIND(table_function, false)
