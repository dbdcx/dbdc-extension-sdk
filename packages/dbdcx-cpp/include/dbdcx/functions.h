#pragma once

#include <concepts>
#include <cstdint>
#include <cstring>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "dbdcx/arrow.h"
#include "dbdcx/buffer.h"
#include "dbdcx/error.h"
#include "dbdcx/external_sources.h"
#include "dbdcx/future.h"
#include "dbdcx/http.h"
#include "dbdcx/model.h"

/// The functions capability: scalar and table functions (functions contract).
///
/// A table function is a class with two static functions, registered with `DBDCX_TABLE`:
///
///     struct Echo {
///         static Future<Description> describe_call(const Metadata& metadata, const HostContext& cx);
///         static TaskGenerator run(const Metadata& metadata, Scheduler& scheduler) {
///             co_yield Task(echo).consumes_input(0).produces_output();
///         }
///     };
///     Future<Buffer> echo(const Buffer& state, Worker& worker) {
///         while (auto batch = co_await worker.next_input()) co_await worker.emit_rows(*batch);
///         co_return {};
///     }
///     DBDCX_TABLE("echo", Echo)
///
/// `run` yields one task after the other, and goes on when a task is finished. A task is work that any number of
/// workers share: the batches of an input, or morsels that a `MorselGenerator` produces. The host decides how many
/// workers there are, and can change that while they work. Only those of a task that produces output emit. They may be
/// on other instances, so the state that they get, the morsels and the results are bytes.
namespace dbdcx {

/// What every operation can ask of the host: HTTP, external sources and yielding. `describe_call` gets only this: it
/// neither emits nor reports.
class HostContext {
   public:
    /// Whether the host wants its thread back. Long computations check it now and then, and call `yield_now`. It asks
    /// the host: in a loop over rows, not for each of them.
    bool should_yield() const;
    /// Hands the instance back to the host; the operation continues when the host resumes it.
    Future<void> yield_now() const;

    /// Sends an HTTP request through the host.
    Future<http::Response> http(http::Request request) const { return http::send(std::move(request)); }
    /// Sends an HTTP request and returns when the body of the response begins. For large bodies: the heap of the
    /// runtime is small, and the bodies of everything in flight are in it.
    Future<http::ResponseStream> http_stream(http::Request request) const { return http::open(std::move(request)); }
    /// Takes over a response that `ResponseStream::hand_over` gave up, e.g. on the instance that sent the request: a
    /// morsel generator starts downloads, and workers read them.
    Future<http::ResponseStream> adopt_response(uint32_t id) const { return http::adopt(id); }

    /// Opens an external source to read ranges of it; an error if it does not exist or has no random access.
    Future<ExternalSourceReader> open_external_source(const ExternalSource& source) const {
        return detail::open_reader(source);
    }
    /// Opens an external source to read it from its beginning to its end, also if it has no random access.
    Future<ExternalSourceStream> stream_external_source(const ExternalSource& source) const {
        return detail::open_stream(source);
    }

    /// Reads a field of a secret, e.g. for a login whose request body holds it; the type of the secret and the secret
    /// must be readable. `binding` is from `Metadata::secret`, `url` is what the value is used for: it selects the
    /// secret unless the user named one. Prefer `http::Request::secret`, which keeps the value out of the extension.
    Result<std::string> read_secret(uint32_t binding, std::string_view field, std::string_view url) const;
};

/// What the execution reports. The host gets the reports with the next morsel, batch or task, or with `report`.
class Reporter : public HostContext {
   public:
    Reporter() = default;
    Reporter(const Reporter&) = delete;
    Reporter& operator=(const Reporter&) = delete;

    /// Adds work done, in the unit of the description.
    void progress(uint64_t delta) { next_.progress += delta; }
    /// Sets or revises the estimated total of the progress.
    void estimate(uint64_t total) { next_.estimated_total = total; }
    /// Adds to a counter declared in the description.
    void add_metric(uint32_t id, uint64_t delta) { metric(id) += delta; }
    /// Sets a gauge or maximum declared in the description.
    void set_metric(uint32_t id, uint64_t value) { metric(id) = value; }
    /// Says what the function does now, for the user.
    void status(std::string status) { next_.status = std::move(status); }

    /// Sends what was reported. For long computations: otherwise it goes with the next morsel, batch or task.
    Future<void> report();

   protected:
    /// Sends what was reported, unless the host did not take the last report yet.
    void start_report();
    /// Waits for this, and for the host to take the report.
    Future<void> wait(detail::Wait::Reason reason);

   private:
    /// Like the record of the interface, for which the host gets the list
    struct Metric {
        uint32_t id;
        uint64_t value;
    };
    struct Report {
        uint64_t progress = 0;
        std::optional<uint64_t> estimated_total;
        std::vector<Metric> metrics;
        std::optional<std::string> status;

        bool empty() const { return progress == 0 && !estimated_total && metrics.empty() && !status; }
    };
    uint64_t& metric(uint32_t id);
    void resume_report();
    Future<void> settle_report();

    Report next_;
    /// What the host did not take yet, which it may still read
    std::optional<Report> sent_;
};

namespace detail {

/// What a worker or a morsel generator and the host exchange besides calls: bytes that the call hands over when it
/// returns, and the morsel that the host gives with `consume`.
class Exchange {
   public:
    /// Hands bytes over when the call returns.
    Future<void> offer(Buffer bytes);
    /// Returns when the host has taken what was offered.
    Future<void> taken_by_host();

    /// What the call that returns now hands over, if anything, and whether it has to be resumed at once.
    const Buffer* hand_over(bool& blocked);
    /// The host calls again: it has taken what it got.
    void called();
    /// The morsel that the host gave, or its end.
    Result<void> deliver(std::optional<Buffer> morsel);
    /// The next morsel, or none at the end; nothing while the host did not give it yet.
    std::optional<std::optional<Buffer>> take_morsel();

   private:
    /// Output or a morsel, until the host has taken it
    std::optional<Buffer> offered_;
    /// Whether the host has the bytes, since the last call returned
    bool handed_ = false;
    /// Whether the call waits until the host took them, and so has to be resumed at once
    bool blocked_ = false;
    /// The morsel from the host, until the worker takes it
    std::optional<Buffer> morsel_;
    /// Whether the host said that there are no more
    bool ended_ = false;
};

}  // namespace detail

/// What the workers of a task can do besides a `Reporter`: take morsels, which the host gives, and emit rows, which it
/// takes when the call returns.
///
/// What the host did not finish yet belongs to the worker, not to the future that waits for it. So destroying such a
/// future loses nothing: the next call goes on with it.
class Worker : public Reporter {
   public:
    explicit Worker(detail::Exchange& exchange) : exchange_(exchange) {}

    /// The next morsel of the task, aligned to 16 bytes: one of `Task::consumes_morsels`, or the Arrow stream of a
    /// batch of `Task::consumes_input`. None if there are no more for this worker. It has to work until then, because
    /// others may have left already.
    Future<std::optional<Buffer>> next_morsel();
    /// The next batch of the input that the task reads, `Task::consumes_input`. None if there are no more for this
    /// worker. It has to work until then, because others may have left already.
    Future<std::optional<Array>> next_input();
    /// Emits an Arrow IPC stream with one record batch as it is, e.g. one that a server returned; only in an output
    /// task. The host takes it when the call returns, so this returns at once, unless the last batch is not taken yet.
    Future<void> emit_stream(Buffer stream);
    /// Emits a record batch, like `emit_stream`.
    Future<void> emit_rows(Array batch);

   private:
    detail::Exchange& exchange_;
};

/// What the morsel generator of a task has: it hands the morsels over, one after the other, and can report and use HTTP
/// through the `Reporter`. What it keeps between morsels, e.g. downloads in flight, stays in its coroutine: the host
/// calls it again for the next one.
///
///     Future<void> downloads(const Buffer& urls, MorselGenerator& generator) {
///         FutureSet<http::Response> responses;
///         ...
///         while (auto response = co_await responses.next()) co_await generator.yield_morsel(response->body);
///     }
class MorselGenerator : public Reporter {
   public:
    explicit MorselGenerator(detail::Exchange& exchange) : exchange_(exchange) {}

    /// Hands the next morsel to the host, and returns when the host wants the one after it.
    Future<void> yield_morsel(Buffer morsel);

   private:
    detail::Exchange& exchange_;
};

namespace detail {
/// The generator of `Task::consumes_morsels` with a list: each morsel with its length before it.
Future<void> each_of_list(const Buffer& list, MorselGenerator& generator);
Buffer list_of_morsels(const std::vector<Buffer>& morsels);
}  // namespace detail

/// Work for any number of workers, which all run the same function. The host decides how many there are, and can change
/// that while they work. `run` yields it.
class Task {
   public:
    /// The code of a worker: gets the state of the task, returns the bytes of its result. A function or a lambda that
    /// captures nothing, because workers can be on other instances.
    using Body = Future<Buffer> (*)(const Buffer& state, Worker& worker);
    /// The code of a morsel generator: gets its state, yields the morsels. The same holds as for `Body`.
    using Generate = Future<void> (*)(const Buffer& state, MorselGenerator& generator);

    /// A task with one worker, which runs this function. `consumes_morsels` or `consumes_input` give it work to share,
    /// and then any number of workers.
    explicit Task(Body body) : body_(body) {}

    /// What every worker gets as its first argument, aligned to 16 bytes. So flat formats like Arrow IPC can be read in
    /// place.
    template <typename Self> Self&& constant_state(this Self&& self, Buffer state) {
        self.state_ = std::move(state);
        return std::forward<Self>(self);
    }
    /// The morsels come from this generator, which gets the state, e.g. the URLs of what it downloads. Each goes to one
    /// worker, from `Worker::next_morsel`, while the generator goes on.
    template <typename Self> Self&& consumes_morsels(this Self&& self, Generate generator, Buffer state) {
        self.work_ = Work::Morsels;
        self.generator_ = generator;
        self.generator_state_ = std::move(state);
        return std::forward<Self>(self);
    }
    /// The morsels are these, each to one worker, from `Worker::next_morsel`.
    template <typename Self> Self&& consumes_morsels(this Self&& self, const std::vector<Buffer>& morsels) {
        return std::forward<Self>(self).consumes_morsels(detail::each_of_list, detail::list_of_morsels(morsels));
    }
    /// The morsels are the batches of this table input, numbered from 0: `Worker::next_input`. A task reads it
    /// to its end. If the description says that the input is serial, there is one worker.
    template <typename Self> Self&& consumes_input(this Self&& self, uint32_t input) {
        self.work_ = Work::Input;
        self.input_ = input;
        return std::forward<Self>(self);
    }
    /// The workers produce output, with `Worker::emit_rows`; those of other tasks do not. The host runs the task once
    /// every breaking input has ended.
    template <typename Self> Self&& produces_output(this Self&& self) {
        self.output_ = true;
        return std::forward<Self>(self);
    }
    /// The most workers at a time, e.g. because of their memory; 0 for any number.
    template <typename Self> Self&& max_workers(this Self&& self, uint32_t workers) {
        self.max_workers_ = workers;
        return std::forward<Self>(self);
    }

    /// What the workers returned, once the task was yielded: a result for each, in any order. There are as many as the
    /// host had workers.
    const std::vector<Buffer>& results() const { return results_; }

   private:
    friend class Scheduler;
    friend struct TaskLowering;
    enum class Work { Once, Morsels, Input };

    Body body_;
    Buffer state_;
    Work work_ = Work::Once;
    Generate generator_ = nullptr;
    Buffer generator_state_;
    uint32_t input_ = 0;
    bool output_ = false;
    uint32_t max_workers_ = 0;
    std::vector<Buffer> results_;
};

/// What `run` has. It can report and use HTTP through the `Reporter`, but only workers read inputs and emit.
class Scheduler : public Reporter {
   private:
    friend struct TaskPromise;
    friend struct TaskLowering;

    /// Hands a task to the host, and returns when it is finished and has the results.
    Future<void> schedule(Task& task);

    /// The task for the host, until it has the results
    Task* task_ = nullptr;
    /// Whether the host has it
    bool running_ = false;
    bool finished_ = false;
};

struct TaskPromise;

/// The coroutine of `run`: `co_yield task` hands a task to the host and goes on when it is finished. Then
/// `task.results()` are what the workers returned. If one of them fails, the call fails, and the coroutine does not go
/// on.
///
/// Functions that `run` awaits can yield tasks, too: they return a `TaskGenerator` and have the `Scheduler` among their
/// arguments. Workers cannot.
class TaskGenerator : public Future<void> {
   public:
    using promise_type = TaskPromise;
    using Future<void>::Future;
};

struct TaskPromise : detail::Promise<void> {
    template <typename... Arguments>
        requires(std::same_as<Arguments, Scheduler&> || ...)
    explicit TaskPromise(Arguments&&... arguments) : scheduler(std::get<Scheduler&>(std::tie(arguments...))) {}

    TaskGenerator get_return_object() {
        handle = std::coroutine_handle<TaskPromise>::from_promise(*this);
        return TaskGenerator(*this);
    }
    Future<void> yield_value(Task& task) { return scheduler.schedule(task); }
    Future<void> yield_value(Task&& task) { return scheduler.schedule(task); }

    Scheduler& scheduler;
};

/// A table function with any number of inputs.
template <typename F>
concept TableFunction = requires(const Metadata& metadata, const HostContext& cx, Scheduler& scheduler) {
    /// Planning one call: the output schema, how each table input is consumed, the metrics, and plan data for the
    /// execution. May infer the schema from the data, e.g. from the header of a file that it reads from an external
    /// source or over HTTP.
    { F::describe_call(metadata, cx) } -> std::same_as<Future<Description>>;
    /// Executes one call: yields its tasks, one after the other. `Metadata::plan_data` is what `describe_call` left for
    /// the execution.
    ///
    /// Breaking inputs come first: each is read to its end before a task reads a pipelined one or emits.
    { F::run(metadata, scheduler) } -> std::same_as<TaskGenerator>;
};

/// The base of scalar functions, one value per row: what they need not define.
///
/// An object is an evaluator, which evaluates one batch at a time and can keep what it needs between them, e.g. a
/// parser or a scratch buffer. The host chooses how many evaluators there are and their batches, also while the query
/// runs, so results must not depend on them. A serial function has one.
struct ScalarFunction {
    /// What is expensive and the same for every evaluator, e.g. a model that is downloaded. Called once per call; the
    /// evaluators get the bytes.
    static Future<Buffer> prepare_call(const Metadata&, const HostContext&) { co_return Buffer(); }
    /// There are no more batches for the evaluator, e.g. to report what it counted.
    Future<void> finish_evaluator(Reporter&) { co_return; }
};

template <typename S>
concept ScalarFunctionType =
    std::derived_from<S, ScalarFunction> && requires(S& evaluator, const Metadata& metadata, const HostContext& cx,
                                                     const Buffer& prepared, const Array& batch, Reporter& reporter) {
        /// Planning one call: `Description::scalar` with the type of the result. Its `inputs` can have one descriptor,
        /// `InputDescriptor::pipelined().serial()`, to evaluate one batch at a time.
        { S::describe_call(metadata, cx) } -> std::same_as<Future<Description>>;
        { S::prepare_call(metadata, cx) } -> std::same_as<Future<Buffer>>;
        /// Creates an evaluator. `prepared` is from `prepare_call`, aligned to 16 bytes.
        { S::prepare_evaluator(metadata, prepared, cx) } -> std::same_as<Future<S>>;
        /// The results for a batch of the argument columns: an array of the result type with one value per row. A batch
        /// without columns still has rows.
        { evaluator.evaluate(batch, reporter) } -> std::same_as<Future<Array>>;
        { evaluator.finish_evaluator(reporter) } -> std::same_as<Future<void>>;
    };

namespace detail {

/// What was prepared, which stays aligned, then the metadata, then where they begin.
Buffer join_state(const Buffer& prepared, const Metadata& metadata);
Result<std::pair<Buffer, Metadata>> split_state(const Buffer& state);
/// The results for a batch of this many rows.
Result<Array> one_column(const Array& results, int64_t rows);

template <ScalarFunctionType S> Future<Buffer> evaluate(const Buffer& state, Worker& worker) {
    auto [prepared, metadata] = co_await split_state(state);
    S evaluator = co_await S::prepare_evaluator(metadata, prepared, worker);
    while (auto batch = co_await worker.next_input()) {
        Array results = co_await evaluator.evaluate(*batch, worker);
        co_await worker.emit_rows(co_await one_column(results, batch->length()));
    }
    co_await evaluator.finish_evaluator(worker);
    co_return Buffer();
}

/// Runs a scalar function: one task, whose workers are the evaluators.
template <ScalarFunctionType S> TaskGenerator run_scalar(const Metadata& metadata, Scheduler& scheduler) {
    Buffer prepared = co_await S::prepare_call(metadata, scheduler);
    co_yield Task(evaluate<S>).constant_state(join_state(prepared, metadata)).consumes_input(0).produces_output();
}

/// A function of the extension. Static objects of it are the list of all of them.
struct Registration {
    const char* name;
    /// Which of the interfaces it has
    bool is_scalar;
    Future<Description> (*describe_call)(const Metadata&, const HostContext&);
    TaskGenerator (*run)(const Metadata&, Scheduler&);
    const Registration* next = std::exchange(first(), this);

    static const Registration*& first();
};

template <TableFunction F> Registration table(const char* name) { return {name, false, F::describe_call, F::run}; }

template <ScalarFunctionType S> Registration scalar(const char* name) {
    return {name, true, S::describe_call, run_scalar<S>};
}

#define DBDCX_CONCAT_(a, b) a##b
#define DBDCX_CONCAT(a, b) DBDCX_CONCAT_(a, b)

}  // namespace detail
}  // namespace dbdcx

/// Registers a table function under its name, at namespace scope.
#define DBDCX_TABLE(name, ...)                                                                   \
    [[maybe_unused]] static const ::dbdcx::detail::Registration DBDCX_CONCAT(dbdcx_, __LINE__) = \
        ::dbdcx::detail::table<__VA_ARGS__>(name);
/// Registers a scalar function under its name, at namespace scope.
#define DBDCX_SCALAR(name, ...)                                                                  \
    [[maybe_unused]] static const ::dbdcx::detail::Registration DBDCX_CONCAT(dbdcx_, __LINE__) = \
        ::dbdcx::detail::scalar<__VA_ARGS__>(name);
