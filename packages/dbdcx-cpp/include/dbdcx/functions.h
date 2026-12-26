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
#include "dbdcx/log.h"
#include "dbdcx/model.h"

/// The functions capability: scalar and table functions (functions contract).
///
/// A table function is a class with two static functions, registered with `DBDCX_TABLE`:
///
///     struct Echo {
///         static Future<Description> describe_call(const Metadata& metadata, const HostContext& cx);
///         static WorkGenerator run(const Metadata& metadata, RunContext& cx) {
///             co_yield Work(echo).consumes_input(0).produces_output();
///         }
///     };
///     Future<Buffer> echo(const Buffer& state, Worker& worker) {
///         while (auto batch = co_await worker.next_input()) co_await worker.yield_rows(*batch);
///         co_return {};
///     }
///     DBDCX_TABLE("echo", Echo)
///
/// `run` yields one work after the other, and goes on when a work is finished. A work is work that any number of
/// workers share: the batches of an input, or morsels that a `MorselGenerator` produces. The host decides how many
/// workers there are, and can change that while they work. Only those of a work that produces output yield rows. They
/// may be on other instances, so the state that they get, the morsels and the results are bytes.
namespace dbdcx {

/// What every operation can ask of the host: HTTP, external sources and yielding. `describe_call` gets only this: it
/// neither yields rows nor reports.
class HostContext {
   public:
    /// Whether the host wants its thread back. Long computations check it now and then, and call `yield_now`. It asks
    /// the host: in a loop over rows, not for each of them.
    bool should_yield() const;
    /// Hands the instance back to the host; the operation continues when the host resumes it.
    Future<void> yield_now() const;

    /// Sends an HTTP request through the host.
    Future<http::Response> http(http::Request request) const { return http::send(std::move(request)); }
    /// Sends an HTTP request and returns when the body of the response begins. For large bodies: the memory of an
    /// instance is small, and the bodies of everything in flight are in it.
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
};

/// What the execution reports. The host gets the reports with the next morsel, batch or work, or with `report`.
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

    /// Sends what was reported. For long computations: otherwise it goes with the next morsel, batch or work.
    void report();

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

    Report next_;
};

namespace detail {

/// What a worker or a morsel generator returns besides the end of its call: output or a morsel.
class Exchange {
   public:
    /// Returns the bytes when the call returns.
    Future<void> offer(Buffer bytes);
    /// Returns when the call has returned what was offered.
    Future<void> taken_by_host();

    /// What the call that returns now returns, if anything.
    std::optional<Buffer> hand_over();

   private:
    /// Output or a morsel, until the call returns it
    std::optional<Buffer> offered_;
};

}  // namespace detail

/// What workers can do besides a `Reporter`: take morsels, which the host produces, and yield rows, which
/// it takes when the call returns.
///
/// What the host did not finish yet belongs to the worker, not to the future that waits for it. So destroying such a
/// future loses nothing: the next call goes on with it.
class Worker : public Reporter {
   public:
    explicit Worker(detail::Exchange& exchange) : exchange_(exchange) {}

    /// The next morsel of the work, aligned to 16 bytes: one of `Work::consumes_morsels`, or the Arrow stream of a
    /// batch of `Work::consumes_input`. None if there are no more for this worker. It has to work until then,
    /// because others may have left already.
    Future<std::optional<Buffer>> next_morsel();
    /// The next batch of the input that the work reads, `Work::consumes_input`. None if there are no more for this
    /// worker. It has to work until then, because others may have left already.
    Future<std::optional<Array>> next_input();
    /// Yields an Arrow IPC stream with one record batch as it is, e.g. one that a server returned; only for work that
    /// produces output. The SDK may defer the suspension to the next wait, which saves a call per batch, so the host
    /// may not have taken the batch when this returns.
    Future<void> yield_stream(Buffer stream);
    /// Yields a record batch, like `yield_stream`.
    Future<void> yield_rows(Array batch);

   private:
    detail::Exchange& exchange_;
};

/// What a morsel generator has: it hands morsels over one after the other, and can report and use HTTP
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
/// The generator of `Work::consumes_morsels` with a list: each morsel with its length before it.
Future<void> each_of_list(const Buffer& list, MorselGenerator& generator);
Buffer list_of_morsels(const std::vector<Buffer>& morsels);
Result<Array> one_column(const Array& results, int64_t rows, const ArrowSchema* result);
/// The state, which stays aligned, then the tail, then where that begins.
Buffer join_state(const Buffer& state, const Buffer& tail);
/// The state and the tail.
Result<std::pair<Buffer, Buffer>> split_state(const Buffer& joined);
struct Registration;
}  // namespace detail

/// Work for a table function. All workers run the same function, and the host chooses how many run at a time.
/// `run` yields it.
class Work {
   public:
    /// The code of a worker: gets the state of the work, returns the bytes of its result. A function or a lambda that
    /// captures nothing, because workers can be on other instances.
    using Body = Future<Buffer> (*)(const Buffer& state, Worker& worker);
    /// The code of a morsel generator: gets its state, yields the morsels. The same holds as for `Body`.
    using Generate = Future<void> (*)(const Buffer& state, MorselGenerator& generator);

    /// Work with one worker, which runs this function. `consumes_morsels` or `consumes_input` give workers morsels
    /// to share.
    explicit Work(Body body) : body_(body) {}

    /// What every worker gets as its first argument, aligned to 16 bytes. So flat formats like Arrow IPC can be read in
    /// place.
    template <typename Self> Self&& constant_state(this Self&& self, Buffer state) {
        self.state_ = std::move(state);
        return std::forward<Self>(self);
    }
    /// The morsels come from this generator, which gets the state, e.g. the URLs of what it downloads. Each goes to one
    /// worker, from `Worker::next_morsel`, while the generator goes on.
    template <typename Self> Self&& consumes_morsels(this Self&& self, Generate generator, Buffer state) {
        self.morsel_source_ = MorselSource::Morsels;
        self.generator_ = generator;
        self.generator_state_ = std::move(state);
        return std::forward<Self>(self);
    }
    /// The morsels are these, each to one worker, from `Worker::next_morsel`.
    template <typename Self> Self&& consumes_morsels(this Self&& self, const std::vector<Buffer>& morsels) {
        return std::forward<Self>(self).consumes_morsels(detail::each_of_list, detail::list_of_morsels(morsels));
    }
    /// The morsels are the batches of this table input, numbered from 0: `Worker::next_input`. Workers read it
    /// to its end. If the description says that the input is serial, there is one worker.
    template <typename Self> Self&& consumes_input(this Self&& self, uint32_t input) {
        self.morsel_source_ = MorselSource::Input;
        self.input_ = input;
        return std::forward<Self>(self);
    }
    /// Lets the workers produce output with `Worker::yield_rows`. The host runs the work once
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

   private:
    friend class RunContext;
    friend class ScalarRunContext;
    friend struct WorkLowering;
    enum class MorselSource { Once, Morsels, Input };

    Body body_;
    Buffer state_;
    MorselSource morsel_source_ = MorselSource::Once;
    Generate generator_ = nullptr;
    Buffer generator_state_;
    uint32_t input_ = 0;
    bool output_ = false;
    uint32_t max_workers_ = 0;
};

/// What `run` uses to yield work and get the results. It can report and use HTTP through the `Reporter`. Workers read
/// inputs and yield rows.
class RunContext : public Reporter {
   public:
    /// Hands work to the host and returns the worker results when it is finished.
    Future<std::vector<Buffer>> yield_work(Work work);

   private:
    friend struct WorkLowering;
    /// The work for the host, until it has the results
    Work* work_ = nullptr;
    /// Whether the host has it
    bool running_ = false;
    /// What the workers of the work returned, once it is finished
    std::optional<std::vector<Buffer>> results_;
};

/// A scalar worker can report and answer batches; it cannot read or yield them independently.
class ScalarWorker : public Reporter {
   public:
    /// Answers each batch before asking for the next one. The callback returns one value per row.
    template <typename Evaluate> Future<void> map_batches(Evaluate evaluate) {
        if (drained_) co_return;
        while (auto batch = co_await worker_.next_input()) {
            auto column = co_await evaluate(*batch, *this);
            report();
            co_await worker_.yield_rows(co_await detail::one_column(column, batch->length(), result_.get()));
        }
        drained_ = true;
    }

   private:
    friend class ScalarWork;
    ScalarWorker(Worker& worker, nanoarrow::UniqueSchema result) : worker_(worker), result_(std::move(result)) {}
    Worker& worker_;
    /// The schema of the result, if the host gives it. Its field has the metadata of types such as JSON
    nanoarrow::UniqueSchema result_;
    bool drained_ = false;
};

/// The evaluator for a scalar call. Its workers answer each argument batch in the database's pipeline.
class ScalarWork {
   public:
    /// Work whose body runs once per worker. Use `ScalarWorker::map_batches` to answer its input batches.
    template <Future<Buffer> (*Body)(const Buffer&, ScalarWorker&)> static ScalarWork from_worker() {
        return ScalarWork(worker<Body>);
    }

    /// Work that evaluates each batch without worker setup.
    template <Future<Array> (*Evaluate)(const Array&, Reporter&)> static ScalarWork map() {
        return from_worker<map_worker<Evaluate>>();
    }

    /// The bytes passed to every worker.
    template <typename Self> Self&& constant_state(this Self&& self, Buffer state) {
        self.work_.constant_state(std::move(state));
        return std::forward<Self>(self);
    }

    /// The most workers at a time; 0 for any number.
    template <typename Self> Self&& max_workers(this Self&& self, uint32_t workers) {
        self.work_.max_workers(workers);
        return std::forward<Self>(self);
    }

   private:
    friend class ScalarRunContext;
    explicit ScalarWork(Work::Body body) : work_(Work(body).consumes_input(0).produces_output()) {}

    template <auto Body> static Future<Buffer> worker(const Buffer& state, Worker& worker) {
        auto [own, schema] = co_await detail::split_state(state);
        nanoarrow::UniqueSchema type;
        if (!schema.empty()) type = co_await read_schema(schema);
        ScalarWorker cx(worker, std::move(type));
        auto result = co_await Body(own, cx);
        if (!cx.drained_) co_await fail("a scalar worker must read input to its end");
        cx.report();
        co_return result;
    }

    template <auto Evaluate> static Future<Buffer> map_worker(const Buffer&, ScalarWorker& worker) {
        co_await worker.map_batches(Evaluate);
        co_return Buffer();
    }

    Work work_;
};

/// The scalar function's call context. The host drives one evaluation in the query pipeline.
class ScalarRunContext : public Reporter {
   public:
    /// Gives the host the scalar evaluator for input 0, the argument batches from the query pipeline.
    /// Resolves when the input ends and all workers have returned their results, in any order.
    Future<std::vector<Buffer>> yield_work(ScalarWork work);

   private:
    friend struct detail::Registration;
    ScalarRunContext(RunContext& cx, Buffer result) : cx_(cx), result_(std::move(result)) {}
    RunContext& cx_;
    /// The schema of the result, empty if the host does not give it
    Buffer result_;
    bool submitted_ = false;
    bool finished_ = false;
};

struct WorkPromise;

/// The coroutine of `run`: `co_yield work` hands work to the host and goes on when it is finished. Its value is what
/// the workers returned: a result for each, in any order, and as many as the host had workers. If one of them fails,
/// the call fails, and the coroutine does not go on.
///
/// Functions that `run` awaits can also use `co_yield` if they return a `WorkGenerator` and take the `RunContext`.
/// They can also await `RunContext::yield_work` directly.
class WorkGenerator : public Future<void> {
   public:
    using promise_type = WorkPromise;
    using Future<void>::Future;
};

struct WorkPromise : detail::Promise<void> {
    template <typename... Arguments>
        requires(std::same_as<Arguments, RunContext&> || ...)
    explicit WorkPromise(Arguments&&... arguments) : cx(std::get<RunContext&>(std::tie(arguments...))) {}

    WorkGenerator get_return_object() {
        handle = std::coroutine_handle<WorkPromise>::from_promise(*this);
        return WorkGenerator(*this);
    }
    Future<std::vector<Buffer>> yield_value(Work work) { return cx.yield_work(std::move(work)); }

    RunContext& cx;
};

/// A table function with any number of inputs.
template <typename F>
concept TableFunction = requires(const Metadata& metadata, const HostContext& host, RunContext& cx) {
    /// Planning one call: the output schema, how each table input is consumed, the metrics, and plan data for the
    /// execution. May infer the schema from the data, e.g. from the header of a file that it reads from an external
    /// source or over HTTP.
    { F::describe_call(metadata, host) } -> std::same_as<Future<Description>>;
    /// Executes one call: yields work and awaits the results. `Metadata::plan_data` is what `describe_call` left for
    /// the execution. For federation, the host may instead combine several sources into one SQL argument
    /// and supply a fresh result schema without source plan data.
    ///
    /// Breaking inputs come first: each is read to its end before any worker reads a pipelined input or yields rows.
    { F::run(metadata, cx) } -> std::same_as<WorkGenerator>;
};

/// Compatibility base for hook-based scalar functions. New functions can implement `ScalarFunction` directly
/// and yield `ScalarWork`.
///
/// An object is an evaluator, which evaluates one batch at a time and can keep what it needs between them, e.g. a
/// parser or a scratch buffer. The host chooses how many evaluators there are and their batches, also while the query
/// runs, so results must not depend on them. A serial function has one.
struct ScalarEvaluator {
    /// What is expensive and the same for every evaluator, e.g. a model that is downloaded. Called once per call; the
    /// evaluators get the bytes.
    static Future<Buffer> prepare_call(const Metadata&, const HostContext&) { co_return Buffer(); }
    /// There are no more batches for the evaluator, e.g. to report what it counted.
    Future<void> finish_evaluator(Reporter&) { co_return; }
};

template <typename S>
concept ScalarEvaluatorType =
    std::derived_from<S, ScalarEvaluator> && requires(S& evaluator, const Metadata& metadata, const HostContext& cx,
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

/// A scalar function with its own call body and worker setup.
template <typename S>
concept ScalarFunction = requires(const Metadata& metadata, const HostContext& host, ScalarRunContext& cx) {
    { S::describe_call(metadata, host) } -> std::same_as<Future<Description>>;
    { S::run(metadata, cx) } -> std::same_as<Future<void>>;
};

namespace detail {

template <ScalarEvaluatorType S> Future<Buffer> evaluate(const Buffer& state, ScalarWorker& worker) {
    auto [prepared, bytes] = co_await split_state(state);
    auto metadata = co_await Metadata::parse(bytes);
    S evaluator = co_await S::prepare_evaluator(metadata, prepared, worker);
    co_await worker.map_batches([&](const Array& batch, Reporter& cx) { return evaluator.evaluate(batch, cx); });
    co_await evaluator.finish_evaluator(worker);
    co_return Buffer();
}

/// A function of the extension. Static objects of it are the list of all of them.
struct Registration {
    const char* name;
    /// Which of the interfaces it has
    bool is_scalar;
    Future<Description> (*describe_call)(const Metadata&, const HostContext&);
    WorkGenerator (*run)(const Metadata&, RunContext&);
    const Registration* next = std::exchange(first(), this);

    static const Registration*& first();

    template <typename S> static WorkGenerator run_scalar(const Metadata& metadata, RunContext& run) {
        ScalarRunContext cx(run, metadata.result_schema().value_or(Buffer()));
        if constexpr (ScalarFunction<S>) {
            co_await S::run(metadata, cx);
        } else {
            Buffer prepared = co_await S::prepare_call(metadata, cx);
            co_await cx.yield_work(
                ScalarWork::from_worker<evaluate<S>>().constant_state(join_state(prepared, metadata.bytes())));
        }
        if (!cx.finished_) co_await fail("a scalar function must evaluate its input to completion");
        cx.report();
    }
};

template <TableFunction F> Registration table(const char* name) { return {name, false, F::describe_call, F::run}; }

template <typename S>
    requires(ScalarFunction<S> || ScalarEvaluatorType<S>)
Registration scalar(const char* name) {
    return {name, true, S::describe_call, Registration::run_scalar<S>};
}

#define DBDCX_CONCAT_(a, b) a##b
#define DBDCX_CONCAT(a, b) DBDCX_CONCAT_(a, b)

}  // namespace detail
}  // namespace dbdcx

/// The function as a line `<kind> <name>` in the custom section `dbdcx-registered` of the module, which the build
/// checks against the functions of the manifest. The name is a string literal. Assembly, because clang puts variables
/// in a section `.custom_section.<name>` into a data segment, not into a custom section.
#define DBDCX_REGISTERED(kind, name) \
    __asm__(".section \".custom_section.dbdcx-registered\",\"\",@\n.ascii \"" kind " " name "\\n\"\n.text\n");

/// Registers a table function under its name, a string literal, at namespace scope.
#define DBDCX_TABLE(name, ...)                                                                   \
    [[maybe_unused]] static const ::dbdcx::detail::Registration DBDCX_CONCAT(dbdcx_, __LINE__) = \
        ::dbdcx::detail::table<__VA_ARGS__>(name);                                               \
    DBDCX_REGISTERED("table", name)
/// Registers a scalar function under its name, a string literal, at namespace scope.
#define DBDCX_SCALAR(name, ...)                                                                  \
    [[maybe_unused]] static const ::dbdcx::detail::Registration DBDCX_CONCAT(dbdcx_, __LINE__) = \
        ::dbdcx::detail::scalar<__VA_ARGS__>(name);                                              \
    DBDCX_REGISTERED("scalar", name)
