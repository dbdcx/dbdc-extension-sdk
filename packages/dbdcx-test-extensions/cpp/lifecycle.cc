// Functions that show the life of a call: one task after the other, HTTP waits while it is planned and run, what
// planning leaves for the execution, and which states live.

#include <atomic>

#include "common.h"

using namespace dbdcx;

namespace {

Future<Buffer> emit_phase(const Buffer& state, Worker& worker) {
    auto [phase] = co_await from_bytes<1>(state);
    while (co_await worker.next_morsel()) co_await emit_text(worker, "phase " + std::to_string(phase));
    co_return Buffer();
}

/// Yields a task for each of `phases` phases. Each has two morsels, which emit `phase <number>`. Setting: `phases`.
struct Phases {
    static Future<Description> describe_call(const Metadata&, const HostContext&) { co_return co_await text_column(); }

    static TaskGenerator run(const Metadata& metadata, Scheduler&) {
        auto phases = co_await setting(metadata, "phases");
        for (uint64_t phase = 1; phase <= phases; phase++) {
            co_yield Task(emit_phase)
                .produces_output()
                .constant_state(to_bytes(phase))
                .consumes_morsels({"first", "second"});
        }
    }
};

Future<Buffer> fetch(const Buffer& state, Worker& worker) {
    auto [page] = co_await from_bytes<1>(state);
    co_return co_await fetch_page(worker, page);
}

/// Waits on HTTP before a task, in the task and after it, and emits the pages in this order.
struct FetchAroundTask {
    static Future<Description> describe_call(const Metadata&, const HostContext&) { co_return co_await text_column(); }

    static TaskGenerator run(const Metadata&, Scheduler& scheduler) {
        auto before = co_await fetch_page(scheduler, 0);
        Task during = Task(fetch).constant_state(to_bytes(1));
        co_yield during;
        co_await scheduler.yield_now();
        auto after = co_await fetch_page(scheduler, 2);
        co_yield Task(emit_state)
            .produces_output()
            .constant_state(before + ", " + std::string(during.results()[0].text()) + ", " + after);
    }
};

/// Infers its schema: `describe_call` fetches page 0, yields, names the output column after the page and leaves the
/// page to the execution as plan data. The execution fetches nothing; it emits `planned <page>`.
struct InferSchema {
    static Future<Description> describe_call(const Metadata&, const HostContext& cx) {
        auto page = co_await fetch_page(cx, 0);
        co_await cx.yield_now();
        auto description = co_await Description::from_fields({{page, NANOARROW_TYPE_STRING, false}});
        description.plan_data = page;
        co_return description;
    }

    static TaskGenerator run(const Metadata& metadata, Scheduler&) {
        auto page = metadata.plan_data();
        if (!page) co_await fail("the plan data is missing");
        co_yield Task(emit_state).produces_output().constant_state("planned " + std::string(page->text()));
    }
};

std::atomic<uint32_t> live = 0;

/// Counts itself while it lives.
struct Counted {
    Counted() { live++; }
    ~Counted() { live--; }
};

Future<Buffer> count_live(const Buffer&, Worker& worker) {
    Counted counted;
    co_await emit_text(worker, std::to_string(live));
    co_return Buffer();
}

/// Emits how many executors and workers of this function live in the instance.
struct LiveCalls {
    static Future<Description> describe_call(const Metadata&, const HostContext&) { co_return co_await text_column(); }

    static TaskGenerator run(const Metadata&, Scheduler&) {
        Counted counted;
        co_yield Task(count_live).produces_output();
    }
};

}  // namespace

DBDCX_TABLE("phases", Phases)
DBDCX_TABLE("fetch_around_task", FetchAroundTask)
DBDCX_TABLE("infer_schema", InferSchema)
DBDCX_TABLE("live_calls", LiveCalls)
