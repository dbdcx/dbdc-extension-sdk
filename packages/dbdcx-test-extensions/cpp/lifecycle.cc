// Functions that show the life of a call: successive submissions, HTTP waits while it is planned and run, what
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

/// Yields work for each of `phases` phases. Each has two morsels, which emit `phase <number>`. Argument: `phases`.
struct Phases {
    static Future<Description> describe_call(const Metadata&, const HostContext&) { co_return co_await text_column(); }

    static WorkGenerator run(const Metadata& metadata, RunContext&) {
        auto phases = co_await number(metadata, 0);
        for (uint64_t phase = 1; phase <= phases; phase++) {
            co_yield Work(emit_phase)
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

/// Waits on HTTP before, during and after a work submission, and emits the pages in this order.
struct FetchAroundWork {
    static Future<Description> describe_call(const Metadata&, const HostContext&) { co_return co_await text_column(); }

    static WorkGenerator run(const Metadata&, RunContext& run) {
        auto before = co_await fetch_page(run, 0);
        auto during = co_yield Work(fetch).constant_state(to_bytes(1));
        co_await run.yield_now();
        auto after = co_await fetch_page(run, 2);
        co_yield Work(emit_state)
            .produces_output()
            .constant_state(before + ", " + std::string(during[0].text()) + ", " + after);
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

    static WorkGenerator run(const Metadata& metadata, RunContext&) {
        auto page = metadata.plan_data();
        if (!page) co_await fail("the plan data is missing");
        co_yield Work(emit_state).produces_output().constant_state("planned " + std::string(page->text()));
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

    static WorkGenerator run(const Metadata&, RunContext&) {
        Counted counted;
        co_yield Work(count_live).produces_output();
    }
};

/// Emits the columns that the execution was asked for, e.g. `0 2`, or `all`.
struct Projection {
    static Future<Description> describe_call(const Metadata& metadata, const HostContext&) {
        if (metadata.projection()) co_await fail("the planner has a projection");
        co_return co_await text_column();
    }

    static WorkGenerator run(const Metadata& metadata, RunContext&) {
        std::string output;
        if (auto columns = metadata.projection()) {
            for (auto column : *columns) output += (output.empty() ? "" : " ") + std::to_string(column);
        } else {
            output = "all";
        }
        co_yield Work(emit_state).produces_output().constant_state(output);
    }
};

}  // namespace

DBDCX_TABLE("phases", Phases)
DBDCX_TABLE("fetch_around_work", FetchAroundWork)
DBDCX_TABLE("infer_schema", InferSchema)
DBDCX_TABLE("live_calls", LiveCalls)
DBDCX_TABLE("projection", Projection)
