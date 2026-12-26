// Functions whose workers wait on HTTP and for a yield request, and work that depends on previous results.
//
// None of them depends on timing: every function waits for a condition that the host establishes (a response, a yield
// request, the completion of work), so a correct host makes it finish and a broken one makes it hang, which the test
// timeout reports.

#include <algorithm>
#include <numeric>
#include <ranges>

#include "common.h"

using namespace dbdcx;

namespace {

/// Metric of wait_for_yield_request: how often it yielded.
constexpr uint32_t YIELDS = 1;

/// For functions without columns and inputs.
struct NoColumns {
    static Future<Description> describe_call(const Metadata&, const HostContext&) { co_return co_await text_column(); }
};

Future<Buffer> emit_pages(const Buffer&, Worker& worker) {
    while (auto morsel = co_await worker.next_morsel()) {
        auto [page] = co_await from_bytes<1>(*morsel);
        co_await emit_text(worker, co_await fetch_page(worker, page));
        worker.progress(1);
    }
    co_return Buffer();
}

/// Fetches each page from `http://mock/pages/<n>`, which is a morsel, and emits the body. Arguments: `pages`, and
/// `max_workers`, 0 for any number.
struct FetchPages {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await text_column();
        description.progress = Unit::Items;
        co_return description;
    }

    static WorkGenerator run(const Metadata& metadata, RunContext& run) {
        auto pages = co_await number(metadata, 0);
        auto max_workers = co_await number(metadata, 1);
        run.estimate(pages);
        co_yield TableWork(emit_pages)
            .produces_output()
            .consumes_morsels(number_morsels(pages))
            .max_workers(static_cast<uint32_t>(max_workers));
    }
};

Future<Buffer> prefetch_pages(const Buffer& arguments, Worker& worker) {
    auto [count, ahead] = co_await from_bytes<2>(arguments);
    FutureSet<std::string> pages;
    for (uint64_t next = 0; next < count || !pages.empty();) {
        while (next < count && pages.size() < ahead) pages.push(fetch_page(worker, next++));
        co_await emit_text(worker, *co_await pages.next());
        worker.progress(1);
    }
    co_return Buffer();
}

/// The same with one worker, which fetches `ahead` pages at the same time and emits each when it is there. Arguments:
/// `pages`, `ahead`.
struct PrefetchPages : NoColumns {
    static WorkGenerator run(const Metadata& metadata, RunContext&) {
        auto pages = co_await number(metadata, 0);
        co_yield TableWork(prefetch_pages)
            .produces_output()
            .constant_state(to_bytes(pages, co_await number(metadata, 1)));
    }
};

Future<void> download_pages(const Buffer& arguments, MorselGenerator& generator) {
    auto [count, ahead] = co_await from_bytes<2>(arguments);
    FutureSet<std::string> pages;
    for (uint64_t next = 0; next < count || !pages.empty();) {
        while (next < count && pages.size() < ahead) pages.push(fetch_page(generator, next++));
        co_await generator.yield_morsel(*co_await pages.next());
        generator.progress(1);
    }
}

Future<Buffer> emit_morsels(const Buffer&, Worker& worker) {
    while (auto text = co_await worker.next_morsel()) co_await emit_text(worker, std::string(text->text()));
    co_return Buffer();
}

/// The same with a morsel generator, which downloads `ahead` pages at the same time and hands each over when it is
/// there, to workers that emit it. Arguments: `pages`, `ahead`.
struct DownloadPages {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await text_column();
        description.progress = Unit::Items;
        co_return description;
    }

    static WorkGenerator run(const Metadata& metadata, RunContext&) {
        auto arguments = to_bytes(co_await number(metadata, 0), co_await number(metadata, 1));
        co_yield TableWork(emit_morsels).consumes_morsels(download_pages, std::move(arguments)).produces_output();
    }
};

Future<Buffer> wait_for_yield_request(const Buffer&, Worker& worker) {
    while (co_await worker.next_morsel()) {
        spin_until_yield_requested(worker);
        worker.add_metric(YIELDS, 1);
        co_await worker.yield_now();
        co_await emit_text(worker, "yielded");
    }
    co_return Buffer();
}

/// Emits `yielded` for each of its morsels, after it spun until the host asked it to yield. Argument: `morsels`; with
/// 0, `run` spins and yields instead, and then emits once.
struct WaitForYieldRequest : NoColumns {
    static WorkGenerator run(const Metadata& metadata, RunContext& run) {
        auto morsels = co_await number(metadata, 0);
        if (morsels == 0) {
            spin_until_yield_requested(run);
            run.add_metric(YIELDS, 1);
            co_await run.yield_now();
            co_yield TableWork(emit_state).produces_output().constant_state("yielded");
            co_return;
        }
        co_yield TableWork(wait_for_yield_request).produces_output().consumes_morsels(number_morsels(morsels));
    }
};

/// Returns the paths of the children, separated by spaces.
Future<Buffer> visit(const Buffer& state, Worker& worker) {
    auto [depth] = co_await from_bytes<1>(state);
    std::string children;
    while (auto morsel = co_await worker.next_morsel()) {
        std::string path(morsel->text());
        if (static_cast<uint64_t>(std::ranges::count(path, '/')) < depth) {
            children += path + "/0 " + path + "/1 ";
        }
        co_await emit_text(worker, path);
    }
    co_return children;
}

/// Work that is found while working: a binary tree whose nodes emit their path, e.g. `0/1`, and return their children.
/// Each level is a separate submission, so `run` need not know how many there are. Emits `done` at the end. Argument:
/// `depth`.
struct WalkTree : NoColumns {
    static WorkGenerator run(const Metadata& metadata, RunContext&) {
        auto depth = co_await number(metadata, 0);
        for (std::vector<Buffer> level = {"0"}; !level.empty();) {
            auto visits = co_yield TableWork(visit)
                              .produces_output()
                              .constant_state(to_bytes(depth))
                              .consumes_morsels(std::exchange(level, {}));
            for (const auto& children : visits) {
                for (auto child : children.text() | std::views::split(' ')) {
                    if (!child.empty()) level.push_back(std::string(child.begin(), child.end()));
                }
            }
        }
        co_yield TableWork(emit_state).produces_output().constant_state("done");
    }
};

Future<Buffer> sum_parts(const Buffer& state, Worker& worker) {
    auto numbers = state.values<uint64_t>();
    uint64_t sum = 0;
    while (auto morsel = co_await worker.next_morsel()) {
        auto [part, parts] = co_await from_bytes<2>(*morsel);
        for (size_t i = part; i < numbers.size(); i += parts) sum += numbers[i];
    }
    co_return to_bytes(sum);
}

/// Adds up the numbers from 0, which are the shared state. A morsel is a part of them. Emits the sum of the
/// results. Arguments: `numbers`, `parts`.
struct SumState : NoColumns {
    static WorkGenerator run(const Metadata& metadata, RunContext&) {
        std::vector<uint64_t> numbers(co_await number(metadata, 0));
        std::iota(numbers.begin(), numbers.end(), uint64_t{0});
        auto parts = co_await number(metadata, 1);
        std::vector<Buffer> morsels;
        for (uint64_t part = 0; part < parts; part++) morsels.push_back(to_bytes(part, parts));
        auto sums =
            co_yield TableWork(sum_parts).constant_state(std::move(numbers)).consumes_morsels(std::move(morsels));
        uint64_t sum = 0;
        for (const auto& result : sums) sum += (co_await from_bytes<1>(result))[0];
        co_yield TableWork(emit_state).produces_output().constant_state(std::to_string(sum));
    }
};

Future<Buffer> fail_third(const Buffer&, Worker& worker) {
    while (auto morsel = co_await worker.next_morsel()) {
        auto [number] = co_await from_bytes<1>(*morsel);
        co_await fetch_page(worker, number);
        if (number == 2) co_return fail("the third morsel fails");
    }
    co_return Buffer();
}

/// Fails at the last of three morsels, after it waited for a page.
struct FailInTask : NoColumns {
    static WorkGenerator run(const Metadata&, RunContext&) {
        co_yield TableWork(fail_third).consumes_morsels(number_morsels(3));
    }
};

Future<Buffer> take_one(const Buffer&, Worker& worker) {
    co_await worker.next_morsel();
    co_return Buffer();
}

/// A mistake: takes one of two morsels and leaves.
struct LeaveEarly : NoColumns {
    static WorkGenerator run(const Metadata&, RunContext&) {
        co_yield TableWork(take_one).consumes_morsels({"first", "second"});
    }
};

}  // namespace

DBDCX_TABLE("fetch_pages", FetchPages)
DBDCX_TABLE("prefetch_pages", PrefetchPages)
DBDCX_TABLE("download_pages", DownloadPages)
DBDCX_TABLE("wait_for_yield_request", WaitForYieldRequest)
DBDCX_TABLE("walk_tree", WalkTree)
DBDCX_TABLE("sum_state", SumState)
DBDCX_TABLE("fail_in_task", FailInTask)
DBDCX_TABLE("leave_early", LeaveEarly)
