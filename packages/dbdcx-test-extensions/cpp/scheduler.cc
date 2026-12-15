// Functions whose workers wait on HTTP and for a yield request, and tasks that depend on the results of others.
//
// None of them depends on timing: every function waits for a condition that the host establishes (a response, a yield
// request, the end of a task), so a correct host makes it finish and a broken one makes it hang, which the test timeout
// reports.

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

/// Fetches each page from `http://mock/pages/<n>`, which is a morsel, and emits the body. Settings: `pages`, and
/// `max_workers`, 0 for any number.
struct FetchPages {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await text_column();
        description.progress = Unit::Items;
        co_return description;
    }

    static TaskGenerator run(const Metadata& metadata, Scheduler& scheduler) {
        auto pages = co_await setting(metadata, "pages");
        auto max_workers = co_await setting(metadata, "max_workers");
        scheduler.estimate(pages);
        co_yield Task(emit_pages)
            .produces_output()
            .consumes_morsels(number_morsels(pages))
            .max_workers(static_cast<uint32_t>(max_workers));
    }
};

Future<Buffer> prefetch_pages(const Buffer& settings, Worker& worker) {
    auto [count, ahead] = co_await from_bytes<2>(settings);
    FutureSet<std::string> pages;
    for (uint64_t next = 0; next < count || !pages.empty();) {
        while (next < count && pages.size() < ahead) pages.push(fetch_page(worker, next++));
        co_await emit_text(worker, *co_await pages.next());
        worker.progress(1);
    }
    co_return Buffer();
}

/// The same with one worker, which fetches `ahead` pages at the same time and emits each when it is there. Settings:
/// `pages`, `ahead`.
struct PrefetchPages : NoColumns {
    static TaskGenerator run(const Metadata& metadata, Scheduler&) {
        auto pages = co_await setting(metadata, "pages");
        co_yield Task(prefetch_pages)
            .produces_output()
            .constant_state(to_bytes(pages, co_await setting(metadata, "ahead")));
    }
};

Future<void> download_pages(const Buffer& settings, MorselGenerator& generator) {
    auto [count, ahead] = co_await from_bytes<2>(settings);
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
/// there, to workers that emit it. Settings: `pages`, `ahead`.
struct DownloadPages {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        auto description = co_await text_column();
        description.progress = Unit::Items;
        co_return description;
    }

    static TaskGenerator run(const Metadata& metadata, Scheduler&) {
        auto settings = to_bytes(co_await setting(metadata, "pages"), co_await setting(metadata, "ahead"));
        co_yield Task(emit_morsels).consumes_morsels(download_pages, std::move(settings)).produces_output();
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

/// Emits `yielded` for each of its morsels, after it spun until the host asked it to yield. Setting: `morsels`; with 0,
/// `run` spins and yields instead, and then emits once.
struct WaitForYieldRequest : NoColumns {
    static TaskGenerator run(const Metadata& metadata, Scheduler& scheduler) {
        auto morsels = co_await setting(metadata, "morsels");
        if (morsels == 0) {
            spin_until_yield_requested(scheduler);
            scheduler.add_metric(YIELDS, 1);
            co_await scheduler.yield_now();
            co_yield Task(emit_state).produces_output().constant_state("yielded");
            co_return;
        }
        co_yield Task(wait_for_yield_request).produces_output().consumes_morsels(number_morsels(morsels));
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
/// Every level is a task, so `run` needs not know how many there are. Emits `done` at the end. Setting: `depth`.
struct WalkTree : NoColumns {
    static TaskGenerator run(const Metadata& metadata, Scheduler&) {
        auto depth = co_await setting(metadata, "depth");
        for (std::vector<Buffer> level = {"0"}; !level.empty();) {
            Task visits = Task(visit)
                              .produces_output()
                              .constant_state(to_bytes(depth))
                              .consumes_morsels(std::exchange(level, {}));
            co_yield visits;
            for (const auto& children : visits.results()) {
                for (auto child : children.text() | std::views::split(' ')) {
                    if (!child.empty()) level.push_back(std::string(child.begin(), child.end()));
                }
            }
        }
        co_yield Task(emit_state).produces_output().constant_state("done");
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

/// Adds up the numbers from 0, which are the state of the task. A morsel is a part of them. Emits the sum of the
/// results. Settings: `numbers`, `parts`.
struct SumState : NoColumns {
    static TaskGenerator run(const Metadata& metadata, Scheduler&) {
        std::vector<uint64_t> numbers(co_await setting(metadata, "numbers"));
        std::iota(numbers.begin(), numbers.end(), uint64_t{0});
        auto parts = co_await setting(metadata, "parts");
        std::vector<Buffer> morsels;
        for (uint64_t part = 0; part < parts; part++) morsels.push_back(to_bytes(part, parts));
        Task sums = Task(sum_parts).constant_state(std::move(numbers)).consumes_morsels(std::move(morsels));
        co_yield sums;
        uint64_t sum = 0;
        for (const auto& result : sums.results()) sum += (co_await from_bytes<1>(result))[0];
        co_yield Task(emit_state).produces_output().constant_state(std::to_string(sum));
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
    static TaskGenerator run(const Metadata&, Scheduler&) {
        co_yield Task(fail_third).consumes_morsels(number_morsels(3));
    }
};

Future<Buffer> take_one(const Buffer&, Worker& worker) {
    co_await worker.next_morsel();
    co_return Buffer();
}

/// A mistake: takes one of two morsels and leaves.
struct LeaveEarly : NoColumns {
    static TaskGenerator run(const Metadata&, Scheduler&) {
        co_yield Task(take_one).consumes_morsels({"first", "second"});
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
