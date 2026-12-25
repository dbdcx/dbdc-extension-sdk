// A function that logs at every level: while it is planned, in `run` and in a worker.

#include <format>

#include "common.h"

using namespace dbdcx;

namespace {

Future<Buffer> work(const Buffer& text, Worker&) {
    log::trace("working", std::format(R"({{"message":"on {}"}})", text.text()));
    log::trace("working", R"({"message":"still"})");
    log::error("failed", std::format(R"({{"text":"{}","retries":2}})", text.text()));
    co_return Buffer();
}

/// Logs the text in its first argument, which must need no escaping in JSON: `info` while it is planned, `warning` in
/// `run`, and `trace` and `error` in its one worker. Emits nothing.
struct Log {
    static Future<Description> describe_call(const Metadata& metadata, const HostContext&) {
        log::info("planning", std::format(R"({{"message":"for \"{}\""}})", co_await metadata.string_argument(0)));
        co_return co_await text_column();
    }

    static WorkGenerator run(const Metadata& metadata, RunContext&) {
        auto text = co_await metadata.string_argument(0);
        log::warning("running", std::format(R"({{"text":"{}"}})", text));
        co_yield TableWork(work).constant_state(std::move(text));
    }
};

}  // namespace

DBDCX_TABLE("log", Log)
