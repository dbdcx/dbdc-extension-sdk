// A function that does not cooperate.

#include "common.h"

using namespace dbdcx;

namespace {

Future<Buffer> spin(const Buffer&, Worker& worker) {
    spin_until_yield_requested(worker);
    co_await emit_text(worker, "released");
    co_return Buffer();
}

/// Ignores cooperation: it spins until the host wants its thread back, without ever suspending, then emits `released`.
/// Only preemption lets anything else run on its thread meanwhile.
struct SpinUntilFlag {
    static Future<Description> describe_call(const Metadata&, const HostContext&) { co_return co_await text_column(); }
    static WorkGenerator run(const Metadata&, RunContext&) { co_yield TableWork(spin).produces_output(); }
};

}  // namespace

DBDCX_TABLE("spin_until_flag", SpinUntilFlag)
