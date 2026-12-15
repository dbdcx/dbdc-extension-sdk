// Probes for the runtime contract: which stack and TLS an instance runs on, and whether shared state is shared.
// Registers no functions.

#include <atomic>
#include <cstdint>

#include "dbdcx/functions.h"

namespace {

std::atomic<uint32_t> shared_counter = 0;
thread_local uint32_t local_counter = 0;

uint32_t address(const volatile void* pointer) { return reinterpret_cast<uintptr_t>(pointer); }

}  // namespace

extern "C" {

/// Address of a local variable: tells which stack the instance runs on.
[[clang::export_name("probe_stack_address")]] uint32_t probe_stack_address() {
    volatile uint8_t marker = 0;
    const volatile void* volatile pointer = &marker;
    return address(pointer);
}

/// Address of a thread-local: tells which TLS block the instance uses.
[[clang::export_name("probe_tls_address")]] uint32_t probe_tls_address() { return address(&local_counter); }

/// Increments the thread-local counter and returns it.
[[clang::export_name("probe_tls_increment")]] uint32_t probe_tls_increment() { return ++local_counter; }

/// Increments the shared counter and returns it.
[[clang::export_name("probe_shared_increment")]] uint32_t probe_shared_increment() { return ++shared_counter; }

}  // extern "C"
