#include "memory.h"

#include <cstdlib>
#include <map>
#include <memory>
#include <mutex>

#include "lower.h"

namespace dbdcx::detail {
namespace {

/// The alignment that the runtime contract requires
constexpr size_t ALIGNMENT = 16;

struct Allocation {
    std::shared_ptr<std::byte> bytes;
    uint32_t size;
};

struct Heap {
    std::mutex mutex;
    /// By address
    std::map<uint32_t, Allocation> allocations;
};

Heap& heap() {
    // Never destroyed: the host can free memory at any time
    static Heap& heap = *new Heap();
    return heap;
}

}  // namespace

Result<Buffer> find_allocation(dbdcx_runtime_types_buffer_t buffer) {
    std::lock_guard lock(heap().mutex);
    auto& allocations = heap().allocations;
    auto found = allocations.upper_bound(buffer.offset);
    if (found != allocations.begin()) {
        const auto& [address, allocation] = *--found;
        uint32_t offset = buffer.offset - address;
        if (offset <= allocation.size && buffer.length <= allocation.size - offset) {
            return Buffer(allocation.bytes, {allocation.bytes.get() + offset, buffer.length});
        }
    }
    return fail("the host passed a buffer that is not in an allocation of the heap");
}

Result<Buffer> take_allocation(dbdcx_runtime_types_buffer_t buffer) {
    auto bytes = find_allocation(buffer);
    if (bytes) exports_dbdcx_runtime_heap_free(buffer.offset);
    return bytes;
}

}  // namespace dbdcx::detail

using namespace dbdcx::detail;

extern "C" uint32_t exports_dbdcx_runtime_heap_alloc(uint32_t size) {
    if (size > UINT32_MAX - ALIGNMENT) return 0;
    uint32_t rounded = size == 0 ? ALIGNMENT : (size + ALIGNMENT - 1) / ALIGNMENT * ALIGNMENT;
    auto* bytes = static_cast<std::byte*>(std::aligned_alloc(ALIGNMENT, rounded));
    if (!bytes) return 0;
    Allocation allocation{{bytes, std::free}, rounded};
    std::lock_guard lock(heap().mutex);
    heap().allocations.emplace(address(bytes), std::move(allocation));
    return address(bytes);
}

extern "C" void exports_dbdcx_runtime_heap_free(uint32_t address) {
    std::lock_guard lock(heap().mutex);
    heap().allocations.erase(address);
}
