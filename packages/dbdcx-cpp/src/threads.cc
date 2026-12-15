// The thread handshake of the runtime contract. Its functions are core exports and not in an interface: they run before
// an instance has a stack and thread-locals of its own.

#include <pthread.h>

#include <cstdint>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace {

struct Threads {
    std::mutex mutex;
    /// Reserved threads by handle - 1
    std::vector<std::optional<pthread_t>> threads;
};

Threads& reserved() {
    static Threads& threads = *new Threads();
    return threads;
}

}  // namespace

/// Reserves a thread: wasi-libc's pthread_create calls `wasi.thread-spawn`, which the host intercepts. The thread
/// function only runs at shutdown, when the host calls `wasi_thread_start`, and returns right away.
extern "C" [[clang::export_name("dbdcx_thread_create")]] uint32_t dbdcx_thread_create(uint32_t stack_bytes) {
    pthread_attr_t attributes;
    pthread_attr_init(&attributes);
    pthread_t thread;
    bool created = pthread_attr_setstacksize(&attributes, stack_bytes) == 0 &&
                   pthread_create(&thread, &attributes, [](void*) -> void* { return nullptr; }, nullptr) == 0;
    pthread_attr_destroy(&attributes);
    if (!created) return 0;
    std::lock_guard lock(reserved().mutex);
    reserved().threads.push_back(thread);
    return static_cast<uint32_t>(reserved().threads.size());
}

/// Joins a reserved thread after the host ran its exit path; returns 0 on success.
extern "C" [[clang::export_name("dbdcx_thread_join")]] uint32_t dbdcx_thread_join(uint32_t handle) {
    std::optional<pthread_t> thread;
    {
        std::lock_guard lock(reserved().mutex);
        auto& threads = reserved().threads;
        if (handle == 0 || handle > threads.size()) return 1;
        thread = std::exchange(threads[handle - 1], std::nullopt);
    }
    return thread && pthread_join(*thread, nullptr) == 0 ? 0 : 1;
}
