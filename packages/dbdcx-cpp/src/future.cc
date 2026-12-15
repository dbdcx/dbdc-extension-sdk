#include "dbdcx/future.h"

namespace dbdcx::detail {

void Link::unlink() {
    previous->next = next;
    next->previous = previous;
    previous = next = this;
}

void Link::append_to(Link& list) {
    previous = list.previous;
    next = &list;
    previous->next = next->previous = this;
}

void Link::take(Link& list) {
    append_to(list);
    list.unlink();
}

void Suspension::await_suspend(std::coroutine_handle<> handle) {
    coroutine = handle;
    append_to(CallState::current()->suspended);
}

std::coroutine_handle<> PromiseBase::ended(PromiseBase* promise) noexcept {
    for (;;) {
        PromiseBase* next = promise->set ? promise->set->completed(promise) : promise->awaiting;
        if (!next) return std::noop_coroutine();
        if (!promise->error) return next->handle;
        next->error = std::move(promise->error);
        promise = next;
    }
}

CallState*& CallState::current() {
    static thread_local CallState* current = nullptr;
    return current;
}

void CallState::run(std::coroutine_handle<> first, const PromiseBase& root) {
    CallState* outer = std::exchange(current(), this);
    if (first) {
        first.resume();
    } else {
        // The host does not say what happened, so each looks for itself. Those that wait again are not in this list
        Link resumed;
        resumed.take(suspended);
        while (resumed.linked() && !root.error && !root.handle.done()) {
            auto& suspension = static_cast<Suspension&>(*resumed.next);
            suspension.unlink();
            suspension.coroutine.resume();
        }
        // What is left after an error unlinks itself here, and is destroyed with the call
    }
    current() = outer;
}

std::vector<Wait> CallState::waits() {
    std::vector<Wait> waits;
    for (Link* link = suspended.next; link != &suspended; link = link->next) {
        auto& reasons = static_cast<Suspension*>(link)->waits;
        waits.insert(waits.end(), reasons.begin(), reasons.end());
    }
    return waits;
}

}  // namespace dbdcx::detail
