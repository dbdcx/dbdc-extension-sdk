#pragma once

#include <coroutine>
#include <cstdint>
#include <deque>
#include <exception>
#include <list>
#include <optional>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "dbdcx/error.h"

namespace dbdcx {

template <typename T> class Future;
template <typename T> class FutureSet;

namespace detail {

/// Why a call returns before it is done: `wait` of spec/current/runtime/runtime.wit, in the same order.
struct Wait {
    enum Reason : uint8_t { Turn, Http, ExternalSource, Morsel };
    Reason reason;
    /// The HTTP request or the resource
    uint32_t id = 0;

    bool operator==(const Wait&) const = default;
};

/// A node of a list that does not own its nodes: they remove themselves.
struct Link {
    Link* previous = this;
    Link* next = this;

    Link() = default;
    Link(const Link&) = delete;
    Link& operator=(const Link&) = delete;
    ~Link() { unlink(); }

    bool linked() const { return next != this; }
    void unlink();
    /// Adds this node to the end of a list.
    void append_to(Link& list);
    /// Moves all nodes of a list to this one, which is empty.
    void take(Link& list);
};

/// `co_await Suspension(waits)` suspends the call with these reasons, and goes on when the host resumed it, for one of
/// them or another one of the call. Without reasons, the call returns something else.
class Suspension : public Link {
   public:
    explicit Suspension(std::vector<Wait> waits) : waits(std::move(waits)) {}

    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> handle);
    void await_resume() const noexcept {}

    std::vector<Wait> waits;
    std::coroutine_handle<> coroutine;
};

struct PromiseBase;

/// What the promise of a coroutine in a `FutureSet` knows of the set.
class FutureSetBase {
   public:
    /// A coroutine of the set ended. Returns who waits for it.
    PromiseBase* completed(PromiseBase* promise) {
        finished_.push_back(promise);
        return std::exchange(waiting_, nullptr);
    }

   protected:
    std::deque<PromiseBase*> finished_;
    PromiseBase* waiting_ = nullptr;
};

template <typename T> struct IsResult : std::false_type {};
template <typename T> struct IsResult<Result<T>> : std::true_type {};

struct PromiseBase {
    std::coroutine_handle<> handle;
    /// Who awaits this coroutine, or the set that it is in
    PromiseBase* awaiting = nullptr;
    FutureSetBase* set = nullptr;
    /// Why it failed. Then it never goes on, wherever it is, and its owner destroys it
    std::optional<Error> error;

    /// A coroutine ended or failed. An error ends those who await it too. Returns who goes on.
    static std::coroutine_handle<> ended(PromiseBase* promise) noexcept;

    struct Final {
        bool await_ready() const noexcept { return false; }
        template <typename P> std::coroutine_handle<> await_suspend(std::coroutine_handle<P> coroutine) const noexcept {
            return ended(&coroutine.promise());
        }
        void await_resume() const noexcept {}
    };

    /// `co_await result`
    template <typename T> struct Checked {
        Result<T> result;

        bool await_ready() const noexcept { return result.has_value(); }
        template <typename P> std::coroutine_handle<> await_suspend(std::coroutine_handle<P> coroutine) {
            coroutine.promise().error = std::move(result.error());
            return ended(&coroutine.promise());
        }
        T await_resume() {
            if constexpr (!std::is_void_v<T>) return std::move(*result);
        }
    };

    std::suspend_always initial_suspend() const noexcept { return {}; }
    Final final_suspend() const noexcept { return {}; }
    void unhandled_exception() const noexcept { std::terminate(); }

    template <typename T> Checked<T> await_transform(Result<T> result) { return {std::move(result)}; }
    Checked<void> await_transform(std::unexpected<Error> error) { return {std::move(error)}; }
    template <typename A>
        requires(!IsResult<std::remove_cvref_t<A>>::value)
    A&& await_transform(A&& awaitable) {
        return std::forward<A>(awaitable);
    }
};

template <typename T> struct Promise : PromiseBase {
    std::optional<T> value;

    Future<T> get_return_object();
    void return_value(T result) { value.emplace(std::move(result)); }
    void return_value(std::unexpected<Error> failed) { error = std::move(failed.error()); }
};

template <> struct Promise<void> : PromiseBase {
    Future<void> get_return_object();
    void return_void() const noexcept {}
};

template <typename T> class Call;

}  // namespace detail

/// A coroutine of an extension. It begins when somebody awaits it, and ends with a value or an error.
///
/// `co_await` takes the value. If there is an error, the coroutine that awaits it ends with the same error, like with
/// `?` in Rust. What it has is destroyed then, like at a `return`.
///
/// A coroutine keeps references to its arguments. So await it before they are gone, e.g. in the same statement.
template <typename T> class [[nodiscard]] Future {
   public:
    using promise_type = detail::Promise<T>;

    explicit Future(promise_type& promise) : promise_(&promise) {}
    Future(Future&& other) noexcept : promise_(std::exchange(other.promise_, nullptr)) {}
    Future& operator=(Future&& other) noexcept {
        std::swap(promise_, other.promise_);
        return *this;
    }
    ~Future() {
        if (promise_) promise_->handle.destroy();
    }

    bool await_ready() const noexcept { return false; }
    template <typename P> std::coroutine_handle<> await_suspend(std::coroutine_handle<P> coroutine) noexcept {
        promise_->awaiting = &coroutine.promise();
        return promise_->handle;
    }
    T await_resume() {
        if constexpr (!std::is_void_v<T>) return std::move(*promise_->value);
    }

   private:
    friend class FutureSet<T>;
    friend class detail::Call<T>;

    promise_type* promise_;
};

/// Coroutines that run at the same time, e.g. requests that are sent ahead: their waits overlap, on one instance.
/// Workers run computations in parallel.
///
/// Five requests in flight to a server that answers in Arrow IPC, each response as it is when it is there:
///
///     FutureSet<http::Response> responses;
///     for (size_t next = 0; next < urls.size() || !responses.empty();) {
///         while (next < urls.size() && responses.size() < 5) responses.push(cx.http({.url = urls[next++]}));
///         co_await worker.yield_stream((co_await responses.next())->body);
///     }
///
/// A set that is destroyed cancels what is left in it.
template <typename T> class FutureSet : detail::FutureSetBase {
   public:
    FutureSet() = default;
    FutureSet(const FutureSet&) = delete;
    FutureSet& operator=(const FutureSet&) = delete;

    /// Adds a coroutine and runs it until it waits.
    void push(Future<T> future) {
        auto* promise = future.promise_;
        futures_.push_back(std::move(future));
        promise->set = this;
        promise->handle.resume();
    }
    /// How many there are whose value `next` did not return yet.
    size_t size() const { return futures_.size(); }
    bool empty() const { return futures_.empty(); }

    class Next {
       public:
        explicit Next(FutureSet& set) : set_(set) {}
        Next(const Next&) = delete;
        Next& operator=(const Next&) = delete;
        ~Next() {
            if (waiting_ && set_.waiting_ == waiting_) set_.waiting_ = nullptr;
        }

        bool await_ready() const noexcept { return set_.empty(); }
        template <typename P> std::coroutine_handle<> await_suspend(std::coroutine_handle<P> coroutine) {
            waiting_ = &coroutine.promise();
            if (set_.finished_.empty()) {
                set_.waiting_ = waiting_;
                return std::noop_coroutine();
            }
            auto& finished = *set_.finished_.front();
            if (!finished.error) return coroutine;
            waiting_->error = std::move(finished.error);
            return detail::PromiseBase::ended(waiting_);
        }
        std::optional<T> await_resume() {
            if (set_.empty()) return std::nullopt;
            return set_.take_finished();
        }

       private:
        FutureSet& set_;
        detail::PromiseBase* waiting_ = nullptr;
    };

    /// `co_await set.next()` is the value of the first that ends, or of one that ended before; none if the set is
    /// empty.
    Next next() { return Next(*this); }

   private:
    T take_finished() {
        auto* promise = this->finished_.front();
        this->finished_.pop_front();
        auto future = futures_.begin();
        while (future->promise_ != promise) ++future;
        T value = std::move(*future->promise_->value);
        futures_.erase(future);
        return value;
    }

    std::list<Future<T>> futures_;
};

namespace detail {

template <typename T> Future<T> Promise<T>::get_return_object() {
    handle = std::coroutine_handle<Promise>::from_promise(*this);
    return Future<T>(*this);
}

inline Future<void> Promise<void>::get_return_object() {
    handle = std::coroutine_handle<Promise>::from_promise(*this);
    return Future<void>(*this);
}

/// The coroutines of one call that wait, and which call runs on this instance.
struct CallState {
    Link suspended;

    static CallState*& current();
    /// Runs this coroutine, or those that wait. `error` ends the call.
    void run(std::coroutine_handle<> first, const PromiseBase& root);
    std::vector<Wait> waits();
};

template <typename T> struct Done {
    T value;
};
template <> struct Done<void> {};

/// What a call returns. Without reasons, a `Waiting` call has something else for the host.
using Waiting = std::vector<Wait>;
template <typename T> using Progress = std::variant<Done<T>, Waiting, Error>;

/// The call of a resource: it has one function, which is called once and may wait. Destroyed with the resource, which
/// cancels it: the coroutine releases what it owns, e.g. HTTP requests and reads.
template <typename T> class Call {
   public:
    /// Calls the function, unless its arguments are invalid.
    Progress<T> start(Result<Future<T>> future) {
        if (started_) return Error{"the function was called already"};
        started_ = true;
        if (!future) return std::move(future.error());
        future_.emplace(std::move(*future));
        return run(future_->promise_->handle);
    }

    /// A pause for the host to take output adds no reason to the list of waits.
    bool has_single_suspension() const {
        return state_.suspended.linked() && state_.suspended.next == state_.suspended.previous;
    }

    /// Continues the call that waits.
    Progress<T> resume() {
        if (!future_) return Error{"there is no call to resume"};
        return run(nullptr);
    }

   private:
    Progress<T> run(std::coroutine_handle<> first) {
        auto& promise = *future_->promise_;
        state_.run(first, promise);
        if (promise.error) return end(std::move(*promise.error));
        if (promise.handle.done()) {
            if constexpr (std::is_void_v<T>)
                return end(Done<T>());
            else
                return end(Done<T>{std::move(*promise.value)});
        }
        if (!state_.suspended.linked()) return end(Error{"a call is pending without a reason"});
        return state_.waits();
    }

    Progress<T> end(Progress<T> progress) {
        future_.reset();
        return progress;
    }

    bool started_ = false;
    CallState state_;
    /// While it waits. After the state, in which its coroutines are
    std::optional<Future<T>> future_;
};

}  // namespace detail
}  // namespace dbdcx
