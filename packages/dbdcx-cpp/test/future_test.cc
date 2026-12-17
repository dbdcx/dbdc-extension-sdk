// Coroutines of a call, natively: the tests are the host, which resumes the call.

#include "dbdcx/future.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

#include "dbdcx/buffer.h"

using namespace dbdcx;
using detail::Call;
using detail::Done;
using detail::Progress;
using detail::Suspension;
using detail::Wait;

#define CHECK(condition)                                                     \
    if (!(condition)) {                                                      \
        std::fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #condition); \
        std::abort();                                                        \
    }

namespace {

/// Counts itself while it lives.
struct Counted {
    static inline int live = 0;
    Counted() { live++; }
    Counted(const Counted&) { live++; }
    ~Counted() { live--; }
};

/// Requests of a host that answers them only when a test says so.
struct Requests {
    std::vector<uint32_t> answered;

    /// Like the functions of `http`: asks, waits and asks again.
    Future<uint32_t> get(uint32_t id) {
        Counted counted;
        while (std::ranges::find(answered, id) == answered.end()) co_await Suspension({{Wait::Http, id}});
        co_return id;
    }
    Future<uint32_t> fail_after(uint32_t id) {
        co_await get(id);
        co_return fail("request " + std::to_string(id));
    }
};

template <typename T> std::vector<uint32_t> requests(const Progress<T>& progress) {
    const auto* waiting = std::get_if<detail::Waiting>(&progress);
    CHECK(waiting);
    std::vector<uint32_t> ids;
    for (const auto& wait : *waiting) ids.push_back(wait.id);
    std::ranges::sort(ids);
    return ids;
}

template <typename T> T done(Progress<T> progress) {
    CHECK(std::holds_alternative<Done<T>>(progress));
    return std::get<Done<T>>(std::move(progress)).value;
}

template <typename T> std::string failed(const Progress<T>& progress) {
    CHECK(std::holds_alternative<Error>(progress));
    return std::get<Error>(progress).message;
}

using Ids = std::vector<uint32_t>;

Future<uint32_t> yields_once(uint32_t value) {
    co_await Suspension({{Wait::Turn}});
    co_return value;
}

Future<uint32_t> pause_for_output() {
    co_await Suspension({});
    co_return 0;
}

Future<uint32_t> wait_for_morsel() {
    FutureSet<uint32_t> set;
    set.push(pause_for_output());
    co_await Suspension({{Wait::Morsel}});
    co_await Suspension({{Wait::Morsel}});
    co_return 1;
}

void a_pause_adds_a_suspension_without_a_wait_reason() {
    Call<uint32_t> call;
    CHECK(std::get<detail::Waiting>(call.start(wait_for_morsel())) == detail::Waiting{{Wait::Morsel}});
    CHECK(!call.has_single_suspension());
    CHECK(std::get<detail::Waiting>(call.resume()) == detail::Waiting{{Wait::Morsel}});
    CHECK(call.has_single_suspension());
    CHECK(done(call.resume()) == 1);
}

void a_function_is_called_once() {
    Call<uint32_t> call;
    failed(call.resume());
    CHECK(std::get<detail::Waiting>(call.start(yields_once(1))) == detail::Waiting{{Wait::Turn}});
    failed(call.start(yields_once(2)));
    CHECK(done(call.resume()) == 1);
    failed(call.resume());
    failed(call.start(yields_once(2)));
}

void a_call_waits_again_if_it_is_resumed_early() {
    Requests host;
    Call<uint32_t> call;
    CHECK(requests(call.start(host.get(1))) == Ids{1});
    CHECK(requests(call.resume()) == Ids{1});
    host.answered = {1};
    CHECK(done(call.resume()) == 1);
}

Future<Ids> get_all(Requests& host, uint32_t count, size_t ahead) {
    FutureSet<uint32_t> set;
    Ids ids;
    for (uint32_t next = 1; next <= count || !set.empty();) {
        while (next <= count && set.size() < ahead) set.push(host.get(next++));
        ids.push_back(*co_await set.next());
    }
    CHECK(!co_await set.next());
    co_return ids;
}

void a_set_goes_on_with_whatever_is_ready() {
    Requests host;
    Call<Ids> call;
    CHECK(requests(call.start(get_all(host, 4, 3))) == (Ids{1, 2, 3}));
    host.answered.push_back(2);
    CHECK(requests(call.resume()) == (Ids{1, 3, 4}));
    // Two at the same time
    host.answered.insert(host.answered.end(), {1, 4});
    CHECK(requests(call.resume()) == Ids{3});
    host.answered.push_back(3);
    CHECK(done(call.resume()) == (Ids{2, 1, 4, 3}));
    CHECK(Counted::live == 0);
}

void a_set_has_what_ended_at_once() {
    Requests host{{1, 2, 3}};
    Call<Ids> call;
    CHECK(done(call.start(get_all(host, 3, 2))) == (Ids{1, 2, 3}));
}

Future<uint32_t> first_of(Requests& host, Ids ids) {
    {
        FutureSet<uint32_t> set;
        for (auto id : ids) set.push(host.get(id));
        auto first = co_await set.next();
        CHECK(Counted::live == static_cast<int>(ids.size()) - 1);
        host.answered = {*first};
    }
    CHECK(Counted::live == 0);
    co_return co_await host.get(9);
}

void a_call_does_not_wait_for_what_it_destroyed() {
    Requests host;
    Call<uint32_t> call;
    CHECK(requests(call.start(first_of(host, {1, 2, 3}))) == (Ids{1, 2, 3}));
    // All of them have an answer, but the first one destroys the others before they go on
    host.answered = {1, 2, 3};
    CHECK(requests(call.resume()) == Ids{9});
    host.answered = {9};
    CHECK(done(call.resume()) == 9);
}

Future<uint32_t> never_after(Future<uint32_t> future, bool& went_on) {
    Counted counted;
    auto value = co_await future;
    went_on = true;
    co_return value;
}

void an_error_ends_everyone_who_awaits_it() {
    Requests host;
    bool went_on = false;
    Call<uint32_t> call;
    CHECK(requests(call.start(never_after(never_after(host.fail_after(1), went_on), went_on))) == Ids{1});
    CHECK(Counted::live == 3);
    host.answered = {1};
    CHECK(failed(call.resume()) == "request 1");
    CHECK(!went_on && Counted::live == 0);
    failed(call.resume());
}

Future<uint32_t> set_with_error(Requests& host, bool wait_first) {
    FutureSet<uint32_t> set;
    set.push(host.fail_after(1));
    set.push(host.get(2));
    if (wait_first) co_await host.get(3);
    uint32_t sum = 0;
    while (auto id = co_await set.next()) sum += *id;
    co_return sum;
}

void an_error_in_a_set_ends_who_asks_for_it() {
    for (bool wait_first : {false, true}) {
        Requests host;
        Call<uint32_t> call;
        call.start(set_with_error(host, wait_first));
        host.answered = {1};
        auto progress = call.resume();
        if (wait_first) {
            // Nobody asked for it yet
            CHECK(requests(progress) == (Ids{2, 3}));
            host.answered.push_back(3);
            progress = call.resume();
        }
        CHECK(failed(progress) == "request 1");
        CHECK(Counted::live == 0);
    }
}

Result<int> parse(bool valid) {
    if (!valid) return fail("invalid");
    return 7;
}

Future<int> checked(bool valid) {
    Counted counted;
    co_return co_await parse(valid) + 1;
}

Future<void> fails_without_a_value() {
    co_await fail("nothing");
    CHECK(false);
}

void a_result_is_a_value_or_ends_the_coroutine() {
    CHECK(done(Call<int>().start(checked(true))) == 8);
    CHECK(failed(Call<int>().start(checked(false))) == "invalid");
    CHECK(failed(Call<void>().start(fails_without_a_value())) == "nothing");
    CHECK(Counted::live == 0);
}

void destroying_a_call_cancels_it() {
    Requests host;
    {
        Call<Ids> call;
        call.start(get_all(host, 4, 3));
        CHECK(Counted::live == 3);
    }
    CHECK(Counted::live == 0);
    // Never started
    {
        auto future = host.get(1);
    }
    CHECK(Counted::live == 0);
}

struct Forever {
    bool await_ready() { return false; }
    void await_suspend(std::coroutine_handle<>) {}
    void await_resume() {}
};

Future<void> waits_for_nothing() { co_await Forever(); }

void a_call_must_wait_for_the_host() {
    CHECK(failed(Call<void>().start(waits_for_nothing())) == "a call is pending without a reason");
}

void buffers_share_their_bytes() {
    Buffer numbers = std::vector<uint32_t>{1, 2, 3};
    Buffer rest = numbers.slice(4, 8);
    CHECK(rest.data() == numbers.data() + 4);
    numbers = "text";
    CHECK(rest.values<uint32_t>().size() == 2 && rest.values<uint32_t>()[1] == 3);
    CHECK(numbers.text() == "text" && Buffer().empty());
}

}  // namespace

int main() {
    a_function_is_called_once();
    a_pause_adds_a_suspension_without_a_wait_reason();
    a_call_waits_again_if_it_is_resumed_early();
    a_set_goes_on_with_whatever_is_ready();
    a_set_has_what_ended_at_once();
    a_call_does_not_wait_for_what_it_destroyed();
    an_error_ends_everyone_who_awaits_it();
    an_error_in_a_set_ends_who_asks_for_it();
    a_result_is_a_value_or_ends_the_coroutine();
    destroying_a_call_cancels_it();
    a_call_must_wait_for_the_host();
    buffers_share_their_bytes();
}
