#pragma once

#include <expected>
#include <string>
#include <utility>

namespace dbdcx {

/// An expected failure: the host gets the message as `failed`. The SDK is built without exceptions.
struct Error {
    std::string message;
};

/// A value or an error. In a coroutine, `co_await` takes the value, or ends the coroutine with the error.
template <typename T> using Result = std::expected<T, Error>;

/// An error, for `return fail("…")` in a function with a `Result`, and `co_await fail("…")` in a coroutine.
inline std::unexpected<Error> fail(std::string message) { return std::unexpected(Error{std::move(message)}); }

}  // namespace dbdcx
