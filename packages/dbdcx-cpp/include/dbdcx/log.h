#pragma once

#include <cstdint>
#include <string_view>

/// The log of the host (`dbdcx:runtime/logging`): events for those who run the host. They are not for users, who get
/// the error of a call and the status of its reports. The host adds what it knows, e.g. the time, the function and the
/// call. An event has a topic, what happened, and a JSON object, what there is to know about it:
///
///     dbdcx::log::warning("request-retried", std::format(R"({{"status": {}}})", status));
namespace dbdcx::log {

/// How severe an event is.
enum class Level : uint8_t {
    /// Details for debugging, which the host keeps only if a setting asks for them.
    Trace,
    /// Purely informational, e.g. what a call is going to read.
    Info,
    /// Something unexpected that the extension got over, e.g. a request that it retried.
    Warning,
    /// Why something failed, with what is not for users, e.g. the body of an error response.
    Error,
};

/// Adds an event to the log of the host. It never fails: the host logs invalid JSON as a string.
void write(Level level, std::string_view topic, std::string_view json);

inline void trace(std::string_view topic, std::string_view json) { write(Level::Trace, topic, json); }
inline void info(std::string_view topic, std::string_view json) { write(Level::Info, topic, json); }
inline void warning(std::string_view topic, std::string_view json) { write(Level::Warning, topic, json); }
inline void error(std::string_view topic, std::string_view json) { write(Level::Error, topic, json); }

}  // namespace dbdcx::log
