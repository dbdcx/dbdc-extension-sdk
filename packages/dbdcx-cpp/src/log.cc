#include "dbdcx/log.h"

#include "bindings.h"
#include "lower.h"

namespace dbdcx::log {

static_assert(static_cast<uint8_t>(Level::Trace) == DBDCX_RUNTIME_LOGGING_LEVEL_TRACE &&
              static_cast<uint8_t>(Level::Info) == DBDCX_RUNTIME_LOGGING_LEVEL_INFO &&
              static_cast<uint8_t>(Level::Warning) == DBDCX_RUNTIME_LOGGING_LEVEL_WARNING &&
              static_cast<uint8_t>(Level::Error) == DBDCX_RUNTIME_LOGGING_LEVEL_ERROR);

void write(Level level, std::string_view topic, std::string_view json) {
    auto topic_text = detail::lower_text(topic);
    auto json_text = detail::lower_text(json);
    dbdcx_runtime_logging_log(static_cast<dbdcx_runtime_logging_level_t>(level), &topic_text, &json_text);
}

}  // namespace dbdcx::log
