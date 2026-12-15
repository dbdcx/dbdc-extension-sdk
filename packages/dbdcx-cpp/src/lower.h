#pragma once

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "bindings.h"
#include "dbdcx/buffer.h"

// Lists and strings of the bindings. The host copies what the extension passes to it, and the extension takes over what
// the host passes or returns, which is in memory of `malloc`.
namespace dbdcx::detail {

/// Addresses are those of wasm32, e.g. those of the functions of workers.
inline uint32_t address(const void* pointer) { return static_cast<uint32_t>(reinterpret_cast<uintptr_t>(pointer)); }

/// For an argument of a function of the host, which copies it during the call.
inline bindings_list_u8_t lend(const Buffer& buffer) { return {const_cast<uint8_t*>(buffer.data()), buffer.size()}; }

/// For a result of an export: the bindings free its lists after the host copied them.
inline bindings_list_u8_t give(const Buffer& buffer) {
    auto* bytes = static_cast<uint8_t*>(std::malloc(buffer.size() > 0 ? buffer.size() : 1));
    if (!bytes) std::abort();
    std::memcpy(bytes, buffer.data(), buffer.size());
    return {bytes, buffer.size()};
}

/// Takes over a list of the host: it is freed with the last buffer. An empty list has no allocation.
inline Buffer take(bindings_list_u8_t list) {
    if (list.len == 0) return Buffer();
    std::shared_ptr<const void> owner(list.ptr, std::free);
    return Buffer(std::move(owner), std::as_bytes(std::span(list.ptr, list.len)));
}

inline bindings_string_t lower_text(std::string_view text) {
    return {reinterpret_cast<uint8_t*>(const_cast<char*>(text.data())), text.size()};
}

/// Takes over a string of the host.
inline std::string take_text(bindings_string_t& text) {
    std::string copy(reinterpret_cast<const char*>(text.ptr), text.len);
    bindings_string_free(&text);
    return copy;
}

}  // namespace dbdcx::detail
