#pragma once

#include <cstdint>
#include <string_view>
#include <vector>

#include "bindings.h"
#include "dbdcx/buffer.h"

// Arguments and results for the bindings. Nothing is copied: what they refer to must live until the host is done.
namespace dbdcx::detail {

/// Addresses are those of wasm32.
inline uint32_t address(const void* pointer) { return static_cast<uint32_t>(reinterpret_cast<uintptr_t>(pointer)); }

inline dbdcx_runtime_types_buffer_t lower(const Buffer& buffer) {
    return {address(buffer.data()), static_cast<uint32_t>(buffer.size())};
}

/// For the host to write into.
inline dbdcx_runtime_types_buffer_t lower(std::vector<uint8_t>& bytes) {
    return {address(bytes.data()), static_cast<uint32_t>(bytes.size())};
}

inline bindings_string_t lower_text(std::string_view text) {
    return {reinterpret_cast<uint8_t*>(const_cast<char*>(text.data())), text.size()};
}

}  // namespace dbdcx::detail
