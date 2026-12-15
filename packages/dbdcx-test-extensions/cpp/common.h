#pragma once

#include <array>
#include <cstring>
#include <string>
#include <vector>

#include "dbdcx/functions.h"

// Shared by the test extensions in C++: settings, descriptions without columns, the bytes that tasks and workers
// exchange, pages of the mock server and spinning.

/// The description of the functions whose output is plain bytes for the tests, not Arrow.
inline dbdcx::Result<dbdcx::Description> no_columns() { return dbdcx::Description::from_fields({}); }

/// A setting of the call, which must not be negative.
inline dbdcx::Result<uint64_t> setting(const dbdcx::Metadata& metadata, const std::string& name) {
    auto value = metadata.setting_int(name);
    if (!value) return dbdcx::fail("setting " + name + " is missing");
    if (*value < 0) return dbdcx::fail("setting " + name + " is negative");
    return static_cast<uint64_t>(*value);
}

/// For the only worker of a task: emits the state of the task as it is.
inline dbdcx::Future<dbdcx::Buffer> emit_state(const dbdcx::Buffer& state, dbdcx::Worker& worker) {
    co_await worker.consume_output(state);
    co_return dbdcx::Buffer();
}

/// Numbers as the state, a morsel or the result of a worker.
template <typename... Numbers> dbdcx::Buffer to_bytes(Numbers... numbers) {
    return std::vector<uint64_t>{static_cast<uint64_t>(numbers)...};
}

/// The numbers in these bytes, of which there must be this many.
template <size_t N> dbdcx::Result<std::array<uint64_t, N>> from_bytes(const dbdcx::Buffer& bytes) {
    std::array<uint64_t, N> numbers;
    if (bytes.size() != sizeof(numbers)) return dbdcx::fail("the bytes are not " + std::to_string(N) + " numbers");
    std::memcpy(numbers.data(), bytes.data(), sizeof(numbers));
    return numbers;
}

/// A morsel for each of the numbers from 0.
inline std::vector<dbdcx::Buffer> number_morsels(uint64_t count) {
    std::vector<dbdcx::Buffer> morsels;
    for (uint64_t number = 0; number < count; number++) morsels.push_back(to_bytes(number));
    return morsels;
}

/// Spins until the host wants its thread back.
inline void spin_until_yield_requested(const dbdcx::HostContext& cx) {
    while (!cx.should_yield()) {
    }
}

/// Fetches a page of the mock server.
inline dbdcx::Future<std::string> fetch_page(const dbdcx::HostContext& cx, uint64_t page) {
    auto number = std::to_string(page);
    auto response = co_await cx.http({.url = "http://mock/pages/" + number});
    if (response.status != 200) co_return dbdcx::fail("page " + number + ": HTTP " + std::to_string(response.status));
    co_return std::string(response.body.text());
}

/// A record batch with these strings as its only column.
inline dbdcx::Result<dbdcx::Array> strings(const std::string& column,
                                           const std::vector<std::optional<std::string_view>>& values) {
    dbdcx::ArrayBuilder builder(NANOARROW_TYPE_STRING);
    for (const auto& value : values) builder.values().append(value);
    return builder.finish().and_then([&](const dbdcx::Array& array) { return array.as_column(column); });
}
