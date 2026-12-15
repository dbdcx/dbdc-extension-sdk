#pragma once

#include <array>
#include <charconv>
#include <cstring>
#include <string>
#include <vector>

#include "dbdcx/functions.h"

// Shared by the test extensions in C++: settings, output of one text, the bytes that tasks and workers exchange, pages
// of the mock server and spinning.

/// The description of the functions that emit with `emit_text`: one column `text`.
inline dbdcx::Result<dbdcx::Description> text_column() {
    return dbdcx::Description::from_fields({{"text", NANOARROW_TYPE_STRING, false}});
}

/// A setting of the call, a number that is not negative.
inline dbdcx::Result<uint64_t> setting(const dbdcx::Metadata& metadata, const std::string& name) {
    auto value = metadata.setting(name.c_str());
    if (!value) return dbdcx::fail("setting " + name + " is missing");
    uint64_t number = 0;
    auto [end, error] = std::from_chars(value->data(), value->data() + value->size(), number);
    if (error != std::errc() || end != value->data() + value->size()) {
        return dbdcx::fail("setting " + name + " is no number: " + *value);
    }
    return number;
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

/// Emits one row with this text.
inline dbdcx::Future<void> emit_text(dbdcx::Worker& worker, std::string text) {
    co_await worker.emit_rows(co_await strings("text", {text}));
}

/// For the only worker of a task: emits the state of the task, which is text.
inline dbdcx::Future<dbdcx::Buffer> emit_state(const dbdcx::Buffer& state, dbdcx::Worker& worker) {
    co_await emit_text(worker, std::string(state.text()));
    co_return dbdcx::Buffer();
}
