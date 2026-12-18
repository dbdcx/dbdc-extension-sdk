#pragma once

#include <array>
#include <cstring>
#include <string>
#include <vector>

#include "dbdcx/functions.h"

// Shared by the test extensions in C++: numbers as arguments, output of one text, the bytes that tasks and workers
// exchange, pages of the mock server and spinning.

/// The description of the functions that emit with `emit_text`: one column `text`.
inline dbdcx::Result<dbdcx::Description> text_column() {
    return dbdcx::Description::from_fields({{"text", NANOARROW_TYPE_STRING, false}});
}

/// The BigInt argument at this position of the call, a number that is not negative.
inline dbdcx::Result<uint64_t> number(const dbdcx::Metadata& metadata, size_t position) {
    auto value = metadata.integer_argument(position);
    if (!value) return std::unexpected(std::move(value.error()));
    if (*value < 0) return dbdcx::fail("argument " + std::to_string(position + 1) + " is negative");
    return static_cast<uint64_t>(*value);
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

/// Match the nullability declared by describe_call, including for non-null text columns.
inline dbdcx::Result<dbdcx::Array> strings(const std::string& column,
                                           const std::vector<std::optional<std::string_view>>& values,
                                           bool nullable = false) {
    auto schema = dbdcx::make_schema({{column, NANOARROW_TYPE_STRING, nullable}});
    if (!schema) return std::unexpected(std::move(schema.error()));
    dbdcx::ArrayBuilder builder(std::move(*schema));
    for (const auto& value : values) builder.column(0).append(value);
    return builder.finish();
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
