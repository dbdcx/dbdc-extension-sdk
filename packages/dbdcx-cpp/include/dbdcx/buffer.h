#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace dbdcx {

/// Bytes that do not change anymore. Copies share them. What the extension and the host exchange is a `Buffer`: the
/// shared state for workers, morsels, results, plan data and outputs. The format is up to the extension.
///
/// Those of the host are aligned to 16 bytes, so flat formats can be read in place, e.g. with `values`.
class Buffer {
   public:
    Buffer() = default;
    /// Takes over the values, as they are in memory.
    template <typename T>
        requires std::is_trivially_copyable_v<T>
    Buffer(std::vector<T> values) {
        auto owner = std::make_shared<const std::vector<T>>(std::move(values));
        bytes_ = std::as_bytes(std::span(*owner));
        owner_ = std::move(owner);
    }
    Buffer(std::string text) {
        auto owner = std::make_shared<const std::string>(std::move(text));
        bytes_ = std::as_bytes(std::span(*owner));
        owner_ = std::move(owner);
    }
    Buffer(const char* text) : Buffer(std::string(text)) {}
    /// Bytes that live as long as their owner.
    Buffer(std::shared_ptr<const void> owner, std::span<const std::byte> bytes)
        : owner_(std::move(owner)), bytes_(bytes) {}

    const uint8_t* data() const { return reinterpret_cast<const uint8_t*>(bytes_.data()); }
    size_t size() const { return bytes_.size(); }
    bool empty() const { return bytes_.empty(); }

    std::string_view text() const { return {reinterpret_cast<const char*>(bytes_.data()), bytes_.size()}; }
    /// The bytes as values of this type, without what is left at the end.
    template <typename T>
        requires std::is_trivially_copyable_v<T>
    std::span<const T> values() const {
        return {reinterpret_cast<const T*>(bytes_.data()), bytes_.size() / sizeof(T)};
    }
    /// A part of the bytes, which must be within them.
    Buffer slice(size_t offset, size_t length) const { return {owner_, bytes_.subspan(offset, length)}; }

   private:
    std::shared_ptr<const void> owner_;
    std::span<const std::byte> bytes_;
};

}  // namespace dbdcx
