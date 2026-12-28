#pragma once

#include <concepts>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "dbdcx/buffer.h"
#include "dbdcx/error.h"
#include "nanoarrow/nanoarrow.hpp"

// Types and values are Arrow, with nanoarrow: its functions work on what `Array` and `ArrayBuilder` return.
namespace dbdcx {

/// A field of a schema. For types with parameters, e.g. decimals, change its child of the schema with nanoarrow.
struct Field {
    std::string name;
    ArrowType type;
    bool nullable = true;
    /// E.g. `{"dbdcx:type", "JSON"}`
    std::vector<std::pair<std::string, std::string>> metadata = {};
    /// The fields of a struct, or the one of the elements of a list, which the contract calls `element`
    std::vector<Field> children = {};
};

/// A schema with these fields.
Result<nanoarrow::UniqueSchema> make_schema(const std::vector<Field>& fields);
/// The schema of an Arrow IPC stream, which need not have batches.
Result<nanoarrow::UniqueSchema> read_schema(const Buffer& stream);

/// An Arrow array with its type, which does not change anymore. Copies share it. A record batch is an array of a
/// struct, whose children are the columns.
class Array {
   public:
    /// Takes over an array of this type.
    static Result<Array> make(nanoarrow::UniqueSchema schema, nanoarrow::UniqueArray array);
    /// The record batch of an Arrow IPC stream with one batch. It uses the buffer, without a copy unless it is not
    /// aligned.
    static Result<Array> from_stream(Buffer stream);

    int64_t length() const { return data_->view->length; }
    const ArrowSchema* schema() const { return data_->schema.get(); }
    const ArrowArray* array() const { return data_->array.get(); }
    /// For the values, e.g. with `ArrowArrayViewGetIntUnsafe`.
    const ArrowArrayView* view() const { return data_->view.get(); }

    /// The columns of a record batch. A column has the length of the batch.
    int64_t columns() const { return data_->view->n_children; }
    const ArrowArrayView* column(int64_t index) const { return data_->view->children[index]; }
    /// The column with this name; null if there is none.
    const ArrowArrayView* find_column(std::string_view name) const;

    /// The record batch as an Arrow IPC stream.
    Result<Buffer> to_stream() const;
    /// A record batch with this array as its only column, of this name and with this metadata of its field, if any.
    Result<Array> as_column(const std::string& name, const char* metadata = nullptr) const;

   private:
    struct Data {
        nanoarrow::UniqueSchema schema;
        nanoarrow::UniqueArray array;
        nanoarrow::UniqueArrayView view;
    };
    explicit Array(std::shared_ptr<const Data> data) : data_(std::move(data)) {}

    std::shared_ptr<const Data> data_;
};

/// Builds an array, or a record batch column by column:
///
///     ArrayBuilder batch(co_await make_schema({{"id", NANOARROW_TYPE_INT64}, {"name", NANOARROW_TYPE_STRING}}));
///     batch.column(0).append(1);
///     batch.column(1).append("one");
///     co_await worker.yield_rows(co_await batch.finish());
///
/// A struct has a value for each of its fields:
///
///     batch.column(2).child(0).append(1);
///     batch.column(2).child(1).append("one");
///     batch.column(2).finish_element();
class ArrayBuilder {
   public:
    /// Appends values. An error, e.g. a value that does not fit the type, is returned by `finish`.
    class Appender {
       public:
        template <std::signed_integral T> void append(T value) { check(ArrowArrayAppendInt(array_, value)); }
        template <std::unsigned_integral T> void append(T value) { check(ArrowArrayAppendUInt(array_, value)); }
        void append(double value) { check(ArrowArrayAppendDouble(array_, value)); }
        void append(std::string_view value) {
            check(ArrowArrayAppendString(array_, {value.data(), static_cast<int64_t>(value.size())}));
        }
        void append(const char* value) { append(std::string_view(value)); }
        template <typename T> void append(const std::optional<T>& value) {
            if (value)
                append(*value);
            else
                append_null();
        }
        void append_null() { check(ArrowArrayAppendNull(array_, 1)); }
        /// For the values of a field of a struct, or for the elements of a list, whose index is 0. After them,
        /// `finish_element` completes the struct or the list.
        Appender child(int64_t index) { return {array_->children[index], code_}; }
        void finish_element() { check(ArrowArrayFinishElement(array_)); }
        /// For the other functions of nanoarrow, whose results go to `check`.
        ArrowArray* array() const { return array_; }
        void check(ArrowErrorCode code) {
            if (*code_ == NANOARROW_OK) *code_ = code;
        }

       private:
        friend class ArrayBuilder;
        Appender(ArrowArray* array, ArrowErrorCode* code) : array_(array), code_(code) {}

        ArrowArray* array_;
        ArrowErrorCode* code_;
    };

    explicit ArrayBuilder(nanoarrow::UniqueSchema schema);
    explicit ArrayBuilder(ArrowType type);
    ArrayBuilder(const ArrayBuilder&) = delete;
    ArrayBuilder& operator=(const ArrayBuilder&) = delete;

    /// For the values of an array that is no record batch.
    Appender values() { return {array_.get(), &code_}; }
    /// For the values of a column of a record batch.
    Appender column(int64_t index) { return {array_->children[index], &code_}; }
    /// The array. Columns must have the same number of values.
    Result<Array> finish();

   private:
    void start();

    nanoarrow::UniqueSchema schema_;
    nanoarrow::UniqueArray array_;
    ArrowErrorCode code_ = NANOARROW_OK;
};

namespace detail {

/// An Arrow IPC stream with only a schema.
Result<Buffer> schema_stream(const ArrowSchema* schema);

}  // namespace detail
}  // namespace dbdcx
