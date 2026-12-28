#include "dbdcx/arrow.h"

#include <cerrno>
#include <cstring>

#include "nanoarrow/nanoarrow_ipc.hpp"

namespace dbdcx {
namespace {

/// An error of nanoarrow, whose message can be empty.
std::unexpected<Error> failed(const char* what, ArrowErrorCode code, const ArrowError& error) {
    return fail(std::string(what) + ": " + (error.message[0] ? error.message : std::strerror(code)));
}

/// A `Buffer` for nanoarrow, which releases it with the last array that uses it.
void init_shared(ArrowBuffer* shared, Buffer buffer) {
    ArrowBufferInit(shared);
    shared->data = const_cast<uint8_t*>(buffer.data());
    shared->size_bytes = shared->capacity_bytes = static_cast<int64_t>(buffer.size());
    shared->allocator = ArrowBufferDeallocator([](ArrowBufferAllocator* allocator, uint8_t*,
                                                  int64_t) { delete static_cast<Buffer*>(allocator->private_data); },
                                               new Buffer(std::move(buffer)));
}

/// An Arrow IPC stream with a schema, and a record batch if there is one.
Result<Buffer> encode(const ArrowSchema* schema, const ArrowArrayView* batch) {
    const char* what = "cannot encode an Arrow stream";
    ArrowError error{};
    nanoarrow::ipc::UniqueEncoder encoder;
    auto stream = std::make_shared<nanoarrow::UniqueBuffer>();
    nanoarrow::UniqueBuffer body;
    if (auto code = ArrowIpcEncoderInit(encoder.get())) return failed(what, code, error);
    if (auto code = ArrowIpcEncoderEncodeSchema(encoder.get(), schema, &error)) return failed(what, code, error);
    if (auto code = ArrowIpcEncoderFinalizeBuffer(encoder.get(), true, stream->get())) return failed(what, code, error);
    if (batch) {
        if (auto code = ArrowIpcEncoderEncodeSimpleRecordBatch(encoder.get(), batch, body.get(), &error)) {
            return failed(what, code, error);
        }
        if (auto code = ArrowIpcEncoderFinalizeBuffer(encoder.get(), true, stream->get())) {
            return failed(what, code, error);
        }
        if (auto code = ArrowBufferAppend(stream->get(), body->data, body->size_bytes)) {
            return failed(what, code, error);
        }
    }
    constexpr uint8_t END[] = {0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0};
    if (auto code = ArrowBufferAppend(stream->get(), END, sizeof(END))) return failed(what, code, error);
    std::span bytes((*stream)->data, static_cast<size_t>((*stream)->size_bytes));
    return Buffer(std::move(stream), std::as_bytes(bytes));
}

/// Sets the type, the name and the metadata of a schema that is only initialized, and those of its children.
Result<void> set_field(ArrowSchema* schema, const Field& field) {
    const char* what = "invalid schema";
    ArrowError error{};
    const auto children = static_cast<int64_t>(field.children.size());
    if (field.type == NANOARROW_TYPE_STRUCT) {
        if (auto code = ArrowSchemaSetTypeStruct(schema, children)) return failed(what, code, error);
    } else {
        if (auto code = ArrowSchemaSetType(schema, field.type)) return failed(what, code, error);
        if (schema->n_children != children) {
            return fail("invalid schema: the field " + field.name + " has " + std::to_string(children) +
                        " children, but its type has " + std::to_string(schema->n_children));
        }
    }
    for (int64_t i = 0; i < children; i++) {
        auto child = set_field(schema->children[i], field.children[static_cast<size_t>(i)]);
        if (!child) return child;
    }
    if (auto code = ArrowSchemaSetName(schema, field.name.c_str())) return failed(what, code, error);
    if (!field.nullable) schema->flags &= ~ARROW_FLAG_NULLABLE;
    if (field.metadata.empty()) return {};
    nanoarrow::UniqueBuffer metadata;
    if (auto code = ArrowMetadataBuilderInit(metadata.get(), nullptr)) return failed(what, code, error);
    for (const auto& [key, value] : field.metadata) {
        ArrowStringView key_view{key.data(), static_cast<int64_t>(key.size())};
        ArrowStringView value_view{value.data(), static_cast<int64_t>(value.size())};
        if (auto code = ArrowMetadataBuilderAppend(metadata.get(), key_view, value_view)) {
            return failed(what, code, error);
        }
    }
    if (auto code = ArrowSchemaSetMetadata(schema, reinterpret_cast<const char*>(metadata->data))) {
        return failed(what, code, error);
    }
    return {};
}

}  // namespace

Result<nanoarrow::UniqueSchema> make_schema(const std::vector<Field>& fields) {
    ArrowError error{};
    nanoarrow::UniqueSchema schema;
    ArrowSchemaInit(schema.get());
    if (auto code = ArrowSchemaSetTypeStruct(schema.get(), static_cast<int64_t>(fields.size()))) {
        return failed("invalid schema", code, error);
    }
    for (size_t i = 0; i < fields.size(); i++) {
        if (auto set = set_field(schema->children[i], fields[i]); !set) return std::unexpected(set.error());
    }
    return schema;
}

Result<nanoarrow::UniqueSchema> read_schema(const Buffer& stream) {
    const char* what = "invalid schema";
    ArrowError error{};
    nanoarrow::ipc::UniqueDecoder decoder;
    nanoarrow::UniqueSchema schema;
    ArrowBufferView bytes{{stream.data()}, static_cast<int64_t>(stream.size())};
    if (auto code = ArrowIpcDecoderInit(decoder.get())) return failed(what, code, error);
    if (auto code = ArrowIpcDecoderVerifyHeader(decoder.get(), bytes, &error)) return failed(what, code, error);
    if (auto code = ArrowIpcDecoderDecodeHeader(decoder.get(), bytes, &error)) return failed(what, code, error);
    if (decoder->message_type != NANOARROW_IPC_MESSAGE_TYPE_SCHEMA) return fail("the Arrow stream has no schema");
    if (auto code = ArrowIpcDecoderDecodeSchema(decoder.get(), schema.get(), &error)) return failed(what, code, error);
    return schema;
}

Result<Array> Array::make(nanoarrow::UniqueSchema schema, nanoarrow::UniqueArray array) {
    const char* what = "invalid Arrow array";
    ArrowError error{};
    // The view refers to the array, so it must not move afterwards
    auto data = std::make_shared<Data>(std::move(schema), std::move(array));
    if (auto code = ArrowArrayViewInitFromSchema(data->view.get(), data->schema.get(), &error)) {
        return failed(what, code, error);
    }
    if (auto code = ArrowArrayViewSetArray(data->view.get(), data->array.get(), &error)) {
        return failed(what, code, error);
    }
    return Array(std::move(data));
}

Result<Array> Array::from_stream(Buffer stream) {
    const char* what = "invalid Arrow stream";
    ArrowError error{};
    // A stream within a FlatBuffer can have any alignment
    if (reinterpret_cast<uintptr_t>(stream.data()) % alignof(int64_t) != 0) {
        stream = std::vector<uint8_t>(stream.data(), stream.data() + stream.size());
    }
    nanoarrow::ipc::UniqueDecoder decoder;
    if (auto code = ArrowIpcDecoderInit(decoder.get())) return failed(what, code, error);
    nanoarrow::UniqueSchema schema;
    size_t offset = 0;
    for (;;) {
        ArrowBufferView rest{{stream.data() + offset}, static_cast<int64_t>(stream.size() - offset)};
        auto code = ArrowIpcDecoderVerifyHeader(decoder.get(), rest, &error);
        if (code == ENODATA) return fail("the Arrow stream has no record batch");
        if (code) return failed(what, code, error);
        if ((code = ArrowIpcDecoderDecodeHeader(decoder.get(), rest, &error))) return failed(what, code, error);
        offset += static_cast<size_t>(decoder->header_size_bytes);
        if (decoder->body_size_bytes < 0 || static_cast<size_t>(decoder->body_size_bytes) > stream.size() - offset) {
            return fail("the Arrow stream is too short");
        }
        auto body = static_cast<size_t>(decoder->body_size_bytes);
        if (decoder->message_type == NANOARROW_IPC_MESSAGE_TYPE_SCHEMA && !schema->release) {
            if ((code = ArrowIpcDecoderDecodeSchema(decoder.get(), schema.get(), &error)) ||
                (code = ArrowIpcDecoderSetEndianness(decoder.get(), decoder->endianness)) ||
                (code = ArrowIpcDecoderSetSchema(decoder.get(), schema.get(), &error))) {
                return failed(what, code, error);
            }
        } else if (decoder->message_type == NANOARROW_IPC_MESSAGE_TYPE_RECORD_BATCH && schema->release) {
            nanoarrow::UniqueBuffer source, shared;
            init_shared(source.get(), stream.slice(offset, body));
            if ((code = ArrowSharedBufferInit(shared.get(), source.get()))) return failed(what, code, error);
            nanoarrow::UniqueArray array;
            code = ArrowIpcDecoderDecodeArrayFromShared(decoder.get(), shared.get(), -1, array.get(),
                                                        NANOARROW_VALIDATION_LEVEL_FULL, &error);
            if (code) return failed(what, code, error);
            return make(std::move(schema), std::move(array));
        } else {
            return fail("the Arrow stream has an unexpected message");
        }
        offset += body;
    }
}

const ArrowArrayView* Array::find_column(std::string_view name) const {
    for (int64_t i = 0; i < columns(); i++) {
        if (name == schema()->children[i]->name) return column(i);
    }
    return nullptr;
}

Result<Buffer> Array::to_stream() const { return encode(schema(), view()); }

Result<Array> Array::as_column(const std::string& name, const char* metadata) const {
    const char* what = "invalid column";
    ArrowError error{};
    nanoarrow::UniqueSchema schema;
    nanoarrow::UniqueArray batch;
    ArrowSchemaInit(schema.get());
    if (auto code = ArrowSchemaSetTypeStruct(schema.get(), 1)) return failed(what, code, error);
    ArrowSchemaRelease(schema->children[0]);
    if (auto code = ArrowSchemaDeepCopy(this->schema(), schema->children[0])) return failed(what, code, error);
    if (auto code = ArrowSchemaSetName(schema->children[0], name.c_str())) return failed(what, code, error);
    if (metadata) {
        if (auto code = ArrowSchemaSetMetadata(schema->children[0], metadata)) return failed(what, code, error);
    }
    if (auto code = ArrowArrayInitFromType(batch.get(), NANOARROW_TYPE_STRUCT)) return failed(what, code, error);
    if (auto code = ArrowArrayAllocateChildren(batch.get(), 1)) return failed(what, code, error);
    // Shares the array, which this one still owns
    auto* child = batch->children[0];
    *child = *array();
    child->private_data = new Array(*this);
    child->release = [](ArrowArray* array) {
        delete static_cast<Array*>(array->private_data);
        array->release = nullptr;
    };
    batch->length = length();
    batch->null_count = 0;
    return make(std::move(schema), std::move(batch));
}

ArrayBuilder::ArrayBuilder(nanoarrow::UniqueSchema schema) : schema_(std::move(schema)) { start(); }

ArrayBuilder::ArrayBuilder(ArrowType type) {
    code_ = ArrowSchemaInitFromType(schema_.get(), type);
    if (code_ == NANOARROW_OK) start();
}

void ArrayBuilder::start() {
    code_ = ArrowArrayInitFromSchema(array_.get(), schema_.get(), nullptr);
    if (code_ == NANOARROW_OK) code_ = ArrowArrayStartAppending(array_.get());
}

Result<Array> ArrayBuilder::finish() {
    ArrowError error{};
    if (code_) return failed("cannot build an Arrow array", code_, error);
    if (array_->n_children > 0 && array_->length == 0 && schema_->format == std::string_view("+s")) {
        array_->length = array_->children[0]->length;
        for (int64_t i = 1; i < array_->n_children; i++) {
            if (array_->children[i]->length != array_->length) return fail("the columns have different lengths");
        }
    }
    if (auto code = ArrowArrayFinishBuildingDefault(array_.get(), &error)) {
        return failed("cannot build an Arrow array", code, error);
    }
    return Array::make(std::move(schema_), std::move(array_));
}

namespace detail {

Result<Buffer> schema_stream(const ArrowSchema* schema) { return encode(schema, nullptr); }

}  // namespace detail
}  // namespace dbdcx
