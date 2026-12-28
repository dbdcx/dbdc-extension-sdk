#include "dbdcx/model.h"

namespace dbdcx {
namespace {

Buffer part(const Buffer& bytes, const flatbuffers::Vector<uint8_t>& vector) {
    return bytes.slice(static_cast<size_t>(vector.data() - bytes.data()), vector.size());
}

std::string text(const flatbuffers::String* string) { return string ? string->str() : std::string(); }

std::unexpected<Error> invalid(size_t position, const char* problem) {
    return fail("argument " + std::to_string(position + 1) + " " + problem);
}

/// The first value of a string column.
std::optional<std::string> string_value(const ArrowArrayView* column) {
    if (!column || column->storage_type != NANOARROW_TYPE_STRING) return std::nullopt;
    if (column->length == 0 || ArrowArrayViewIsNull(column, 0)) return std::nullopt;
    auto value = ArrowArrayViewGetStringUnsafe(column, 0);
    return std::string(value.data, static_cast<size_t>(value.size_bytes));
}

}  // namespace

Result<Description> Description::from_fields(const std::vector<Field>& columns) {
    auto schema = make_schema(columns);
    if (!schema) return std::unexpected(std::move(schema.error()));
    return from_schema(schema->get());
}

Result<Description> Description::from_schema(const ArrowSchema* schema) {
    return detail::schema_stream(schema).transform([](Buffer stream) { return Description{std::move(stream)}; });
}

Result<Description> Description::scalar(ArrowType result) { return from_fields({{detail::RESULT, result}}); }

Buffer detail::encode(const Description& description) {
    flatbuffers::FlatBufferBuilder builder;
    auto schema = builder.CreateVector(description.schema.data(), description.schema.size());
    std::vector<flatbuffers::Offset<functions::InputDescriptor>> inputs;
    for (const auto& input : description.inputs) {
        inputs.push_back(functions::CreateInputDescriptor(builder, input.mode, input.is_serial));
    }
    std::vector<flatbuffers::Offset<functions::MetricDescriptor>> metrics;
    for (const auto& metric : description.metrics) {
        auto name = builder.CreateString(metric.name);
        auto unit = builder.CreateString(metric.unit);
        metrics.push_back(functions::CreateMetricDescriptor(builder, metric.id, name, unit, metric.kind));
    }
    auto inputs_vector = builder.CreateVector(inputs);
    auto metrics_vector = builder.CreateVector(metrics);
    flatbuffers::Offset<flatbuffers::Vector<uint8_t>> plan_data;
    if (description.plan_data) {
        plan_data = builder.CreateVector(description.plan_data->data(), description.plan_data->size());
    }
    flatbuffers::Offset<functions::FederationDescription> federation;
    if (description.federation) {
        flatbuffers::Offset<functions::QualifiedName> name;
        if (const auto& q = description.federation->qualified_name) {
            name = functions::CreateQualifiedName(builder, q->database ? builder.CreateString(*q->database) : 0,
                                                  q->schema ? builder.CreateString(*q->schema) : 0,
                                                  builder.CreateString(q->table));
        }
        flatbuffers::Offset<flatbuffers::Vector<flatbuffers::Offset<flatbuffers::String>>> properties;
        if (const auto& names = description.federation->target_properties) {
            properties = builder.CreateVectorOfStrings(*names);
        }
        federation = functions::CreateFederationDescription(
            builder, builder.CreateString(description.federation->dialect), name, properties);
    }
    builder.Finish(functions::CreateDescription(builder, schema, inputs_vector, metrics_vector, plan_data,
                                                description.progress, federation));
    return std::vector<uint8_t>(builder.GetBufferPointer(), builder.GetBufferPointer() + builder.GetSize());
}

Result<Metadata> Metadata::parse(Buffer bytes) {
    flatbuffers::Verifier verifier(bytes.data(), bytes.size());
    if (!functions::VerifyMetadataBuffer(verifier)) return fail("invalid metadata");
    if (auto* request = functions::GetMetadata(bytes.data())->federation()) {
        auto* table = request->table_name()->table();
        if (!table || !table->size()) return fail("missing federation table name");
    }
    return Metadata(std::move(bytes));
}

std::optional<FederationMetadata> Metadata::federation() const {
    const auto* request = root()->federation();
    if (!request) return std::nullopt;
    const auto* name = request->table_name();
    QualifiedName table;
    if (name->database()) table.database = name->database()->str();
    if (name->schema()) table.schema = name->schema()->str();
    table.table = name->table()->str();
    return FederationMetadata{std::move(table)};
}

std::optional<Buffer> Metadata::result_schema() const {
    const auto* schema = root()->result_schema();
    return schema ? std::optional(part(bytes_, *schema)) : std::nullopt;
}

std::string_view Metadata::name() const { return root()->name() ? root()->name()->string_view() : std::string_view(); }

std::optional<Buffer> Metadata::plan_data() const {
    const auto* data = root()->plan_data();
    return data ? std::optional(part(bytes_, *data)) : std::nullopt;
}

std::optional<std::vector<uint32_t>> Metadata::projection() const {
    const auto* columns = root()->projection();
    return columns ? std::optional(std::vector<uint32_t>(columns->begin(), columns->end())) : std::nullopt;
}

Result<const functions::Argument*> Metadata::argument(size_t position) const {
    const auto* arguments = root()->arguments();
    if (!arguments || position >= arguments->size()) return invalid(position, "is missing");
    return arguments->Get(static_cast<flatbuffers::uoffset_t>(position));
}

Result<std::string> Metadata::string_argument(size_t position) const {
    auto value = optional_string_argument(position);
    if (!value) return std::unexpected(std::move(value.error()));
    if (!*value) return invalid(position, "must be a string that is not NULL");
    return std::move(**value);
}

Result<std::optional<std::string>> Metadata::optional_string_argument(size_t position) const {
    auto constant = this->constant(position);
    if (!constant) return std::unexpected(std::move(constant.error()));
    const auto* column = constant->first.column(constant->second);
    if (column->storage_type != NANOARROW_TYPE_STRING) return invalid(position, "must be a string");
    return string_value(column);
}

Result<int64_t> Metadata::integer_argument(size_t position) const {
    auto value = optional_integer_argument(position);
    if (!value) return std::unexpected(std::move(value.error()));
    if (!*value) return invalid(position, "must be an integer that is not NULL");
    return **value;
}

Result<std::optional<int64_t>> Metadata::optional_integer_argument(size_t position) const {
    auto constant = this->constant(position);
    if (!constant) return std::unexpected(std::move(constant.error()));
    const auto* column = constant->first.column(constant->second);
    switch (column->storage_type) {
        case NANOARROW_TYPE_INT8:
        case NANOARROW_TYPE_INT16:
        case NANOARROW_TYPE_INT32:
        case NANOARROW_TYPE_INT64:
        case NANOARROW_TYPE_UINT8:
        case NANOARROW_TYPE_UINT16:
        case NANOARROW_TYPE_UINT32:
            break;
        default:
            return invalid(position, "must be an integer");
    }
    if (column->length == 0 || ArrowArrayViewIsNull(column, 0)) return std::nullopt;
    return ArrowArrayViewGetIntUnsafe(column, 0);
}

Result<double> Metadata::float_argument(size_t position) const {
    auto value = optional_float_argument(position);
    if (!value) return std::unexpected(std::move(value.error()));
    if (!*value) return invalid(position, "must be a number that is not NULL");
    return **value;
}

Result<std::optional<double>> Metadata::optional_float_argument(size_t position) const {
    auto constant = this->constant(position);
    if (!constant) return std::unexpected(std::move(constant.error()));
    const auto* column = constant->first.column(constant->second);
    if (column->storage_type != NANOARROW_TYPE_DOUBLE && column->storage_type != NANOARROW_TYPE_FLOAT) {
        return invalid(position, "must be a double or a float");
    }
    if (column->length == 0 || ArrowArrayViewIsNull(column, 0)) return std::nullopt;
    return ArrowArrayViewGetDoubleUnsafe(column, 0);
}

Result<bool> Metadata::boolean_argument(size_t position) const {
    auto value = optional_boolean_argument(position);
    if (!value) return std::unexpected(std::move(value.error()));
    if (!*value) return invalid(position, "must be a boolean that is not NULL");
    return **value;
}

Result<std::optional<bool>> Metadata::optional_boolean_argument(size_t position) const {
    auto constant = this->constant(position);
    if (!constant) return std::unexpected(std::move(constant.error()));
    const auto* column = constant->first.column(constant->second);
    if (column->storage_type != NANOARROW_TYPE_BOOL) return invalid(position, "must be a boolean");
    if (column->length == 0 || ArrowArrayViewIsNull(column, 0)) return std::nullopt;
    return ArrowArrayViewGetIntUnsafe(column, 0) != 0;
}

Result<std::pair<Array, const ArrowArrayView*>> Metadata::constant_argument(size_t position) const {
    auto constant = this->constant(position);
    if (!constant) return std::unexpected(std::move(constant.error()));
    const auto* column = constant->first.column(constant->second);
    return std::pair(std::move(constant->first), column);
}

Result<std::pair<Array, int64_t>> Metadata::constant(size_t position) const {
    auto argument = this->argument(position);
    if (!argument) return std::unexpected(std::move(argument.error()));
    const auto* scalar = (*argument)->data_as_ScalarArgument();
    if (!scalar) return invalid(position, "is not a scalar");
    if (scalar->source() != functions::ArgumentSource::Metadata || !scalar->value_available()) {
        return invalid(position, "must be known when the query is planned");
    }
    const auto* stream = root()->scalar_arguments();
    if (!stream) return invalid(position, "has no value");
    auto values = Array::from_stream(part(bytes_, *stream));
    if (!values) return std::unexpected(std::move(values.error()));
    if (scalar->field() >= values->columns()) return invalid(position, "has no value");
    return std::pair(std::move(*values), static_cast<int64_t>(scalar->field()));
}

Result<std::vector<ExternalSource>> Metadata::external_sources(size_t position) const {
    auto argument = this->argument(position);
    if (!argument) return std::unexpected(std::move(argument.error()));
    const auto* external = (*argument)->data_as_ExternalSourceArgument();
    const auto* set = external ? external->source_set() : nullptr;
    if (!set) return invalid(position, "is not an external source");
    if (!set->sources()) return invalid(position, "has sources that are not known yet");
    std::vector<ExternalSource> sources;
    for (const auto* source : *set->sources()) {
        auto size = source->size();
        sources.push_back({
            .binding = set->binding(),
            .index = static_cast<uint32_t>(sources.size()),
            .path = text(source->path()),
            .size = size.has_value() ? std::optional(*size) : std::nullopt,
            .random_access = source->random_access(),
        });
    }
    return sources;
}

}  // namespace dbdcx
