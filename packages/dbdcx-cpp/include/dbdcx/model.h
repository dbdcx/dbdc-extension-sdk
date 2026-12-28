#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "dbdcx/arrow.h"
#include "dbdcx/buffer.h"
#include "dbdcx/error.h"
#include "dbdcx/external_sources.h"
#include "dbdcx/schemas_generated.h"

// The documents: metadata and descriptions (spec/current/functions/functions.fbs)
namespace dbdcx {

/// What the progress of a call counts.
using Unit = functions::ProgressUnit;

/// How the function consumes a table input: `InputDescriptor::breaking().serial()`.
struct InputDescriptor {
    /// `Breaking`: the input's pipeline ends at the function, which emits nothing before it got the whole input.
    /// `Pipelined`: the function runs inside the input's pipeline, so output may flow while the input arrives.
    functions::InputMode mode;
    /// Whether only one worker reads the input; otherwise several do at the same time.
    bool is_serial = false;

    static InputDescriptor breaking() { return {functions::InputMode::Breaking}; }
    static InputDescriptor pipelined() { return {functions::InputMode::Pipelined}; }
    InputDescriptor serial() const { return {mode, true}; }
};

struct MetricDescriptor {
    uint32_t id;
    std::string name;
    std::string unit;
    functions::MetricKind kind;
};

/// Optional Arrow field metadata for the type of a remote column in its SQL dialect.
inline constexpr char NATIVE_TYPE[] = "dbdcx:native_type";

/// Unquoted identifier components of a remote table.
struct QualifiedName {
    std::optional<std::string> database = {};
    std::optional<std::string> schema = {};
    std::string table;
};

/// A request to describe a table instead of a query.
struct FederationMetadata {
    QualifiedName table_name;
};

/// How the host can include this source in a query.
struct FederationDescription {
    std::string dialect;
    /// Only for a table, the name resolved by the extension.
    std::optional<QualifiedName> qualified_name = {};
    /// Absent selects every driver argument. An empty vector selects none.
    std::optional<std::vector<std::string>> target_properties = {};
};

/// The result of planning a call: the output schema, how each input is consumed, the metrics and plan data.
struct Description {
    /// Schema-only Arrow IPC stream of the output.
    Buffer schema;
    /// One per table input, in input order. A scalar function may describe its input 0.
    std::vector<InputDescriptor> inputs = {};
    std::vector<MetricDescriptor> metrics = {};
    /// What the progress counts that the function reports
    Unit progress = Unit::None;
    /// What the execution needs of planning, for `Metadata::plan_data`, e.g. the columns that were inferred. It may be
    /// cached with the plan and used in other runtimes of the same extension version: no handles or bindings.
    std::optional<Buffer> plan_data = {};
    /// A federated query may combine sources, so its execution cannot depend on their plan data.
    std::optional<FederationDescription> federation = {};

    /// A description with these output columns, without table inputs, metrics and plan data.
    static Result<Description> from_fields(const std::vector<Field>& columns);
    /// The same from a schema of nanoarrow.
    static Result<Description> from_schema(const ArrowSchema* schema);
    /// The description of a scalar function with a result of this type. If the SQL type needs field metadata, e.g.
    /// JSON, use `from_fields` with one column named `result`.
    static Result<Description> scalar(ArrowType result);
};

/// The metadata of a call site: a verified `Metadata` FlatBuffer. Copies share it.
class Metadata {
   public:
    /// The metadata with these bytes, e.g. for workers that get them as shared state.
    static Result<Metadata> parse(Buffer bytes);

    /// The FlatBuffer, for everything the helpers do not cover.
    const functions::Metadata* root() const { return functions::GetMetadata(bytes_.data()); }
    /// E.g. for the shared state of workers, see `parse`.
    const Buffer& bytes() const { return bytes_; }

    /// Only for the planner describing a remote table. SQL comes from the ordinary arguments.
    std::optional<FederationMetadata> federation() const;
    /// The expected result as a schema-only Arrow IPC stream, if known.
    std::optional<Buffer> result_schema() const;
    /// The selector of the implementation.
    std::string_view name() const;
    /// In the execution: the plan data of the description; none if it has none.
    std::optional<Buffer> plan_data() const;
    /// In the execution of a table function: the columns that the query needs, by their numbers in the described
    /// schema, also those that only a filter needs. The output can have only these columns, in this order. It can be
    /// empty, e.g. for `count(*)`: batches without columns still have rows. None if the host asks for all columns.
    std::optional<std::vector<uint32_t>> projection() const;

    /// The value of the string argument at this position of the call; an error if it is missing, NULL, not a string or
    /// not known yet.
    Result<std::string> string_argument(size_t position) const;
    /// The same, none if it is NULL, e.g. for an optional parameter that the call left out.
    Result<std::optional<std::string>> optional_string_argument(size_t position) const;
    /// The value of the integer argument at this position of the call, of any integer type; an error if it is missing,
    /// NULL, not an integer or not known yet.
    Result<int64_t> integer_argument(size_t position) const;
    /// The same, none if it is NULL, e.g. for an optional parameter that the call left out.
    Result<std::optional<int64_t>> optional_integer_argument(size_t position) const;
    /// The value of the floating-point argument at this position of the call, a double or a float; an error if it is
    /// missing, NULL, not of these types or not known yet.
    Result<double> float_argument(size_t position) const;
    /// The same, none if it is NULL, e.g. for an optional parameter that the call left out.
    Result<std::optional<double>> optional_float_argument(size_t position) const;
    /// The value of the boolean argument at this position of the call; an error if it is missing, NULL, not a boolean
    /// or not known yet.
    Result<bool> boolean_argument(size_t position) const;
    /// The same, none if it is NULL, e.g. for an optional parameter that the call left out.
    Result<std::optional<bool>> optional_boolean_argument(size_t position) const;
    /// The constant argument at this position of the call, a value in the type of its parameter, e.g. a list or a
    /// decimal, which the other functions do not read: the constants of the call and the view of its column, which they
    /// own. An error if it is missing, not a scalar or not known yet.
    Result<std::pair<Array, const ArrowArrayView*>> constant_argument(size_t position) const;
    /// The external sources of the argument at this position of the call, for `HostContext::open_external_source` and
    /// `HostContext::stream_external_source`; an error if the argument is missing, not a source or not known yet. They
    /// are valid for this planning operation or this execution, which gets its own.
    Result<std::vector<ExternalSource>> external_sources(size_t position) const;

   private:
    explicit Metadata(Buffer bytes) : bytes_(std::move(bytes)) {}
    Result<const functions::Argument*> argument(size_t position) const;
    /// The constants of the call, with the field of the scalar argument at this position.
    Result<std::pair<Array, int64_t>> constant(size_t position) const;

    Buffer bytes_;
};

namespace detail {

/// The name of the output column of scalar functions.
inline constexpr const char* RESULT = "result";

Buffer encode(const Description& description);

}  // namespace detail
}  // namespace dbdcx
