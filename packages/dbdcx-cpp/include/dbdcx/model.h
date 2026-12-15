#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "dbdcx/arrow.h"
#include "dbdcx/buffer.h"
#include "dbdcx/error.h"
#include "dbdcx/external_sources.h"
#include "dbdcx/schemas_generated.h"

// The documents: metadata and descriptions (spec/functions/functions.fbs)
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
    /// cached with the plan and used in other runtimes of the same extension version: no handles, bindings or secret
    /// values.
    std::optional<Buffer> plan_data = {};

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
    /// The metadata with these bytes, e.g. for workers that get them as the state of their task.
    static Result<Metadata> parse(Buffer bytes);

    /// The FlatBuffer, for everything the helpers do not cover.
    const functions::Metadata* root() const { return functions::GetMetadata(bytes_.data()); }
    /// E.g. for the state of a task, see `parse`.
    const Buffer& bytes() const { return bytes_; }

    /// The selector of the implementation.
    std::string_view name() const;
    /// In the execution: the plan data of the description; none if it has none.
    std::optional<Buffer> plan_data() const;
    /// The settings in effect for the call site: one row, one column per setting.
    Result<std::optional<Array>> settings() const;
    /// An integer setting; none if it is missing, NULL or not an integer.
    std::optional<int64_t> setting_int(std::string_view name) const;
    /// A string setting; none if it is missing, NULL or not a string.
    std::optional<std::string> setting_string(std::string_view name) const;

    /// The value of the string argument at this position of the call; an error if it is missing, NULL, not a string or
    /// not known yet.
    Result<std::string> string_argument(size_t position) const;
    /// The external sources of the argument at this position of the call, for `HostContext::open_external_source` and
    /// `HostContext::stream_external_source`; an error if the argument is missing, not a source or not known yet. They
    /// are valid for this planning operation or this execution, which gets its own.
    Result<std::vector<ExternalSource>> external_sources(size_t position) const;
    /// The binding of a secret type, for `http::Request::secret`; none if the call site has none of this type.
    std::optional<uint32_t> secret(const char* type) const;

   private:
    explicit Metadata(Buffer bytes) : bytes_(std::move(bytes)) {}
    Result<const functions::Argument*> argument(size_t position) const;

    Buffer bytes_;
};

namespace detail {

/// The name of the output column of scalar functions.
inline constexpr const char* RESULT = "result";

Buffer encode(const Description& description);

}  // namespace detail
}  // namespace dbdcx
