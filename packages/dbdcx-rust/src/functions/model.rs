//! The documents: descriptions and metadata (spec/current/functions/functions.fbs), and Arrow streams.

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    RecordBatch, StringArray, UInt8Array, UInt16Array, UInt32Array,
};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use dbdcx_schemas::{functions as fb, runtime};
use flatbuffers::FlatBufferBuilder;

use crate::runtime::Error;
use crate::runtime::external_sources::ExternalSource;

/// The name of the output column of scalar functions.
pub(super) const RESULT: &str = "result";

/// What the progress of a call counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Unit {
    #[default]
    None,
    Rows,
    Bytes,
    Items,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricKind {
    Counter,
    Gauge,
    Maximum,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricDescriptor {
    pub id: u32,
    pub name: String,
    pub unit: String,
    pub kind: MetricKind,
}

/// Whether the function is a pipeline breaker for a table input; the database plans the input's pipeline from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputMode {
    /// The input's pipeline ends at the function, which emits nothing before it got the whole input.
    Breaking,
    /// The function runs inside the input's pipeline: output may flow while the input arrives.
    Pipelined,
}

/// How the function consumes a table input: `InputDescriptor::breaking().serial()`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InputDescriptor {
    pub mode: InputMode,
    /// Whether only one worker reads the input; otherwise several do at the same time.
    pub serial: bool,
}

impl InputDescriptor {
    /// A breaking input, consumed in parallel.
    pub fn breaking() -> Self {
        Self {
            mode: InputMode::Breaking,
            serial: false,
        }
    }

    /// A pipelined input, consumed in parallel.
    pub fn pipelined() -> Self {
        Self {
            mode: InputMode::Pipelined,
            serial: false,
        }
    }

    /// Makes the input serial: one reader consumes it, one batch after the other.
    pub fn serial(mut self) -> Self {
        self.serial = true;
        self
    }
}

/// Optional Arrow field metadata for the type of a remote column in its SQL dialect.
pub const NATIVE_TYPE: &str = "dbdcx:native_type";

/// Unquoted identifier components of a remote table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QualifiedName {
    pub database: Option<String>,
    pub schema: Option<String>,
    pub table: String,
}

/// A request to describe a table instead of a query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FederationMetadata {
    pub table_name: QualifiedName,
}

/// How the host can include this source in a query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FederationDescription {
    pub dialect: String,
    /// Only for a table, the name resolved by the extension.
    pub qualified_name: Option<QualifiedName>,
    /// None selects every driver argument. An empty list selects none.
    pub target_properties: Option<Vec<String>>,
}

impl FederationDescription {
    fn encode<'a>(&self, builder: &mut FlatBufferBuilder<'a>) -> flatbuffers::WIPOffset<fb::FederationDescription<'a>> {
        let dialect = Some(builder.create_string(&self.dialect));
        let qualified_name = self.qualified_name.as_ref().map(|name| {
            let database = name.database.as_ref().map(|s| builder.create_string(s));
            let schema = name.schema.as_ref().map(|s| builder.create_string(s));
            let table = Some(builder.create_string(&name.table));
            fb::QualifiedName::create(
                builder,
                &fb::QualifiedNameArgs {
                    database,
                    schema,
                    table,
                },
            )
        });
        let target_properties = self.target_properties.as_ref().map(|names| {
            let names: Vec<_> = names.iter().map(|name| builder.create_string(name)).collect();
            builder.create_vector(&names)
        });
        fb::FederationDescription::create(
            builder,
            &fb::FederationDescriptionArgs {
                dialect,
                qualified_name,
                target_properties,
            },
        )
    }
}

/// The result of planning a call: the output schema, how each input is consumed, the metrics and plan data.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Description {
    /// Schema-only Arrow IPC stream of the output.
    pub schema: Vec<u8>,
    /// One per table input, in input order. A scalar function may describe its input 0.
    pub inputs: Vec<InputDescriptor>,
    pub metrics: Vec<MetricDescriptor>,
    /// What the progress counts that the function reports
    pub progress: Unit,
    /// What the execution needs of planning, for [`Metadata::plan_data`], e.g. the columns that were inferred. The format
    /// is up to the extension. It may be cached with the plan and used in other runtimes of the same extension version: no
    /// handles or bindings.
    pub plan_data: Option<Vec<u8>>,
    /// A federated query may combine sources, so its execution cannot depend on their plan data.
    pub federation: Option<FederationDescription>,
}

impl Description {
    /// A description with this output schema, without table inputs, metrics and plan data.
    pub fn from_schema(schema: &Schema) -> Result<Self, Error> {
        Ok(Self {
            schema: write_stream(schema, None)?,
            ..Self::default()
        })
    }

    /// The description of a scalar function with a result of this type. If the SQL type needs field metadata, e.g.
    /// JSON, use [`from_schema`](Self::from_schema) with one column named `result`.
    pub fn scalar(result: DataType) -> Result<Self, Error> {
        Self::from_schema(&Schema::new(vec![Field::new(RESULT, result, true)]))
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        let schema = builder.create_vector(&self.schema);
        let inputs: Vec<_> = self
            .inputs
            .iter()
            .map(|input| {
                let mode = match input.mode {
                    InputMode::Breaking => fb::InputMode::Breaking,
                    InputMode::Pipelined => fb::InputMode::Pipelined,
                };
                let serial = input.serial;
                fb::InputDescriptor::create(&mut builder, &fb::InputDescriptorArgs { mode, serial })
            })
            .collect();
        let inputs = builder.create_vector(&inputs);
        let metrics: Vec<_> = self
            .metrics
            .iter()
            .map(|metric| {
                let name = builder.create_string(&metric.name);
                let unit = builder.create_string(&metric.unit);
                let kind = match metric.kind {
                    MetricKind::Counter => fb::MetricKind::Counter,
                    MetricKind::Gauge => fb::MetricKind::Gauge,
                    MetricKind::Maximum => fb::MetricKind::Maximum,
                };
                fb::MetricDescriptor::create(
                    &mut builder,
                    &fb::MetricDescriptorArgs {
                        id: metric.id,
                        name: Some(name),
                        unit: Some(unit),
                        kind,
                    },
                )
            })
            .collect();
        let metrics = builder.create_vector(&metrics);
        let plan_data = self.plan_data.as_ref().map(|bytes| builder.create_vector(bytes));
        let progress = match self.progress {
            Unit::None => fb::ProgressUnit::None,
            Unit::Rows => fb::ProgressUnit::Rows,
            Unit::Bytes => fb::ProgressUnit::Bytes,
            Unit::Items => fb::ProgressUnit::Items,
        };
        let federation = self.federation.as_ref().map(|source| source.encode(&mut builder));
        let description = fb::Description::create(
            &mut builder,
            &fb::DescriptionArgs {
                schema: Some(schema),
                inputs: Some(inputs),
                metrics: Some(metrics),
                plan_data,
                progress,
                federation,
            },
        );
        builder.finish(description, None);
        builder.finished_data().to_vec()
    }
}

/// The metadata of a call site: a verified `Metadata` FlatBuffer.
pub struct Metadata {
    bytes: Vec<u8>,
}

impl Metadata {
    /// The metadata with these [bytes](Self::bytes), e.g. for workers that need the arguments or the external sources.
    pub fn parse(bytes: Vec<u8>) -> Result<Self, Error> {
        let metadata = fb::root_as_metadata(&bytes).map_err(|e| Error::new(format!("invalid metadata: {e}")))?;
        if let Some(request) = metadata.federation()
            && request.table_name().table().is_none_or(str::is_empty)
        {
            return Err(Error::new("missing federation table name"));
        }
        Ok(Self { bytes })
    }

    /// The FlatBuffer, for everything the helpers do not cover.
    pub fn root(&self) -> fb::Metadata<'_> {
        fb::root_as_metadata(&self.bytes).expect("parse verified the metadata")
    }

    /// E.g. for the shared state of workers, see [`parse`](Self::parse).
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Only for the planner describing a remote table. SQL comes from the ordinary arguments.
    pub fn federation(&self) -> Option<FederationMetadata> {
        let name = self.root().federation()?.table_name();
        Some(FederationMetadata {
            table_name: QualifiedName {
                database: name.database().map(str::to_owned),
                schema: name.schema().map(str::to_owned),
                table: name.table()?.to_owned(),
            },
        })
    }

    /// The expected result as a schema-only Arrow IPC stream, if known.
    pub fn result_schema(&self) -> Option<&[u8]> {
        self.root().result_schema().map(|schema| schema.bytes())
    }

    /// The selector of the implementation.
    pub fn name(&self) -> &str {
        self.root().name().unwrap_or_default()
    }

    /// In the execution: the plan data of the description; None if it has none.
    pub fn plan_data(&self) -> Option<&[u8]> {
        self.root().plan_data().map(|data| data.bytes())
    }

    /// In the execution of a table function: the columns that the query needs, by their numbers in the described schema,
    /// also those that only a filter needs. The output can have only these columns, in this order. It can be empty, e.g.
    /// for `count(*)`: batches without columns still have rows. None if the host asks for all columns.
    pub fn projection(&self) -> Option<Vec<usize>> {
        let projection = self.root().projection()?;
        Some(projection.iter().map(|column| column as usize).collect())
    }

    fn argument(&self, position: usize) -> Result<fb::Argument<'_>, Error> {
        let arguments = self.root().arguments().unwrap_or_default();
        if position >= arguments.len() {
            return Err(invalid_argument(position, "is missing"));
        }
        Ok(arguments.get(position))
    }

    /// The value of the string argument at this position of the call; an error if it is missing, NULL, not a string or
    /// not known yet.
    pub fn string_argument(&self, position: usize) -> Result<String, Error> {
        self.optional_string_argument(position)?
            .ok_or_else(|| invalid_argument(position, "must be a string that is not NULL"))
    }

    /// The same, None if it is NULL, e.g. for an optional parameter that the call left out.
    pub fn optional_string_argument(&self, position: usize) -> Result<Option<String>, Error> {
        let column = self.constant(position)?;
        column
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|column| column.iter().next().flatten().map(str::to_owned))
            .ok_or_else(|| invalid_argument(position, "must be a string"))
    }

    /// The value of the integer argument at this position of the call, of any integer type; an error if it is missing,
    /// NULL, not an integer or not known yet.
    pub fn integer_argument(&self, position: usize) -> Result<i64, Error> {
        self.optional_integer_argument(position)?
            .ok_or_else(|| invalid_argument(position, "must be an integer that is not NULL"))
    }

    /// The same, None if it is NULL, e.g. for an optional parameter that the call left out.
    pub fn optional_integer_argument(&self, position: usize) -> Result<Option<i64>, Error> {
        let column = self.constant_argument(position)?;
        if column.is_null(0) {
            return Ok(None);
        }
        let any = column.as_any();
        let value = match column.data_type() {
            DataType::Int8 => any.downcast_ref::<Int8Array>().map(|c| c.value(0).into()),
            DataType::Int16 => any.downcast_ref::<Int16Array>().map(|c| c.value(0).into()),
            DataType::Int32 => any.downcast_ref::<Int32Array>().map(|c| c.value(0).into()),
            DataType::Int64 => any.downcast_ref::<Int64Array>().map(|c| c.value(0)),
            DataType::UInt8 => any.downcast_ref::<UInt8Array>().map(|c| c.value(0).into()),
            DataType::UInt16 => any.downcast_ref::<UInt16Array>().map(|c| c.value(0).into()),
            DataType::UInt32 => any.downcast_ref::<UInt32Array>().map(|c| c.value(0).into()),
            _ => None,
        };
        value
            .map(Some)
            .ok_or_else(|| invalid_argument(position, "must be an integer"))
    }

    /// The value of the floating-point argument at this position of the call, a double or a float; an error if it is
    /// missing, NULL, not of these types or not known yet.
    pub fn float_argument(&self, position: usize) -> Result<f64, Error> {
        self.optional_float_argument(position)?
            .ok_or_else(|| invalid_argument(position, "must be a number that is not NULL"))
    }

    /// The same, None if it is NULL, e.g. for an optional parameter that the call left out.
    pub fn optional_float_argument(&self, position: usize) -> Result<Option<f64>, Error> {
        let column = self.constant_argument(position)?;
        if column.is_null(0) {
            return Ok(None);
        }
        let any = column.as_any();
        let value = match column.data_type() {
            DataType::Float32 => any.downcast_ref::<Float32Array>().map(|c| c.value(0).into()),
            DataType::Float64 => any.downcast_ref::<Float64Array>().map(|c| c.value(0)),
            _ => None,
        };
        value
            .map(Some)
            .ok_or_else(|| invalid_argument(position, "must be a double or a float"))
    }

    /// The value of the boolean argument at this position of the call; an error if it is missing, NULL, not a boolean or
    /// not known yet.
    pub fn boolean_argument(&self, position: usize) -> Result<bool, Error> {
        self.optional_boolean_argument(position)?
            .ok_or_else(|| invalid_argument(position, "must be a boolean that is not NULL"))
    }

    /// The same, None if it is NULL, e.g. for an optional parameter that the call left out.
    pub fn optional_boolean_argument(&self, position: usize) -> Result<Option<bool>, Error> {
        let column = self.constant_argument(position)?;
        column
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|column| column.iter().next().flatten())
            .ok_or_else(|| invalid_argument(position, "must be a boolean"))
    }

    /// The constant argument at this position of the call: a column of one value in the type of its parameter, e.g. a
    /// list or a decimal, which the other functions do not read; an error if it is missing, not a scalar or not known
    /// yet.
    pub fn constant_argument(&self, position: usize) -> Result<ArrayRef, Error> {
        self.constant(position)
    }

    /// The column of the scalar argument at this position in the one row of the constants.
    fn constant(&self, position: usize) -> Result<ArrayRef, Error> {
        let invalid = |problem| invalid_argument(position, problem);
        let argument = self
            .argument(position)?
            .data_as_scalar_argument()
            .ok_or_else(|| invalid("is not a scalar"))?;
        if argument.source() != fb::ArgumentSource::Metadata || !argument.value_available() {
            return Err(invalid("must be known when the query is planned"));
        }
        let values = self.root().scalar_arguments().ok_or_else(|| invalid("has no value"))?;
        let values = read_batch(values.bytes())?;
        values
            .columns()
            .get(argument.field() as usize)
            .cloned()
            .ok_or_else(|| invalid("has no value"))
    }

    /// The external sources of the argument at this position of the call, for [`HostContext::open_external_source`] and
    /// [`HostContext::stream_external_source`]; an error if the argument is missing, not a source or not known yet.
    /// They are valid for this planning operation or this execution, which gets its own.
    ///
    /// [`HostContext::open_external_source`]: super::HostContext::open_external_source
    /// [`HostContext::stream_external_source`]: super::HostContext::stream_external_source
    pub fn external_sources(&self, position: usize) -> Result<Vec<ExternalSource>, Error> {
        let invalid = |problem| invalid_argument(position, problem);
        let set = self
            .argument(position)?
            .data_as_external_source_argument()
            .and_then(|argument| argument.source_set())
            .ok_or_else(|| invalid("is not an external source"))?;
        let sources = set
            .sources()
            .ok_or_else(|| invalid("has sources that are not known yet"))?;
        let source = |(index, source): (u32, runtime::ExternalSource<'_>)| ExternalSource {
            binding: set.binding(),
            index,
            path: source.path().unwrap_or_default().to_owned(),
            size: source.size(),
            random_access: source.random_access(),
        };
        Ok((0..).zip(sources).map(source).collect())
    }
}

fn invalid_argument(position: usize, problem: &str) -> Error {
    Error::new(format!("argument {} {problem}", position + 1))
}

/// The record batch of an Arrow IPC stream with one batch. Its columns are in the buffer.
pub(super) fn decode_batch(mut stream: Buffer) -> Result<RecordBatch, Error> {
    let batch = StreamDecoder::new().decode(&mut stream);
    batch
        .map_err(|e| Error::new(format!("invalid Arrow stream: {e}")))?
        .ok_or_else(|| Error::new("the Arrow stream has no record batch"))
}

/// The record batch of an Arrow IPC stream with one batch, e.g. of the scalar arguments in the metadata.
pub fn read_batch(stream: &[u8]) -> Result<RecordBatch, Error> {
    decode_batch(Buffer::from(stream))
}

/// An Arrow IPC stream with one record batch, or only a schema.
pub(crate) fn write_stream(schema: &Schema, batch: Option<&RecordBatch>) -> Result<Vec<u8>, Error> {
    let invalid = |e| Error::new(format!("cannot encode an Arrow stream: {e}"));
    let mut stream = Vec::new();
    let mut writer = StreamWriter::try_new(&mut stream, schema).map_err(invalid)?;
    if let Some(batch) = batch {
        writer.write(batch).map_err(invalid)?;
    }
    writer.finish().map_err(invalid)?;
    drop(writer);
    Ok(stream)
}
