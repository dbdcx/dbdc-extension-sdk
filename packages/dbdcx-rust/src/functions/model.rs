//! The documents: descriptions and metadata (spec/functions/functions.fbs), and Arrow streams.

use arrow_array::{Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use dbdcx_schemas::{functions as fb, runtime};
use flatbuffers::FlatBufferBuilder;

use super::transfer::{Transfer, decode, encode};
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
    /// Whether only `run` or one task reads the input; otherwise several do at the same time.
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
    /// From [`with_plan`](Self::with_plan)
    pub plan_data: Option<Vec<u8>>,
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

    /// Adds what the execution needs of planning, for [`Metadata::plan`], e.g. the columns that were inferred. It may be
    /// cached with the plan and used in other runtimes of the same extension version: no handles, bindings or secret values.
    pub fn with_plan(mut self, plan: &impl Transfer) -> Result<Self, Error> {
        self.plan_data = Some(encode(plan)?);
        Ok(self)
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
        let description = fb::Description::create(
            &mut builder,
            &fb::DescriptionArgs {
                schema: Some(schema),
                inputs: Some(inputs),
                metrics: Some(metrics),
                plan_data,
                progress,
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
    pub(crate) fn parse(bytes: Vec<u8>) -> Result<Self, Error> {
        fb::root_as_metadata(&bytes).map_err(|e| Error::new(format!("invalid metadata: {e}")))?;
        Ok(Self { bytes })
    }

    /// The FlatBuffer, for everything the helpers do not cover.
    pub fn root(&self) -> fb::Metadata<'_> {
        fb::root_as_metadata(&self.bytes).expect("parse verified the metadata")
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// The selector of the implementation.
    pub fn name(&self) -> &str {
        self.root().name().unwrap_or_default()
    }

    /// In the execution: what `describe_call` left with [`Description::with_plan`]; an error if it left nothing.
    pub fn plan<T: Transfer>(&self) -> Result<T, Error> {
        let plan = self.root().plan_data();
        decode(plan.ok_or("the call has no plan data")?.bytes())
    }

    /// The settings in effect for the call site: one row, one column per setting.
    pub fn settings(&self) -> Result<Option<RecordBatch>, Error> {
        match self.root().settings() {
            Some(stream) => read_batch(stream.bytes()).map(Some),
            None => Ok(None),
        }
    }

    /// An integer setting; None if it is missing, NULL or not an integer.
    pub fn setting_i64(&self, name: &str) -> Option<i64> {
        let settings = self.settings().ok()??;
        let column = settings.column_by_name(name)?;
        if column.is_null(0) {
            return None;
        }
        cast_integer(column.as_ref())
    }

    /// A string setting; None if it is missing, NULL or not a string.
    pub fn setting_string(&self, name: &str) -> Option<String> {
        let settings = self.settings().ok()??;
        string_value(settings.column_by_name(name)?.as_ref())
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
            .and_then(|column| string_value(column.as_ref()))
            .ok_or_else(|| invalid("must be a string that is not NULL"))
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

    /// The binding of a secret type, for [`Request::secret`](crate::runtime::http::Request::secret); None if the call
    /// site has none of this type.
    pub fn secret(&self, secret_type: &str) -> Option<u32> {
        let secret = self
            .root()
            .secrets()?
            .lookup_by_key(secret_type, |secret, key| secret.key_compare_with_value(key))?;
        Some(secret.binding())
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

/// The first value of a string column.
fn string_value(column: &dyn Array) -> Option<String> {
    let values = column.as_any().downcast_ref::<StringArray>()?;
    values.iter().next()?.map(str::to_owned)
}

/// The first value of an integer column as i64.
fn cast_integer(column: &dyn Array) -> Option<i64> {
    let any = column.as_any();
    if let Some(values) = any.downcast_ref::<Int64Array>() {
        return Some(values.value(0));
    }
    if let Some(values) = any.downcast_ref::<Int32Array>() {
        return Some(values.value(0).into());
    }
    any.downcast_ref::<Int16Array>().map(|values| values.value(0).into())
}
