//! Steps, step and local setups, descriptions and metadata, and their FlatBuffers (spec/functions/functions.fbs).

use arrow_array::{Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use dbdcx_schemas::functions as fb;
use flatbuffers::FlatBufferBuilder;

use super::Kind;
use crate::worker::abi::Error;

/// The name of the output column of scalar functions.
pub(super) const RESULT: &str = "result";

/// What a morsel of a work step tells the host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Morsel {
    /// More morsels may follow on this local.
    More,
    /// This local can claim no further morsel.
    Done,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Unit {
    #[default]
    None,
    Rows,
    Bytes,
    Items,
}

/// What the host learns about a work step before it runs: `StepOptions::new("merge").serial()`. A step is parallel and
/// emits unless it says otherwise.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepOptions {
    pub label: String,
    pub emits: bool,
    /// Whether the step has one local; otherwise the host chooses how many.
    pub serial: bool,
    pub unit: Unit,
    pub estimated_total: Option<u64>,
}

impl StepOptions {
    pub fn new(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            emits: true,
            serial: false,
            unit: Unit::None,
            estimated_total: None,
        }
    }

    /// Makes the step silent: it offers no output.
    pub fn silent(mut self) -> Self {
        self.emits = false;
        self
    }

    /// Makes the step serial: one local does every morsel, one after the other.
    pub fn serial(mut self) -> Self {
        self.serial = true;
        self
    }

    pub fn unit(mut self, unit: Unit) -> Self {
        self.unit = unit;
        self
    }

    pub fn estimate(mut self, total: u64) -> Self {
        self.estimated_total = Some(total);
        self
    }

    /// The `Step` with this id.
    pub(crate) fn encode(&self, id: u32) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        let label = builder.create_string(&self.label);
        let unit = match self.unit {
            Unit::None => fb::ProgressUnit::None,
            Unit::Rows => fb::ProgressUnit::Rows,
            Unit::Bytes => fb::ProgressUnit::Bytes,
            Unit::Items => fb::ProgressUnit::Items,
        };
        let step = fb::Step::create(
            &mut builder,
            &fb::StepArgs {
                id,
                label: Some(label),
                emits: self.emits,
                serial: self.serial,
                unit,
                estimated_total: self.estimated_total,
            },
        );
        builder.finish(step, None);
        builder.finished_data().to_vec()
    }
}

/// The step that the host prepares.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StepKind {
    /// The step of this table input.
    Input(u32),
    /// The work step with this id, which the extension returned.
    Work(u32),
}

/// What the host tells a step when it prepares it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StepSetup {
    /// The locals the host plans for the step; 0 = unknown.
    pub parallelism: u32,
    /// The host's estimate of the input rows of an input step.
    pub estimated_rows: Option<u64>,
}

impl StepSetup {
    pub(crate) fn decode(bytes: &[u8]) -> Result<(StepKind, Self), Error> {
        let setup =
            flatbuffers::root::<fb::StepSetup>(bytes).map_err(|e| Error::new(format!("invalid StepSetup: {e}")))?;
        let kind = match setup.kind() {
            fb::StepKind::Input => StepKind::Input(setup.input()),
            fb::StepKind::Work => StepKind::Work(
                setup
                    .step()
                    .ok_or_else(|| Error::new("a work StepSetup without its step"))?
                    .id(),
            ),
            other => return Err(Error::new(format!("unknown step kind {}", other.0))),
        };
        let setup = Self {
            parallelism: setup.parallelism(),
            estimated_rows: setup.estimated_rows(),
        };
        Ok((kind, setup))
    }
}

/// What the host tells a step when it prepares a local.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalStepSetup {
    /// The index of the local among the step's locals, from 0.
    pub index: u32,
}

impl LocalStepSetup {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let setup = flatbuffers::root::<fb::LocalStepSetup>(bytes)
            .map_err(|e| Error::new(format!("invalid LocalStepSetup: {e}")))?;
        Ok(Self { index: setup.index() })
    }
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

/// Whether the operator is a pipeline breaker for a table input; the database plans the input's pipeline from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputMode {
    /// The input's pipeline ends at the operator: its input step emits nothing; output comes later from work steps.
    Breaking,
    /// The operator runs inside the input's pipeline: output may flow while the input arrives.
    Pipelined,
}

/// How the operator consumes a table input: `InputDescriptor::breaking().serial()`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InputDescriptor {
    pub mode: InputMode,
    /// Whether the input step has one local; otherwise the host chooses how many.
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

    /// Makes the input step serial: one local consumes the whole input, one batch after the other.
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
    /// Bytes for `prepare_query` ([`Metadata::plan_data`]). They may be cached with the plan and used in other workers:
    /// no handles, addresses, secret bindings or secret values.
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
        let description = fb::Description::create(
            &mut builder,
            &fb::DescriptionArgs {
                schema: Some(schema),
                inputs: Some(inputs),
                metrics: Some(metrics),
                plan_data,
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

    pub fn kind(&self) -> Result<Kind, Error> {
        match self.root().kind() {
            fb::FunctionKind::Scalar => Ok(Kind::Scalar),
            fb::FunctionKind::Table => Ok(Kind::Table),
            other => Err(Error::new(format!("unknown function kind {}", other.0))),
        }
    }

    /// In `prepare_query`: the plan data that `describe_call` returned for this call, if any.
    pub fn plan_data(&self) -> Option<&[u8]> {
        self.root().plan_data().map(|bytes| bytes.bytes())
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

    /// The value of the string argument at this position of the call; an error if it is missing, NULL, not a string or
    /// not known yet.
    pub fn string_argument(&self, position: usize) -> Result<String, Error> {
        let invalid = |problem: &str| Error::new(format!("argument {} {problem}", position + 1));
        let arguments = self.root().arguments().unwrap_or_default();
        if position >= arguments.len() {
            return Err(invalid("is missing"));
        }
        let argument = arguments
            .get(position)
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

    /// The binding of a secret type, for [`Request::secret`](crate::worker::http::Request::secret); None if the call
    /// site has none of this type.
    pub fn secret(&self, secret_type: &str) -> Option<u32> {
        let mut secrets = self.root().secrets()?.iter();
        secrets.find(|s| s.type_() == Some(secret_type)).map(|s| s.binding())
    }
}

/// The record batch of an Arrow IPC stream with one batch, e.g. of the input of [`InputStep::consume`].
///
/// [`InputStep::consume`]: super::InputStep::consume
pub fn read_batch(bytes: &[u8]) -> Result<RecordBatch, Error> {
    let mut reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .map_err(|e| Error::new(format!("invalid Arrow stream: {e}")))?;
    reader
        .next()
        .ok_or_else(|| Error::new("the Arrow stream has no record batch"))?
        .map_err(|e| Error::new(format!("invalid Arrow batch: {e}")))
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
