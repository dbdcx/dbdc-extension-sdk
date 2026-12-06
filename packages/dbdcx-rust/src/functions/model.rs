//! Steps, descriptions and metadata, and their FlatBuffers (spec/functions/functions.fbs).

use arrow_array::{Array, Int16Array, Int32Array, Int64Array, RecordBatch};
use dbdcx_schemas::functions as fb;
use flatbuffers::FlatBufferBuilder;

use super::Kind;
use crate::worker::abi::Error;

/// What a morsel of a work step tells the host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Morsel {
    /// More morsels may follow on this local.
    More,
    /// This local can claim no further morsel.
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepKind {
    /// Morsels are batches of this input, delivered by the host.
    Input(u32),
    /// Morsels are claimed by the extension.
    Work,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Unit {
    #[default]
    None,
    Rows,
    Bytes,
    Items,
}

/// A step of the operator (functions contract, Steps).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub id: u32,
    pub label: String,
    pub kind: StepKind,
    pub emits: bool,
    pub max_parallel: u32,
    pub unit: Unit,
    pub estimated_total: Option<u64>,
}

impl Step {
    pub fn work(id: u32, label: impl Into<String>) -> Self {
        Self::new(id, label, StepKind::Work)
    }

    pub fn input(id: u32, label: impl Into<String>, input: u32) -> Self {
        Self::new(id, label, StepKind::Input(input))
    }

    fn new(id: u32, label: impl Into<String>, kind: StepKind) -> Self {
        Self {
            id,
            label: label.into(),
            kind,
            emits: false,
            max_parallel: 0,
            unit: Unit::None,
            estimated_total: None,
        }
    }

    pub fn emits(mut self) -> Self {
        self.emits = true;
        self
    }

    pub fn max_parallel(mut self, morsels: u32) -> Self {
        self.max_parallel = morsels;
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

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        let label = builder.create_string(&self.label);
        let (kind, input) = match self.kind {
            StepKind::Input(input) => (fb::StepKind::Input, input),
            StepKind::Work => (fb::StepKind::Work, 0),
        };
        let unit = match self.unit {
            Unit::None => fb::ProgressUnit::None,
            Unit::Rows => fb::ProgressUnit::Rows,
            Unit::Bytes => fb::ProgressUnit::Bytes,
            Unit::Items => fb::ProgressUnit::Items,
        };
        let step = fb::Step::create(
            &mut builder,
            &fb::StepArgs {
                id: self.id,
                label: Some(label),
                kind,
                input,
                emits: self.emits,
                max_parallel: self.max_parallel,
                unit,
                estimated_total: self.estimated_total,
            },
        );
        builder.finish(step, None);
        builder.finished_data().to_vec()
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

/// The result of planning: the output schema, the pipeline shape and the metrics.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Description {
    /// Schema-only Arrow IPC stream of the output.
    pub schema: Vec<u8>,
    /// Inputs whose pipelines the output may stream into.
    pub streaming_inputs: Vec<u32>,
    pub metrics: Vec<MetricDescriptor>,
}

impl Description {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        let schema = builder.create_vector(&self.schema);
        let streaming_inputs = builder.create_vector(&self.streaming_inputs);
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
        let description = fb::Description::create(
            &mut builder,
            &fb::DescriptionArgs {
                schema: Some(schema),
                streaming_inputs: Some(streaming_inputs),
                metrics: Some(metrics),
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
        // SAFETY: verified in parse
        unsafe { fb::root_as_metadata_unchecked(&self.bytes) }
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

    /// The settings in effect for the call site: one row, one column per setting.
    pub fn settings(&self) -> Result<Option<RecordBatch>, Error> {
        match self.root().settings() {
            Some(stream) => read_one_batch(stream.bytes()).map(Some),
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
        let column = cast_integer(column.as_ref())?;
        Some(column)
    }
}

/// The first record batch of an Arrow IPC stream.
pub(crate) fn read_one_batch(bytes: &[u8]) -> Result<RecordBatch, Error> {
    let mut reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .map_err(|e| Error::new(format!("invalid Arrow stream: {e}")))?;
    reader
        .next()
        .ok_or_else(|| Error::new("the Arrow stream has no record batch"))?
        .map_err(|e| Error::new(format!("invalid Arrow batch: {e}")))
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
