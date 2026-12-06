//! The functions capability from the host side: operations, metadata and steps.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use dbdcx_schemas::functions as fb;
use flatbuffers::FlatBufferBuilder;

use crate::{EngineExt, Error, Result, Status};

pub const OP_DESCRIBE: u32 = 0x0100;
pub const OP_CREATE_SHARED: u32 = 0x0101;
pub const OP_START: u32 = 0x0102;
pub const OP_CREATE_LOCAL: u32 = 0x0103;
pub const OP_CONSUME: u32 = 0x0104;
pub const OP_WORK: u32 = 0x0105;
pub const OP_FINISH_LOCAL: u32 = 0x0106;
pub const OP_DROP_LOCAL: u32 = 0x0107;
pub const OP_FINISH_STEP: u32 = 0x0108;
pub const OP_DROP_SHARED: u32 = 0x0109;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Scalar,
    Table,
}

/// The metadata of a call site: the selector, the kind and integer settings.
pub fn metadata(name: &str, kind: Kind, settings: &[(&str, i64)]) -> Result<Vec<u8>> {
    let mut builder = FlatBufferBuilder::new();
    let settings = one_row(settings)?;
    let settings = builder.create_vector(&settings);
    let name = builder.create_string(name);
    let kind = match kind {
        Kind::Scalar => fb::FunctionKind::Scalar,
        Kind::Table => fb::FunctionKind::Table,
    };
    let metadata = fb::Metadata::create(
        &mut builder,
        &fb::MetadataArgs {
            name: Some(name),
            kind,
            settings: Some(settings),
            ..Default::default()
        },
    );
    builder.finish(metadata, None);
    Ok(builder.finished_data().to_vec())
}

/// An Arrow IPC stream with one non-null BigInt column per value and one row.
pub fn one_row(values: &[(&str, i64)]) -> Result<Vec<u8>> {
    let fields: Vec<Field> = values
        .iter()
        .map(|(name, _)| Field::new(*name, DataType::Int64, false))
        .collect();
    let columns: Vec<ArrayRef> = values
        .iter()
        .map(|(_, value)| Arc::new(Int64Array::from(vec![*value])) as ArrayRef)
        .collect();
    let schema = Arc::new(Schema::new(fields));
    // One row also without columns: a zero-column batch needs its row count
    let options = RecordBatchOptions::new().with_row_count(Some(1));
    let batch = RecordBatch::try_new_with_options(schema.clone(), columns, &options).map_err(Error::other)?;
    let mut stream = Vec::new();
    let mut writer = StreamWriter::try_new(&mut stream, &schema).map_err(Error::other)?;
    writer.write(&batch).map_err(Error::other)?;
    writer.finish().map_err(Error::other)?;
    drop(writer);
    Ok(stream)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepKind {
    Input(u32),
    Work,
}

/// A step returned by `start` or `finish-step`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub id: u32,
    pub label: String,
    pub kind: StepKind,
    pub emits: bool,
    pub max_parallel: u32,
    pub estimated_total: Option<u64>,
}

pub fn parse_step(bytes: &[u8]) -> Result<Step> {
    let step = flatbuffers::root::<fb::Step>(bytes).map_err(|e| Error::new(format!("invalid step: {e}")))?;
    let kind = match step.kind() {
        fb::StepKind::Input => StepKind::Input(step.input()),
        fb::StepKind::Work => StepKind::Work,
        other => return Err(Error::new(format!("unknown step kind {}", other.0))),
    };
    Ok(Step {
        id: step.id(),
        label: step.label().unwrap_or_default().to_owned(),
        kind,
        emits: step.emits(),
        max_parallel: step.max_parallel(),
        estimated_total: step.estimated_total(),
    })
}

fn expect_handle(status: Status, what: &str) -> Result<u32> {
    match status {
        Status::Done { value, .. } if value != 0 => Ok(value),
        other => Err(Error::new(format!("{what}: {other:?}"))),
    }
}

fn expect_done(status: Status, what: &str) -> Result<()> {
    match status {
        Status::Done { .. } => Ok(()),
        other => Err(Error::new(format!("{what}: {other:?}"))),
    }
}

pub async fn create_shared(engine: &(impl EngineExt + ?Sized), instance: usize, metadata: &[u8]) -> Result<u32> {
    expect_handle(
        engine.step(instance, OP_CREATE_SHARED, 0, metadata).await?,
        "create-shared",
    )
}

pub async fn start(engine: &(impl EngineExt + ?Sized), instance: usize, shared: u32) -> Result<Step> {
    let (_, payload, _) = engine.step(instance, OP_START, shared, &[]).await?.done()?;
    parse_step(&payload)
}

pub async fn create_local(
    engine: &(impl EngineExt + ?Sized),
    instance: usize,
    shared: u32,
    step: u32,
    metadata: &[u8],
) -> Result<u32> {
    let mut input = Vec::with_capacity(8 + metadata.len());
    input.extend(step.to_le_bytes());
    input.extend(0u32.to_le_bytes());
    input.extend(metadata);
    expect_handle(
        engine.step(instance, OP_CREATE_LOCAL, shared, &input).await?,
        "create-local",
    )
}

pub async fn finish_step(
    engine: &(impl EngineExt + ?Sized),
    instance: usize,
    shared: u32,
    step: u32,
) -> Result<Option<Step>> {
    let (_, payload, _) = engine
        .step_raw(instance, OP_FINISH_STEP, shared, step, 0)
        .await?
        .done()?;
    if payload.is_empty() {
        Ok(None)
    } else {
        parse_step(&payload).map(Some)
    }
}

pub async fn drop_local(engine: &(impl EngineExt + ?Sized), instance: usize, local: u32) -> Result<()> {
    expect_done(engine.step(instance, OP_DROP_LOCAL, local, &[]).await?, "drop-local")
}

pub async fn drop_shared(engine: &(impl EngineExt + ?Sized), instance: usize, shared: u32) -> Result<()> {
    expect_done(engine.step(instance, OP_DROP_SHARED, shared, &[]).await?, "drop-shared")
}
