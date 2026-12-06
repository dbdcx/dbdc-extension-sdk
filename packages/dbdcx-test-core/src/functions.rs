//! The functions capability from the host side: operations, metadata and steps.

use dbdcx_schemas::functions as fb_ops;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use dbdcx_schemas::functions as fb;
use flatbuffers::FlatBufferBuilder;

use crate::{EngineExt, Error, Result, Status};

// The operation numbers come from the schema (functions.fbs, Operation)
pub const OP_DESCRIBE: u32 = fb_ops::Operation::Describe.0 as u32;
pub const OP_PREPARE_QUERY: u32 = fb_ops::Operation::PrepareQuery.0 as u32;
pub const OP_FIRST_WORK_STEP: u32 = fb_ops::Operation::FirstWorkStep.0 as u32;
pub const OP_PREPARE_STEP: u32 = fb_ops::Operation::PrepareStep.0 as u32;
pub const OP_PREPARE_LOCAL_STEP_STATE: u32 = fb_ops::Operation::PrepareLocalStepState.0 as u32;
pub const OP_CONSUME: u32 = fb_ops::Operation::Consume.0 as u32;
pub const OP_WORK: u32 = fb_ops::Operation::Work.0 as u32;
pub const OP_FINISH_LOCAL_STEP_STATE: u32 = fb_ops::Operation::FinishLocalStepState.0 as u32;
pub const OP_DESTROY_LOCAL_STEP_STATE: u32 = fb_ops::Operation::DestroyLocalStepState.0 as u32;
pub const OP_FINISH_STEP: u32 = fb_ops::Operation::FinishStep.0 as u32;
pub const OP_DESTROY_STEP: u32 = fb_ops::Operation::DestroyStep.0 as u32;
pub const OP_DESTROY_QUERY: u32 = fb_ops::Operation::DestroyQuery.0 as u32;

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

/// A work step returned by `first_work_step` or `finish-step`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub id: u32,
    pub label: String,
    pub emits: bool,
    pub max_parallel: u32,
    pub estimated_total: Option<u64>,
}

pub fn parse_step(bytes: &[u8]) -> Result<Step> {
    let step = flatbuffers::root::<fb::Step>(bytes).map_err(|e| Error::new(format!("invalid step: {e}")))?;
    Ok(Step {
        id: step.id(),
        label: step.label().unwrap_or_default().to_owned(),
        emits: step.emits(),
        max_parallel: step.max_parallel(),
        estimated_total: step.estimated_total(),
    })
}

/// A step payload, or none for `length = 0`.
fn parse_next_step(bytes: &[u8]) -> Result<Option<Step>> {
    if bytes.is_empty() {
        Ok(None)
    } else {
        parse_step(bytes).map(Some)
    }
}

/// The `StepSetup` of a work step.
pub fn work_step_setup(step: &Step, parallelism: u32) -> Vec<u8> {
    let mut builder = FlatBufferBuilder::new();
    let label = builder.create_string(&step.label);
    let work = fb::Step::create(
        &mut builder,
        &fb::StepArgs {
            id: step.id,
            label: Some(label),
            emits: step.emits,
            max_parallel: step.max_parallel,
            unit: fb::ProgressUnit::None,
            estimated_total: step.estimated_total,
        },
    );
    let setup = fb::StepSetup::create(
        &mut builder,
        &fb::StepSetupArgs {
            kind: fb::StepKind::Work,
            step: Some(work),
            parallelism,
            ..Default::default()
        },
    );
    builder.finish(setup, None);
    builder.finished_data().to_vec()
}

/// The `StepSetup` of an input step.
pub fn input_step_setup(input: u32, parallelism: u32) -> Vec<u8> {
    let mut builder = FlatBufferBuilder::new();
    let setup = fb::StepSetup::create(
        &mut builder,
        &fb::StepSetupArgs {
            kind: fb::StepKind::Input,
            input,
            parallelism,
            ..Default::default()
        },
    );
    builder.finish(setup, None);
    builder.finished_data().to_vec()
}

/// The `LocalStepSetup` of the local with this index.
pub fn local_step_setup(index: u32) -> Vec<u8> {
    let mut builder = FlatBufferBuilder::new();
    let setup = fb::LocalStepSetup::create(&mut builder, &fb::LocalStepSetupArgs { index });
    builder.finish(setup, None);
    builder.finished_data().to_vec()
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

pub async fn prepare_query(engine: &(impl EngineExt + ?Sized), instance: usize, metadata: &[u8]) -> Result<u32> {
    expect_handle(
        engine.step(instance, OP_PREPARE_QUERY, 0, metadata).await?,
        "prepare-query",
    )
}

pub async fn first_work_step(engine: &(impl EngineExt + ?Sized), instance: usize, query: u32) -> Result<Option<Step>> {
    let (_, payload, _) = engine.step(instance, OP_FIRST_WORK_STEP, query, &[]).await?.done()?;
    parse_next_step(&payload)
}

pub async fn prepare_step(
    engine: &(impl EngineExt + ?Sized),
    instance: usize,
    query: u32,
    setup: &[u8],
) -> Result<u32> {
    expect_handle(
        engine.step(instance, OP_PREPARE_STEP, query, setup).await?,
        "prepare-step",
    )
}

pub async fn prepare_local_step_state(
    engine: &(impl EngineExt + ?Sized),
    instance: usize,
    step: u32,
    index: u32,
) -> Result<u32> {
    expect_handle(
        engine
            .step(instance, OP_PREPARE_LOCAL_STEP_STATE, step, &local_step_setup(index))
            .await?,
        "prepare-local-step-state",
    )
}

pub async fn destroy_local_step_state(engine: &(impl EngineExt + ?Sized), instance: usize, local: u32) -> Result<()> {
    expect_done(
        engine.step(instance, OP_DESTROY_LOCAL_STEP_STATE, local, &[]).await?,
        "destroy-local-step-state",
    )
}

pub async fn finish_step(engine: &(impl EngineExt + ?Sized), instance: usize, step: u32) -> Result<Option<Step>> {
    let (_, payload, _) = engine.step(instance, OP_FINISH_STEP, step, &[]).await?.done()?;
    parse_next_step(&payload)
}

pub async fn destroy_step(engine: &(impl EngineExt + ?Sized), instance: usize, step: u32) -> Result<()> {
    expect_done(engine.step(instance, OP_DESTROY_STEP, step, &[]).await?, "destroy-step")
}

pub async fn destroy_query(engine: &(impl EngineExt + ?Sized), instance: usize, query: u32) -> Result<()> {
    expect_done(
        engine.step(instance, OP_DESTROY_QUERY, query, &[]).await?,
        "destroy-query",
    )
}

/// A work step started on instance 0 with `locals` locals: the step handle and the local handles.
pub async fn prepare_work_step(
    engine: &(impl EngineExt + ?Sized),
    query: u32,
    step: &Step,
    locals: u32,
) -> Result<(u32, Vec<u32>)> {
    let handle = prepare_step(engine, 0, query, &work_step_setup(step, locals)).await?;
    let mut handles = Vec::new();
    for index in 0..locals {
        handles.push(prepare_local_step_state(engine, 0, handle, index).await?);
    }
    Ok((handle, handles))
}
