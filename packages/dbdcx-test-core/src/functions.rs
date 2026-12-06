//! The functions capability from the host side: operations, metadata and steps.

use dbdcx_schemas::functions as fb_ops;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use dbdcx_schemas::functions as fb;
use flatbuffers::FlatBufferBuilder;

use crate::{EngineExt, Error, Host, Result, Status};

// The operation numbers come from the schema (functions.fbs, Operation)
pub const OP_DESCRIBE_CALL: u32 = fb_ops::Operation::DescribeCall.0 as u32;
pub const OP_PREPARE_QUERY: u32 = fb_ops::Operation::PrepareQuery.0 as u32;
pub const OP_BEGIN_WORK: u32 = fb_ops::Operation::BeginWork.0 as u32;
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
    let kind = match kind {
        Kind::Scalar => fb::FunctionKind::Scalar,
        Kind::Table => fb::FunctionKind::Table,
    };
    Ok(encode_metadata(name, kind, &one_row(settings)?, None))
}

/// The metadata for `prepare-query`: that of `describe-call` with the plan data of its description.
pub fn with_plan_data(metadata: &[u8], plan_data: Option<&[u8]>) -> Result<Vec<u8>> {
    let metadata = fb::root_as_metadata(metadata).map_err(|e| Error::new(format!("invalid metadata: {e}")))?;
    let settings = metadata.settings().map(|s| s.bytes()).unwrap_or_default();
    Ok(encode_metadata(
        metadata.name().unwrap_or_default(),
        metadata.kind(),
        settings,
        plan_data,
    ))
}

/// The fields of `Metadata` that the test hosts use.
fn encode_metadata(name: &str, kind: fb::FunctionKind, settings: &[u8], plan_data: Option<&[u8]>) -> Vec<u8> {
    let mut builder = FlatBufferBuilder::new();
    let settings = builder.create_vector(settings);
    let name = builder.create_string(name);
    let plan_data = plan_data.map(|bytes| builder.create_vector(bytes));
    let metadata = fb::Metadata::create(
        &mut builder,
        &fb::MetadataArgs {
            name: Some(name),
            kind,
            settings: Some(settings),
            plan_data,
            ..Default::default()
        },
    );
    builder.finish(metadata, None);
    builder.finished_data().to_vec()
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

/// How a table input is consumed (`InputDescriptor`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Input {
    pub breaking: bool,
    /// 0 = no limit
    pub max_parallelism: u32,
}

/// What the test hosts use of the `Description` that `describe-call` returns.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Description {
    /// The names of the output columns
    pub columns: Vec<String>,
    pub inputs: Vec<Input>,
    pub plan_data: Option<Vec<u8>>,
}

pub fn parse_description(bytes: &[u8]) -> Result<Description> {
    let description =
        flatbuffers::root::<fb::Description>(bytes).map_err(|e| Error::new(format!("invalid description: {e}")))?;
    let schema = description.schema().map(|s| s.bytes()).unwrap_or_default();
    let reader = StreamReader::try_new(schema, None).map_err(|e| Error::new(format!("invalid output schema: {e}")))?;
    let inputs = description
        .inputs()
        .into_iter()
        .flatten()
        .map(|input| {
            let breaking = match input.mode() {
                fb::InputMode::Breaking => true,
                fb::InputMode::Pipelined => false,
                other => return Err(Error::new(format!("unknown input mode {}", other.0))),
            };
            Ok(Input {
                breaking,
                max_parallelism: input.max_parallelism(),
            })
        })
        .collect::<Result<_>>()?;
    Ok(Description {
        inputs,
        columns: reader.schema().fields().iter().map(|f| f.name().clone()).collect(),
        plan_data: description.plan_data().map(|bytes| bytes.bytes().to_vec()),
    })
}

/// A work step returned by `begin-work` or `finish-step`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub id: u32,
    pub label: String,
    pub emits: bool,
    pub max_parallelism: u32,
    pub estimated_total: Option<u64>,
}

impl Step {
    /// The locals of the step if the host wants `wanted`: at least one, at most `max_parallelism`.
    pub fn locals(&self, wanted: u32) -> u32 {
        let limit = if self.max_parallelism == 0 {
            u32::MAX
        } else {
            self.max_parallelism
        };
        wanted.clamp(1, limit)
    }
}

pub fn parse_step(bytes: &[u8]) -> Result<Step> {
    let step = flatbuffers::root::<fb::Step>(bytes).map_err(|e| Error::new(format!("invalid step: {e}")))?;
    Ok(Step {
        id: step.id(),
        label: step.label().unwrap_or_default().to_owned(),
        emits: step.emits(),
        max_parallelism: step.max_parallelism(),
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
            max_parallelism: step.max_parallelism,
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

pub async fn describe_call(host: Host<'_>, metadata: &[u8]) -> Result<Description> {
    let (_, payload, _) = host.complete(OP_DESCRIBE_CALL, 0, metadata).await?.done()?;
    parse_description(&payload)
}

pub async fn prepare_query(host: Host<'_>, metadata: &[u8]) -> Result<u32> {
    expect_handle(host.complete(OP_PREPARE_QUERY, 0, metadata).await?, "prepare-query")
}

pub async fn begin_work(host: Host<'_>, query: u32) -> Result<Option<Step>> {
    let (_, payload, _) = host.complete(OP_BEGIN_WORK, query, &[]).await?.done()?;
    parse_next_step(&payload)
}

pub async fn prepare_step(host: Host<'_>, query: u32, setup: &[u8]) -> Result<u32> {
    expect_handle(host.complete(OP_PREPARE_STEP, query, setup).await?, "prepare-step")
}

pub async fn prepare_local_step_state(host: Host<'_>, step: u32, index: u32) -> Result<u32> {
    expect_handle(
        host.complete(OP_PREPARE_LOCAL_STEP_STATE, step, &local_step_setup(index))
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

pub async fn finish_step(host: Host<'_>, step: u32) -> Result<Option<Step>> {
    let (_, payload, _) = host.complete(OP_FINISH_STEP, step, &[]).await?.done()?;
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

/// A work step started with `locals` locals: the step handle and the local handles.
pub async fn prepare_work_step(host: Host<'_>, query: u32, step: &Step, locals: u32) -> Result<(u32, Vec<u32>)> {
    let handle = prepare_step(host, query, &work_step_setup(step, locals)).await?;
    let mut handles = Vec::new();
    for index in 0..locals {
        handles.push(prepare_local_step_state(host, handle, index).await?);
    }
    Ok((handle, handles))
}
