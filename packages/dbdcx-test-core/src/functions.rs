//! The functions capability from the host side: operations, metadata and steps.

use dbdcx_schemas::functions as fb_ops;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use dbdcx_schemas::functions as fb;
use dbdcx_schemas::worker;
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
    let mut metadata = fb::MetadataT::default();
    metadata.name = Some(name.to_owned());
    metadata.kind = kind;
    metadata.settings = Some(one_row(settings)?);
    Ok(encode_metadata(&metadata))
}

/// The metadata of a table function call with constant string arguments, string settings and the bindings of secret
/// types.
pub fn table_metadata(
    name: &str,
    arguments: &[&str],
    settings: &[(&str, &str)],
    secrets: &[(&str, u32)],
) -> Result<Vec<u8>> {
    let mut metadata = fb::MetadataT::default();
    metadata.name = Some(name.to_owned());
    metadata.kind = fb::FunctionKind::Table;
    let values: Vec<_> = arguments.iter().map(|value| ("argument", *value)).collect();
    metadata.scalar_arguments = Some(one_string_row(&values)?);
    metadata.settings = Some(one_string_row(settings)?);
    let arguments = (0..arguments.len()).map(|field| {
        let mut argument = fb::ScalarArgumentT::default();
        argument.field = field as u32;
        argument.constant = true;
        argument.source = fb::ArgumentSource::Metadata;
        argument.value_available = true;
        argument_of(fb::ArgumentDataT::ScalarArgument(Box::new(argument)))
    });
    metadata.arguments = Some(arguments.collect());
    let secrets = secrets.iter().map(|(secret_type, binding)| {
        let mut secret = worker::SecretBindingT::default();
        secret.type_ = Some((*secret_type).to_owned());
        secret.binding = *binding;
        secret
    });
    metadata.secrets = Some(secrets.collect());
    Ok(encode_metadata(&metadata))
}

fn argument_of(data: fb::ArgumentDataT) -> fb::ArgumentT {
    let mut argument = fb::ArgumentT::default();
    argument.data = data;
    argument
}

fn encode_metadata(metadata: &fb::MetadataT) -> Vec<u8> {
    let mut builder = FlatBufferBuilder::new();
    let metadata = metadata.pack(&mut builder);
    builder.finish(metadata, None);
    builder.finished_data().to_vec()
}

fn decode_metadata(metadata: &[u8]) -> Result<fb::MetadataT> {
    let metadata = fb::root_as_metadata(metadata).map_err(|e| Error::new(format!("invalid metadata: {e}")))?;
    Ok(metadata.unpack())
}

/// The same metadata with `inputs` table inputs after its arguments, each with the schema of [`batch`]. A scalar
/// function has one, the batches of its argument column.
pub fn with_inputs(metadata: &[u8], inputs: usize) -> Result<Vec<u8>> {
    let mut metadata = decode_metadata(metadata)?;
    let arguments = metadata.arguments.get_or_insert_default();
    for input in 0..inputs {
        let data = if metadata.kind == fb::FunctionKind::Scalar {
            // A column of input 0; its type is field 0 of the scalar arguments
            metadata.scalar_arguments = Some(null_argument()?);
            let mut argument = fb::ScalarArgumentT::default();
            argument.source = fb::ArgumentSource::Input;
            fb::ArgumentDataT::ScalarArgument(Box::new(argument))
        } else {
            let mut table = fb::TableInputT::default();
            table.input = input as u32;
            table.schema = Some(stream(&input_schema(), None)?);
            fb::ArgumentDataT::TableInput(Box::new(table))
        };
        arguments.push(argument_of(data));
    }
    Ok(encode_metadata(&metadata))
}

/// The metadata for `prepare-query`: that of `describe-call` with the plan data of its description.
pub fn with_plan_data(metadata: &[u8], plan_data: Option<&[u8]>) -> Result<Vec<u8>> {
    let mut metadata = decode_metadata(metadata)?;
    metadata.plan_data = plan_data.map(<[u8]>::to_vec);
    Ok(encode_metadata(&metadata))
}

/// The scalar arguments of a function with one BigInt argument that is a column: its type, and no value.
fn null_argument() -> Result<Vec<u8>> {
    let schema = Schema::new(vec![Field::new("argument", DataType::Int64, true)]);
    let column = Arc::new(Int64Array::from(vec![None])) as ArrayRef;
    let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![column]).map_err(Error::other)?;
    stream(&schema, Some(&batch))
}

/// The column name and the values of an output with one BigInt column.
pub fn int64_output(output: &[u8]) -> Result<(String, Vec<Option<i64>>)> {
    let mut reader = StreamReader::try_new(output, None).map_err(Error::other)?;
    let batch = reader
        .next()
        .ok_or_else(|| Error::new("the output has no batch"))?
        .map_err(Error::other)?;
    let schema = batch.schema();
    let (Some(field), Some(column)) = (schema.fields().first(), batch.columns().first()) else {
        return Err(Error::new("the output has no column"));
    };
    let values = column
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| Error::new("the output column is no BigInt"))?;
    Ok((field.name().clone(), values.iter().collect()))
}

/// The values of an output with one Varchar column.
pub fn string_output(output: &[u8]) -> Result<Vec<Option<String>>> {
    let mut reader = StreamReader::try_new(output, None).map_err(Error::other)?;
    let batch = reader
        .next()
        .ok_or_else(|| Error::new("the output has no batch"))?
        .map_err(Error::other)?;
    let values = batch
        .columns()
        .first()
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| Error::new("the output has no Varchar column"))?;
    Ok(values.iter().map(|value| value.map(str::to_owned)).collect())
}

/// The schema of the table inputs in the tests: one BigInt column.
fn input_schema() -> Schema {
    Schema::new(vec![Field::new("value", DataType::Int64, false)])
}

/// A batch of a table input: an Arrow IPC stream with one BigInt column.
pub fn batch(values: &[i64]) -> Result<Vec<u8>> {
    let schema = input_schema();
    let column = Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;
    let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![column]).map_err(Error::other)?;
    stream(&schema, Some(&batch))
}

/// An Arrow IPC stream with one batch, or only a schema.
fn stream(schema: &Schema, batch: Option<&RecordBatch>) -> Result<Vec<u8>> {
    let mut stream = Vec::new();
    let mut writer = StreamWriter::try_new(&mut stream, schema).map_err(Error::other)?;
    if let Some(batch) = batch {
        writer.write(batch).map_err(Error::other)?;
    }
    writer.finish().map_err(Error::other)?;
    drop(writer);
    Ok(stream)
}

/// An Arrow IPC stream with one non-null BigInt column per value and one row.
pub fn one_row(values: &[(&str, i64)]) -> Result<Vec<u8>> {
    let column = |value: i64| Arc::new(Int64Array::from(vec![value])) as ArrayRef;
    row(values.iter().map(|(name, value)| (*name, column(*value))))
}

/// The same with Varchar columns.
fn one_string_row(values: &[(&str, &str)]) -> Result<Vec<u8>> {
    let column = |value: &str| Arc::new(StringArray::from(vec![value])) as ArrayRef;
    row(values.iter().map(|(name, value)| (*name, column(value))))
}

/// An Arrow IPC stream with one row, given its columns.
fn row<'a>(columns: impl Iterator<Item = (&'a str, ArrayRef)>) -> Result<Vec<u8>> {
    let (fields, columns): (Vec<_>, Vec<_>) = columns
        .map(|(name, column)| (Field::new(name, column.data_type().clone(), false), column))
        .unzip();
    let schema = Arc::new(Schema::new(fields));
    // One row also without columns: a zero-column batch needs its row count
    let options = RecordBatchOptions::new().with_row_count(Some(1));
    let batch = RecordBatch::try_new_with_options(schema.clone(), columns, &options).map_err(Error::other)?;
    stream(&schema, Some(&batch))
}

/// How a table input is consumed (`InputDescriptor`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Input {
    pub breaking: bool,
    pub serial: bool,
}

/// What the test hosts use of the `Description` that `describe-call` returns.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Description {
    /// The names of the output columns
    pub columns: Vec<String>,
    /// Their `dbdcx:type`, where the Arrow type is ambiguous
    pub types: Vec<Option<String>>,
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
                serial: input.serial(),
            })
        })
        .collect::<Result<_>>()?;
    Ok(Description {
        inputs,
        columns: reader.schema().fields().iter().map(|f| f.name().clone()).collect(),
        types: reader
            .schema()
            .fields()
            .iter()
            .map(|f| f.metadata().get("dbdcx:type").cloned())
            .collect(),
        plan_data: description.plan_data().map(|bytes| bytes.bytes().to_vec()),
    })
}

/// A work step returned by `begin-work` or `finish-step`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub id: u32,
    pub label: String,
    pub emits: bool,
    pub serial: bool,
    pub estimated_total: Option<u64>,
}

/// The locals of a step if the host wants `wanted`: one if the step is serial, otherwise at least one.
pub fn locals(wanted: usize, serial: bool) -> u32 {
    if serial {
        1
    } else {
        u32::try_from(wanted).unwrap_or(u32::MAX).max(1)
    }
}

pub fn parse_step(bytes: &[u8]) -> Result<Step> {
    let step = flatbuffers::root::<fb::Step>(bytes).map_err(|e| Error::new(format!("invalid step: {e}")))?;
    Ok(Step {
        id: step.id(),
        label: step.label().unwrap_or_default().to_owned(),
        emits: step.emits(),
        serial: step.serial(),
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
            serial: step.serial,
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
    let mut description = parse_description(&payload)?;
    let kind = fb::root_as_metadata(metadata).map_err(Error::other)?.kind();
    if kind == fb::FunctionKind::Scalar && description.inputs.is_empty() {
        // The input of a scalar function is pipelined, and parallel unless it describes it as serial
        description.inputs.push(Input {
            breaking: false,
            serial: false,
        });
    }
    Ok(description)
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

/// A step prepared with `locals` locals: the step handle and the local handles.
pub async fn prepare_step_with_locals(
    host: Host<'_>,
    query: u32,
    setup: &[u8],
    locals: u32,
) -> Result<(u32, Vec<u32>)> {
    let handle = prepare_step(host, query, setup).await?;
    let mut handles = Vec::new();
    for index in 0..locals {
        handles.push(prepare_local_step_state(host, handle, index).await?);
    }
    Ok((handle, handles))
}

/// A work step prepared with `locals` locals: the step handle and the local handles.
pub async fn prepare_work_step(host: Host<'_>, query: u32, step: &Step, locals: u32) -> Result<(u32, Vec<u32>)> {
    prepare_step_with_locals(host, query, &work_step_setup(step, locals), locals).await
}

/// Starts to consume a batch: writes it into the input buffer of the local, which must be idle.
pub async fn consume(engine: &(impl EngineExt + ?Sized), instance: usize, local: u32, batch: &[u8]) -> Result<Status> {
    let length = u32::try_from(batch.len()).map_err(Error::other)?;
    let pointer = engine.input(instance, local, length).await?;
    if pointer == 0 {
        return Err(Error::new(format!(
            "local {local} has no input buffer of {length} bytes"
        )));
    }
    engine.heap().write(pointer, batch)?;
    engine.step_raw(instance, OP_CONSUME, local, pointer, length).await
}
