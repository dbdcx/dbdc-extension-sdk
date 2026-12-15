//! The functions capability from the host side: the interfaces (spec/functions/functions.wit), metadata and
//! descriptions.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use dbdcx_schemas::functions as fb;
use dbdcx_schemas::runtime;
use flatbuffers::FlatBufferBuilder;

use crate::canonical::Lift;
use crate::execution::{MorselGenerator, Task, Work};
use crate::interfaces::functions::types::{self, Described, RunResult};
use crate::interfaces::runtime::task_execution::{MorselGeneratorResult, WorkerResult};
use crate::interfaces::runtime::types::{Buffer, Wait};
use crate::{Error, ExternalSourceFile, Heap, Result};

/// Where a call is. A call that failed is an error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Status {
    /// With a copy of the description, or of the result of a worker if it has one.
    Done(Option<Vec<u8>>),
    /// The executor returned a task, copied.
    Scheduled(Task),
    /// For one of these.
    Waiting(Vec<Wait>),
    /// A worker gave a batch of output, copied, and then waits for these; for nothing if it goes on at once.
    Output(Vec<u8>, Vec<Wait>),
    /// A morsel generator produced a morsel, copied.
    Morsel(Vec<u8>),
}

impl Status {
    /// What the call waits for, if it is only one thing.
    pub fn wait(&self) -> Option<Wait> {
        match self {
            Self::Waiting(waits) => <[Wait; 1]>::try_from(&waits[..]).ok().map(|[wait]| wait),
            Self::Done(_) | Self::Scheduled(_) | Self::Output(..) | Self::Morsel(_) => None,
        }
    }
}

/// What a function that may wait returns.
pub trait Outcome: Lift {
    fn status(self, heap: &dyn Heap) -> Result<Status>;
}

fn copy(heap: &dyn Heap, buffer: Buffer) -> Result<Vec<u8>> {
    heap.read(buffer.offset, buffer.length)
}

impl Outcome for Described {
    fn status(self, heap: &dyn Heap) -> Result<Status> {
        match self {
            Self::Done(description) => Ok(Status::Done(Some(copy(heap, description)?))),
            Self::Waiting(waits) => Ok(Status::Waiting(waits)),
            Self::Failed(message) => Err(Error(message)),
        }
    }
}

impl Outcome for RunResult {
    fn status(self, heap: &dyn Heap) -> Result<Status> {
        match self {
            Self::Task(task) => Ok(Status::Scheduled(Task {
                body: task.body,
                state: copy(heap, task.state)?,
                work: match task.work {
                    types::Work::Once => Work::Once,
                    types::Work::Morsels(generator) => Work::Morsels(MorselGenerator {
                        body: generator.body,
                        state: copy(heap, generator.state)?,
                    }),
                    types::Work::Input(input) => Work::Input(input),
                },
                produces_output: task.produces_output,
                max_workers: task.max_workers,
            })),
            Self::Done => Ok(Status::Done(None)),
            Self::Waiting(waits) => Ok(Status::Waiting(waits)),
            Self::Failed(message) => Err(Error(message)),
        }
    }
}

impl Outcome for WorkerResult {
    fn status(self, heap: &dyn Heap) -> Result<Status> {
        match self {
            Self::Output(output) => Ok(Status::Output(copy(heap, output.batch)?, output.waiting)),
            Self::Done(result) => Ok(Status::Done(result.map(|result| copy(heap, result)).transpose()?)),
            Self::Waiting(waits) => Ok(Status::Waiting(waits)),
            Self::Failed(message) => Err(Error(message)),
        }
    }
}

impl Outcome for MorselGeneratorResult {
    fn status(self, heap: &dyn Heap) -> Result<Status> {
        match self {
            Self::Morsel(morsel) => Ok(Status::Morsel(copy(heap, morsel)?)),
            Self::Done => Ok(Status::Done(None)),
            Self::Waiting(waits) => Ok(Status::Waiting(waits)),
            Self::Failed(message) => Err(Error(message)),
        }
    }
}

/// The kind of a function, which is also the interface that a host calls.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Kind {
    Scalar,
    #[default]
    Table,
}

/// The metadata of a call site: the selector and integer settings.
pub fn metadata(name: &str, settings: &[(&str, i64)]) -> Result<Vec<u8>> {
    let mut metadata = fb::MetadataT::default();
    metadata.name = Some(name.to_owned());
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
        let mut secret = runtime::SecretBindingT::default();
        secret.type_ = (*secret_type).to_owned();
        secret.binding = *binding;
        secret
    });
    // A table by key: sorted
    let mut secrets: Vec<_> = secrets.collect();
    secrets.sort_by(|a, b| a.type_.cmp(&b.type_));
    metadata.secrets = Some(secrets);
    Ok(encode_metadata(&metadata))
}

/// The same metadata with a source set inserted at this position of its arguments; None if its sources are not known
/// yet. [`ExternalSourceTable::bind`](crate::ExternalSourceTable::bind) has the files.
pub fn with_external_sources(
    metadata: &[u8],
    position: usize,
    binding: u32,
    sources: Option<&[ExternalSourceFile]>,
) -> Result<Vec<u8>> {
    let mut metadata = decode_metadata(metadata)?;
    let arguments = metadata.arguments.get_or_insert_default();
    if position > arguments.len() {
        return Err(Error::new(format!("the call has no position {position}")));
    }
    let source = |file: &ExternalSourceFile| {
        let mut source = runtime::ExternalSourceT::default();
        source.path = Some(file.path.clone());
        let size = file.content.as_ref().map(|content| content.len() as u64);
        source.size = size.filter(|_| file.random_access);
        source.random_access = file.random_access;
        source
    };
    let mut set = runtime::ExternalSourceSetT::default();
    set.binding = binding;
    set.sources = sources.map(|sources| sources.iter().map(source).collect());
    let mut argument = fb::ExternalSourceArgumentT::default();
    argument.source_set = Some(Box::new(set));
    let data = fb::ArgumentDataT::ExternalSourceArgument(Box::new(argument));
    arguments.insert(position, argument_of(data));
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
pub fn with_inputs(metadata: &[u8], kind: Kind, inputs: usize) -> Result<Vec<u8>> {
    let mut metadata = decode_metadata(metadata)?;
    let arguments = metadata.arguments.get_or_insert_default();
    for input in 0..inputs {
        let data = if kind == Kind::Scalar {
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

/// The metadata for `executor`: that of `describe` with the plan data of its description.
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

/// The rows of an Arrow stream.
pub fn rows(stream: &[u8]) -> Result<usize> {
    let reader = StreamReader::try_new(stream, None).map_err(Error::other)?;
    let rows = reader.map(|batch| batch.map(|batch| batch.num_rows()));
    rows.sum::<std::result::Result<_, _>>().map_err(Error::other)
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

/// The text of an output with one row and one Varchar column, as the test extensions emit it.
pub fn text_output(output: &[u8]) -> Result<String> {
    match string_output(output)?.as_slice() {
        [Some(text)] => Ok(text.clone()),
        values => Err(Error::new(format!("the output is no single text: {values:?}"))),
    }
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

/// What the test hosts use of the `Description` that `describe` returns.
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
