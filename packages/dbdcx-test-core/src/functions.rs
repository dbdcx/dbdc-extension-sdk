//! The functions capability from the host side: the interfaces (spec/current/functions/functions.wit), metadata and
//! descriptions.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray};
use arrow_cast::display::array_value_to_string;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dbdcx_schemas::functions as fb;
use dbdcx_schemas::runtime;
use flatbuffers::FlatBufferBuilder;

use crate::execution::Work;
use crate::types::Wait;
use crate::{Error, ExternalSourceFile, Result};

/// Where a call is. A call that failed is an error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Status {
    /// With a copy of the description, or of the result of a worker if it has one.
    Done(Option<Vec<u8>>),
    /// The executor returned a work, copied.
    Scheduled(Work),
    /// For one of these.
    Waiting(Vec<Wait>),
    /// A worker gave a batch of output, copied. It goes on at once.
    Output(Vec<u8>),
    /// A worker gave a batch and is waiting for its next morsel.
    OutputNeedsMorsel(Vec<u8>),
    /// A morsel generator produced a morsel, copied.
    Morsel(Vec<u8>),
}

impl Status {
    /// What the call waits for, if it is only one thing.
    pub fn wait(&self) -> Option<Wait> {
        match self {
            Self::OutputNeedsMorsel(_) => Some(Wait::Morsel),
            Self::Waiting(waits) => <[Wait; 1]>::try_from(&waits[..]).ok().map(|[wait]| wait),
            Self::Done(_) | Self::Scheduled(_) | Self::Output(..) | Self::Morsel(_) => None,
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

/// The metadata of a call site: the selector and constant BigInt arguments.
pub fn metadata(name: &str, arguments: &[i64]) -> Vec<u8> {
    let values = arguments.iter().map(|&value| Value::Integer(Some(value)));
    encode_metadata(&constants(name, values).expect("BigInts make a row"))
}

/// The metadata of a table function call with these constant arguments, as given: hosts bind them to the signature of
/// the function instead ([`crate::binding`]).
pub fn table_metadata(name: &str, arguments: &[Value<'_>]) -> Result<Vec<u8>> {
    Ok(encode_metadata(&constants(name, arguments.iter().copied())?))
}

/// Positional scalar arguments in the test hosts. NULL retains its declared type.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Value<'a> {
    Text(Option<&'a str>),
    Integer(Option<i64>),
    UnavailableText,
}

impl Value<'_> {
    pub fn null(self) -> Self {
        match self {
            Self::Text(_) | Self::UnavailableText => Self::Text(None),
            Self::Integer(_) => Self::Integer(None),
        }
    }

    fn column(self) -> ArrayRef {
        match self {
            Self::Text(value) => Arc::new(StringArray::from(vec![value])),
            Self::Integer(value) => Arc::new(Int64Array::from(vec![value])),
            Self::UnavailableText => Self::Text(None).column(),
        }
    }
}

/// The metadata of a call with these constant arguments, each a column of one row.
fn constants<'a>(name: &str, arguments: impl Iterator<Item = Value<'a>> + Clone) -> Result<fb::MetadataT> {
    let mut metadata = fb::MetadataT::default();
    metadata.name = Some(name.to_owned());
    metadata.scalar_arguments = Some(row(arguments.clone().map(|value| ("argument", value.column())))?);
    let arguments = arguments.enumerate().map(|(field, value)| {
        let mut argument = fb::ScalarArgumentT::default();
        argument.field = field as u32;
        argument.constant = true;
        argument.source = fb::ArgumentSource::Metadata;
        argument.value_available = value != Value::UnavailableText;
        argument_of(fb::ArgumentDataT::ScalarArgument(Box::new(argument)))
    });
    metadata.arguments = Some(arguments.collect());
    Ok(metadata)
}

/// A positional table call for discovery, query planning or execution.
pub(crate) fn federation_metadata(
    name: &str,
    arguments: &[Value<'_>],
    table: Option<&QualifiedName>,
    result: Option<&Schema>,
) -> Result<Vec<u8>> {
    let mut metadata = constants(name, arguments.iter().copied())?;
    if let Some(name) = table {
        let mut request = fb::FederationMetadataT::default();
        request.table_name.database = name.database.clone();
        request.table_name.schema = name.schema.clone();
        request.table_name.table = Some(name.table.clone());
        metadata.federation = Some(Box::new(request));
    }
    metadata.result_schema = result.map(|schema| stream(schema, None)).transpose()?;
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
    arguments.insert(position, external_source_argument(binding, sources));
    Ok(encode_metadata(&metadata))
}

/// The descriptors that match a binding in the host's external source table.
pub fn external_source_argument(binding: u32, sources: Option<&[ExternalSourceFile]>) -> fb::ArgumentT {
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
    argument_of(fb::ArgumentDataT::ExternalSourceArgument(Box::new(argument)))
}

fn argument_of(data: fb::ArgumentDataT) -> fb::ArgumentT {
    let mut argument = fb::ArgumentT::default();
    argument.data = data;
    argument
}

/// Encode the metadata of a call for the component.
pub fn encode_metadata(metadata: &fb::MetadataT) -> Vec<u8> {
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

/// The metadata for the executor of a scalar function: also the schema of its result, whose field has the metadata of
/// types such as JSON.
pub(crate) fn with_result_schema(metadata: &[u8], schema: &Schema) -> Result<Vec<u8>> {
    let mut metadata = decode_metadata(metadata)?;
    metadata.result_schema = Some(stream(schema, None)?);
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

/// The values of an output of any types as texts, row by row, e.g. structs as Arrow prints them. NULL is empty.
pub fn display_output(output: &[u8]) -> Result<Vec<Vec<String>>> {
    let mut rows = vec![];
    for batch in StreamReader::try_new(output, None).map_err(Error::other)? {
        let batch = batch.map_err(Error::other)?;
        for row in 0..batch.num_rows() {
            let values = batch.columns().iter().map(|column| array_value_to_string(column, row));
            rows.push(values.collect::<std::result::Result<_, _>>().map_err(Error::other)?);
        }
    }
    Ok(rows)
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
pub fn stream(schema: &Schema, batch: Option<&RecordBatch>) -> Result<Vec<u8>> {
    let mut stream = Vec::new();
    let mut writer = StreamWriter::try_new(&mut stream, schema).map_err(Error::other)?;
    if let Some(batch) = batch {
        writer.write(batch).map_err(Error::other)?;
    }
    writer.finish().map_err(Error::other)?;
    drop(writer);
    Ok(stream)
}

/// An Arrow IPC stream with one row, given its columns.
fn row<'a>(columns: impl Iterator<Item = (&'a str, ArrayRef)>) -> Result<Vec<u8>> {
    let (fields, columns): (Vec<_>, Vec<_>) = columns
        .map(|(name, column)| {
            (
                Field::new(name, column.data_type().clone(), column.null_count() != 0),
                column,
            )
        })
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

/// Unquoted name components, as requested or resolved.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QualifiedName {
    pub database: Option<String>,
    pub schema: Option<String>,
    pub table: String,
}

/// What the test hosts use of the `Description` that `describe` returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Description {
    /// The output schema, including field metadata, even if no batches are emitted.
    pub schema: SchemaRef,
    /// The names of the output columns
    pub columns: Vec<String>,
    /// Their `dbdcx:type`, where the Arrow type is ambiguous
    pub types: Vec<Option<String>>,
    pub native_types: Vec<Option<String>>,
    pub dialect: Option<String>,
    pub qualified_name: Option<QualifiedName>,
    pub target_properties: Option<Vec<String>>,
    pub inputs: Vec<Input>,
    pub plan_data: Option<Vec<u8>>,
}

impl Description {
    pub fn from_schema(schema: SchemaRef) -> Self {
        let fields = schema.fields();
        let metadata = |key| fields.iter().map(|field| field.metadata().get(key).cloned()).collect();
        Self {
            columns: fields.iter().map(|field| field.name().clone()).collect(),
            types: metadata("dbdcx:type"),
            native_types: metadata("dbdcx:native_type"),
            schema,
            dialect: None,
            qualified_name: None,
            target_properties: None,
            inputs: Vec::new(),
            plan_data: None,
        }
    }
}

impl Default for Description {
    fn default() -> Self {
        Self::from_schema(Arc::new(Schema::empty()))
    }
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
    let federation = description.federation();
    let dialect = federation.map(|source| source.dialect().to_owned());
    if dialect.as_deref().is_some_and(|s| s.trim().is_empty()) {
        return Err(Error::new("missing federation dialect"));
    }
    let qualified_name = federation
        .and_then(|source| source.qualified_name())
        .map(|name| QualifiedName {
            database: name.database().map(str::to_owned),
            schema: name.schema().map(str::to_owned),
            table: name.table().unwrap_or_default().to_owned(),
        });
    if qualified_name.as_ref().is_some_and(|name| name.table.is_empty()) {
        return Err(Error::new("missing resolved table name"));
    }
    Ok(Description {
        inputs,
        dialect,
        qualified_name,
        target_properties: federation
            .and_then(|source| source.target_properties())
            .map(|names| names.iter().map(str::to_owned).collect()),
        plan_data: description.plan_data().map(|bytes| bytes.bytes().to_vec()),
        ..Description::from_schema(reader.schema())
    })
}
