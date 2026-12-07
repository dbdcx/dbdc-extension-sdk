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
use crate::{
    Create, EngineExt, Error, Function, Heap, Host, Resource, ResourceType, Result, Value, record, variant, with_self,
};

record! {
    /// A range of the shared heap.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct Buffer {
        pub offset: u32,
        pub length: u32,
    }
}

variant! {
    /// Why a call returned before it was done.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Wait {
        /// The HTTP request with this id
        Http(u32),
        /// The host asked for its thread
        Turn,
    }
}

record! {
    /// What a morsel reports.
    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    pub struct Report {
        pub progress: u64,
        pub estimated_total: Option<u64>,
        /// Ids and values
        pub metrics: Vec<(u32, u64)>,
        pub status: Option<String>,
    }
}

record! {
    /// A work step that the extension asks for, and what the host needs to know to run it.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct AnnouncedStep {
        pub step: Resource<WorkStep>,
        pub label: String,
        pub emits: bool,
        pub serial: bool,
        /// `progress-unit`
        pub unit: u8,
        pub estimated_total: Option<u64>,
    }
}

record! {
    #[derive(Debug)]
    pub struct Column {
        pub values: Buffer,
        pub report: Report,
    }
}

// What the functions of the interfaces return (functions.wit)

variant! {
    pub enum Described {
        Done(Buffer),
        Waiting(Wait),
        Failed(String),
    }
}

variant! {
    pub enum Completion {
        Done,
        Waiting(Wait),
        Failed(String),
    }
}

variant! {
    pub enum NextStep {
        Done(Option<AnnouncedStep>),
        Waiting(Wait),
        Failed(String),
    }
}

variant! {
    pub enum Evaluated {
        Done(Column),
        Waiting(Wait),
        Failed(String),
    }
}

variant! {
    pub enum Reported {
        Done(Report),
        Waiting(Wait),
        Failed(String),
    }
}

variant! {
    pub enum Emitted {
        Done(Report),
        Output(Buffer),
        Waiting(Wait),
        Failed(String),
    }
}

variant! {
    pub enum Worked {
        More(Report),
        Done(Report),
        Output(Buffer),
        Waiting(Wait),
        Failed(String),
    }
}

/// Where a call is. A call that failed is an error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Status<T> {
    Done(T),
    /// Offered output, copied by the host; the call continues with its `-resume`.
    Output(Vec<u8>),
    Waiting(Wait),
}

/// What a function that may wait returns.
pub trait Outcome: Lift {
    /// What it returns at the end, with copies of what is in the heap.
    type Done;
    fn status(self, heap: &dyn Heap) -> Result<Status<Self::Done>>;
}

/// The end of a morsel, or of a local.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Morsel {
    pub report: Report,
    /// `work`: the local claims no further morsels
    pub exhausted: bool,
    /// `evaluate`: the results
    pub result: Option<Vec<u8>>,
}

impl Morsel {
    fn new(report: Report) -> Self {
        Self {
            report,
            exhausted: false,
            result: None,
        }
    }
}

fn copy(heap: &dyn Heap, buffer: Buffer) -> Result<Vec<u8>> {
    heap.read(buffer.offset, buffer.length)
}

fn failed<T>(message: String) -> Result<T> {
    Err(Error(message))
}

impl Outcome for Described {
    /// The `Description` FlatBuffer
    type Done = Vec<u8>;

    fn status(self, heap: &dyn Heap) -> Result<Status<Vec<u8>>> {
        match self {
            Self::Done(description) => copy(heap, description).map(Status::Done),
            Self::Waiting(wait) => Ok(Status::Waiting(wait)),
            Self::Failed(message) => failed(message),
        }
    }
}

impl Outcome for Completion {
    type Done = ();

    fn status(self, _: &dyn Heap) -> Result<Status<()>> {
        match self {
            Self::Done => Ok(Status::Done(())),
            Self::Waiting(wait) => Ok(Status::Waiting(wait)),
            Self::Failed(message) => failed(message),
        }
    }
}

impl Outcome for NextStep {
    type Done = Option<AnnouncedStep>;

    fn status(self, _: &dyn Heap) -> Result<Status<Option<AnnouncedStep>>> {
        match self {
            Self::Done(step) => Ok(Status::Done(step)),
            Self::Waiting(wait) => Ok(Status::Waiting(wait)),
            Self::Failed(message) => failed(message),
        }
    }
}

impl Outcome for Evaluated {
    type Done = Morsel;

    fn status(self, heap: &dyn Heap) -> Result<Status<Morsel>> {
        match self {
            Self::Done(column) => Ok(Status::Done(Morsel {
                result: Some(copy(heap, column.values)?),
                ..Morsel::new(column.report)
            })),
            Self::Waiting(wait) => Ok(Status::Waiting(wait)),
            Self::Failed(message) => failed(message),
        }
    }
}

impl Outcome for Reported {
    type Done = Morsel;

    fn status(self, _: &dyn Heap) -> Result<Status<Morsel>> {
        match self {
            Self::Done(report) => Ok(Status::Done(Morsel::new(report))),
            Self::Waiting(wait) => Ok(Status::Waiting(wait)),
            Self::Failed(message) => failed(message),
        }
    }
}

impl Outcome for Emitted {
    type Done = Morsel;

    fn status(self, heap: &dyn Heap) -> Result<Status<Morsel>> {
        match self {
            Self::Done(report) => Ok(Status::Done(Morsel::new(report))),
            Self::Output(output) => copy(heap, output).map(Status::Output),
            Self::Waiting(wait) => Ok(Status::Waiting(wait)),
            Self::Failed(message) => failed(message),
        }
    }
}

impl Outcome for Worked {
    type Done = Morsel;

    fn status(self, heap: &dyn Heap) -> Result<Status<Morsel>> {
        match self {
            Self::More(report) => Ok(Status::Done(Morsel::new(report))),
            Self::Done(report) => Ok(Status::Done(Morsel {
                exhausted: true,
                ..Morsel::new(report)
            })),
            Self::Output(output) => copy(heap, output).map(Status::Output),
            Self::Waiting(wait) => Ok(Status::Waiting(wait)),
            Self::Failed(message) => failed(message),
        }
    }
}

/// Declares a type of resource and the module with its functions.
macro_rules! resource {
    (
        $(#[$meta:meta])*
        $module:ident: $type:ident = $interface:literal $name:literal {
            $($function:ident: $function_name:literal -> $outcome:ident,)*
            $(+ $create:ident: $create_name:literal -> $child:ident,)*
        }
    ) => {
        $(#[$meta])*
        pub enum $type {}

        impl ResourceType for $type {
            const INTERFACE: &'static str = concat!("dbdcx:functions/", $interface, "@0.1.0");
            const NAME: &'static str = $name;
        }

        $(#[$meta])*
        pub mod $module {
            #[allow(unused_imports)]
            use super::*;

            $(
                pub const $function: Function<$type, $outcome> = Function::new(
                    concat!("dbdcx:functions/", $interface, "@0.1.0#[method]", $name, ".", $function_name),
                    concat!("dbdcx:functions/", $interface, "@0.1.0#[method]", $name, ".", $function_name, "-resume"),
                );
            )*
            $(
                pub const $create: Create<$type, $child> = Create::new(
                    concat!("dbdcx:functions/", $interface, "@0.1.0#[method]", $name, ".", $create_name),
                );
            )*
        }
    };
}

resource! {
    /// One call of a function while the query is planned.
    planned_call: PlannedCall = "planning" "call" {
        DESCRIBE: "describe" -> Described,
    }
}

resource! {
    /// One call site.
    operator: Operator = "execution" "operator" {
        PREPARE: "prepare" -> Completion,
        BEGIN_WORK: "begin-work" -> NextStep,
        + CREATE_SCALAR_STEP: "create-scalar-step" -> ScalarStep,
        + CREATE_INPUT_STEP: "create-input-step" -> InputStep,
    }
}

resource! {
    /// The step of a scalar function.
    scalar_step: ScalarStep = "execution" "scalar-step" {
        PREPARE: "prepare" -> Completion,
        FINISH: "finish" -> Completion,
        + CREATE_LOCAL: "create-local" -> ScalarStepLocal,
    }
}

resource! {
    /// A local of a scalar step.
    scalar_step_local: ScalarStepLocal = "execution" "scalar-step-local" {
        PREPARE: "prepare" -> Completion,
        EVALUATE: "evaluate" -> Evaluated,
        FINISH: "finish" -> Reported,
    }
}

resource! {
    /// The step of a table input.
    input_step: InputStep = "execution" "input-step" {
        PREPARE: "prepare" -> Completion,
        FINISH: "finish" -> NextStep,
        + CREATE_LOCAL: "create-local" -> InputStepLocal,
    }
}

resource! {
    /// A local of an input step.
    input_step_local: InputStepLocal = "execution" "input-step-local" {
        PREPARE: "prepare" -> Completion,
        CONSUME: "consume" -> Emitted,
        FINISH: "finish" -> Emitted,
    }
}

resource! {
    /// A work step that the extension asked for.
    work_step: WorkStep = "execution" "work-step" {
        PREPARE: "prepare" -> Completion,
        FINISH: "finish" -> NextStep,
        + CREATE_LOCAL: "create-local" -> WorkStepLocal,
    }
}

resource! {
    /// A local of a work step.
    work_step_local: WorkStepLocal = "execution" "work-step-local" {
        PREPARE: "prepare" -> Completion,
        WORK: "work" -> Worked,
        FINISH: "finish" -> Emitted,
    }
}

/// The locals that take batches from the host.
pub trait TakesBatches: ResourceType + Sized {
    type Outcome: Outcome<Done = Morsel>;
    const RESERVE: &'static str;
    /// `evaluate` or `consume`
    const FUNCTION: Function<Self, Self::Outcome>;
}

impl TakesBatches for ScalarStepLocal {
    type Outcome = Evaluated;
    const RESERVE: &'static str = "dbdcx:functions/execution@0.1.0#[method]scalar-step-local.reserve";
    const FUNCTION: Function<Self, Evaluated> = scalar_step_local::EVALUATE;
}

impl TakesBatches for InputStepLocal {
    type Outcome = Emitted;
    const RESERVE: &'static str = "dbdcx:functions/execution@0.1.0#[method]input-step-local.reserve";
    const FUNCTION: Function<Self, Emitted> = input_step_local::CONSUME;
}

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

/// The metadata for `operator`: that of `describe` with the plan data of its description.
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

/// The locals of a step if the host wants `wanted`: one if the step is serial, otherwise at least one.
pub fn locals(wanted: usize, serial: bool) -> u32 {
    if serial {
        1
    } else {
        u32::try_from(wanted).unwrap_or(u32::MAX).max(1)
    }
}

pub fn is_scalar(metadata: &[u8]) -> Result<bool> {
    let metadata = fb::root_as_metadata(metadata).map_err(Error::other)?;
    Ok(metadata.kind() == fb::FunctionKind::Scalar)
}

/// Creates a resource with the metadata in the heap and runs a function of it to its end.
async fn with_metadata<R: ResourceType, T: Outcome>(
    host: Host<'_>,
    function: Function<R, T>,
    metadata: &[u8],
) -> Result<(Resource<R>, T::Done)> {
    let address = host.engine.put(0, metadata).await?;
    let arguments = [address.into(), (metadata.len() as u32).into()];
    let resource = host.engine.construct(0, &arguments).await?;
    let done = host.complete(function, resource, &[]).await;
    // The function is done: the extension does not read the metadata anymore
    host.engine.free(0, address).await?;
    Ok((resource, done?))
}

pub async fn describe_call(host: Host<'_>, metadata: &[u8]) -> Result<Description> {
    let (call, description) = with_metadata(host, planned_call::DESCRIBE, metadata).await?;
    host.engine.drop(0, call).await?;
    let mut description = parse_description(&description)?;
    if is_scalar(metadata)? && description.inputs.is_empty() {
        // The input of a scalar function is pipelined, and parallel unless it describes it as serial
        description.inputs.push(Input {
            breaking: false,
            serial: false,
        });
    }
    Ok(description)
}

pub async fn prepare_operator(host: Host<'_>, metadata: &[u8]) -> Result<Resource<Operator>> {
    let (operator, ()) = with_metadata(host, operator::PREPARE, metadata).await?;
    Ok(operator)
}

/// Creates and prepares the locals of a step.
pub async fn prepare_locals<S: ResourceType, L: ResourceType>(
    host: Host<'_>,
    step: Resource<S>,
    create: Create<S, L>,
    prepare: Function<L, Completion>,
    locals: u32,
) -> Result<Vec<Resource<L>>> {
    let mut handles = Vec::new();
    for index in 0..locals {
        let local = host.engine.create(0, create, step, &[index.into()]).await?;
        host.complete(prepare, local, &[]).await?;
        handles.push(local);
    }
    Ok(handles)
}

/// Prepares a work step with `locals` locals.
pub async fn prepare_work_step(
    host: Host<'_>,
    step: Resource<WorkStep>,
    locals: u32,
) -> Result<Vec<Resource<WorkStepLocal>>> {
    host.complete(work_step::PREPARE, step, &[locals.into()]).await?;
    let (create, prepare) = (work_step::CREATE_LOCAL, work_step_local::PREPARE);
    prepare_locals(host, step, create, prepare, locals).await
}

/// The arguments of `create-input-step`, without an estimate of the rows.
pub fn input_step_arguments(input: u32, locals: u32) -> [Value; 4] {
    [input.into(), locals.into(), Value::I32(0), Value::I64(0)]
}

/// The step of a table input prepared with `locals` locals.
pub async fn prepare_input_step(
    host: Host<'_>,
    operator: Resource<Operator>,
    input: u32,
    locals: u32,
) -> Result<(Resource<InputStep>, Vec<Resource<InputStepLocal>>)> {
    let arguments = input_step_arguments(input, locals);
    let step = host
        .engine
        .create(0, operator::CREATE_INPUT_STEP, operator, &arguments)
        .await?;
    host.complete(input_step::PREPARE, step, &[]).await?;
    let (create, prepare) = (input_step::CREATE_LOCAL, input_step_local::PREPARE);
    Ok((step, prepare_locals(host, step, create, prepare, locals).await?))
}

/// The step of a scalar function prepared with `locals` locals.
pub async fn prepare_scalar_step(
    host: Host<'_>,
    operator: Resource<Operator>,
    locals: u32,
) -> Result<(Resource<ScalarStep>, Vec<Resource<ScalarStepLocal>>)> {
    let step = host
        .engine
        .create(0, operator::CREATE_SCALAR_STEP, operator, &[locals.into()])
        .await?;
    host.complete(scalar_step::PREPARE, step, &[]).await?;
    let (create, prepare) = (scalar_step::CREATE_LOCAL, scalar_step_local::PREPARE);
    Ok((step, prepare_locals(host, step, create, prepare, locals).await?))
}

/// Writes a batch into the buffer that a local reserves for it, and calls `evaluate` or `consume`.
pub async fn start_batch<L: TakesBatches>(
    engine: &(impl EngineExt + ?Sized),
    instance: usize,
    local: Resource<L>,
    batch: &[u8],
) -> Result<Status<Morsel>> {
    let length = u32::try_from(batch.len()).map_err(Error::other)?;
    let arguments = with_self(engine.resources(), local, &[length.into()])?;
    let address = engine.call(instance, L::RESERVE, &arguments).await?;
    let buffer = Buffer::lift(engine.heap(), address)?;
    if buffer.length < length {
        return Err(Error::new(format!("{local:?} has no buffer of {length} bytes")));
    }
    engine.heap().write(buffer.offset, batch)?;
    let arguments = [buffer.offset.into(), length.into()];
    engine.start(instance, L::FUNCTION, local, &arguments).await
}
