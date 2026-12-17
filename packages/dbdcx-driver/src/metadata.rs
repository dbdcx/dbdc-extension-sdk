//! Encode call arguments once, before planning. One IPC stream can hold several input morsels.

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray, new_null_array,
};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{Field, Schema};
use dbdcx_schemas::functions as fb;
use dbdcx_schemas::runtime::SettingT;
use dbdcx_test_core::{functions::with_external_sources, scheduler::Options};
use dbdcx_test_native::Runtime;
use flatbuffers::FlatBufferBuilder;
use std::sync::Arc;

use super::{Argument, Call, Error, Host, Kind, Result};

fn stream(schema: &Schema, batch: Option<&RecordBatch>) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut writer = StreamWriter::try_new(&mut bytes, schema).map_err(Error::other)?;
    if let Some(batch) = batch {
        writer.write(batch).map_err(Error::other)?;
    }
    writer.finish().map_err(Error::other)?;
    drop(writer);
    Ok(bytes)
}

#[derive(Default)]
struct Arguments {
    entries: Vec<fb::ArgumentT>,
    fields: Vec<Arc<Field>>,
    values: Vec<ArrayRef>,
}

impl Arguments {
    fn push(&mut self, data: fb::ArgumentDataT) {
        let mut argument = fb::ArgumentT::default();
        argument.data = data;
        self.entries.push(argument);
    }

    fn scalar(&mut self, field: Arc<Field>, value: ArrayRef, input: Option<u32>) {
        let mut arg = fb::ScalarArgumentT::default();
        arg.field = self.fields.len() as u32;
        arg.name = Some(field.name().clone());
        if let Some(index) = input {
            arg.source = fb::ArgumentSource::Input;
            arg.field_index = index;
        } else {
            arg.source = fb::ArgumentSource::Metadata;
            arg.constant = true;
            arg.value_available = true;
        }
        self.push(fb::ArgumentDataT::ScalarArgument(Box::new(arg)));
        self.fields.push(field);
        self.values.push(value);
    }

    fn constant(&mut self, value: ArrayRef) {
        let field = Field::new("argument", value.data_type().clone(), false);
        self.scalar(Arc::new(field), value, None);
    }

    fn input(&mut self, bytes: &[u8], options: &mut Options) -> Result<()> {
        let reader = StreamReader::try_new(bytes, None).map_err(Error::other)?;
        let schema = reader.schema();
        if options.kind == Kind::Scalar {
            if !options.inputs.is_empty() {
                return Err(Error::new("a scalar call takes one stream with all varying arguments"));
            }
            for (index, field) in schema.fields().iter().enumerate() {
                let nullable = Arc::new(field.as_ref().clone().with_nullable(true));
                self.scalar(nullable, new_null_array(field.data_type(), 1), Some(index as u32));
            }
        } else {
            let mut input = fb::TableInputT::default();
            input.input = options.inputs.len() as u32;
            input.schema = Some(stream(&schema, None)?);
            self.push(fb::ArgumentDataT::TableInput(Box::new(input)));
        }
        let batches = reader.map(|batch| stream(&schema, Some(&batch.map_err(Error::other)?)));
        options.inputs.push(batches.collect::<Result<_>>()?);
        Ok(())
    }
}

pub fn prepare(call: &Call, host: &dyn Host, runtime: &Runtime, options: &mut Options) -> Result<Vec<u8>> {
    let mut args = Arguments::default();
    let mut bindings = Vec::new();
    for arg in &call.arguments {
        match arg {
            Argument::Text(s) => args.constant(Arc::new(StringArray::from(vec![s.as_str()]))),
            Argument::Integer(n) => args.constant(Arc::new(Int64Array::from(vec![*n]))),
            Argument::Boolean(b) => args.constant(Arc::new(BooleanArray::from(vec![*b]))),
            Argument::Float(n) => args.constant(Arc::new(Float64Array::from(vec![*n]))),
            Argument::Input(bytes) => args.input(bytes, options)?,
            Argument::Sources(name) => bindings.push((args.entries.len() + bindings.len(), name)),
        }
    }
    if call.kind == Kind::Scalar && options.inputs.is_empty() {
        return Err(Error::new("a scalar call requires an Arrow input stream"));
    }
    let mut metadata = fb::MetadataT::default();
    metadata.name = Some(call.function.clone());
    metadata.arguments = Some(args.entries);
    metadata.settings = Some(
        call.settings
            .iter()
            .map(|(name, value)| {
                let mut setting = SettingT::default();
                setting.name = name.clone();
                setting.value = Some(value.clone());
                setting
            })
            .collect(),
    );
    let schema = Arc::new(Schema::new(args.fields));
    let row = RecordBatch::try_new_with_options(
        schema.clone(),
        args.values,
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .map_err(Error::other)?;
    metadata.scalar_arguments = Some(stream(&schema, Some(&row))?);
    let mut builder = FlatBufferBuilder::new();
    let root = metadata.pack(&mut builder);
    builder.finish(root, None);
    let mut bytes = builder.finished_data().to_vec();
    for (index, (position, name)) in bindings.into_iter().enumerate() {
        let binding = index as u32;
        let files = host.sources(name)?;
        bytes = with_external_sources(&bytes, position, binding, Some(&files))?;
        runtime.imports().external_sources()?.bind(binding, Some(files));
    }
    Ok(bytes)
}
