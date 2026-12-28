//! Encode call arguments once, before planning, bound to the signature of the function in the manifest as a host binds
//! them. One IPC stream can hold several input morsels.

use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray, new_null_array};
use arrow_ipc::reader::StreamReader;
use arrow_schema::DataType;
use dbdcx_manifest::Manifest;
use dbdcx_schemas::functions as fb;
use dbdcx_test_core::{
    binding::{Binder, convert_batch},
    functions::{encode_metadata, external_source_argument, stream},
    scheduler::Options,
};
use dbdcx_test_native::Runtime;
use std::sync::Arc;

use super::{Argument, Call, Error, ExternalSourceFile, Host, Kind, Result};

/// The batches of an input. Those of a scalar call are its varying arguments, in the types of their parameters.
fn input(binder: &mut Binder<'_>, bytes: &[u8], options: &mut Options) -> Result<()> {
    let reader = StreamReader::try_new(bytes, None).map_err(Error::other)?;
    let given = reader.schema();
    let schema = if options.kind == Kind::Scalar {
        if !options.inputs.is_empty() {
            return Err(Error::new("a scalar call takes one stream with all varying arguments"));
        }
        binder.columns(&given)?
    } else {
        binder.table_input(options.inputs.len() as u32, &given)?;
        given
    };
    let batch = |batch| match options.kind {
        Kind::Scalar => stream(&schema, Some(&convert_batch(&batch, &schema)?)),
        Kind::Table => stream(&schema, Some(&batch)),
    };
    let batches = reader.map(|read| batch(read.map_err(Error::other)?));
    let batches = batches.collect::<Result<_>>()?;
    options.inputs.push(batches);
    Ok(())
}

pub struct Prepared<'a> {
    pub metadata: fb::MetadataT,
    projection: Option<Vec<u32>>,
    replacements: Vec<(usize, &'a [ExternalSourceFile])>,
}

impl Prepared<'_> {
    pub fn planning(&self) -> Vec<u8> {
        encode_metadata(&self.metadata)
    }

    pub fn execution(mut self, runtime: &Runtime) -> Result<Vec<u8>> {
        // Keep bindings and their descriptors (including sizes) in sync without resolving the host twice.
        let arguments = self.metadata.arguments.get_or_insert_default();
        for (position, files) in self.replacements {
            arguments[position] = bind(runtime, position, files.to_vec())?;
        }
        self.metadata.projection = self.projection;
        Ok(encode_metadata(&self.metadata))
    }
}

fn bind(runtime: &Runtime, position: usize, files: Vec<ExternalSourceFile>) -> Result<fb::ArgumentT> {
    let binding = position as u32;
    let argument = external_source_argument(binding, Some(&files));
    runtime.imports().external_sources()?.bind(binding, Some(files));
    Ok(argument)
}

pub fn prepare<'a>(
    call: &'a Call,
    manifest: &Manifest,
    host: &dyn Host,
    runtime: &Runtime,
    options: &mut Options,
) -> Result<Prepared<'a>> {
    prepare_with(call, manifest, host, options, |position, files| {
        bind(runtime, position, files)
    })
}

/// Both hosts use the same argument conversions, null defaults and validation.
pub fn prepare_with<'a>(
    call: &'a Call,
    manifest: &Manifest,
    host: &dyn Host,
    options: &mut Options,
    mut bind_files: impl FnMut(usize, Vec<ExternalSourceFile>) -> Result<fb::ArgumentT>,
) -> Result<Prepared<'a>> {
    let mut binder = Binder::new(manifest, call.kind, &call.function)?;
    let mut replacements = Vec::new();
    for arg in &call.arguments {
        let position = binder.position();
        let constant = |value: ArrayRef| Some(value);
        let value = match arg {
            Argument::Null => constant(new_null_array(&DataType::Null, 1)),
            Argument::Text(s) => constant(Arc::new(StringArray::from(vec![s.as_str()]))),
            Argument::Integer(n) => constant(Arc::new(Int64Array::from(vec![*n]))),
            Argument::Boolean(b) => constant(Arc::new(BooleanArray::from(vec![*b]))),
            Argument::Float(n) => constant(Arc::new(Float64Array::from(vec![*n]))),
            Argument::Constant(value) => constant(value.clone()),
            Argument::Input(bytes) => {
                input(&mut binder, bytes, options)?;
                None
            }
            Argument::Sources(name) => {
                binder.external_source(bind_files(position, host.sources(name)?)?)?;
                None
            }
            Argument::Files(files) => {
                binder.external_source(bind_files(position, files.clone())?)?;
                None
            }
            Argument::ChangingFiles { planned, executed } => {
                binder.external_source(bind_files(position, planned.clone())?)?;
                replacements.push((position, executed.as_slice()));
                None
            }
        };
        if let Some(value) = value {
            binder.constant(&value)?;
        }
    }
    if call.kind == Kind::Scalar && call.projection.is_some() {
        return Err(Error::new("a scalar call has no projection"));
    }
    if call.kind == Kind::Scalar && options.inputs.is_empty() {
        return Err(Error::new("a scalar call requires an Arrow input stream"));
    }
    Ok(Prepared {
        metadata: binder.finish()?,
        projection: call.projection.clone(),
        replacements,
    })
}
