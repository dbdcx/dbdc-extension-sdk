//! Calls bound to the signatures of the manifest, as hosts bind them (functions contract, Manifest): a call has an
//! argument for every parameter, of its kind, a constant has the type of its parameter, and an optional parameter that
//! the call leaves out gets NULL of its type. Extensions read their arguments in the types that they declare.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, RecordBatchOptions, new_null_array};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use dbdcx_manifest::{Argument as ParameterKind, Function, Manifest, Parameter};
use dbdcx_schemas::functions as fb;

use crate::functions::{Kind, stream};
use crate::{Error, Result};

/// The metadata of a call, argument by argument, each that of the next parameter of its function.
pub struct Binder<'a> {
    function: &'a Function,
    /// The next parameter
    parameter: usize,
    arguments: Vec<fb::ArgumentT>,
    /// The scalar arguments: their fields and, for constants, their values
    fields: Vec<FieldRef>,
    values: Vec<ArrayRef>,
}

impl<'a> Binder<'a> {
    /// A call of the function of this kind and name, which the manifest must declare.
    pub fn new(manifest: &'a Manifest, kind: Kind, name: &str) -> Result<Self> {
        let kind = match kind {
            Kind::Scalar => dbdcx_manifest::Kind::Scalar,
            Kind::Table => dbdcx_manifest::Kind::Table,
        };
        let function = manifest
            .function(kind, name)
            .ok_or_else(|| Error::new(format!("the manifest declares no {kind} function {name}")))?;
        Ok(Self {
            function,
            parameter: 0,
            arguments: vec![],
            fields: vec![],
            values: vec![],
        })
    }

    /// The position of the next argument in the metadata.
    pub fn position(&self) -> usize {
        self.arguments.len()
    }

    /// The kind of argument that the next parameter takes; None after the last.
    pub fn next_kind(&self) -> Option<ParameterKind> {
        self.function
            .parameters
            .get(self.parameter)
            .map(|parameter| parameter.kind)
    }

    /// The next parameter, which must take an argument of this kind.
    fn next(&mut self, kind: ParameterKind) -> Result<&'a Parameter> {
        let function = self.function;
        let Some(parameter) = function.parameters.get(self.parameter) else {
            return Err(Error::new(format!(
                "{} takes {} arguments, not more",
                function.name,
                function.parameters.len()
            )));
        };
        if parameter.kind != kind {
            return Err(Error::new(format!(
                "{} is {} and not {}",
                self.what(parameter),
                kind_name(parameter.kind),
                kind_name(kind)
            )));
        }
        self.parameter += 1;
        Ok(parameter)
    }

    /// E.g. `argument 2 of read_xlsx, sheet`.
    fn what(&self, parameter: &Parameter) -> String {
        let position = self
            .function
            .parameters
            .iter()
            .position(|p| p == parameter)
            .unwrap_or_default();
        format!(
            "argument {} of {}, {},",
            position + 1,
            self.function.name,
            parameter.name
        )
    }

    /// The field of a scalar parameter, with the metadata of its type, e.g. that it is JSON.
    fn field(&self, parameter: &Parameter) -> Result<Field> {
        let data_type = parameter
            .data_type
            .as_ref()
            .ok_or_else(|| Error::new(format!("{} has no type", self.what(parameter))))?;
        Ok(data_type.field(&parameter.name))
    }

    fn push(&mut self, data: fb::ArgumentDataT) {
        let mut argument = fb::ArgumentT::default();
        argument.data = data;
        self.arguments.push(argument);
    }

    fn scalar(&mut self, field: Field, value: ArrayRef, input: Option<u32>) {
        let mut argument = fb::ScalarArgumentT::default();
        argument.field = self.fields.len() as u32;
        argument.name = Some(field.name().clone());
        match input {
            Some(index) => {
                argument.source = fb::ArgumentSource::Input;
                argument.field_index = index;
            }
            None => {
                argument.source = fb::ArgumentSource::Metadata;
                argument.constant = true;
                argument.value_available = true;
            }
        }
        self.push(fb::ArgumentDataT::ScalarArgument(Box::new(argument)));
        self.fields.push(Arc::new(field));
        self.values.push(value);
    }

    /// A constant of one value, in the type of its parameter.
    pub fn constant(&mut self, value: &ArrayRef) -> Result<()> {
        if value.len() != 1 {
            return Err(Error::new("an Arrow constant must contain exactly one value"));
        }
        let parameter = self.next(ParameterKind::Scalar)?;
        let field = self.field(parameter)?;
        let value = convert(value, &field, &self.what(parameter))?;
        self.scalar(field, value, None);
        Ok(())
    }

    /// The varying arguments of a scalar call: the columns of its input, each that of the next parameter. Returns the
    /// schema in the types of the parameters, which the batches of the input get with [`convert_batch`].
    pub fn columns(&mut self, schema: &Schema) -> Result<SchemaRef> {
        let mut fields = vec![];
        for (index, given) in schema.fields().iter().enumerate() {
            let parameter = self.next(ParameterKind::Scalar)?;
            let field = self.field(parameter)?;
            if !converts(given.data_type(), field.data_type()) {
                return Err(Error::new(format!(
                    "{} is {} and not {}",
                    self.what(parameter),
                    given.data_type(),
                    field.data_type()
                )));
            }
            let value = new_null_array(field.data_type(), 1);
            self.scalar(field.clone(), value, Some(index as u32));
            fields.push(field);
        }
        Ok(Arc::new(Schema::new(fields)))
    }

    /// A table input, the next of the call.
    pub fn table_input(&mut self, input: u32, schema: &Schema) -> Result<()> {
        self.next(ParameterKind::TableInput)?;
        let mut table = fb::TableInputT::default();
        table.input = input;
        table.schema = Some(stream(schema, None)?);
        self.push(fb::ArgumentDataT::TableInput(Box::new(table)));
        Ok(())
    }

    /// A set of external sources, e.g. of [`external_source_argument`](crate::functions::external_source_argument).
    pub fn external_source(&mut self, argument: fb::ArgumentT) -> Result<()> {
        self.next(ParameterKind::ExternalSource)?;
        self.arguments.push(argument);
        Ok(())
    }

    /// The metadata of the call, with NULL for the optional parameters that it left out.
    pub fn finish(mut self) -> Result<fb::MetadataT> {
        while let Some(parameter) = self.function.parameters.get(self.parameter) {
            if !parameter.optional {
                return Err(Error::new(format!("{} is missing", self.what(parameter))));
            }
            let field = self.field(parameter)?;
            let value = new_null_array(field.data_type(), 1);
            self.parameter += 1;
            self.scalar(field, value, None);
        }
        let mut metadata = fb::MetadataT::default();
        metadata.name = Some(self.function.name.clone());
        metadata.arguments = Some(self.arguments);
        let schema = Arc::new(Schema::new(self.fields));
        // One row also without columns: a zero-column batch needs its row count
        let options = RecordBatchOptions::new().with_row_count(Some(1));
        let row = RecordBatch::try_new_with_options(schema.clone(), self.values, &options).map_err(Error::other)?;
        metadata.scalar_arguments = Some(stream(&schema, Some(&row))?);
        Ok(metadata)
    }
}

fn kind_name(kind: ParameterKind) -> &'static str {
    match kind {
        ParameterKind::Scalar => "a value",
        ParameterKind::TableInput => "a table input",
        ParameterKind::Schema => "a schema",
        ParameterKind::TableReference => "a table reference",
        ParameterKind::ExternalSource => "an external source",
    }
}

/// Whether a value of one type converts to the other, as SQL converts the arguments of a call: to the same type, NULL to
/// any type, numbers to numbers, and text to text, dates and times; lists by their elements.
fn converts(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    let integer = |t: &DataType| t.is_integer();
    let number = |t: &DataType| t.is_numeric();
    let text = |t: &DataType| matches!(t, Utf8 | LargeUtf8 | Utf8View);
    let temporal = |t: &DataType| t.is_temporal() || matches!(t, Interval(_));
    match (from, to) {
        _ if from == to => true,
        (Null, _) => true,
        (List(from), List(to)) => converts(from.data_type(), to.data_type()),
        (from, to) if integer(from) => number(to),
        (from, to) if number(from) => number(to) && !integer(to),
        (from, to) if text(from) => text(to) || temporal(to),
        _ => false,
    }
}

/// A value, or a column, in the type of a field, e.g. of a parameter; `what` names it in errors.
pub fn convert(value: &ArrayRef, field: &Field, what: &str) -> Result<ArrayRef> {
    let to = field.data_type();
    if value.data_type() == to {
        return Ok(value.clone());
    }
    if value.null_count() == value.len() {
        return Ok(new_null_array(to, value.len()));
    }
    let mismatch = || Error::new(format!("{what} is {} and not {to}", value.data_type()));
    if !converts(value.data_type(), to) {
        return Err(mismatch());
    }
    if let (DataType::List(_), DataType::List(element)) = (value.data_type(), to) {
        let list = value.as_any().downcast_ref::<ListArray>().ok_or_else(mismatch)?;
        let values = convert(list.values(), element, &format!("an element of {what}"))?;
        let list = ListArray::try_new(element.clone(), list.offsets().clone(), values, list.nulls().cloned());
        return Ok(Arc::new(list.map_err(Error::other)?));
    }
    // Not safe: a value that does not fit, or text that is no date, is an error and not NULL
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    cast_with_options(value, to, &options).map_err(|error| Error::new(format!("{what} does not convert: {error}")))
}

/// A batch of the input of a scalar call in the schema of [`Binder::columns`].
pub fn convert_batch(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| convert(column, field, &format!("the column {}", field.name())))
        .collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema.clone(), columns, &options).map_err(Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, Int32Type};
    use arrow_array::{BooleanArray, Float64Array, Int64Array, StringArray};

    fn manifest() -> Manifest {
        let yaml = r#"
name: binding
title: Binding
description: Binds calls.
version: 1.0.0
functions:
  - name: read
    kind: table
    description: Reads.
    parameters:
      - name: source
        kind: external_source
      - name: header
        type: bool
      - name: limit
        type: integer
        optional: true
      - name: weights
        type: {name: array, element: double}
        optional: true
  - name: scale
    kind: scalar
    description: Scales.
    parameters:
      - name: value
        type: double
      - name: factor
        type: double
        optional: true
    returns: double
"#;
        Manifest::parse(yaml, |_| unreachable!("the manifest names no files")).unwrap()
    }

    fn sources() -> fb::ArgumentT {
        crate::functions::external_source_argument(0, Some(&[]))
    }

    fn constant(array: impl Array + 'static) -> ArrayRef {
        Arc::new(array)
    }

    #[test]
    fn constants_get_the_types_of_their_parameters() -> Result<()> {
        let manifest = manifest();
        let mut binder = Binder::new(&manifest, Kind::Table, "read")?;
        binder.external_source(sources())?;
        binder.constant(&constant(BooleanArray::from(vec![true])))?;
        binder.constant(&constant(Int64Array::from(vec![7])))?;
        let metadata = binder.finish()?;
        assert_eq!(metadata.arguments.as_ref().map(Vec::len), Some(4));
        let stream = metadata.scalar_arguments.unwrap();
        let reader = arrow_ipc::reader::StreamReader::try_new(&stream[..], None).unwrap();
        let row = reader.into_iter().next().unwrap().unwrap();
        assert_eq!(row.schema().field(1).name(), "limit");
        assert_eq!(row.column(1).as_primitive::<Int32Type>().value(0), 7);
        // The optional parameter that the call left out is NULL of its type
        let DataType::List(element) = row.column(2).data_type() else {
            panic!("weights are no list");
        };
        assert_eq!(element.data_type(), &DataType::Float64);
        assert!(row.column(2).is_null(0));
        Ok(())
    }

    #[test]
    fn arguments_must_fit_their_parameters() -> Result<()> {
        let manifest = manifest();
        let error = |arguments: &[ArrayRef]| {
            let mut binder = Binder::new(&manifest, Kind::Table, "read").unwrap();
            binder.external_source(sources()).unwrap();
            for argument in arguments {
                binder.constant(argument)?;
            }
            binder.finish().map(|_| ())
        };
        let text = error(&[constant(StringArray::from(vec!["true"]))]).unwrap_err().0;
        assert_eq!(text, "argument 2 of read, header, is Utf8 and not Boolean");
        let missing = error(&[]).unwrap_err().0;
        assert_eq!(missing, "argument 2 of read, header, is missing");
        let large = error(&[
            constant(BooleanArray::from(vec![true])),
            constant(Int64Array::from(vec![1 << 40])),
        ]);
        assert!(large.unwrap_err().0.contains("does not convert"));
        let fraction = error(&[
            constant(BooleanArray::from(vec![true])),
            constant(Float64Array::from(vec![1.5])),
        ]);
        assert!(fraction.unwrap_err().0.contains("is Float64 and not Int32"));
        let mut binder = Binder::new(&manifest, Kind::Table, "read")?;
        let kind = binder
            .constant(&constant(BooleanArray::from(vec![true])))
            .unwrap_err()
            .0;
        assert_eq!(
            kind,
            "argument 1 of read, source, is an external source and not a value"
        );
        assert!(Binder::new(&manifest, Kind::Scalar, "read").is_err());
        Ok(())
    }

    #[test]
    fn columns_of_scalar_calls_convert() -> Result<()> {
        let manifest = manifest();
        let mut binder = Binder::new(&manifest, Kind::Scalar, "scale")?;
        let given = Schema::new(vec![Field::new("a", DataType::Int64, false)]);
        let schema = binder.columns(&given)?;
        assert_eq!(binder.finish()?.arguments.map(|a| a.len()), Some(2));
        let batch = RecordBatch::try_new(Arc::new(given), vec![constant(Int64Array::from(vec![1, 2]))]).unwrap();
        let batch = convert_batch(&batch, &schema)?;
        assert_eq!(batch.column(0).as_primitive::<Float64Type>().values(), &[1.0, 2.0]);
        let mut binder = Binder::new(&manifest, Kind::Scalar, "scale")?;
        let text = Schema::new(vec![Field::new("a", DataType::Utf8, false)]);
        assert!(binder.columns(&text).is_err());
        Ok(())
    }
}
