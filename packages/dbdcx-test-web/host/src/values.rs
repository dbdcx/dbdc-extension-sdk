//! Arguments as JavaScript values: Arrow arrays of the types that the values have in JavaScript, which the binding of
//! the call converts to the types of the parameters, as SQL converts them (`dbdcx_test_core::binding`).

use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, ListArray, NullArray, StringArray};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::Field;
use dbdcx_test_core::{Error, Result};
use js_sys::{Array, BigInt, Uint8Array};
use wasm_bindgen::{JsCast, JsValue};

/// The largest integer that a JavaScript number holds exactly.
const SAFE: f64 = 9_007_199_254_740_991.0;

/// A column of values: text, booleans, numbers (integers if every one is), BigInts, bytes (`Uint8Array`), arrays,
/// which are lists, or null and undefined for NULL. `what` names them in errors.
pub fn column(values: &[JsValue], what: &str) -> Result<ArrayRef> {
    let present: Vec<&JsValue> = values
        .iter()
        .filter(|value| !value.is_null() && !value.is_undefined())
        .collect();
    let all = |test: fn(&JsValue) -> bool| present.iter().all(|value| test(value));
    let array: ArrayRef = if present.is_empty() {
        Arc::new(NullArray::new(values.len()))
    } else if all(JsValue::is_string) {
        Arc::new(StringArray::from_iter(values.iter().map(JsValue::as_string)))
    } else if all(|value| value.as_bool().is_some()) {
        Arc::new(BooleanArray::from_iter(values.iter().map(JsValue::as_bool)))
    } else if all(|value| value.is_bigint() || value.as_f64().is_some()) {
        numbers(values, what)?
    } else if all(|value| value.is_instance_of::<Uint8Array>()) {
        let bytes: Vec<Option<Vec<u8>>> = values
            .iter()
            .map(|value| value.dyn_ref::<Uint8Array>().map(Uint8Array::to_vec))
            .collect();
        Arc::new(BinaryArray::from_iter(bytes))
    } else if all(Array::is_array) {
        list(values, what)?
    } else {
        return Err(Error::new(format!(
            "{what} must be text, booleans, numbers, BigInts, bytes, arrays or null, of one kind"
        )));
    };
    Ok(array)
}

/// A column of numbers and BigInts: integers if every one is, doubles otherwise.
fn numbers(values: &[JsValue], what: &str) -> Result<ArrayRef> {
    let integral = values.iter().all(|value| match value.as_f64() {
        Some(number) => number.fract() == 0.0 && number.abs() <= SAFE,
        None => true,
    });
    let integer = |value: &JsValue| match value.as_f64() {
        Some(number) => Ok(number as i64),
        None => {
            let big = value.clone().unchecked_into::<BigInt>();
            i64::try_from(big).map_err(|_| Error::new(format!("{what} has a BigInt that is too large")))
        }
    };
    let present = |value: &JsValue| !value.is_null() && !value.is_undefined();
    if integral {
        let integers = values
            .iter()
            .map(|value| present(value).then(|| integer(value)).transpose());
        return Ok(Arc::new(Int64Array::from(integers.collect::<Result<Vec<_>>>()?)));
    }
    let double = |value: &JsValue| match value.as_f64() {
        Some(number) => Ok(number),
        None => integer(value).map(|integer| integer as f64),
    };
    let doubles = values
        .iter()
        .map(|value| present(value).then(|| double(value)).transpose());
    Ok(Arc::new(Float64Array::from(doubles.collect::<Result<Vec<_>>>()?)))
}

/// A column of arrays, each a list, or null.
fn list(values: &[JsValue], what: &str) -> Result<ArrayRef> {
    let mut offsets = vec![0i32];
    let mut valid = vec![];
    let mut elements = vec![];
    for value in values {
        let present = Array::is_array(value);
        if present {
            elements.extend(Array::from(value).iter());
        }
        valid.push(present);
        offsets.push(elements.len() as i32);
    }
    let elements = column(&elements, &format!("an element of {what}"))?;
    let field = Arc::new(Field::new("element", elements.data_type().clone(), true));
    let list = ListArray::try_new(
        field,
        OffsetBuffer::new(offsets.into()),
        elements,
        Some(NullBuffer::from(valid)),
    );
    Ok(Arc::new(list.map_err(Error::other)?))
}

/// A constant: one value as a column of one row.
pub fn constant(value: &JsValue, what: &str) -> Result<ArrayRef> {
    column(std::slice::from_ref(value), what)
}
