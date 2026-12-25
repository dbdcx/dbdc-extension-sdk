//! The values of jco as those of the host core, and back. jco gives a variant as `{tag, val}` with the cases in kebab
//! case, an enum as its case, a record as an object with its fields in camel case, an option as the value or
//! `undefined`, a `list<u8>` as a `Uint8Array` and 64 bits as a bigint.

use dbdcx_test_core::execution::{MorselGenerator, MorselSource, Work};
use dbdcx_test_core::types::{self, Metric, Report, Wait};
use dbdcx_test_core::{Error, Result, Status};
use js_sys::{Array, Object, Reflect, Uint8Array};
use wasm_bindgen::prelude::*;

pub(crate) fn js_error(error: JsValue) -> Error {
    let message = Reflect::get(&error, &"message".into()).ok().and_then(|m| m.as_string());
    Error::new(
        message
            .or_else(|| error.as_string())
            .unwrap_or_else(|| format!("{error:?}")),
    )
}

pub(crate) fn get(object: &JsValue, key: &str) -> Result<JsValue> {
    Reflect::get(object, &key.into()).map_err(js_error)
}

pub(crate) fn set(object: &Object, key: &str, value: impl Into<JsValue>) {
    let _ = Reflect::set(object, &key.into(), &value.into());
}

// From jco

pub(crate) fn u32(value: &JsValue) -> Result<u32> {
    let number = value.as_f64().ok_or_else(|| Error::new("a value is no number"))?;
    Ok(number as u32)
}

pub(crate) fn u64(value: &JsValue) -> Result<u64> {
    u64::try_from(value.clone()).map_err(|_| Error::new("a value is no u64"))
}

pub(crate) fn string(value: &JsValue) -> Result<String> {
    value.as_string().ok_or_else(|| Error::new("a value is no string"))
}

pub(crate) fn bytes(value: &JsValue) -> Result<Vec<u8>> {
    match value.dyn_ref::<Uint8Array>() {
        Some(bytes) => Ok(bytes.to_vec()),
        None => Err(Error::new("a value is no Uint8Array")),
    }
}

pub(crate) fn option<T>(value: &JsValue, convert: impl FnOnce(&JsValue) -> Result<T>) -> Result<Option<T>> {
    if value.is_undefined() || value.is_null() {
        return Ok(None);
    }
    convert(value).map(Some)
}

pub(crate) fn list<T>(value: &JsValue, convert: impl Fn(&JsValue) -> Result<T>) -> Result<Vec<T>> {
    match value.dyn_ref::<Array>() {
        Some(array) => array.iter().map(|item| convert(&item)).collect(),
        None => Err(Error::new("a value is no array")),
    }
}

pub(crate) fn pair(value: &JsValue) -> Result<(String, String)> {
    let pair = Array::from(value);
    Ok((string(&pair.get(0))?, string(&pair.get(1))?))
}

fn tag(variant: &JsValue) -> Result<String> {
    string(&get(variant, "tag")?)
}

fn val(variant: &JsValue) -> Result<JsValue> {
    get(variant, "val")
}

fn wait(value: &JsValue) -> Result<Wait> {
    Ok(match tag(value)?.as_str() {
        "turn" => Wait::Turn,
        "http" => Wait::Http(u32(&val(value)?)?),
        "external-source" => Wait::ExternalSource,
        "morsel" => Wait::Morsel,
        other => return Err(Error::new(format!("unknown wait {other}"))),
    })
}

pub(crate) fn report(value: &JsValue) -> Result<Report> {
    let metric = |metric: &JsValue| {
        Ok(Metric {
            id: u32(&get(metric, "id")?)?,
            value: u64(&get(metric, "value")?)?,
        })
    };
    Ok(Report {
        progress: u64(&get(value, "progress")?)?,
        estimated_total: option(&get(value, "estimatedTotal")?, u64)?,
        metrics: list(&get(value, "metrics")?, metric)?,
        status: option(&get(value, "status")?, string)?,
    })
}

fn work(value: &JsValue) -> Result<Work> {
    let mut morsel_source = get(value, "morselSource")?;
    if morsel_source.is_undefined() {
        // Released contracts through 0.2.0 called the morsel source `work`.
        morsel_source = get(value, "work")?;
    }
    Ok(Work {
        body: u32(&get(value, "body")?)?,
        state: bytes(&get(value, "state")?)?,
        morsel_source: match tag(&morsel_source)?.as_str() {
            "once" => MorselSource::Once,
            "morsels" => {
                let generator = val(&morsel_source)?;
                MorselSource::Morsels(MorselGenerator {
                    body: u32(&get(&generator, "body")?)?,
                    state: bytes(&get(&generator, "state")?)?,
                })
            }
            "input" => MorselSource::Input(u32(&val(&morsel_source)?)?),
            other => return Err(Error::new(format!("unknown morsel source {other}"))),
        },
        produces_output: get(value, "producesOutput")?.is_truthy(),
        max_workers: u32(&get(value, "maxWorkers")?)?,
    })
}

/// What `describe`, `run` or their `-resume` returned, of whatever resource.
pub(crate) fn status(value: &JsValue) -> Result<Status> {
    let payload = val(value)?;
    Ok(match tag(value)?.as_str() {
        "done" => Status::Done(option(&payload, bytes)?),
        "work" | "task" => Status::Scheduled(work(&payload)?),
        "waiting" => Status::Waiting(list(&payload, wait)?),
        "output" => Status::Output(bytes(&payload)?),
        "output-needs-morsel" => Status::OutputNeedsMorsel(bytes(&payload)?),
        "morsel" => Status::Morsel(bytes(&payload)?),
        "failed" => return Err(Error(string(&payload)?)),
        other => return Err(Error::new(format!("unknown result {other}"))),
    })
}

// To jco

pub(crate) fn variant(tag: &str, val: Option<JsValue>) -> JsValue {
    let variant = Object::new();
    set(&variant, "tag", tag);
    if let Some(val) = val {
        set(&variant, "val", val);
    }
    variant.into()
}

pub(crate) fn case(tag: &str) -> JsValue {
    variant(tag, None)
}

pub(crate) fn list_of_bytes(bytes: &[u8]) -> JsValue {
    Uint8Array::from(bytes).into()
}

pub(crate) fn optional<T>(value: Option<T>, convert: impl FnOnce(T) -> JsValue) -> JsValue {
    value.map_or(JsValue::UNDEFINED, convert)
}

pub(crate) fn pairs(pairs: Vec<(String, String)>) -> JsValue {
    let array = |(name, value): (String, String)| JsValue::from(Array::of2(&name.into(), &value.into()));
    pairs.into_iter().map(array).collect::<Array>().into()
}

pub(crate) fn source_error(error: types::SourceError) -> JsValue {
    JsValue::from(match error {
        types::SourceError::NotFound => "not-found",
        types::SourceError::OutOfRange => "out-of-range",
        types::SourceError::Unavailable => "unavailable",
        types::SourceError::Unsupported => "unsupported",
        types::SourceError::Invalid => "invalid",
        types::SourceError::Failed => "failed",
    })
}
