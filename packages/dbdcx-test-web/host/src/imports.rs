//! The functions that an extension imports, on the tables of the host core, by their names in the WIT:
//! `<interface>#<function>`, `#[method]<resource>.<function>` or `#[resource-drop]<resource>`, as jco names them.
//! `dbdcx:runtime/scheduler` is in the instance worker, which reads the yield flag itself.

use dbdcx_test_core::types::{
    BodyState, LogLevel, MorselState, NextState, OpenState, ReadState, ResponseState, SecretValue, SizeState,
    SkipState, StartError,
};
use dbdcx_test_core::{Error, HttpRequest, Imports, Result};
use js_sys::Array;
use wasm_bindgen::prelude::*;

use crate::convert::{
    bytes, case, list, list_of_bytes, option, optional, pair, pairs, report, source_error, string, u32, u64, variant,
};

/// What a function returned: its value, or the error case of its `result`.
pub(crate) type Returned = std::result::Result<JsValue, JsValue>;

fn open_state(state: OpenState) -> JsValue {
    match state {
        OpenState::Pending => case("pending"),
        OpenState::Open => case("open"),
        OpenState::Failed(error) => variant("failed", Some(source_error(error))),
    }
}

/// Runs a function for the instance; an error is a mistake of the extension.
pub(crate) fn call(imports: &Imports, instance: usize, name: &str, args: &Array) -> Result<Returned> {
    let arg = |index| args.get(index);
    let (interface, function) = name
        .split_once('#')
        .ok_or_else(|| Error::new(format!("no function: {name}")))?;
    let interface = interface.split_once('@').map_or(interface, |(interface, _)| interface);
    let caller = imports.caller(instance)?;
    let value = match (interface, function) {
        ("dbdcx:runtime/tasks", "produce-morsel") => match imports.execution()?.produce_morsel(caller)? {
            MorselState::Pending => case("pending"),
            MorselState::Ready(morsel) => variant("ready", Some(list_of_bytes(&morsel))),
            MorselState::End => case("end"),
        },
        ("dbdcx:runtime/tasks", "take-result") => optional(imports.execution()?.take_result(caller)?, |result| {
            list_of_bytes(&result)
        }),
        ("dbdcx:functions/execution", "report-metrics") => {
            imports.execution()?.report_metrics(report(&arg(0))?)?;
            JsValue::UNDEFINED
        }
        ("dbdcx:runtime/logging", "log") => {
            let level = match string(&arg(0))?.as_str() {
                "trace" => LogLevel::Trace,
                "info" => LogLevel::Info,
                "warning" => LogLevel::Warning,
                "error" => LogLevel::Error,
                level => return Err(Error::new(format!("no level {level}"))),
            };
            imports.log(instance, level, string(&arg(1))?, string(&arg(2))?)?;
            JsValue::UNDEFINED
        }
        ("dbdcx:runtime/http", "start") => {
            let request = arg(0);
            let get = |key| crate::convert::get(&request, key);
            let request = HttpRequest {
                method: string(&get("method")?)?,
                url: string(&get("url")?)?,
                headers: list(&get("headers")?, pair)?,
                body: option(&get("body")?, bytes)?.unwrap_or_default(),
                secret: option(&get("secret")?, u32)?,
            };
            return Ok(match imports.http()?.start(request) {
                Ok(id) => Ok(id.into()),
                Err(StartError::Failed) => Err("failed".into()),
                Err(StartError::Denied) => Err("denied".into()),
                Err(StartError::NoSecret) => Err("no-secret".into()),
            });
        }
        ("dbdcx:runtime/http", "get-response") => match imports.http()?.get_response(u32(&arg(0))?) {
            ResponseState::Pending => case("pending"),
            ResponseState::Ready { status, headers } => {
                let response = js_sys::Object::new();
                crate::convert::set(&response, "status", status);
                crate::convert::set(&response, "headers", pairs(headers));
                variant("ready", Some(response.into()))
            }
            ResponseState::Failed => case("failed"),
        },
        ("dbdcx:runtime/http", "read-body") => match imports.http()?.read_body(u32(&arg(0))?) {
            BodyState::Pending => case("pending"),
            BodyState::Read(bytes) => variant("read", Some(list_of_bytes(&bytes))),
            BodyState::End => case("end"),
            BodyState::Failed => case("failed"),
        },
        ("dbdcx:runtime/http", "close") => {
            imports.http()?.close(u32(&arg(0))?);
            JsValue::UNDEFINED
        }
        ("dbdcx:runtime/secrets", "read") => {
            let url = option(&arg(2), string)?;
            match imports
                .secrets()?
                .read(u32(&arg(0))?, &string(&arg(1))?, url.as_deref())
            {
                SecretValue::Read(value) => variant("read", Some(value.into())),
                SecretValue::NoSecret => case("no-secret"),
                SecretValue::NotReadable => case("not-readable"),
                SecretValue::UnknownField => case("unknown-field"),
            }
        }
        ("dbdcx:runtime/external-sources", function) => external_source(imports, function, args)?,
        _ => return Err(Error::new(format!("the host has no function {name}"))),
    };
    Ok(Ok(value))
}

/// The functions of external sources. Their resources are the handles of the table.
fn external_source(imports: &Imports, function: &str, args: &Array) -> Result<JsValue> {
    let mut sources = imports.external_sources()?;
    let handle = || u32(&args.get(0));
    Ok(match function {
        "open-random-reader" => sources.open_random_reader(handle()?, u32(&args.get(1))?).into(),
        "open-stream-reader" => sources.open_stream_reader(handle()?, u32(&args.get(1))?).into(),
        "[method]random-reader.opened" | "[method]stream-reader.opened" => open_state(sources.opened(handle()?)?),
        "[method]random-reader.size" => match sources.size(handle()?)? {
            SizeState::Pending => case("pending"),
            SizeState::Known(size) => variant("known", Some(size.into())),
            SizeState::Failed(error) => variant("failed", Some(source_error(error))),
        },
        "[method]random-reader.start-read" => {
            let (offset, length) = (u64(&args.get(1))?, u32(&args.get(2))?);
            sources.start_read(handle()?, offset, length)?.into()
        }
        "[method]pending-read.get" => match sources.get_read(handle()?)? {
            ReadState::Pending => case("pending"),
            ReadState::Read(bytes) => variant("read", Some(list_of_bytes(&bytes))),
            ReadState::Failed(error) => variant("failed", Some(source_error(error))),
        },
        "[method]stream-reader.next" => match sources.next(handle()?)? {
            NextState::Pending => case("pending"),
            NextState::Read(bytes) => variant("read", Some(list_of_bytes(&bytes))),
            NextState::End => case("end"),
            NextState::Failed(error) => variant("failed", Some(source_error(error))),
        },
        "[method]stream-reader.start-skip" => sources.start_skip(handle()?, u64(&args.get(1))?)?.into(),
        "[method]pending-skip.get" => match sources.get_skip(handle()?)? {
            SkipState::Pending => case("pending"),
            SkipState::Skipped(length) => variant("skipped", Some(length.into())),
            SkipState::Failed(error) => variant("failed", Some(source_error(error))),
        },
        drop if drop.starts_with("[resource-drop]") => {
            sources.release(handle()?);
            JsValue::UNDEFINED
        }
        _ => return Err(Error::new(format!("external sources have no function {function}"))),
    })
}
