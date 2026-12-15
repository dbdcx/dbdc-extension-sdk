//! Shared by the test extensions: settings, output of one text, the bytes that tasks and workers exchange, pages of the
//! mock server and spinning.

use std::hint::spin_loop;
use std::sync::Arc;

use dbdcx::Error;
use dbdcx::arrow_array::{RecordBatch, StringArray};
use dbdcx::arrow_buffer::Buffer;
use dbdcx::arrow_schema::{DataType, Field, Schema};
use dbdcx::functions::{Description, HostContext, Metadata, Worker};
use dbdcx::runtime::http::Request;

/// The output of the functions that emit with [`emit_text`]: one column `text`.
fn text_schema() -> Schema {
    Schema::new(vec![Field::new("text", DataType::Utf8, false)])
}

/// The description of the functions that emit with [`emit_text`].
pub fn text_column() -> Result<Description, Error> {
    Description::from_schema(&text_schema())
}

/// Emits one row with this text.
pub async fn emit_text(worker: &mut Worker, text: impl AsRef<str>) -> Result<(), Error> {
    let column = Arc::new(StringArray::from(vec![text.as_ref()]));
    let batch = RecordBatch::try_new(Arc::new(text_schema()), vec![column]).map_err(|e| Error::new(e.to_string()))?;
    worker.emit_rows(&batch).await
}

/// A setting of the call, a number that is not negative.
pub fn setting(metadata: &Metadata, name: &str) -> Result<u64, Error> {
    let value = metadata
        .setting(name)
        .ok_or_else(|| Error::new(format!("setting {name} is missing")))?;
    value
        .parse()
        .map_err(|_| Error::new(format!("setting {name} is no number: {value}")))
}

/// The same as a smaller number.
pub fn small_setting(metadata: &Metadata, name: &str) -> Result<u32, Error> {
    u32::try_from(setting(metadata, name)?).map_err(|_| Error::new(format!("setting {name} is too large")))
}

/// For the only worker of a task: emits the state of the task, which is text.
pub async fn emit_state(state: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let text = str::from_utf8(state).map_err(|_| Error::new("the state is not UTF-8"))?;
    emit_text(worker, text).await?;
    Ok(Vec::new())
}

/// Numbers as the state, a morsel or the result of a worker.
pub fn to_bytes<const N: usize>(numbers: [u64; N]) -> Vec<u8> {
    numbers.map(u64::to_le_bytes).concat()
}

/// All numbers in these bytes.
pub fn numbers(bytes: &[u8]) -> Result<Vec<u64>, Error> {
    match bytes.as_chunks() {
        (numbers, []) => Ok(numbers.iter().copied().map(u64::from_le_bytes).collect()),
        _ => Err(Error::new("the bytes are no numbers")),
    }
}

/// The same if there must be this many.
pub fn from_bytes<const N: usize>(bytes: &[u8]) -> Result<[u64; N], Error> {
    let numbers = numbers(bytes)?.try_into();
    numbers.map_err(|_| Error::new(format!("the bytes are not {N} numbers")))
}

/// Spins until the host wants its thread back.
pub fn spin_until_yield_requested(cx: &HostContext) {
    while !cx.should_yield() {
        spin_loop();
    }
}

/// Fetches a page of the mock server.
pub async fn fetch_page(cx: &HostContext, page: u32) -> Result<String, Error> {
    let response = cx.http(Request::get(format!("http://mock/pages/{page}"))).await?;
    if response.status != 200 {
        return Err(Error::new(format!("page {page}: HTTP {}", response.status)));
    }
    String::from_utf8(response.body).map_err(|_| Error::new(format!("page {page} is not UTF-8")))
}
