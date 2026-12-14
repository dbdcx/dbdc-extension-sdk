//! Shared by the test extensions: settings, descriptions without columns, the bytes that tasks
//! and workers exchange, pages of the mock server and spinning.

use std::hint::spin_loop;

use arrow_schema::Schema;
use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{Description, HostContext, Metadata, Worker};
use dbdcx::runtime::http::Request;

/// The description of the functions whose output is plain bytes for the tests, not Arrow.
pub fn no_columns() -> Result<Description, Error> {
    Description::from_schema(&Schema::empty())
}

/// A setting of the call, which must not be negative.
pub fn setting(metadata: &Metadata, name: &str) -> Result<u64, Error> {
    let value = metadata
        .setting_i64(name)
        .ok_or_else(|| Error::new(format!("setting {name} is missing")))?;
    u64::try_from(value).map_err(|_| Error::new(format!("setting {name} is negative")))
}

/// The same as a smaller number.
pub fn small_setting(metadata: &Metadata, name: &str) -> Result<u32, Error> {
    u32::try_from(setting(metadata, name)?).map_err(|_| Error::new(format!("setting {name} is too large")))
}

/// For the only worker of a task: emits the state of the task as it is.
pub async fn emit_state(state: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    worker.consume_output(state.to_vec()).await?;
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
