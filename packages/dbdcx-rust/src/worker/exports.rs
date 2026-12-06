//! The core exports of the worker contract: allocation, input buffers, the step entry, the yield flag and the
//! thread handshake.

use std::sync::Mutex;
use std::thread::JoinHandle;

use super::abi::{self, CAPABILITY_FUNCTIONS, Error, OP_CANCEL, OP_RESUME, WorkerResult};
use super::{memory, task};
use crate::functions::Registration;

/// Allocates `size` bytes in the shared heap; returns 0 on failure.
#[unsafe(no_mangle)]
pub extern "C" fn dbdcx_worker_alloc(size: u32) -> u32 {
    memory::allocate(size as usize).unwrap_or(0)
}

/// Frees an allocation of `dbdcx_worker_alloc`; freeing 0 does nothing.
#[unsafe(no_mangle)]
pub extern "C" fn dbdcx_worker_free(pointer: u32) {
    memory::free(pointer)
}

/// Copies bytes into an allocation the host frees with `dbdcx_worker_free`.
pub(crate) fn allocate_payload(bytes: &[u8]) -> Result<(u32, u32), Error> {
    if bytes.is_empty() {
        return Ok((0, 0));
    }
    let length = u32::try_from(bytes.len()).map_err(|_| Error::new("payload exceeds 4 GiB"))?;
    let pointer = memory::allocate(bytes.len())
        .filter(|pointer| memory::write(*pointer, bytes).is_some())
        .ok_or_else(|| Error::new("out of memory for a payload"))?;
    Ok((pointer, length))
}

/// Reserves an input buffer of a handle; returns 0 if the handle is unknown or busy.
#[unsafe(no_mangle)]
pub extern "C" fn dbdcx_worker_input(handle: u32, length: u32) -> u32 {
    if length == 0 {
        return 0;
    }
    crate::functions::reserve_input(handle, length as usize).unwrap_or(0)
}

/// Performs one operation (worker contract, Step ABI). [`export!`](crate::export) exports it as `dbdcx_worker_step` with
/// the functions of the extension.
#[doc(hidden)]
pub fn step(
    functions: &'static [Registration],
    operation: u32,
    handle: u32,
    input: u32,
    length: u32,
    result: u32,
) -> i32 {
    let mut record = WorkerResult::default();
    // Before the operation: without a record the host could not learn its result, e.g. a continuation
    if memory::write(result, &record.to_bytes()).is_none() {
        return abi::STATUS_ERROR;
    }
    let status = match operation {
        OP_RESUME => task::resume(handle, &mut record),
        OP_CANCEL => task::cancel(handle, &mut record),
        operation if operation >> 8 == CAPABILITY_FUNCTIONS => {
            crate::functions::dispatch(functions, operation, handle, input, length, &mut record)
        }
        _ => abi::complete(
            &mut record,
            Err(Error::new(format!("unknown operation {operation:#06x}"))),
        ),
    };
    match memory::write(result, &record.to_bytes()) {
        Some(()) => status,
        None => abi::STATUS_ERROR,
    }
}

/// The address of this instance's yield flag.
#[unsafe(no_mangle)]
pub extern "C" fn dbdcx_worker_yield_flag() -> u32 {
    task::yield_flag_address()
}

/// Reserved threads by handle - 1.
static THREADS: Mutex<Vec<Option<JoinHandle<()>>>> = Mutex::new(Vec::new());

/// Reserves a thread: wasi-libc's pthread_create calls `wasi.thread-spawn`, which the host intercepts. The thread
/// function only runs at shutdown, when the host calls `wasi_thread_start`, and returns right away.
#[unsafe(no_mangle)]
pub extern "C" fn dbdcx_thread_create(stack_bytes: u32) -> u32 {
    let Ok(handle) = std::thread::Builder::new()
        .stack_size(stack_bytes as usize)
        .spawn(|| {})
    else {
        return 0;
    };
    let mut threads = THREADS.lock().unwrap_or_else(|e| e.into_inner());
    threads.push(Some(handle));
    threads.len() as u32
}

/// Joins a reserved thread after the host ran its exit path; returns 0 on success.
#[unsafe(no_mangle)]
pub extern "C" fn dbdcx_thread_join(thread_handle: u32) -> u32 {
    let handle = {
        let mut threads = THREADS.lock().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = (thread_handle as usize).checked_sub(1).and_then(|i| threads.get_mut(i)) else {
            return 1;
        };
        slot.take()
    };
    match handle.map(JoinHandle::join) {
        Some(Ok(())) => 0,
        _ => 1,
    }
}

#[cfg(target_arch = "wasm32")]
unsafe extern "C" {
    /// Defined in dbdcx-wasi-threads (assembly), exported from the worker under this name.
    fn dbdcx_thread_attach(start_argument: u32);
}

/// Keeps the attach object linked; nothing else references it.
#[cfg(target_arch = "wasm32")]
#[used]
static KEEP_THREAD_ATTACH: unsafe extern "C" fn(u32) = dbdcx_thread_attach;
