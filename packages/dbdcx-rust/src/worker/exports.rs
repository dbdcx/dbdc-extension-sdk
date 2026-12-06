//! The core exports of the worker contract: allocation, input buffers, the step entry, the yield flag and the
//! thread handshake.

use std::alloc::Layout;
use std::sync::Mutex;
use std::thread::JoinHandle;

use super::abi::{self, CAPABILITY_FUNCTIONS, Error, OP_CANCEL, OP_RESUME, WorkerResult};
use super::task;

/// Bytes before every allocation of `dbdcx_worker_alloc`, holding its total size; keeps the 16-byte alignment.
const HEADER: usize = 16;
const ALIGN: usize = 16;

/// Allocates `size` bytes in the shared heap; returns 0 on failure.
#[unsafe(no_mangle)]
pub extern "C" fn dbdcx_worker_alloc(size: u32) -> u32 {
    let Some(total) = (size as usize).checked_add(HEADER) else {
        return 0;
    };
    let Ok(layout) = Layout::from_size_align(total, ALIGN) else {
        return 0;
    };
    // SAFETY: the layout has a nonzero size
    let base = unsafe { std::alloc::alloc(layout) };
    if base.is_null() {
        return 0;
    }
    // SAFETY: the allocation holds at least HEADER bytes, aligned for usize
    unsafe { (base as *mut usize).write(total) };
    (base as usize + HEADER) as u32
}

/// Frees an allocation of `dbdcx_worker_alloc`; freeing 0 does nothing.
#[unsafe(no_mangle)]
pub extern "C" fn dbdcx_worker_free(pointer: u32) {
    if pointer == 0 {
        return;
    }
    let base = (pointer as usize - HEADER) as *mut u8;
    // SAFETY: the pointer came from dbdcx_worker_alloc, which stored the total size before it
    unsafe {
        let total = (base as *const usize).read();
        std::alloc::dealloc(base, Layout::from_size_align_unchecked(total, ALIGN));
    }
}

/// Copies bytes into an allocation the host frees with `dbdcx_worker_free`.
pub(crate) fn allocate_payload(bytes: &[u8]) -> Result<(u32, u32), Error> {
    if bytes.is_empty() {
        return Ok((0, 0));
    }
    let length = u32::try_from(bytes.len()).map_err(|_| Error::new("payload exceeds 4 GiB"))?;
    let pointer = dbdcx_worker_alloc(length);
    if pointer == 0 {
        return Err(Error::new("out of memory for a payload"));
    }
    // SAFETY: the allocation holds `length` bytes
    unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), pointer as usize as *mut u8, bytes.len()) };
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

/// Performs one operation (worker contract, Step ABI).
#[unsafe(no_mangle)]
pub extern "C" fn dbdcx_worker_step(operation: u32, handle: u32, input: u32, length: u32, result: u32) -> i32 {
    if result == 0 {
        return abi::STATUS_ERROR;
    }
    // SAFETY: the host passes a writable, aligned record of 16 bytes in the shared heap
    let result = unsafe { &mut *(result as usize as *mut WorkerResult) };
    *result = WorkerResult::default();
    match operation {
        OP_RESUME => task::resume(handle, result),
        OP_CANCEL => task::cancel(handle, result),
        operation if operation >> 8 == CAPABILITY_FUNCTIONS => {
            crate::functions::dispatch(operation, handle, input, length, result)
        }
        _ => abi::complete(result, Err(Error::new(format!("unknown operation {operation:#06x}")))),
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
