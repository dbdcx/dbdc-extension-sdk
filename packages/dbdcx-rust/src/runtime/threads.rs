//! The thread handshake of the runtime contract. Its functions are core exports and not in an interface: they run
//! before an instance has a stack and thread-locals of its own.

use std::sync::Mutex;
use std::thread::JoinHandle;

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
    /// Defined in dbdcx-wasi-threads (assembly), exported from the extension under this name.
    fn dbdcx_thread_attach(start_argument: u32);
}

/// Keeps the attach object linked; nothing else references it.
#[cfg(target_arch = "wasm32")]
#[used]
static KEEP_THREAD_ATTACH: unsafe extern "C" fn(u32) = dbdcx_thread_attach;
