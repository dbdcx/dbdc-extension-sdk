//! The executor: every operation is a stackless task (a future in the shared heap). A step polls it once with a
//! no-op waker. Leaf futures record why they are pending; the step turns the reason into a suspension status and the
//! task's handle into the continuation. Resuming polls the same task again, on whichever instance the host chose.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll, Waker};

use super::abi::{self, Error, STATUS_HTTP, STATUS_OUTPUT, STATUS_YIELD, Terminal, WorkerResult};
use super::registry::Registry;

/// Why a task is pending.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Suspend {
    Output { pointer: u32, length: u32 },
    Http { request: u32 },
    Yield,
}

thread_local! {
    /// The reason recorded during the current poll; only read by the step that polls, on the same instance.
    static SUSPEND: Cell<Option<Suspend>> = const { Cell::new(None) };
    /// This instance's yield flag, set by the host.
    static YIELD_FLAG: AtomicU32 = const { AtomicU32::new(0) };
}

pub(crate) fn yield_flag_address() -> u32 {
    YIELD_FLAG.with(|flag| flag as *const AtomicU32 as usize as u32)
}

/// Whether the host asked this instance to yield: one atomic load, no host call.
pub fn should_yield() -> bool {
    YIELD_FLAG.with(|flag| flag.load(Ordering::Relaxed) != 0)
}

/// A leaf future that suspends once with a reason, then completes.
pub(crate) struct Suspension(Option<Suspend>);

impl Suspension {
    pub(crate) fn new(reason: Suspend) -> Self {
        Self(Some(reason))
    }
}

impl Future for Suspension {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        match self.0.take() {
            Some(reason) => {
                SUSPEND.set(Some(reason));
                Poll::Pending
            }
            None => Poll::Ready(()),
        }
    }
}

/// Hands the instance back to the host (status -3); the host resumes the task when it schedules it again.
pub async fn yield_now() {
    Suspension::new(Suspend::Yield).await
}

/// Offers output (status -1) and waits until the host has taken it. The bytes stay unchanged until then.
pub(crate) async fn offer(bytes: Vec<u8>) -> Result<(), Error> {
    let length = u32::try_from(bytes.len()).map_err(|_| Error::new("output exceeds 4 GiB"))?;
    if length == 0 {
        return Err(Error::new("output must not be empty"));
    }
    Suspension::new(Suspend::Output {
        pointer: bytes.as_ptr() as usize as u32,
        length,
    })
    .await;
    drop(bytes);
    Ok(())
}

type TaskFuture = Pin<Box<dyn Future<Output = Result<Terminal, Error>>>>;

/// A suspended task. Tasks are polled by one instance at a time: the host serializes the steps of a continuation.
struct Task(TaskFuture);

// SAFETY: all instances share one address space; a task is only polled by the step that checked it out
unsafe impl Send for Task {}

static TASKS: Registry<Task> = Registry::new();

/// Runs a new operation: polls it once and suspends it if it is pending.
pub(crate) fn run(future: impl Future<Output = Result<Terminal, Error>> + 'static, result: &mut WorkerResult) -> i32 {
    poll(Task(Box::pin(future)), None, result)
}

pub(crate) fn resume(handle: u32, result: &mut WorkerResult) -> i32 {
    match TASKS.take(handle) {
        Some(task) => poll(task, Some(handle), result),
        None => abi::complete(result, Err(Error::new(format!("unknown continuation {handle}")))),
    }
}

/// Drops a suspended task with everything it owns: pending output, HTTP requests, the lease of its local.
pub(crate) fn cancel(handle: u32, result: &mut WorkerResult) -> i32 {
    match TASKS.remove(handle) {
        Some(task) => {
            drop(task);
            abi::complete(result, Ok(Terminal::default()))
        }
        None => abi::complete(result, Err(Error::new(format!("unknown continuation {handle}")))),
    }
}

fn poll(mut task: Task, handle: Option<u32>, result: &mut WorkerResult) -> i32 {
    SUSPEND.set(None);
    let polled = task.0.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    match polled {
        Poll::Ready(outcome) => {
            if let Some(handle) = handle {
                TASKS.release(handle);
            }
            drop(task);
            abi::complete(result, outcome)
        }
        Poll::Pending => {
            let Some(reason) = SUSPEND.take() else {
                if let Some(handle) = handle {
                    TASKS.release(handle);
                }
                drop(task);
                return abi::complete(result, Err(Error::new("a task is pending without a suspension")));
            };
            let continuation = match handle {
                Some(handle) => {
                    TASKS.put_back(handle, task);
                    handle
                }
                None => TASKS.insert(task),
            };
            let (value, length, status) = match reason {
                Suspend::Output { pointer, length } => (pointer, length, STATUS_OUTPUT),
                Suspend::Http { request } => (request, 0, STATUS_HTTP),
                Suspend::Yield => (0, 0, STATUS_YIELD),
            };
            *result = WorkerResult {
                value,
                length,
                continuation,
                report: 0,
            };
            status
        }
    }
}
