//! Tasks (runtime contract, Tasks): functions that the host runs on an instance that it chooses, also at the same time,
//! and the state that they share.
//!
//! A task is the address of its code, which is the same in every instance, and the bytes of its argument.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::IntoFuture;
use std::pin::Pin;

use arrow_buffer::Buffer;

use super::{Context, Extension};
use crate::bindings::dbdcx::runtime::tasks::{self as host, PendingTask, SharedState, TaskState};
use crate::bindings::dbdcx::runtime::types::{self as wit, Wait};
use crate::bindings::exports::dbdcx::runtime::task_execution::{Guest, GuestTask, TaskResult};
use crate::runtime::Error;
use crate::runtime::memory;
use crate::runtime::task::{self, Call, Operation, Progress};

thread_local! {
    /// The shared state that this instance loaded, by its number. The host never uses a number again.
    static LOADED: RefCell<BTreeMap<u32, Buffer>> = const { RefCell::new(BTreeMap::new()) };
}

pub(super) fn share(state: &[u8]) -> Result<u32, Error> {
    // The host copies the bytes at once
    Ok(host::share(task::buffer(state)?))
}

pub(super) async fn load(state: u32) -> Result<Buffer, Error> {
    loop {
        if let Some(loaded) = LOADED.with_borrow(|loaded| loaded.get(&state).cloned()) {
            return Ok(loaded);
        }
        match host::get_shared(state) {
            SharedState::Pending => task::wait(vec![Wait::Shared(state)]).await,
            SharedState::Ready(bytes) => {
                let bytes = memory::take(bytes)?;
                LOADED.with_borrow_mut(|loaded| loaded.insert(state, bytes.clone()));
                return Ok(bytes);
            }
            SharedState::Taken => return Err(Error::new("shared state was taken, but not loaded")),
        }
    }
}

/// A task that was spawned; `.await` returns the bytes of its result. Dropping it does not cancel the task. If a task
/// fails, the call of the function fails.
pub struct Task(PendingTask);

impl IntoFuture for Task {
    type Output = Result<Buffer, Error>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output>>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            loop {
                match self.0.get() {
                    TaskState::Pending => task::wait(vec![Wait::Task(self.0.handle())]).await,
                    TaskState::Finished(None) => return Ok(Buffer::default()),
                    TaskState::Finished(Some(result)) => return memory::take(result),
                }
            }
        })
    }
}

/// The code of a task: gets the bytes of the argument, returns those of the result.
type Body = fn(Vec<u8>) -> Operation<Vec<u8>>;

/// The body of the tasks that run `F`.
#[allow(
    unsafe_code,
    reason = "a function has no state, but Rust does not know how to make one"
)]
fn body<F>(argument: Vec<u8>) -> Operation<Vec<u8>>
where
    F: AsyncFn(&[u8], &mut Context) -> Result<Vec<u8>, Error> + Copy + 'static,
{
    const { assert!(size_of::<F>() == 0, "a task is a function, which captures nothing") }
    // SAFETY: a value without bytes, of a type that is `Copy` and of which `spawn` got a value
    let function = unsafe { std::ptr::NonNull::<F>::dangling().read() };
    Box::pin(async move {
        let mut cx = Context::default();
        let result = function(&argument, &mut cx).await?;
        cx.finish().await;
        Ok(result)
    })
}

pub(super) fn spawn<F>(_: F, argument: &[u8]) -> Result<Task, Error>
where
    F: AsyncFn(&[u8], &mut Context) -> Result<Vec<u8>, Error> + Copy + 'static,
{
    let body: Body = body::<F>;
    // The host copies the argument at once
    Ok(Task(host::spawn(body as usize as u32, task::buffer(argument)?)))
}

pub struct RunningTask {
    body: u32,
    argument: wit::Buffer,
    call: Call<Vec<u8>>,
    /// Until the host dropped the task
    result: RefCell<Vec<u8>>,
}

impl<E: Extension> Guest for E {
    type Task = RunningTask;
}

impl RunningTask {
    #[allow(unsafe_code, reason = "the code of a task has an address")]
    fn operation(&self) -> Result<Operation<Vec<u8>>, Error> {
        let argument = memory::read(self.argument.offset, self.argument.length as usize);
        let argument = argument.ok_or_else(|| Error::new("the argument is not in an allocation of the heap"))?;
        // SAFETY: the host passes on what `spawn` gave it, and every instance has the same functions
        let body = unsafe { std::mem::transmute::<usize, Body>(self.body as usize) };
        Ok(body(argument))
    }

    fn result(&self, progress: Progress<Vec<u8>>) -> TaskResult {
        match progress {
            Progress::Done(result) if result.is_empty() => TaskResult::Done(None),
            Progress::Done(result) => {
                self.result.replace(result);
                match task::buffer(&self.result.borrow()) {
                    Ok(buffer) => TaskResult::Done(Some(buffer)),
                    Err(Error(message)) => TaskResult::Failed(message),
                }
            }
            Progress::Waiting(waits) => TaskResult::Waiting(waits),
            Progress::Failed(message) => TaskResult::Failed(message),
        }
    }
}

impl GuestTask for RunningTask {
    fn new(body: u32, argument: wit::Buffer) -> Self {
        Self {
            body,
            argument,
            call: Call::default(),
            result: RefCell::default(),
        }
    }

    fn run(&self) -> TaskResult {
        self.result(self.call.start(|| self.operation()))
    }

    fn run_resume(&self) -> TaskResult {
        self.result(self.call.resume())
    }
}
