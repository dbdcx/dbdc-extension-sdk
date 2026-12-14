//! Tasks (runtime contract, Tasks): functions that the host runs on an instance that it chooses, also at the same time,
//! and the state that they share.
//!
//! A task is the address of its code, which is the same in every instance, and the bytes of its argument.

use std::any::Any;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::IntoFuture;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;

use serde::{Deserialize, Serialize};

use super::transfer::{Transfer, decode, encode};
use super::{Context, Extension};
use crate::bindings::dbdcx::runtime::tasks::{self as host, PendingTask, SharedState, TaskState};
use crate::bindings::dbdcx::runtime::types::{Buffer, Wait};
use crate::bindings::exports::dbdcx::runtime::task_execution::{Guest, GuestTask, TaskResult};
use crate::runtime::Error;
use crate::runtime::memory;
use crate::runtime::task::{self, Call, Operation, Progress};

/// State that the host keeps for all tasks of the call, from [`Context::share`]. It is only its number, so it can be in
/// arguments; [`Context::load`] returns the value.
#[derive(Serialize, Deserialize)]
#[serde(transparent, bound = "")]
pub struct Shared<T>(u32, #[serde(skip)] PhantomData<fn() -> T>);

impl<T> Clone for Shared<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Shared<T> {}

thread_local! {
    /// The shared values that this instance loaded, by their number. The host never uses a number again.
    static LOADED: RefCell<BTreeMap<u32, Rc<dyn Any>>> = const { RefCell::new(BTreeMap::new()) };
}

pub(super) fn share<T: Transfer>(value: &T) -> Result<Shared<T>, Error> {
    // The host copies the bytes at once
    let state = encode(value)?;
    Ok(Shared(host::share(task::buffer(&state)?), PhantomData))
}

pub(super) async fn load<T: Transfer>(Shared(state, _): Shared<T>) -> Result<Rc<T>, Error> {
    loop {
        if let Some(loaded) = LOADED.with_borrow(|loaded| loaded.get(&state).cloned()) {
            let loaded = loaded.downcast();
            return loaded.map_err(|_| Error::new("shared state has another type"));
        }
        match host::get_shared(state) {
            SharedState::Pending => task::wait(vec![Wait::Shared(state)]).await,
            SharedState::Ready(bytes) => {
                let value: Rc<T> = Rc::new(decode(&memory::take(bytes)?)?);
                LOADED.with_borrow_mut(|loaded| loaded.insert(state, value.clone()));
                return Ok(value);
            }
            SharedState::Taken => return Err(Error::new("shared state was taken, but not loaded")),
        }
    }
}

/// A task that was spawned; `.await` returns its result. Dropping it does not cancel the task. If a task fails, the
/// call of the function fails.
pub struct Task<R> {
    task: PendingTask,
    result: PhantomData<fn() -> R>,
}

impl<R: Transfer> IntoFuture for Task<R> {
    type Output = Result<R, Error>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output>>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            loop {
                match self.task.get() {
                    TaskState::Pending => task::wait(vec![Wait::Task(self.task.handle())]).await,
                    TaskState::Finished(None) => return Err(Error::new("the task returned nothing")),
                    TaskState::Finished(Some(result)) => return decode(&memory::take(result)?),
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
fn body<A, R, F>(argument: Vec<u8>) -> Operation<Vec<u8>>
where
    A: Transfer,
    R: Transfer,
    F: AsyncFn(A, &mut Context) -> Result<R, Error> + Copy + 'static,
{
    const { assert!(size_of::<F>() == 0, "a task is a function, which captures nothing") }
    // SAFETY: a value without bytes, of a type that is `Copy` and of which `spawn` got a value
    let function = unsafe { std::ptr::NonNull::<F>::dangling().read() };
    Box::pin(async move {
        let mut cx = Context::default();
        let result = function(decode(&argument)?, &mut cx).await?;
        cx.finish().await;
        encode(&result)
    })
}

pub(super) fn spawn<A, R, F>(_: F, argument: A) -> Result<Task<R>, Error>
where
    A: Transfer,
    R: Transfer,
    F: AsyncFn(A, &mut Context) -> Result<R, Error> + Copy + 'static,
{
    let body: Body = body::<A, R, F>;
    let argument = encode(&argument)?;
    Ok(Task {
        // The host copies the argument at once
        task: host::spawn(body as usize as u32, task::buffer(&argument)?),
        result: PhantomData,
    })
}

pub struct RunningTask {
    body: u32,
    argument: Buffer,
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
    fn new(body: u32, argument: Buffer) -> Self {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_state_is_only_a_number() {
        // A type that cannot be serialized itself
        struct Opaque;
        let shared = Shared::<Opaque>(7, PhantomData);
        let argument = encode(&(shared, 3u32)).unwrap();
        assert_eq!(argument, b"[7,3]");
        let (Shared(state, _), _): (Shared<Opaque>, u32) = decode(&argument).unwrap();
        assert_eq!(state, 7);
    }
}
