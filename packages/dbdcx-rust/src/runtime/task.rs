//! Calls that may wait. What such a function does is a stackless task, a future in the shared heap. The call polls it
//! once with a no-op waker. Leaf futures record why they are pending; the call returns the reason and leaves the task
//! in its state. The function's `-resume` polls the same task again, on whichever instance the host chose.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use super::Error;
use crate::bindings::dbdcx::runtime::types::{Buffer, Wait};

/// Why a task is pending.
#[derive(Clone, Copy)]
pub(crate) enum Suspend {
    Output(Buffer),
    Wait(Wait),
}

thread_local! {
    /// The reason recorded during the current poll; only read by the call that polls, on the same instance.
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
struct Suspension(Option<Suspend>);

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

/// Hands the instance back to the host, which resumes the call when it schedules it again.
pub async fn yield_now() {
    Suspension(Some(Suspend::Wait(Wait::Turn))).await
}

/// Waits until something happened to an HTTP request.
pub(crate) async fn wait_for_http(request: u32) {
    Suspension(Some(Suspend::Wait(Wait::Http(request)))).await
}

/// Waits until something happened to a resource of the host for external sources.
pub(crate) async fn wait_for_external_source(handle: u32) {
    Suspension(Some(Suspend::Wait(Wait::ExternalSource(handle)))).await
}

/// Offers output and waits until the host has taken it. The bytes stay unchanged until then.
pub(crate) async fn offer(bytes: Vec<u8>) -> Result<(), Error> {
    if bytes.is_empty() {
        return Err(Error::new("output must not be empty"));
    }
    Suspension(Some(Suspend::Output(buffer(&bytes)?))).await;
    drop(bytes);
    Ok(())
}

/// The range of these bytes, for the host.
pub(crate) fn buffer(bytes: &[u8]) -> Result<Buffer, Error> {
    Ok(Buffer {
        offset: bytes.as_ptr() as usize as u32,
        length: u32::try_from(bytes.len()).map_err(|_| Error::new("a buffer exceeds 4 GiB"))?,
    })
}

/// The range of these bytes, for the host to write into.
pub(crate) fn buffer_mut(bytes: &mut [u8]) -> Result<Buffer, Error> {
    Ok(Buffer {
        offset: bytes.as_mut_ptr() as usize as u32,
        length: u32::try_from(bytes.len()).map_err(|_| Error::new("a buffer exceeds 4 GiB"))?,
    })
}

/// What a function does. It may go on in another instance and so on another thread, hence `Send`: the compiler rejects
/// functions that keep e.g. an `Rc` or the guard of a lock across an await.
pub(crate) type Operation<T> = Pin<Box<dyn Future<Output = Result<T, Error>> + Send>>;

/// What a call returns.
pub(crate) enum Progress<T> {
    Done(T),
    Output(Buffer),
    Waiting(Wait),
    Failed(String),
}

impl<T> Progress<T> {
    pub(crate) fn failed(message: impl Into<String>) -> Self {
        Self::Failed(message.into())
    }
}

/// Whether a state has a call in flight, running or waiting: it has at most one.
#[derive(Default)]
pub(crate) struct InFlight(AtomicBool);

/// The waiting call of one function of a state. Dropped with the state, which cancels it: the future releases what it
/// owns, e.g. output, HTTP requests and reads.
pub(crate) struct Task<T>(Mutex<Option<Operation<T>>>);

impl<T> Default for Task<T> {
    fn default() -> Self {
        Self(Mutex::new(None))
    }
}

impl<T> Task<T> {
    fn lock(&self) -> MutexGuard<'_, Option<Operation<T>>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Calls the function, unless its arguments are invalid or the state has a call in flight.
    pub(crate) fn start(
        &self,
        in_flight: &InFlight,
        operation: impl FnOnce() -> Result<Operation<T>, Error>,
    ) -> Progress<T> {
        if in_flight.0.swap(true, Ordering::AcqRel) {
            return Progress::failed("another call is in flight");
        }
        match operation() {
            Ok(operation) => self.poll(in_flight, operation),
            Err(Error(message)) => {
                in_flight.0.store(false, Ordering::Release);
                Progress::Failed(message)
            }
        }
    }

    /// Continues the call that waits.
    pub(crate) fn resume(&self, in_flight: &InFlight) -> Progress<T> {
        // Taken: a second resume at the same time finds nothing
        let operation = self.lock().take();
        match operation {
            Some(operation) => self.poll(in_flight, operation),
            None => Progress::failed("there is no call to resume"),
        }
    }

    fn poll(&self, in_flight: &InFlight, mut operation: Operation<T>) -> Progress<T> {
        SUSPEND.set(None);
        let polled = operation.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        let progress = match (polled, SUSPEND.take()) {
            (Poll::Pending, Some(reason)) => {
                *self.lock() = Some(operation);
                return match reason {
                    Suspend::Output(buffer) => Progress::Output(buffer),
                    Suspend::Wait(wait) => Progress::Waiting(wait),
                };
            }
            (Poll::Pending, None) => Progress::failed("a call is pending without a reason"),
            (Poll::Ready(Ok(value)), _) => Progress::Done(value),
            (Poll::Ready(Err(Error(message))), _) => Progress::Failed(message),
        };
        // Before the next call: it releases what it used
        drop(operation);
        in_flight.0.store(false, Ordering::Release);
        progress
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn yields_once(value: u32) -> Result<Operation<u32>, Error> {
        Ok(Box::pin(async move {
            yield_now().await;
            Ok(value)
        }))
    }

    #[test]
    fn a_state_has_one_call_in_flight() {
        let (in_flight, a, b) = (InFlight::default(), Task::default(), Task::default());
        assert!(matches!(a.resume(&in_flight), Progress::Failed(_)), "nothing waits");
        let started = a.start(&in_flight, || yields_once(1));
        assert!(matches!(started, Progress::Waiting(Wait::Turn)));
        let other = b.start(&in_flight, || yields_once(2));
        assert!(matches!(other, Progress::Failed(_)), "the other function waits");
        assert!(
            matches!(b.resume(&in_flight), Progress::Failed(_)),
            "another function waits"
        );
        assert!(matches!(a.resume(&in_flight), Progress::Done(1)));
        assert!(matches!(a.resume(&in_flight), Progress::Failed(_)), "it is done");
        assert!(matches!(b.start(&in_flight, || yields_once(2)), Progress::Waiting(_)));
    }

    #[test]
    fn invalid_arguments_leave_no_call() {
        let (in_flight, task) = (InFlight::default(), Task::default());
        let failed = task.start(&in_flight, || Err(Error::new("invalid")));
        assert!(matches!(failed, Progress::Failed(message) if message == "invalid"));
        assert!(matches!(
            task.start(&in_flight, || yields_once(1)),
            Progress::Waiting(_)
        ));
    }
}
