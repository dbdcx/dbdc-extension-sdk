//! Calls that may wait. What such a function does is a stackless task, a future in the shared heap. The call polls it
//! until it is pending. Leaf futures record why they are; the call returns their reasons and leaves the task in its
//! state. The function's `-resume` wakes them all and polls the same task again, on whichever instance the host chose.
//!
//! So a task can wait for several things at once, with the usual combinators, e.g. `join` and `buffer_unordered`.

use std::cell::RefCell;
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Wake, Waker};

use super::Error;
use crate::bindings::dbdcx::runtime::types::{Buffer, Wait};

/// Why a leaf future is pending.
#[derive(Clone, Copy)]
enum Suspend {
    Output(Buffer),
    Wait(Wait),
}

/// A leaf future that is pending.
struct Suspended {
    id: u64,
    reason: Suspend,
    waker: Waker,
}

thread_local! {
    /// The leaf futures that are pending in the current call; only used by this call, on the same instance.
    static SUSPENDED: RefCell<Vec<Suspended>> = const { RefCell::new(Vec::new()) };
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

/// A leaf future that suspends with a reason and completes when the host resumed the call.
struct Suspension {
    reason: Suspend,
    /// Unique in the heap; None until the first poll
    id: Option<u64>,
}

impl Suspension {
    fn new(reason: Suspend) -> Self {
        Self { reason, id: None }
    }
}

impl Future for Suspension {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        static LAST_ID: AtomicU64 = AtomicU64::new(0);
        let waker = cx.waker().clone();
        let Some(id) = self.id else {
            let id = LAST_ID.fetch_add(1, Ordering::Relaxed);
            let reason = self.reason;
            self.id = Some(id);
            SUSPENDED.with_borrow_mut(|suspended| suspended.push(Suspended { id, reason, waker }));
            return Poll::Pending;
        };
        // Still there if the task polls it again before the call returns: the host does not know of it yet
        let replaced = SUSPENDED.with_borrow_mut(|suspended| {
            let this = suspended.iter_mut().find(|suspended| suspended.id == id)?;
            Some(mem::replace(&mut this.waker, waker))
        });
        match replaced {
            Some(_) => Poll::Pending,
            None => Poll::Ready(()),
        }
    }
}

impl Drop for Suspension {
    /// The task does not wait for it anymore, e.g. because something else was faster. Its output is freed.
    fn drop(&mut self) {
        let Some(id) = self.id else { return };
        let removed = SUSPENDED.with_borrow_mut(|suspended| {
            let index = suspended.iter().position(|suspended| suspended.id == id)?;
            Some(suspended.remove(index))
        });
        // Not while the list is borrowed: a waker may own more
        drop(removed);
    }
}

/// The waker of a task: whether it has to be polled again, e.g. because one of its futures got something from another.
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

/// Hands the instance back to the host, which resumes the call when it schedules it again.
pub async fn yield_now() {
    Suspension::new(Suspend::Wait(Wait::Turn)).await
}

/// Waits until something happened to an HTTP request.
pub(crate) async fn wait_for_http(request: u32) {
    Suspension::new(Suspend::Wait(Wait::Http(request))).await
}

/// Waits until something happened to a resource of the host for external sources.
pub(crate) async fn wait_for_external_source(handle: u32) {
    Suspension::new(Suspend::Wait(Wait::ExternalSource(handle))).await
}

/// Offers output and waits until the host has taken it. The bytes stay unchanged until then.
pub(crate) async fn offer(bytes: Vec<u8>) -> Result<(), Error> {
    if bytes.is_empty() {
        return Err(Error::new("output must not be empty"));
    }
    Suspension::new(Suspend::Output(buffer(&bytes)?)).await;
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
    /// For one of these
    Waiting(Vec<Wait>),
    Failed(String),
}

impl<T> Progress<T> {
    pub(crate) fn failed(message: impl Into<String>) -> Self {
        Self::Failed(message.into())
    }
}

/// What a call returns while these are pending; None if there are none. Output comes first: the host resumes the call
/// when it took it, and then the call waits for the others. There is only one output, because `emit` borrows the
/// context.
fn suspend<T>(suspended: &[Suspended]) -> Option<Progress<T>> {
    let mut waits = Vec::with_capacity(suspended.len());
    for suspended in suspended {
        match suspended.reason {
            Suspend::Output(buffer) => return Some(Progress::Output(buffer)),
            Suspend::Wait(wait) => waits.push(wait),
        }
    }
    (!waits.is_empty()).then_some(Progress::Waiting(waits))
}

/// Whether a state has a call in flight, running or waiting: it has at most one.
#[derive(Default)]
pub(crate) struct InFlight(AtomicBool);

/// The waiting call of one function of a state. Dropped with the state, which cancels it: the future releases what it
/// owns, e.g. output, HTTP requests and reads.
pub(crate) struct Task<T>(Mutex<Option<Waiting<T>>>);

struct Waiting<T> {
    operation: Operation<T>,
    /// Those of the leaf futures that are pending
    wakers: Vec<Waker>,
}

impl<T> Default for Task<T> {
    fn default() -> Self {
        Self(Mutex::new(None))
    }
}

impl<T> Task<T> {
    fn lock(&self) -> MutexGuard<'_, Option<Waiting<T>>> {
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
        let waiting = self.lock().take();
        let Some(Waiting { operation, wakers }) = waiting else {
            return Progress::failed("there is no call to resume");
        };
        // The host does not say what happened, so every leaf future looks for itself
        wakers.into_iter().for_each(Waker::wake);
        self.poll(in_flight, operation)
    }

    fn poll(&self, in_flight: &InFlight, mut operation: Operation<T>) -> Progress<T> {
        SUSPENDED.take();
        let woken = Arc::new(Woken(AtomicBool::new(true)));
        let waker = Waker::from(woken.clone());
        let mut polled = Poll::Pending;
        while polled.is_pending() && woken.0.swap(false, Ordering::Acquire) {
            polled = operation.as_mut().poll(&mut Context::from_waker(&waker));
        }
        if polled.is_pending() {
            let suspended = SUSPENDED.take();
            if let Some(progress) = suspend(&suspended) {
                let wakers = suspended.into_iter().map(|suspended| suspended.waker).collect();
                *self.lock() = Some(Waiting { operation, wakers });
                return progress;
            }
        }
        let progress = match polled {
            Poll::Pending => Progress::failed("a call is pending without a reason"),
            Poll::Ready(Ok(value)) => Progress::Done(value),
            Poll::Ready(Err(Error(message))) => Progress::Failed(message),
        };
        // Before the next call: it releases what it used
        drop(operation);
        in_flight.0.store(false, Ordering::Release);
        progress
    }
}

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};
    use std::pin::pin;

    use futures::channel::oneshot;
    use futures::future::{Either, join, select};
    use futures::stream::{self, StreamExt};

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
        assert!(matches!(started, Progress::Waiting(waits) if matches!(waits[..], [Wait::Turn])));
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

    /// Requests of a host that answers them only when a test says so.
    #[derive(Default)]
    struct Requests(Mutex<Vec<u32>>);

    impl Requests {
        fn answer(&self, id: u32) {
            self.0.lock().unwrap().push(id);
        }

        /// Like the functions of `http`: asks, waits and asks again.
        async fn get(&self, id: u32) -> u32 {
            while !self.0.lock().unwrap().contains(&id) {
                wait_for_http(id).await;
            }
            id
        }
    }

    /// A call that goes on until a test ends it, and what it returned.
    struct Call<T> {
        in_flight: InFlight,
        task: Task<T>,
    }

    impl<T> Call<T> {
        fn start(operation: impl Future<Output = Result<T, Error>> + Send + 'static) -> (Self, Progress<T>) {
            let (in_flight, task) = (InFlight::default(), Task::default());
            let started = task.start(&in_flight, || Ok(Box::pin(operation)));
            (Self { in_flight, task }, started)
        }

        fn resume(&self) -> Progress<T> {
            self.task.resume(&self.in_flight)
        }
    }

    /// The requests for one of which a call waits.
    fn requests<T>(progress: Progress<T>) -> Vec<u32> {
        let Progress::Waiting(waits) = progress else {
            panic!("expected a wait")
        };
        let mut requests: Vec<_> = waits
            .into_iter()
            .map(|wait| match wait {
                Wait::Http(request) => request,
                other => panic!("expected an HTTP wait, got {other:?}"),
            })
            .collect();
        requests.sort_unstable();
        requests
    }

    fn done<T>(progress: Progress<T>) -> T {
        match progress {
            Progress::Done(value) => value,
            Progress::Failed(message) => panic!("{message}"),
            _ => panic!("expected the end of the call"),
        }
    }

    #[test]
    fn a_call_waits_for_everything_that_is_joined() {
        let host = Arc::new(Requests::default());
        let requested = host.clone();
        let (call, started) = Call::start(async move { Ok(join(requested.get(1), requested.get(2)).await) });
        assert_eq!(requests(started), [1, 2]);
        assert_eq!(requests(call.resume()), [1, 2], "resumed early, it waits again");
        host.answer(1);
        assert_eq!(requests(call.resume()), [2]);
        host.answer(2);
        assert_eq!(done(call.resume()), (1, 2));
    }

    #[test]
    fn buffered_streams_go_on_with_whatever_is_ready() {
        for (ordered, expected) in [(false, [2, 1, 4, 3]), (true, [1, 2, 3, 4])] {
            let host = Arc::new(Requests::default());
            let requested = host.clone();
            let (call, started) = Call::start(async move {
                let pages = stream::iter(1..=4).map(|page| requested.get(page));
                Ok(match ordered {
                    true => pages.buffered(3).collect::<Vec<_>>().await,
                    false => pages.buffer_unordered(3).collect().await,
                })
            });
            assert_eq!(requests(started), [1, 2, 3]);
            host.answer(2);
            // Page 4 takes the place of page 2, unless page 1 has to come before it
            let next: &[u32] = if ordered { &[1, 3] } else { &[1, 3, 4] };
            assert_eq!(requests(call.resume()), next);
            host.answer(1);
            assert_eq!(requests(call.resume()), [3, 4]);
            host.answer(4);
            assert_eq!(requests(call.resume()), [3]);
            host.answer(3);
            assert_eq!(done(call.resume()), expected);
        }
    }

    #[test]
    fn output_comes_before_waits() {
        let host = Arc::new(Requests::default());
        let requested = host.clone();
        let (call, started) = Call::start(async move {
            let (emitted, page) = join(offer(vec![7]), requested.get(1)).await;
            emitted.map(|()| page)
        });
        assert!(matches!(started, Progress::Output(Buffer { length: 1, .. })));
        assert_eq!(requests(call.resume()), [1]);
        host.answer(1);
        assert_eq!(done(call.resume()), 1);
    }

    #[test]
    fn output_is_offered_until_the_host_took_it() {
        let (call, started) = Call::start(async {
            // Polls the output without waiting for it, then waits for it in the same call
            let output = pin!(offer(vec![7]));
            let Either::Right((_, output)) = select(output, ready(())).await else {
                return Err(Error::new("the host did not take the output yet"));
            };
            output.await
        });
        assert!(matches!(started, Progress::Output(_)));
        done(call.resume());
    }

    #[test]
    fn a_call_does_not_wait_for_what_it_dropped() {
        let host = Arc::new(Requests::default());
        let requested = host.clone();
        let (call, started) = Call::start(async move {
            // The output and request 1 lose against what is ready, request 2 against request 3
            select(pin!(offer(vec![7])), ready(())).await;
            select(pin!(requested.get(1)), ready(())).await;
            select(pin!(requested.get(2)), pin!(requested.get(3))).await;
            Ok(requested.get(4).await)
        });
        assert_eq!(requests(started), [2, 3]);
        host.answer(3);
        assert_eq!(requests(call.resume()), [4]);
        host.answer(4);
        assert_eq!(done(call.resume()), 4);
    }

    #[test]
    fn futures_of_a_call_wake_each_other() {
        // The receiver is polled before the sender sends, and nothing else resumes the call
        let (call, started) = Call::start(async {
            let (sender, receiver) = oneshot::channel();
            let send = async {
                yield_now().await;
                sender.send(7)
            };
            let (received, sent) = join(receiver, send).await;
            sent.map_err(|_| Error::new("nothing received it"))?;
            received.map_err(|_| Error::new("nothing was sent"))
        });
        assert!(matches!(started, Progress::Waiting(_)));
        assert_eq!(done(call.resume()), 7);
    }

    #[test]
    fn a_call_must_wait_for_the_host() {
        let (_, started) = Call::start(pending::<Result<(), Error>>());
        assert!(matches!(started, Progress::Failed(_)), "nothing would resume it");
    }
}
