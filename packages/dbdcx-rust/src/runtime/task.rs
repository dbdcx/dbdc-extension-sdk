//! Calls that may wait. What such a function does is a stackless coroutine, a future in the memory. The call polls it
//! until it is pending. Leaf futures record why they are; the call returns their reasons and leaves the future in its
//! resource. The function's `-resume` wakes them all and polls the same future again.
//!
//! So a call can wait for several things at once, with the usual combinators, e.g. `join` and `buffer_unordered`.

use std::cell::RefCell;
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use super::{Error, logging};
use crate::bindings::dbdcx::runtime::scheduler;
use crate::bindings::dbdcx::runtime::types::Wait;

/// A leaf future that is pending.
struct Suspended {
    id: u64,
    reasons: Vec<Wait>,
    waker: Waker,
}

thread_local! {
    /// The leaf futures that are pending in the current call.
    static SUSPENDED: RefCell<Vec<Suspended>> = const { RefCell::new(Vec::new()) };
}

/// Whether the host wants its thread back. Asks the host: in a loop over rows, not for each of them.
pub fn should_yield() -> bool {
    scheduler::should_yield()
}

/// A leaf future that suspends with its reasons and completes when the host resumed the call.
struct Suspension {
    reasons: Vec<Wait>,
    /// Unique in the memory; None until the first poll
    id: Option<u64>,
}

impl Future for Suspension {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        static LAST_ID: AtomicU64 = AtomicU64::new(0);
        let waker = cx.waker().clone();
        let Some(id) = self.id else {
            let id = LAST_ID.fetch_add(1, Ordering::Relaxed);
            let reasons = mem::take(&mut self.reasons);
            self.id = Some(id);
            SUSPENDED.with_borrow_mut(|suspended| suspended.push(Suspended { id, reasons, waker }));
            return Poll::Pending;
        };
        // Still there if the call polls it again before it returns: the host does not know of it yet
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
    /// The call does not wait for it anymore, e.g. because something else was faster.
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

/// The waker of a call: whether it has to be polled again, e.g. because one of its futures got something from another.
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

/// Waits until the host resumed the call, for one of these reasons or another one of the call.
pub(crate) async fn wait(reasons: Vec<Wait>) {
    Suspension { reasons, id: None }.await
}

/// Waits until the host resumed the call, for what the call returns instead of reasons.
pub(crate) async fn pause() {
    wait(vec![]).await
}

/// Hands the thread back to the host, which resumes the call when it schedules it again.
pub async fn yield_now() {
    wait(vec![Wait::Turn]).await
}

/// Waits until something happened to an HTTP request.
pub(crate) async fn wait_for_http(request: u32) {
    wait(vec![Wait::Http(request)]).await
}

/// Waits until something happened to a resource of the host for external sources.
pub(crate) async fn wait_for_external_source() {
    wait(vec![Wait::ExternalSource]).await
}

/// What a function does. It stays on its instance, so it can keep anything across an await.
pub(crate) type Operation<T> = Pin<Box<dyn Future<Output = Result<T, Error>>>>;

/// What a call returns.
pub(crate) enum Progress<T> {
    Done(T),
    /// For one of these; there are none after [`pause`]
    Waiting(Vec<Wait>),
    Failed(String),
}

impl<T> Progress<T> {
    fn failed(message: &str) -> Self {
        Self::Failed(message.into())
    }
}

/// The call of a resource: it has one function, which is called once and may wait. Dropped with the resource, which
/// cancels it: the future releases what it owns, e.g. HTTP requests and reads.
pub(crate) struct Call<T>(RefCell<State<T>>);

enum State<T> {
    New,
    /// While it is polled, too
    Ended,
    Waiting {
        operation: Operation<T>,
        /// Those of the leaf futures that are pending
        wakers: Vec<Waker>,
    },
}

impl<T> Default for Call<T> {
    fn default() -> Self {
        Self(RefCell::new(State::New))
    }
}

impl<T> Call<T> {
    /// Calls the function, unless its arguments are invalid.
    pub(crate) fn start(&self, operation: impl FnOnce() -> Result<Operation<T>, Error>) -> Progress<T> {
        // Every call of the extension starts here
        logging::install();
        match self.0.replace(State::Ended) {
            State::New => match operation() {
                Ok(operation) => self.poll(operation),
                Err(Error(message)) => Progress::Failed(message),
            },
            state => {
                self.0.replace(state);
                Progress::failed("the function was called already")
            }
        }
    }

    /// A pause for the host to take output adds no reason to the list of waits.
    pub(crate) fn has_single_suspension(&self) -> bool {
        matches!(&*self.0.borrow(), State::Waiting { wakers, .. } if wakers.len() == 1)
    }

    /// Continues the call that waits.
    pub(crate) fn resume(&self) -> Progress<T> {
        match self.0.replace(State::Ended) {
            State::Waiting { operation, wakers } => {
                // The host does not say what happened, so every leaf future looks for itself
                wakers.into_iter().for_each(Waker::wake);
                self.poll(operation)
            }
            state => {
                self.0.replace(state);
                Progress::failed("there is no call to resume")
            }
        }
    }

    fn poll(&self, mut operation: Operation<T>) -> Progress<T> {
        SUSPENDED.take();
        let woken = Arc::new(Woken(AtomicBool::new(true)));
        let waker = Waker::from(woken.clone());
        let mut polled = Poll::Pending;
        while polled.is_pending() && woken.0.swap(false, Ordering::Acquire) {
            polled = operation.as_mut().poll(&mut Context::from_waker(&waker));
        }
        match polled {
            Poll::Ready(Ok(value)) => Progress::Done(value),
            Poll::Ready(Err(Error(message))) => Progress::Failed(message),
            Poll::Pending => {
                let (mut waits, mut wakers) = (Vec::new(), Vec::new());
                for suspended in SUSPENDED.take() {
                    waits.extend(suspended.reasons);
                    wakers.push(suspended.waker);
                }
                if wakers.is_empty() {
                    return Progress::failed("a call is pending without a reason");
                }
                self.0.replace(State::Waiting { operation, wakers });
                Progress::Waiting(waits)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};
    use std::pin::pin;
    use std::sync::Mutex;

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
    fn a_function_is_called_once() {
        let call = Call::default();
        assert!(matches!(call.resume(), Progress::Failed(_)), "nothing waits");
        let started = call.start(|| yields_once(1));
        assert!(matches!(started, Progress::Waiting(waits) if matches!(waits[..], [Wait::Turn])));
        assert!(matches!(call.start(|| yields_once(2)), Progress::Failed(_)), "it waits");
        assert!(matches!(call.resume(), Progress::Done(1)));
        assert!(matches!(call.resume(), Progress::Failed(_)), "it is done");
        assert!(
            matches!(call.start(|| yields_once(2)), Progress::Failed(_)),
            "it is done"
        );
    }

    #[test]
    fn invalid_arguments_end_the_call() {
        let call = Call::<u32>::default();
        let failed = call.start(|| Err(Error::new("invalid")));
        assert!(matches!(failed, Progress::Failed(message) if message == "invalid"));
        assert!(matches!(call.resume(), Progress::Failed(_)));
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

    fn start<T>(operation: impl Future<Output = Result<T, Error>> + 'static) -> (Call<T>, Progress<T>) {
        let call = Call::default();
        let started = call.start(|| Ok(Box::pin(operation)));
        (call, started)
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
        let (call, started) = start(async move { Ok(join(requested.get(1), requested.get(2)).await) });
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
            let (call, started) = start(async move {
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
    fn a_pause_is_a_second_suspension_even_without_a_wait_reason() {
        let (call, started) = start(async {
            join(wait(vec![Wait::Morsel]), pause()).await;
            wait(vec![Wait::Morsel]).await;
            Ok(())
        });
        assert!(matches!(started, Progress::Waiting(waits) if matches!(waits[..], [Wait::Morsel])));
        assert!(!call.has_single_suspension());
        assert!(matches!(call.resume(), Progress::Waiting(waits) if matches!(waits[..], [Wait::Morsel])));
        assert!(call.has_single_suspension());
        done(call.resume());
    }

    #[test]
    fn a_future_can_wait_for_several_reasons() {
        let (call, started) = start(async {
            join(wait(vec![Wait::Morsel, Wait::Http(1)]), yield_now()).await;
            Ok(())
        });
        let Progress::Waiting(waits) = started else {
            panic!("expected a wait")
        };
        assert!(
            matches!(waits[..], [Wait::Morsel, Wait::Http(1), Wait::Turn]),
            "{waits:?}"
        );
        done(call.resume());
    }

    #[test]
    fn a_future_waits_until_the_host_resumed_the_call() {
        let (call, started) = start(async {
            // Polls the wait without waiting for it, then waits for it in the same call
            let turn = pin!(yield_now());
            let Either::Right((_, turn)) = select(turn, ready(())).await else {
                return Err(Error::new("the host did not resume the call yet"));
            };
            turn.await;
            Ok(())
        });
        assert!(matches!(started, Progress::Waiting(_)));
        done(call.resume());
    }

    #[test]
    fn a_call_does_not_wait_for_what_it_dropped() {
        let host = Arc::new(Requests::default());
        let requested = host.clone();
        let (call, started) = start(async move {
            // Request 1 loses against what is ready, request 2 against request 3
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
        let (call, started) = start(async {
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
        let (_, started) = start(pending::<Result<(), Error>>());
        assert!(matches!(started, Progress::Failed(_)), "nothing would resume it");
    }
}
