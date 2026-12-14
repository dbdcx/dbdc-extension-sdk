//! Tasks (functions contract, Tasks): what `run` schedules, and the workers that the host lets work on it.
//!
//! A task is the address of a function, which is the same in every instance, and bytes: the state of the task and its
//! morsels. Workers return bytes as well. So it does not matter on which instance a worker runs.

use std::cell::{Cell, RefCell};
use std::ops::{Deref, DerefMut};
use std::rc::Rc;

use arrow_buffer::Buffer;

use super::{Extension, Reporter, Worker};
use crate::bindings::dbdcx::functions::types as wit;
use crate::bindings::dbdcx::runtime::tasks as host;
use crate::bindings::dbdcx::runtime::types as runtime;
use crate::bindings::exports::dbdcx::runtime::task_execution::{Guest, GuestWorker, WorkerResult};
use crate::runtime::Error;
use crate::runtime::memory;
use crate::runtime::task::{self, Call, Operation, Progress};

/// The code of a worker: gets the state of the task, returns the bytes of its result.
type Body = fn(Buffer) -> Operation<Vec<u8>>;

enum Work {
    Once,
    Morsels(Vec<Vec<u8>>),
    Input(u32),
}

/// Work for any number of workers, which all run the same function. The host decides how many there are, and can change
/// that while they work. [`Scheduler::schedule_task`] runs it.
pub struct Task {
    body: Body,
    state: Vec<u8>,
    work: Work,
    max_workers: u32,
    results: Vec<Buffer>,
}

impl Task {
    /// A task with one worker, which runs this function. [`morsels`](Self::morsels) or [`input`](Self::input) give it work
    /// to share, and then any number of workers.
    pub fn new<F>(_: F) -> Self
    where
        F: AsyncFn(&Buffer, &mut Worker) -> Result<Vec<u8>, Error> + Copy + 'static,
    {
        Self {
            body: body::<F>,
            state: Vec::new(),
            work: Work::Once,
            max_workers: 0,
            results: Vec::new(),
        }
    }

    /// What every worker gets as its first argument, aligned to 16 bytes. So flat formats like Arrow IPC can be read in
    /// place.
    pub fn state(mut self, state: impl Into<Vec<u8>>) -> Self {
        self.state = state.into();
        self
    }

    /// Each of these goes to one worker, from [`Worker::next_morsel`].
    pub fn morsels<M: Into<Vec<u8>>>(mut self, morsels: impl IntoIterator<Item = M>) -> Self {
        self.work = Work::Morsels(morsels.into_iter().map(Into::into).collect());
        self
    }

    /// The workers read this table input, numbered from 0, with [`Worker::produce_input_batch`]. A task reads it to its
    /// end. If the description says that the input is serial, there is one worker.
    pub fn input(mut self, input: u32) -> Self {
        self.work = Work::Input(input);
        self
    }

    /// The most workers at a time, e.g. because of their memory; 0 for any number.
    pub fn max_workers(mut self, workers: u32) -> Self {
        self.max_workers = workers;
        self
    }

    /// What the workers returned, once the task was scheduled: a result for each, in any order. There are as many as the
    /// host had workers.
    pub fn results(&self) -> &[Buffer] {
        &self.results
    }

    /// The task for the host, which reads it where it is.
    fn lower(&self) -> Result<wit::Task, Error> {
        Ok(wit::Task {
            body: self.body as usize as u32,
            state: task::buffer(&self.state)?,
            work: match &self.work {
                Work::Once => wit::Work::Once,
                Work::Morsels(morsels) => {
                    let morsels = morsels.iter().map(|morsel| task::buffer(morsel));
                    wit::Work::Morsels(morsels.collect::<Result<_, _>>()?)
                }
                Work::Input(input) => wit::Work::Input(*input),
            },
            max_workers: self.max_workers,
        })
    }
}

/// What `run` and its executor exchange.
#[derive(Default)]
pub(super) struct Slot {
    /// The task for the host. It refers to a [`Task`], which lives as long as [`Scheduled`]
    task: RefCell<Option<wit::Task>>,
    /// Whether the host has it
    running: Cell<bool>,
    results: RefCell<Option<Vec<Buffer>>>,
}

/// Takes the task back if `run` does not wait for it anymore.
struct Scheduled<'a>(&'a Slot);

impl Drop for Scheduled<'_> {
    fn drop(&mut self) {
        self.0.task.take();
    }
}

impl Slot {
    /// The task that `run` scheduled in the call that ends now.
    pub(super) fn take_task(&self) -> Option<wit::Task> {
        let task = self.task.take();
        self.running.set(task.is_some());
        task
    }

    /// Whether `next` is called because a task is finished. Then its results are there.
    pub(super) fn finish_task(&self) -> Result<bool, Error> {
        if !self.running.replace(false) {
            return Ok(false);
        }
        let results = std::iter::from_fn(host::take_result);
        let results = results.map(memory::take).collect::<Result<_, _>>()?;
        self.results.replace(Some(results));
        Ok(true)
    }

    pub(super) fn is_running(&self) -> bool {
        self.running.get()
    }
}

/// What `run` has: it schedules one task after the other. It can report and use HTTP through the [`Reporter`], but only
/// workers read inputs and emit.
pub struct Scheduler {
    reports: Worker,
    slot: Rc<Slot>,
}

impl Scheduler {
    pub(super) fn new(slot: Rc<Slot>) -> Self {
        Self {
            reports: Worker::default(),
            slot,
        }
    }

    /// Hands a task to the host, and returns when it is finished. Then it has the [results](Task::results) of its workers.
    /// If one of them fails, the call fails, and this does not return.
    pub async fn schedule_task(&mut self, task: &mut Task) -> Result<(), Error> {
        self.report().await;
        self.slot.results.take();
        self.slot.task.replace(Some(task.lower()?));
        let scheduled = Scheduled(&self.slot);
        let results = loop {
            task::pause().await;
            if let Some(results) = self.slot.results.take() {
                break results;
            }
        };
        drop(scheduled);
        task.results = results;
        Ok(())
    }

    /// Sends what was reported. For long computations: otherwise it goes with the next task.
    pub async fn report(&mut self) {
        self.reports.report().await;
    }
}

impl Deref for Scheduler {
    type Target = Reporter;

    fn deref(&self) -> &Reporter {
        &self.reports
    }
}

impl DerefMut for Scheduler {
    fn deref_mut(&mut self) -> &mut Reporter {
        &mut self.reports
    }
}

/// The body of the workers that run `F`.
#[allow(
    unsafe_code,
    reason = "a function has no state, but Rust does not know how to make one"
)]
fn body<F>(state: Buffer) -> Operation<Vec<u8>>
where
    F: AsyncFn(&Buffer, &mut Worker) -> Result<Vec<u8>, Error> + Copy + 'static,
{
    const { assert!(size_of::<F>() == 0, "a worker is a function, which captures nothing") }
    // SAFETY: a value without bytes, of a type that is `Copy` and of which `Task::new` got a value
    let function = unsafe { std::ptr::NonNull::<F>::dangling().read() };
    Box::pin(async move {
        let mut worker = Worker::default();
        let result = function(&state, &mut worker).await?;
        worker.report().await;
        Ok(result)
    })
}

pub struct RunningWorker {
    body: u32,
    state: runtime::Buffer,
    call: Call<Vec<u8>>,
    /// Until the host dropped the worker
    result: RefCell<Vec<u8>>,
}

impl<E: Extension> Guest for E {
    type Worker = RunningWorker;
}

impl RunningWorker {
    #[allow(unsafe_code, reason = "the code of a worker has an address")]
    fn operation(&self) -> Result<Operation<Vec<u8>>, Error> {
        let state = memory::shared(self.state)?;
        // SAFETY: the host passes on what `Task::lower` gave it, and every instance has the same functions
        let body = unsafe { std::mem::transmute::<usize, Body>(self.body as usize) };
        Ok(body(state))
    }

    fn result(&self, progress: Progress<Vec<u8>>) -> WorkerResult {
        match progress {
            Progress::Done(result) if result.is_empty() => WorkerResult::Done(None),
            Progress::Done(result) => {
                self.result.replace(result);
                match task::buffer(&self.result.borrow()) {
                    Ok(buffer) => WorkerResult::Done(Some(buffer)),
                    Err(Error(message)) => WorkerResult::Failed(message),
                }
            }
            Progress::Waiting(waits) => WorkerResult::Waiting(waits),
            Progress::Failed(message) => WorkerResult::Failed(message),
        }
    }
}

impl GuestWorker for RunningWorker {
    fn new(body: u32, state: runtime::Buffer) -> Self {
        Self {
            body,
            state,
            call: Call::default(),
            result: RefCell::default(),
        }
    }

    fn run(&self) -> WorkerResult {
        self.result(self.call.start(|| self.operation()))
    }

    fn run_resume(&self) -> WorkerResult {
        self.result(self.call.resume())
    }
}
