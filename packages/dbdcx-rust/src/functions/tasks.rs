//! Tasks (functions contract, Tasks): what `run` schedules, the workers that the host lets work on it, and the generators
//! of their morsels.
//!
//! A task is the address of a function, which is the same in every instance, and bytes: the state of the task, and that
//! of the generator of its morsels. Morsels, output and results are bytes as well. So it does not matter on which
//! instance a worker or a generator runs.

use std::cell::{Cell, RefCell};
use std::ops::{Deref, DerefMut};
use std::rc::Rc;

use arrow_buffer::Buffer;

use super::{Extension, Reporter, Worker};
use crate::bindings::dbdcx::functions::types as wit;
use crate::bindings::dbdcx::runtime::tasks as host;
use crate::bindings::dbdcx::runtime::types as runtime;
use crate::bindings::exports::dbdcx::runtime::task_execution::{
    Guest, GuestMorselGenerator, GuestWorker, MorselGeneratorResult, OutputBatch, WorkerResult,
};
use crate::runtime::Error;
use crate::runtime::memory;
use crate::runtime::task::{self, Call, Operation, Progress};

/// The code of a worker: gets the state of the task, returns the bytes of its result.
type Body = fn(Buffer, Rc<Exchange>) -> Operation<Vec<u8>>;

/// The code of a generator: gets its state, hands morsels over.
type GeneratorBody = fn(Buffer, Rc<Exchange>) -> Operation<()>;

enum Work {
    Once,
    Morsels(GeneratorBody, Vec<u8>),
    Input(u32),
}

/// Work for any number of workers, which all run the same function. The host decides how many there are, and can change
/// that while they work. [`Scheduler::schedule_task`] runs it.
pub struct Task {
    body: Body,
    state: Vec<u8>,
    work: Work,
    output: bool,
    max_workers: u32,
    results: Vec<Buffer>,
}

impl Task {
    /// A task with one worker, which runs this function. [`consumes_morsels`](Self::consumes_morsels) or
    /// [`consumes_input`](Self::consumes_input) give it work to share, and then any number of workers.
    pub fn new<F>(_: F) -> Self
    where
        F: AsyncFn(&Buffer, &mut Worker) -> Result<Vec<u8>, Error> + Copy + 'static,
    {
        Self {
            body: body::<F>,
            state: Vec::new(),
            work: Work::Once,
            output: false,
            max_workers: 0,
            results: Vec::new(),
        }
    }

    /// What every worker gets as its first argument, aligned to 16 bytes. So flat formats like Arrow IPC can be read in
    /// place.
    pub fn constant_state(mut self, state: impl Into<Vec<u8>>) -> Self {
        self.state = state.into();
        self
    }

    /// The morsels come from this generator, which gets the state, e.g. the URLs of what it downloads. Each goes to one
    /// worker, from [`Worker::next_morsel`], while the generator goes on.
    pub fn consumes_morsels<G>(mut self, _: G, state: impl Into<Vec<u8>>) -> Self
    where
        G: AsyncFn(&Buffer, &mut MorselGenerator) -> Result<(), Error> + Copy + 'static,
    {
        self.work = Work::Morsels(generate::<G>, state.into());
        self
    }

    /// The morsels are these, each to one worker, from [`Worker::next_morsel`].
    pub fn consumes_morsel_list<M: AsRef<[u8]>>(self, morsels: impl IntoIterator<Item = M>) -> Self {
        let mut list = Vec::new();
        for morsel in morsels {
            list.extend((morsel.as_ref().len() as u32).to_le_bytes());
            list.extend(morsel.as_ref());
        }
        self.consumes_morsels(each_of_list, list)
    }

    /// The morsels are the batches of this table input, numbered from 0: [`Worker::next_input`]. A task reads it
    /// to its end. If the description says that the input is serial, there is one worker.
    pub fn consumes_input(mut self, input: u32) -> Self {
        self.work = Work::Input(input);
        self
    }

    /// The workers produce output, with [`Worker::emit_rows`]; those of other tasks do not. The host runs the task once every
    /// breaking input has ended.
    pub fn produces_output(mut self) -> Self {
        self.output = true;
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
                Work::Morsels(body, state) => wit::Work::Morsels(wit::MorselGenerator {
                    body: *body as usize as u32,
                    state: task::buffer(state)?,
                }),
                Work::Input(input) => wit::Work::Input(*input),
            },
            produces_output: self.output,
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

    /// Takes the results of the task if the host had one: it resumes the call when the task is finished.
    pub(super) fn finish_task(&self) -> Result<(), Error> {
        if self.running.replace(false) {
            let results = std::iter::from_fn(host::take_result);
            let results = results.map(memory::take).collect::<Result<_, _>>()?;
            self.results.replace(Some(results));
        }
        Ok(())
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

/// What the generator of a task has: it hands the morsels over, one after the other, and can report and use HTTP through
/// the [`Reporter`]. What it keeps between morsels, e.g. downloads in flight, stays where it is: the host calls it again
/// for the next one.
///
/// ```
/// # use dbdcx::{Error, arrow_buffer::Buffer, runtime::http::Request};
/// # use dbdcx::functions::MorselGenerator;
/// use futures::stream::{self, StreamExt};
///
/// /// Downloads the lines of the state, 4 at a time, and hands each body over as it arrives.
/// async fn downloads(urls: &Buffer, generator: &mut MorselGenerator) -> Result<(), Error> {
///     let (host, urls) = (generator.host(), str::from_utf8(urls).map_err(|_| "the URLs are no text")?);
///     let mut responses = stream::iter(urls.lines()).map(|url| host.http(Request::get(url))).buffered(4);
///     while let Some(response) = responses.next().await {
///         generator.yield_morsel(response?.body).await;
///     }
///     Ok(())
/// }
/// ```
pub struct MorselGenerator(Worker);

impl MorselGenerator {
    /// Hands the next morsel to the host, and returns when the host wants the one after it.
    pub async fn yield_morsel(&mut self, morsel: impl Into<Vec<u8>>) {
        self.0.exchange.offer(morsel.into()).await;
        self.0.exchange.taken_by_host().await;
    }
}

impl Deref for MorselGenerator {
    type Target = Reporter;

    fn deref(&self) -> &Reporter {
        &self.0
    }
}

impl DerefMut for MorselGenerator {
    fn deref_mut(&mut self) -> &mut Reporter {
        &mut self.0
    }
}

/// What a worker or a generator and the host exchange besides calls: bytes that the call hands over when it returns, and
/// the morsel that the host gives with `consume`.
#[derive(Debug, Default)]
pub(super) struct Exchange {
    /// Output or a morsel, until the host has taken it
    offered: RefCell<Option<Vec<u8>>>,
    /// Whether the host has the bytes, since the last call returned
    handed: Cell<bool>,
    /// Whether the call waits until the host took them, and so has to be resumed at once
    blocked: Cell<bool>,
    /// The morsel from the host, until the worker takes it
    morsel: RefCell<Option<Buffer>>,
    /// Whether the host said that there are no more
    ended: Cell<bool>,
}

impl Exchange {
    /// Hands bytes over when the call returns.
    pub(super) async fn offer(&self, bytes: Vec<u8>) {
        while self.offered.borrow().is_some() {
            self.blocked.set(true);
            task::pause().await;
        }
        self.offered.replace(Some(bytes));
    }

    /// Returns when the host has taken what was offered.
    pub(super) async fn taken_by_host(&self) {
        while self.offered.borrow().is_some() {
            self.blocked.set(true);
            task::pause().await;
        }
    }

    /// What the call that returns now hands over, and whether it has to be resumed at once.
    fn hand_over(&self) -> Result<Option<(runtime::Buffer, bool)>, Error> {
        let offered = self.offered.borrow();
        let Some(bytes) = offered.as_ref().filter(|_| !self.handed.get()) else {
            return Ok(None);
        };
        self.handed.set(true);
        Ok(Some((task::buffer(bytes)?, self.blocked.replace(false))))
    }

    /// The host calls again: it has taken what it got.
    fn called(&self) {
        if self.handed.replace(false) {
            self.offered.take();
        }
    }

    /// The morsel that the host gave, or its end.
    fn deliver(&self, morsel: Option<runtime::Buffer>) -> Result<(), Error> {
        if self.morsel.borrow().is_some() || self.ended.get() {
            return Err(Error::new("the host gave a morsel that the worker did not ask for"));
        }
        match morsel {
            Some(morsel) => drop(self.morsel.replace(Some(memory::take(morsel)?))),
            None => self.ended.set(true),
        }
        Ok(())
    }

    /// The next morsel: Some(None) at the end, None while the host did not give it yet.
    pub(super) fn take_morsel(&self) -> Option<Option<Buffer>> {
        match self.morsel.take() {
            Some(morsel) => Some(Some(morsel)),
            None => self.ended.get().then_some(None),
        }
    }
}

/// Recreates a function of a type of which a value existed.
#[allow(
    unsafe_code,
    reason = "a function has no state, but Rust does not know how to make one"
)]
fn function<F: Copy + 'static>() -> F {
    const {
        assert!(
            size_of::<F>() == 0,
            "a worker or a generator is a function, which captures nothing"
        )
    }
    // SAFETY: a value without bytes, of a type that is `Copy` and of which `Task::new` or `Task::morsels` got a value
    unsafe { std::ptr::NonNull::<F>::dangling().read() }
}

/// The body of the workers that run `F`.
fn body<F>(state: Buffer, exchange: Rc<Exchange>) -> Operation<Vec<u8>>
where
    F: AsyncFn(&Buffer, &mut Worker) -> Result<Vec<u8>, Error> + Copy + 'static,
{
    let function = function::<F>();
    Box::pin(async move {
        let mut worker = Worker::new(exchange);
        let result = function(&state, &mut worker).await?;
        worker.report().await;
        worker.exchange.taken_by_host().await;
        Ok(result)
    })
}

/// The body of the generators that run `G`.
fn generate<G>(state: Buffer, exchange: Rc<Exchange>) -> Operation<()>
where
    G: AsyncFn(&Buffer, &mut MorselGenerator) -> Result<(), Error> + Copy + 'static,
{
    let function = function::<G>();
    Box::pin(async move {
        let mut generator = MorselGenerator(Worker::new(exchange));
        function(&state, &mut generator).await?;
        generator.0.report().await;
        Ok(())
    })
}

/// The generator of [`Task::consumes_morsel_list`]: each morsel with its length before it.
async fn each_of_list(list: &Buffer, generator: &mut MorselGenerator) -> Result<(), Error> {
    let mut rest = list.as_slice();
    while let Some((length, tail)) = rest.split_first_chunk() {
        let length = u32::from_le_bytes(*length) as usize;
        let (morsel, tail) = tail.split_at_checked(length).ok_or("the list of morsels is cut off")?;
        generator.yield_morsel(morsel).await;
        rest = tail;
    }
    Ok(())
}

/// A worker or a generator, as the host sees it.
pub struct Running<T> {
    body: u32,
    state: runtime::Buffer,
    call: Call<T>,
    exchange: Rc<Exchange>,
}

impl<T: 'static> Running<T> {
    fn new(body: u32, state: runtime::Buffer) -> Self {
        Self {
            body,
            state,
            call: Call::default(),
            exchange: Rc::default(),
        }
    }

    #[allow(unsafe_code, reason = "the code of a worker or a generator has an address")]
    fn start(&self) -> Progress<T> {
        self.call.start(|| {
            let state = memory::shared(self.state)?;
            // SAFETY: the host passes on what `Task::lower` gave it, and every instance has the same functions
            let body =
                unsafe { std::mem::transmute::<usize, fn(Buffer, Rc<Exchange>) -> Operation<T>>(self.body as usize) };
            Ok(body(state, self.exchange.clone()))
        })
    }

    fn resume(&self) -> Progress<T> {
        self.exchange.called();
        self.call.resume()
    }
}

pub struct RunningWorker {
    running: Running<Vec<u8>>,
    /// Until the host dropped the worker
    result: RefCell<Vec<u8>>,
}

impl RunningWorker {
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
            Progress::Waiting(waits) => match self.running.exchange.hand_over() {
                Ok(None) => WorkerResult::Waiting(waits),
                Ok(Some((batch, blocked))) => WorkerResult::Output(OutputBatch {
                    batch,
                    waiting: if blocked { Vec::new() } else { waits },
                }),
                Err(Error(message)) => WorkerResult::Failed(message),
            },
            Progress::Failed(message) => WorkerResult::Failed(message),
        }
    }
}

impl GuestWorker for RunningWorker {
    fn new(body: u32, state: runtime::Buffer) -> Self {
        Self {
            running: Running::new(body, state),
            result: RefCell::default(),
        }
    }

    fn run(&self) -> WorkerResult {
        self.result(self.running.start())
    }

    fn run_resume(&self) -> WorkerResult {
        self.result(self.running.resume())
    }

    fn consume(&self, morsel: Option<runtime::Buffer>) -> WorkerResult {
        match self.running.exchange.deliver(morsel) {
            Ok(()) => self.run_resume(),
            Err(Error(message)) => WorkerResult::Failed(message),
        }
    }
}

pub struct RunningMorselGenerator(Running<()>);

impl RunningMorselGenerator {
    fn result(&self, progress: Progress<()>) -> MorselGeneratorResult {
        match progress {
            Progress::Done(()) => MorselGeneratorResult::Done,
            Progress::Waiting(waits) => match self.0.exchange.hand_over() {
                Ok(None) => MorselGeneratorResult::Waiting(waits),
                Ok(Some((morsel, _))) => MorselGeneratorResult::Morsel(morsel),
                Err(Error(message)) => MorselGeneratorResult::Failed(message),
            },
            Progress::Failed(message) => MorselGeneratorResult::Failed(message),
        }
    }
}

impl GuestMorselGenerator for RunningMorselGenerator {
    fn new(body: u32, state: runtime::Buffer) -> Self {
        Self(Running::new(body, state))
    }

    fn run(&self) -> MorselGeneratorResult {
        self.result(self.0.start())
    }

    fn run_resume(&self) -> MorselGeneratorResult {
        self.result(self.0.resume())
    }
}

impl<E: Extension> Guest for E {
    type Worker = RunningWorker;
    type MorselGenerator = RunningMorselGenerator;
}
