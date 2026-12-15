//! The functions capability: scalar and table functions (functions contract).
//!
//! Authors implement [`ScalarFunction`] or [`Function`] and register the type with [`export!`](crate::export). A table
//! function is one coroutine, [`Function::run`], which schedules one task after the other. A task is work that any number
//! of workers share. The host decides how many there are, and can change that while they work.
//!
//! ```
//! # use dbdcx::{Error, arrow_buffer::Buffer, arrow_schema::DataType};
//! # use dbdcx::functions::{Description, Function, HostContext, Metadata, Scheduler, Task, Worker};
//! /// Emits the batches of its input unchanged.
//! struct Echo;
//!
//! impl Function for Echo {
//! #     async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
//! #         Description::scalar(DataType::Int64)
//! #     }
//!     async fn run(_: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
//!         scheduler.schedule_task(&mut Task::new(echo).input(0)).await
//!     }
//! }
//!
//! async fn echo(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
//!     while let Some(batch) = worker.produce_input_batch().await? {
//!         worker.consume_output_batch(&batch).await?;
//!     }
//!     Ok(Vec::new())
//! }
//! ```
//!
//! # Tasks
//!
//! The workers of a task share an [input](Task::input) or [morsels](Task::morsels), and work until there is nothing left.
//! Each returns a result, and `run` goes on with the [results](Task::results) of all of them. They may be on other
//! instances, so the [state](Task::state) that they get, the morsels and the results are bytes, in whatever format the
//! extension chooses:
//!
//! ```
//! # use dbdcx::{Error, arrow_buffer::Buffer};
//! # use dbdcx::functions::{Scheduler, Task, Worker};
//! /// Adds up how often the bytes that it gets as morsels are in the text.
//! async fn count(text: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
//!     let mut count = 0u64;
//!     while let Some(byte) = worker.take_morsel().await? {
//!         count += text.iter().filter(|other| **other == byte[0]).count() as u64;
//!     }
//!     Ok(count.to_le_bytes().to_vec())
//! }
//!
//! async fn count_vowels(text: &str, scheduler: &mut Scheduler) -> Result<u64, Error> {
//!     let mut vowels = Task::new(count).state(text).morsels(b"aeiou".map(|vowel| [vowel]));
//!     scheduler.schedule_task(&mut vowels).await?;
//!     let mut total = 0;
//!     for count in vowels.results() {
//!         total += u64::from_le_bytes(count.as_slice().try_into().map_err(|_| "a worker returned no count")?);
//!     }
//!     Ok(total)
//! }
//! ```
//!
//! What a worker runs is a function. A closure that captures something does not compile:
//!
//! ```compile_fail
//! # use dbdcx::{Error, arrow_buffer::Buffer};
//! # use dbdcx::functions::{Task, Worker};
//! fn task(captured: i64) -> Task {
//!     Task::new(async move |_: &Buffer, _: &mut Worker| Ok(captured.to_le_bytes().to_vec()))
//! }
//! # let _ = task as fn(i64) -> Task;
//! ```
//!
//! # Waiting
//!
//! A worker can wait for several things at once, with the combinators of the crate `futures`. This one has 8 requests in
//! flight and emits each response when it is there. [`Reporter::host`] sends them, because `consume_output` needs
//! the worker for itself:
//!
//! ```
//! # use dbdcx::{Error, functions::Worker, runtime::http::Request};
//! use futures::stream::{self, StreamExt};
//!
//! # async fn fetch(urls: &[String], worker: &mut Worker) -> Result<(), Error> {
//! let host = worker.host();
//! let requests = stream::iter(urls).map(|url| host.http(Request::get(url)));
//! let mut responses = requests.buffer_unordered(8);
//! while let Some(response) = responses.next().await {
//!     worker.consume_output(response?.body).await?;
//! }
//! # Ok(())
//! # }
//! ```

mod interfaces;
mod model;
mod scalar;
mod tasks;

use std::future::Future;
use std::mem;
use std::ops::{Deref, DerefMut};

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;

pub use model::{Description, InputDescriptor, InputMode, Metadata, MetricDescriptor, MetricKind, Unit, read_batch};
pub use scalar::ScalarFunction;
pub use tasks::{Scheduler, Task};

use crate::bindings::dbdcx::functions::execution::{self, BatchState, CallState};
use crate::bindings::dbdcx::functions::types as wit;
use crate::bindings::dbdcx::runtime::tasks::{self as host_tasks, MorselState};
use crate::bindings::dbdcx::runtime::types::Wait;
use crate::runtime::external_sources::{self, ExternalSource, ExternalSourceReader, ExternalSourceStream};
use crate::runtime::http::{self, Request, Response, ResponseStream};
use crate::runtime::task::{self, Operation};
use crate::runtime::{Error, memory, secrets};

/// A table function with any number of inputs. Scalar functions are a [`ScalarFunction`].
pub trait Function: 'static {
    /// Planning one call: the output schema, how each table input is consumed, the metrics, and plan data for the
    /// execution. May infer the schema from the data, e.g. from the header of a file that it reads from an external source
    /// or over HTTP.
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>>;

    /// Executes one call: schedules its tasks, one after the other. [`Metadata::plan_data`] is what `describe_call` left for
    /// the execution.
    ///
    /// Breaking inputs come first: each is read to its end before a task reads a pipelined one or emits.
    fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> impl Future<Output = Result<(), Error>>;
}

/// What every operation can ask of the host: HTTP, external sources and yielding. `describe_call` gets only this: it
/// neither emits nor reports.
#[derive(Clone, Copy, Debug, Default)]
pub struct HostContext(());

impl HostContext {
    /// Whether the host wants its thread back. Long computations check it now and then, and call `yield_now`. It asks
    /// the host: in a loop over rows, not for each of them.
    pub fn should_yield(&self) -> bool {
        task::should_yield()
    }

    /// Hands the instance back to the host; the operation continues when the host resumes it.
    pub async fn yield_now(&self) {
        task::yield_now().await
    }

    /// Sends an HTTP request through the host.
    pub async fn http(&self, request: Request) -> Result<Response, Error> {
        http::send(request).await
    }

    /// Sends an HTTP request and returns when the body of the response begins. For large bodies: the heap of the
    /// runtime is small, and the bodies of everything in flight are in it.
    pub async fn http_stream(&self, request: Request) -> Result<ResponseStream, Error> {
        http::open(request).await
    }

    /// Opens an external source to read ranges of it; an error if it does not exist or has no random access.
    pub async fn open_external_source(&self, source: &ExternalSource) -> Result<ExternalSourceReader, Error> {
        external_sources::open(source).await
    }

    /// Opens an external source to read it from its beginning to its end, also if it has no random access.
    pub async fn stream_external_source(&self, source: &ExternalSource) -> Result<ExternalSourceStream, Error> {
        external_sources::stream(source).await
    }

    /// Reads a field of a secret, e.g. for a login whose request body holds it; the type of the secret and the secret
    /// must be readable. `binding` is from [`Metadata::secret`], `url` is what the value is used for: it selects the
    /// secret unless the user named one. Prefer [`Request::secret`], which keeps the value out of the extension.
    pub fn read_secret(&self, binding: u32, field: &str, url: &str) -> Result<String, Error> {
        secrets::read(binding, field, url)
    }
}

/// What the execution reports, and the rest through [`HostContext`]. The host gets the reports with the next morsel, batch or
/// task, or with [`Worker::report`].
#[derive(Debug, Default)]
pub struct Reporter {
    host: HostContext,
    progress: u64,
    estimated_total: Option<u64>,
    metrics: Vec<(u32, u64)>,
    status: Option<String>,
}

impl Reporter {
    /// The same access to the host, which does not borrow this one. For what goes on while the function emits or reports,
    /// e.g. requests that are sent ahead.
    pub fn host(&self) -> HostContext {
        self.host
    }

    /// Adds work done, in the unit of the description.
    pub fn progress(&mut self, delta: u64) {
        self.progress += delta;
    }

    /// Sets or revises the estimated total of the progress.
    pub fn estimate(&mut self, total: u64) {
        self.estimated_total = Some(total);
    }

    /// Adds to a counter declared in the description.
    pub fn add_metric(&mut self, id: u32, delta: u64) {
        match self.metrics.iter_mut().find(|(m, _)| *m == id) {
            Some((_, value)) => *value += delta,
            None => self.metrics.push((id, delta)),
        }
    }

    /// Sets a gauge or maximum declared in the description.
    pub fn set_metric(&mut self, id: u32, value: u64) {
        match self.metrics.iter_mut().find(|(m, _)| *m == id) {
            Some((_, current)) => *current = value,
            None => self.metrics.push((id, value)),
        }
    }

    /// Says what the function does now, for the user.
    pub fn status(&mut self, status: impl Into<String>) {
        self.status = Some(status.into());
    }

    /// Takes what there is to report; None if it is nothing.
    fn take(&mut self) -> Option<wit::Report> {
        let Self {
            host: _,
            progress,
            estimated_total,
            metrics,
            status,
        } = mem::take(self);
        let nothing = progress == 0 && estimated_total.is_none() && metrics.is_empty() && status.is_none();
        let metrics = metrics.into_iter();
        (!nothing).then(|| wit::Report {
            progress,
            estimated_total,
            metrics: metrics.map(|(id, value)| wit::Metric { id, value }).collect(),
            status,
        })
    }
}

impl Deref for Reporter {
    type Target = HostContext;

    fn deref(&self) -> &HostContext {
        &self.host
    }
}

/// What the workers of a task can do besides a [`Reporter`]: get work and emit. Those for batches are named by what the
/// host does, like in the contract: it produces the batches of an input and consumes those of the output.
///
/// What the host did not finish yet belongs to the worker, not to the future that waits for it. So dropping such a
/// future, e.g. because something else was faster, loses nothing: the next call goes on with it.
#[derive(Debug, Default)]
pub struct Worker {
    reporter: Reporter,
    /// Output that the host did not take yet
    offered: Option<Vec<u8>>,
    /// The report that the host did not take yet. It must not change until then, as the host reads it in place.
    reporting: Option<wit::Report>,
    /// Whether the worker asked for a batch that is not here yet
    asked: bool,
}

impl Worker {
    /// Takes a morsel of the task, aligned to 16 bytes; None if there are no more for this worker. It has to work until
    /// then, because others may have left already.
    pub async fn take_morsel(&mut self) -> Result<Option<Buffer>, Error> {
        self.start_report();
        loop {
            match host_tasks::take_morsel() {
                MorselState::Pending => self.wait(Wait::Morsel).await,
                MorselState::Ready(morsel) => return memory::take(morsel).map(Some),
                MorselState::End => return Ok(None),
            }
        }
    }

    /// The host produces the next batch of the input that the task reads; None if there are no more for this worker.
    /// It has to work until then, because others may have left already.
    pub async fn produce_input_batch(&mut self) -> Result<Option<RecordBatch>, Error> {
        self.start_report();
        let mut state = match mem::replace(&mut self.asked, true) {
            true => execution::produce_batch_resume(),
            false => execution::produce_batch(),
        };
        while let BatchState::Pending = state {
            self.wait(Wait::Input).await;
            state = execution::produce_batch_resume();
        }
        self.asked = false;
        match state {
            BatchState::Ready(stream) => model::decode_batch(memory::take(stream)?).map(Some),
            BatchState::Pending | BatchState::End => Ok(None),
        }
    }

    /// The host consumes one output stream; returns when it has taken it.
    pub async fn consume_output(&mut self, stream: Vec<u8>) -> Result<(), Error> {
        if stream.is_empty() {
            return Err(Error::new("output must not be empty"));
        }
        self.settle().await;
        self.start_report();
        if execution::consume_batch(task::buffer(&stream)?) == CallState::Pending {
            self.offered = Some(stream);
        }
        self.settle().await;
        Ok(())
    }

    /// The host consumes one record batch; returns when it has taken it.
    pub async fn consume_output_batch(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        self.consume_output(model::write_stream(&batch.schema(), Some(batch))?)
            .await
    }

    /// Sends what was reported. For long computations: otherwise it goes with the next batch.
    pub async fn report(&mut self) {
        self.settle().await;
        self.start_report();
        self.settle().await;
    }

    /// Waits for this, and for the host to take the report.
    async fn wait(&mut self, reason: Wait) {
        let mut waits = vec![reason];
        waits.extend(self.reporting.is_some().then_some(Wait::Metrics));
        task::wait(waits).await;
        self.resume_report();
    }

    fn start_report(&mut self) {
        if self.reporting.is_none()
            && let Some(report) = self.reporter.take()
            && execution::report_metrics(&report) == CallState::Pending
        {
            self.reporting = Some(report);
        }
    }

    fn resume_report(&mut self) {
        if self.reporting.is_some() && execution::report_metrics_resume() == CallState::Done {
            self.reporting = None;
        }
    }

    /// Waits until the host took the output and the report.
    async fn settle(&mut self) {
        while self.offered.is_some() || self.reporting.is_some() {
            let output = self.offered.is_some().then_some(Wait::Output);
            let metrics = self.reporting.is_some().then_some(Wait::Metrics);
            task::wait(output.into_iter().chain(metrics).collect()).await;
            if self.offered.is_some() && execution::consume_batch_resume() == CallState::Done {
                self.offered = None;
            }
            self.resume_report();
        }
    }
}

impl Deref for Worker {
    type Target = Reporter;

    fn deref(&self) -> &Reporter {
        &self.reporter
    }
}

impl DerefMut for Worker {
    fn deref_mut(&mut self) -> &mut Reporter {
        &mut self.reporter
    }
}

/// A function registered with [`export!`](crate::export).
pub struct Registration {
    name: &'static str,
    /// Which of the interfaces it has
    scalar: bool,
    describe_call: fn(Metadata) -> Operation<Description>,
    run: fn(Metadata, Scheduler) -> Operation<()>,
}

impl Registration {
    /// A table function.
    pub const fn table<F: Function>(name: &'static str) -> Self {
        Self {
            name,
            scalar: false,
            describe_call: |metadata| {
                Box::pin(async move { F::describe_call(&metadata, &HostContext::default()).await })
            },
            run: |metadata, mut scheduler| {
                Box::pin(async move {
                    F::run(&metadata, &mut scheduler).await?;
                    scheduler.report().await;
                    Ok(())
                })
            },
        }
    }

    /// A scalar function.
    pub const fn scalar<S: ScalarFunction>(name: &'static str) -> Self {
        Self {
            name,
            scalar: true,
            describe_call: |metadata| {
                Box::pin(async move { S::describe_call(&metadata, &HostContext::default()).await })
            },
            run: |metadata, mut scheduler| {
                Box::pin(async move {
                    scalar::run::<S>(&metadata, &mut scheduler).await?;
                    scheduler.report().await;
                    Ok(())
                })
            },
        }
    }
}

/// The functions of an extension. [`export!`](crate::export) implements it, and the SDK implements the interfaces for
/// it.
#[doc(hidden)]
pub trait Extension: 'static {
    fn functions() -> &'static [Registration];
}

/// Registers the functions of an extension with their SQL kind and form, and exports its interfaces:
///
/// ```ignore
/// dbdcx::export! {
///     scalar "double" => Double,     // ScalarFunction
///     table "enrich" => Enrich,      // Function
/// }
/// ```
#[macro_export]
macro_rules! export {
    ($($kind:ident $name:literal => $function:ty),* $(,)?) => {
        const _: () = {
            struct Extension;

            impl $crate::functions::Extension for Extension {
                fn functions() -> &'static [$crate::functions::Registration] {
                    static FUNCTIONS: &[$crate::functions::Registration] = &[
                        $($crate::functions::Registration::$kind::<$function>($name)),*
                    ];
                    FUNCTIONS
                }
            }

            $crate::bindings::export_interfaces!(Extension with_types_in $crate::bindings);
        };
    };
}
