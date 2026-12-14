//! The functions capability: scalar and table functions (functions contract).
//!
//! Authors implement [`ScalarFunction`] or [`Function`] and register the type with [`export!`](crate::export). A table
//! function is one coroutine, [`Function::run`]. It reads its inputs, emits its output and waits where it needs to:
//!
//! ```
//! # use dbdcx::{Error, arrow_schema::DataType};
//! # use dbdcx::functions::{Context, Description, Function, HostContext, Metadata};
//! /// Emits the batches of its input unchanged.
//! struct Echo;
//!
//! impl Function for Echo {
//! #     async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
//! #         Description::scalar(DataType::Int64)
//! #     }
//!     async fn run(_: &Metadata, cx: &mut Context) -> Result<(), Error> {
//!         while let Some(batch) = cx.next_batch(0).await? {
//!             cx.emit_batch(&batch).await?;
//!         }
//!         Ok(())
//!     }
//! }
//! ```
//!
//! # Tasks
//!
//! What can run at the same time is a task, [`Context::spawn`]. The host decides where tasks run and how many at a time.
//! A task is a function, not a closure: it gets an argument and returns a result. They go to another instance and back, so
//! they are bytes, in whatever format the extension chooses. State that many tasks read is [shared](Context::share)
//! instead, and [loaded](Context::load) by each of them:
//!
//! ```
//! # use dbdcx::Error;
//! # use dbdcx::functions::Context;
//! /// How often the byte is in the shared text.
//! async fn count(argument: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
//!     let (byte, text) = argument.split_first().ok_or("the argument is empty")?;
//!     let text = u32::from_le_bytes(text.try_into().map_err(|_| "the argument has no shared state")?);
//!     let text = cx.load(text).await?;
//!     let count = text.iter().filter(|other| *other == byte).count() as u64;
//!     Ok(count.to_le_bytes().to_vec())
//! }
//!
//! async fn count_vowels(text: &str, cx: &mut Context) -> Result<u64, Error> {
//!     let text = cx.share(text.as_bytes())?.to_le_bytes();
//!     let tasks = b"aeiou".map(|vowel| cx.spawn(count, &[&[vowel], &text[..]].concat()));
//!     let mut total = 0;
//!     for task in tasks {
//!         let count = task?.await?;
//!         total += u64::from_le_bytes(count.as_slice().try_into().map_err(|_| "a task returned no count")?);
//!     }
//!     Ok(total)
//! }
//! ```
//!
//! A closure that captures something does not compile:
//!
//! ```compile_fail
//! # use dbdcx::Error;
//! # use dbdcx::functions::Context;
//! fn start(cx: &Context, captured: i64) -> Result<(), Error> {
//!     cx.spawn(async move |_: &[u8], _: &mut Context| Ok(captured.to_le_bytes().to_vec()), &[])?;
//!     Ok(())
//! }
//! # let _ = start as fn(&Context, i64) -> Result<(), Error>;
//! ```
//!
//! # Waiting
//!
//! An operation can wait for several things at once, with the combinators of the crate `futures`. This one has 8 requests
//! in flight and emits each response when it is there. [`Reporter::host`] sends them, because `emit` needs the context
//! for itself:
//!
//! ```
//! # use dbdcx::{Error, functions::Context, runtime::http::Request};
//! use futures::stream::{self, StreamExt};
//!
//! # async fn fetch(urls: &[String], cx: &mut Context) -> Result<(), Error> {
//! let host = cx.host();
//! let requests = stream::iter(urls).map(|url| host.http(Request::get(url)));
//! let mut responses = requests.buffer_unordered(8);
//! while let Some(response) = responses.next().await {
//!     cx.emit(response?.body).await?;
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
pub use tasks::Task;

use crate::bindings::dbdcx::functions::execution::{self, BatchState};
use crate::bindings::dbdcx::functions::types as wit;
use crate::bindings::dbdcx::runtime::tasks as host_tasks;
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

    /// Executes one call. It is done when this function and all tasks are. [`Metadata::plan_data`] is what
    /// `describe_call` left for the execution.
    ///
    /// Breaking inputs come first: the function reads each to its end before it reads a pipelined one or emits.
    fn run(metadata: &Metadata, cx: &mut Context) -> impl Future<Output = Result<(), Error>>;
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

/// What the execution reports, and the rest through [`HostContext`]. The host gets the reports with the next batch, input or
/// output, or with [`Context::report`].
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

/// What `run` and tasks can do besides a [`Reporter`]: read inputs, emit and spawn tasks.
///
/// What the host did not finish yet belongs to the context, not to the future that waits for it. So dropping such a
/// future, e.g. because something else was faster, loses nothing: the next call goes on with it.
#[derive(Debug, Default)]
pub struct Context {
    reporter: Reporter,
    /// Output that the host did not take yet
    offered: Option<Vec<u8>>,
    /// Whether the host did not take the last report yet
    reporting: bool,
    /// The inputs whose next batch is not here yet
    asked: Vec<u32>,
}

impl Context {
    /// The next batch of an input, numbered from 0; None if there are no more for this reader. Every batch goes to one of
    /// the readers: `run` and any number of tasks.
    pub async fn next_batch(&mut self, input: u32) -> Result<Option<RecordBatch>, Error> {
        self.start_report();
        let mut state = match self.asked.contains(&input) {
            true => execution::produce_batch_resume(input),
            false => {
                self.asked.push(input);
                execution::produce_batch(input)
            }
        };
        loop {
            match state {
                BatchState::Pending => {
                    let mut waits = vec![Wait::Input(input)];
                    waits.extend(self.reporting.then_some(Wait::Metrics));
                    task::wait(waits).await;
                    self.resume_report();
                    state = execution::produce_batch_resume(input);
                }
                BatchState::Ready(stream) => {
                    self.asked.retain(|asked| *asked != input);
                    return model::decode_batch(memory::take(stream)?).map(Some);
                }
                BatchState::End => {
                    self.asked.retain(|asked| *asked != input);
                    return Ok(None);
                }
            }
        }
    }

    /// Emits one output stream; returns when the host has taken it.
    pub async fn emit(&mut self, stream: Vec<u8>) -> Result<(), Error> {
        if stream.is_empty() {
            return Err(Error::new("output must not be empty"));
        }
        self.settle().await;
        self.start_report();
        if !execution::consume_batch(task::buffer(&stream)?) {
            self.offered = Some(stream);
        }
        self.settle().await;
        Ok(())
    }

    /// Emits one record batch; returns when the host has taken it.
    pub async fn emit_batch(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        self.emit(model::write_stream(&batch.schema(), Some(batch))?).await
    }

    /// Sends what was reported. For long computations: otherwise it goes with the next batch.
    pub async fn report(&mut self) {
        self.settle().await;
        self.start_report();
        self.settle().await;
    }

    /// Runs a function as a task, at the same time as this one if the host has a thread for it. The host copies the
    /// argument. `.await` on the [`Task`] returns its result.
    pub fn spawn<F>(&self, function: F, argument: &[u8]) -> Result<Task, Error>
    where
        F: AsyncFn(&[u8], &mut Context) -> Result<Vec<u8>, Error> + Copy + 'static,
    {
        tasks::spawn(function, argument)
    }

    /// Shares bytes with tasks: for what is too large to be in every argument. Returns their number, which tasks get in
    /// their argument and [load](Self::load). The host keeps a copy until the call ends.
    pub fn share(&self, state: &[u8]) -> Result<u32, Error> {
        tasks::share(state)
    }

    /// Returns shared bytes. An instance gets them once, aligned to 16 bytes, and its tasks use the same ones. So flat
    /// formats like Arrow IPC can be read in place.
    pub async fn load(&self, state: u32) -> Result<Buffer, Error> {
        tasks::load(state).await
    }

    /// Waits until every task is finished that was spawned here, and those that they spawned.
    pub async fn join_tasks(&self) {
        while !host_tasks::finished() {
            task::wait(vec![Wait::AllTasks]).await;
        }
    }

    /// How many tasks are worth spawning to use all threads, e.g. to read an input. The host may run fewer at a time.
    pub fn parallelism(&self) -> u32 {
        host_tasks::parallelism()
    }

    fn start_report(&mut self) {
        if !self.reporting
            && let Some(report) = self.reporter.take()
        {
            self.reporting = !execution::report_metrics(&report);
        }
    }

    fn resume_report(&mut self) {
        self.reporting = self.reporting && !execution::report_metrics_resume();
    }

    /// Waits until the host took the output and the report.
    async fn settle(&mut self) {
        while self.offered.is_some() || self.reporting {
            let output = self.offered.is_some().then_some(Wait::Output);
            let metrics = self.reporting.then_some(Wait::Metrics);
            task::wait(output.into_iter().chain(metrics).collect()).await;
            if self.offered.is_some() && execution::consume_batch_resume() {
                self.offered = None;
            }
            self.resume_report();
        }
    }

    /// The end of `run` or a task on the success path.
    async fn finish(mut self) {
        self.report().await;
    }
}

impl Deref for Context {
    type Target = Reporter;

    fn deref(&self) -> &Reporter {
        &self.reporter
    }
}

impl DerefMut for Context {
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
    run: fn(Metadata) -> Operation<()>,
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
            run: |metadata| {
                Box::pin(async move {
                    let mut cx = Context::default();
                    F::run(&metadata, &mut cx).await?;
                    cx.finish().await;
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
            run: |metadata| {
                Box::pin(async move {
                    let mut cx = Context::default();
                    scalar::run::<S>(&metadata, &mut cx).await?;
                    cx.finish().await;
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
