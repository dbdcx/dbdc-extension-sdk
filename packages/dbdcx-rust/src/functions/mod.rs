//! The functions capability: scalar and table functions (functions contract).
//!
//! Authors implement [`ScalarFunction`] or [`Function`] and register the type with [`export!`](crate::export). A table
//! function submits [`TableWork`] from [`Function::run`], waiting for each submission to finish. The host decides how
//! many workers run it, and can change that while they work.
//!
//! ```
//! # use dbdcx::{Error, arrow_buffer::Buffer, arrow_schema::DataType};
//! # use dbdcx::functions::{Description, Function, HostContext, Metadata, RunContext, TableWork, Worker};
//! /// Emits the batches of its input unchanged.
//! struct Echo;
//!
//! impl Function for Echo {
//! #     async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
//! #         Description::scalar(DataType::Int64)
//! #     }
//!     async fn run(_: &Metadata, cx: &mut RunContext) -> Result<(), Error> {
//!         cx.yield_work(TableWork::new(echo).consumes_input(0).produces_output()).await?;
//!         Ok(())
//!     }
//! }
//!
//! async fn echo(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
//!     while let Some(batch) = worker.next_input().await? {
//!         worker.emit_rows(&batch).await?;
//!     }
//!     Ok(Vec::new())
//! }
//! ```
//!
//! # Work
//!
//! Workers share an [input](TableWork::consumes_input) or [morsels](TableWork::consumes_morsels) until none are left.
//! Only workers whose work [produces output](TableWork::produces_output) can emit. Each worker returns a result, and
//! `run` goes on with [all their results](RunContext::yield_work). Workers may run on other instances, so their
//! [state](TableWork::constant_state), morsels and results are bytes, in whatever format the extension chooses:
//!
//! ```
//! # use dbdcx::{Error, arrow_buffer::Buffer};
//! # use dbdcx::functions::{RunContext, TableWork, Worker};
//! /// Adds up how often the bytes that it gets as morsels are in the text.
//! async fn count(text: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
//!     let mut count = 0u64;
//!     while let Some(byte) = worker.next_morsel().await? {
//!         count += text.iter().filter(|other| **other == byte[0]).count() as u64;
//!     }
//!     Ok(count.to_le_bytes().to_vec())
//! }
//!
//! async fn count_vowels(text: &str, cx: &mut RunContext) -> Result<u64, Error> {
//!     let vowels = TableWork::new(count).constant_state(text).consumes_morsel_list(b"aeiou".map(|vowel| [vowel]));
//!     let mut total = 0;
//!     for count in cx.yield_work(vowels).await? {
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
//! # use dbdcx::functions::{TableWork, Worker};
//! fn work(captured: i64) -> TableWork {
//!     TableWork::new(async move |_: &Buffer, _: &mut Worker| Ok(captured.to_le_bytes().to_vec()))
//! }
//! # let _ = work as fn(i64) -> TableWork;
//! ```
//!
//! # Waiting
//!
//! A worker can wait for several things at once, with the combinators of the crate `futures`. This one has 8 requests in
//! flight to a server that answers in Arrow IPC, and emits each response as it is when it is there. [`Reporter::host`]
//! sends them, because `emit_stream` needs the worker for itself. A [`MorselGenerator`] can do the same:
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
//!     worker.emit_stream(response?.body).await?;
//! }
//! # Ok(())
//! # }
//! ```

mod interfaces;
mod model;
mod scalar;
mod work;

use std::future::Future;
use std::mem;
use std::ops::{Deref, DerefMut};
use std::rc::Rc;

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;

pub use model::{
    Description, FederationDescription, FederationMetadata, InputDescriptor, InputMode, Metadata, MetricDescriptor,
    MetricKind, NATIVE_TYPE, QualifiedName, Unit, read_batch,
};
pub use scalar::{ScalarEvaluator, ScalarFunction, ScalarRunContext, ScalarWork, ScalarWorker};
pub use work::{MorselGenerator, RunContext, TableWork};

use crate::bindings::dbdcx::functions::execution;
use crate::bindings::dbdcx::functions::types as wit;
use crate::bindings::dbdcx::runtime::types::Wait;
use crate::bindings::dbdcx::runtime::work::{self as host_work, MorselState};
use crate::runtime::Error;
use crate::runtime::external_sources::{self, ExternalSource, ExternalSourceReader, ExternalSourceStream};
use crate::runtime::http::{self, Request, Response, ResponseStream};
use crate::runtime::task::{self, Operation};

/// A table function with any number of inputs. Scalar functions are a [`ScalarFunction`].
pub trait Function: 'static {
    /// Planning one call: the output schema, how each table input is consumed, the metrics, and plan data for the
    /// execution. May infer the schema from the data, e.g. from the header of a file that it reads from an external source
    /// or over HTTP.
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>>;

    /// Executes one call: submits work and awaits its results. [`Metadata::plan_data`] is what `describe_call` left for
    /// the execution. For federation, the host may instead combine several sources into one SQL argument
    /// and supply a fresh result schema without source plan data.
    ///
    /// Breaking inputs come first: each is read to its end before any worker reads a pipelined input or emits.
    fn run(metadata: &Metadata, cx: &mut RunContext) -> impl Future<Output = Result<(), Error>>;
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

    /// Sends an HTTP request and returns when the body of the response begins. For large bodies: the memory of an
    /// instance is small, and the bodies of everything in flight are in it.
    pub async fn http_stream(&self, request: Request) -> Result<ResponseStream, Error> {
        http::open(request).await
    }

    /// Takes over a response that [`ResponseStream::hand_over`] gave up, e.g. on the instance that sent the request: a
    /// morsel generator starts downloads, and workers read them.
    pub async fn adopt_response(&self, id: u32) -> Result<ResponseStream, Error> {
        http::adopt(id).await
    }

    /// Opens an external source to read ranges of it; an error if it does not exist or has no random access.
    pub async fn open_external_source(&self, source: &ExternalSource) -> Result<ExternalSourceReader, Error> {
        external_sources::open(source).await
    }

    /// Opens an external source to read it from its beginning to its end, also if it has no random access.
    pub async fn stream_external_source(&self, source: &ExternalSource) -> Result<ExternalSourceStream, Error> {
        external_sources::stream(source).await
    }
}

/// What the execution reports, and the rest through [`HostContext`]. The host gets the reports with the next morsel, batch or
/// work, or with [`report`](Self::report).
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

    /// Sends what was reported. For long computations: otherwise it goes with the next morsel, batch or work.
    pub fn report(&mut self) {
        if let Some(report) = self.take() {
            execution::report_metrics(&report);
        }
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

/// What workers can do besides a [`Reporter`]: take morsels, which the host produces, and emit rows, which it
/// takes when the call returns.
///
/// What the host did not finish yet belongs to the worker, not to the future that waits for it. So dropping such a
/// future, e.g. because something else was faster, loses nothing: the next call goes on with it.
#[derive(Debug)]
pub struct Worker {
    reporter: Reporter,
    exchange: Rc<work::Exchange>,
}

impl Worker {
    fn new(exchange: Rc<work::Exchange>) -> Self {
        Self {
            reporter: Reporter::default(),
            exchange,
        }
    }

    /// The next morsel of the work: one of [`TableWork::consumes_morsels`], or the Arrow stream of a batch of
    /// [`TableWork::consumes_input`]. None if there are no more for this worker. It has to work until then, because others
    /// may have left already.
    pub async fn next_morsel(&mut self) -> Result<Option<Buffer>, Error> {
        self.report();
        loop {
            match host_work::produce_morsel() {
                MorselState::Pending => task::wait(vec![Wait::Morsel]).await,
                MorselState::Ready(morsel) => return Ok(Some(Buffer::from_vec(morsel))),
                MorselState::End => return Ok(None),
            }
        }
    }

    /// The next batch of the input that the work reads, [`TableWork::consumes_input`]. None if there are no more for this
    /// worker. It has to work until then, because others may have left already.
    pub async fn next_input(&mut self) -> Result<Option<RecordBatch>, Error> {
        match self.next_morsel().await? {
            Some(stream) => model::decode_batch(stream).map(Some),
            None => Ok(None),
        }
    }

    /// Emits an Arrow IPC stream with one record batch as it is, e.g. one that a server returned; only for work that
    /// [produces output](TableWork::produces_output). The host takes it when the call returns, so this returns at once,
    /// unless the last batch is not taken yet.
    pub async fn emit_stream(&mut self, stream: Vec<u8>) -> Result<(), Error> {
        if stream.is_empty() {
            return Err(Error::new("output must not be empty"));
        }
        self.report();
        self.exchange.offer(stream).await;
        Ok(())
    }

    /// Emits a record batch, like [`emit_stream`](Self::emit_stream).
    pub async fn emit_rows(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        self.emit_stream(model::write_stream(&batch.schema(), Some(batch))?)
            .await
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
    run: fn(Metadata, RunContext) -> Operation<()>,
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
            run: |metadata, mut cx| {
                Box::pin(async move {
                    F::run(&metadata, &mut cx).await?;
                    cx.report();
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
            run: |metadata, mut cx| {
                Box::pin(async move {
                    scalar::run::<S>(&metadata, &mut cx).await?;
                    cx.report();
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

/// The bytes of the registrations of an extension, for the custom section `dbdcx-registered` that
/// [`export!`](crate::export) writes.
#[doc(hidden)]
pub const fn registered<const N: usize>(text: &str) -> [u8; N] {
    let bytes = text.as_bytes();
    let mut array = [0; N];
    let mut at = 0;
    while at < N {
        array[at] = bytes[at];
        at += 1;
    }
    array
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

            // The functions as lines `<kind> <name>` in the custom section `dbdcx-registered` of the module, which the
            // build checks against the functions of the manifest
            const REGISTERED: &str = concat!($(stringify!($kind), " ", $name, "\n"),*);
            #[used]
            #[cfg_attr(target_family = "wasm", unsafe(link_section = "dbdcx-registered"))]
            static REGISTERED_SECTION: [u8; REGISTERED.len()] = $crate::functions::registered(REGISTERED);
        };
    };
}
