//! The functions capability: scalar and table functions made of steps, worked on in parallel morsels
//! (functions contract).
//!
//! Authors implement [`ScalarFunction`] or, for table functions, [`Function`] and its steps, [`InputStep`] and
//! [`WorkStep`], and register the function with [`export!`](crate::export). A function that only generates rows is its
//! own step. State lives at three levels: the executor (the function), a step (shared by its locals) and a local
//! ([`WorkStep::LocalState`]), which runs one morsel at a time. The host drops a level, and the SDK its state.
//!
//! An operation that waits may go on in another instance, on another thread. So what it keeps across an await must be
//! `Send`. An `Arc` is:
//!
//! ```
//! # use dbdcx::{Error, arrow_schema::DataType};
//! # use dbdcx::functions::{Description, Function, HostContext, Metadata};
//! # struct Yields;
//! # impl Function for Yields {
//! async fn describe_call(_: &Metadata, cx: &HostContext) -> Result<Description, Error> {
//!     let kept = std::sync::Arc::new(DataType::Int64);
//!     cx.yield_now().await;
//!     Description::scalar(DataType::clone(&kept))
//! }
//! #     async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
//! #         Ok(Self)
//! #     }
//! # }
//! ```
//!
//! An `Rc` is not, nor is the guard of a lock, and the function does not compile:
//!
//! ```compile_fail
//! # use dbdcx::{Error, arrow_schema::DataType};
//! # use dbdcx::functions::{Description, Function, HostContext, Metadata};
//! # struct Yields;
//! # impl Function for Yields {
//! async fn describe_call(_: &Metadata, cx: &HostContext) -> Result<Description, Error> {
//!     let kept = std::rc::Rc::new(DataType::Int64);
//!     cx.yield_now().await;
//!     Description::scalar(DataType::clone(&kept))
//! }
//! #     async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
//! #         Ok(Self)
//! #     }
//! # }
//! ```
//!
//! An operation can wait for several things at once, with the combinators of the crate `futures`. This morsel has 8
//! requests in flight and emits each response when it is there. [`Reporter::host`] sends them, because `emit` needs the
//! context for itself:
//!
//! ```
//! # use dbdcx::{Error, functions::{Context, Morsel}, runtime::http::Request};
//! use futures::stream::{self, StreamExt};
//!
//! # async fn work(urls: &[String], cx: &mut Context) -> Result<Morsel, Error> {
//! let host = cx.host();
//! let requests = stream::iter(urls).map(|url| host.http(Request::get(url)));
//! let mut responses = requests.buffer_unordered(8);
//! while let Some(response) = responses.next().await {
//!     cx.emit(response?.body).await?;
//! }
//! # Ok(Morsel::Done)
//! # }
//! ```

mod interfaces;
mod model;
mod scalar;
mod step;

use arrow_array::RecordBatch;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

pub use model::{
    Description, InputDescriptor, InputMode, LocalStepSetup, Metadata, MetricDescriptor, MetricKind, Morsel,
    StepOptions, StepSetup, Unit, read_batch,
};
pub use scalar::ScalarFunction;
pub use step::{BoxedInputStep, BoxedWorkStep, InputStep, WorkStep};

use interfaces::{Entry, Registered};
use scalar::{AnyScalar, Scalar};
use step::{AnyExecutor, Executor};

use crate::bindings::dbdcx::functions::types as wit;
use crate::runtime::external_sources::{self, ExternalSource, ExternalSourceReader, ExternalSourceStream};
use crate::runtime::http::{self, Request, Response, ResponseStream};
use crate::runtime::{Error, secrets, task};

/// A table function with any number of inputs and steps. `Self` is the executor state of a call site: it creates the
/// steps of the inputs and then becomes the first work step, or makes one. Scalar functions are a [`ScalarFunction`].
///
/// A function without inputs usually is its own first step. It implements [`WorkStep`] too, and `begin_work` returns
/// `Ok(Some(self.boxed()))`.
pub trait Function: Sized + Send + Sync + 'static {
    /// Planning one call: the output schema, how each table input is consumed, the metrics, and plan data for
    /// `prepare_executor`. May infer the schema from the data, e.g. from the header of a file that it reads from an
    /// external source or over HTTP.
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>> + Send;

    /// The executor state. Load here what every step needs, e.g. a model over HTTP. `Metadata::plan_data` holds what
    /// `describe_call` left for the execution.
    fn prepare_executor(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Self, Error>> + Send;

    /// The step that consumes a table input, numbered from 0. Pipelined inputs start when every breaking input and its
    /// tail are done. The step shares with the function what it needs or leaves behind, e.g. an `Arc<OnceLock<_>>`.
    fn input_step(&self, input: u32) -> Result<BoxedInputStep, Error> {
        Err(Error::new(format!("this function has no input {input}")))
    }

    /// Called once, when every input step and its tail are done; without table inputs, right after `prepare_executor`.
    /// Returns the first work step, or none; the `finish` of each step returns the next one. No input step uses the
    /// function anymore, so it can move into the step.
    fn begin_work(self, _cx: &HostContext) -> impl Future<Output = Result<Option<BoxedWorkStep>, Error>> + Send {
        async { Ok(None) }
    }
}

/// What every asynchronous operation can ask of the host: HTTP, external sources and yielding. `describe_call`, the
/// prepare operations, `begin_work` and the `finish` of a step get only this: they neither emit nor report.
#[derive(Clone, Copy, Debug, Default)]
pub struct HostContext(());

impl HostContext {
    /// Whether the host wants this instance back; check it in long computations.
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
    /// runtime is small, and the bodies of every morsel in flight are in it.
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

/// What a morsel reports and how it reaches the host: output, and the rest through [`HostContext`].
#[derive(Debug, Default)]
pub struct Reporter {
    host: HostContext,
    progress: u64,
    estimated_total: Option<u64>,
    metrics: Vec<(u32, u64)>,
    status: Option<String>,
}

impl Reporter {
    /// The same access to the host, which does not borrow the morsel's. For what goes on while the morsel emits or
    /// reports, e.g. requests that are sent ahead.
    pub fn host(&self) -> HostContext {
        self.host
    }

    /// Adds work done, in the step's unit.
    pub fn progress(&mut self, delta: u64) {
        self.progress += delta;
    }

    /// Revises the step's estimated total.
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

    pub fn status(&mut self, status: impl Into<String>) {
        self.status = Some(status.into());
    }

    fn report(self) -> wit::Report {
        let metrics = self.metrics.into_iter();
        wit::Report {
            progress: self.progress,
            estimated_total: self.estimated_total,
            metrics: metrics.map(|(id, value)| wit::Metric { id, value }).collect(),
            status: self.status,
        }
    }
}

impl Deref for Reporter {
    type Target = HostContext;

    fn deref(&self) -> &HostContext {
        &self.host
    }
}

/// A [`Reporter`] that can also emit.
#[derive(Debug, Default)]
pub struct Context {
    reporter: Reporter,
}

impl Context {
    /// Offers one output stream and waits until the host has taken it.
    pub async fn emit(&mut self, stream: Vec<u8>) -> Result<(), Error> {
        task::offer(stream).await
    }

    /// Offers one record batch and waits until the host has taken it.
    pub async fn emit_batch(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        self.emit(model::write_stream(&batch.schema(), Some(batch))?).await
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
    function: Registered,
}

impl Registration {
    /// A table function.
    pub const fn table<F: Function>(name: &'static str) -> Self {
        let function = Registered::Table(Entry {
            describe_call: |metadata| {
                Box::pin(async move { F::describe_call(&metadata, &HostContext::default()).await })
            },
            prepare_executor: |metadata| {
                Box::pin(async move {
                    let function = F::prepare_executor(&metadata, &HostContext::default()).await?;
                    Ok(Arc::new(Executor::new(function)) as Arc<dyn AnyExecutor>)
                })
            },
        });
        Self { name, function }
    }

    /// A scalar function.
    pub const fn scalar<S: ScalarFunction>(name: &'static str) -> Self {
        let function = Registered::Scalar(Entry {
            describe_call: |metadata| {
                Box::pin(async move { S::describe_call(&metadata, &HostContext::default()).await })
            },
            prepare_executor: |metadata| {
                Box::pin(async move {
                    let function = S::prepare_executor(&metadata, &HostContext::default()).await?;
                    Ok(Arc::new(Scalar(function)) as Arc<dyn AnyScalar>)
                })
            },
        });
        Self { name, function }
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
