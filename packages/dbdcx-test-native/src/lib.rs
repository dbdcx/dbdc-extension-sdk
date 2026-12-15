//! The reference host of the dbdcx contracts, on the component API of wasmtime.
//!
//! A [`Runtime`] is the component of an extension and its host functions. Every [`Instance`] of it has a store of its
//! own, so instances can run on different OS threads. Calls are synchronous (`Instance::start`, `Instance::resume`) or,
//! for preemption with epoch interruption, async.

use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Wake, Waker};

use dbdcx_test_core::functions::Kind;
use dbdcx_test_core::{Create, ExternalSourceTable, Handle, HttpTable, Imports, SecretTable};
use wasmtime::component::{Component, HasSelf, Linker, ResourceAny, ResourceTable};
use wasmtime::error::Context;
use wasmtime::{Config, Engine, Result, Store, format_err};
use wasmtime_wasi::{WasiCtx, WasiCtxView, WasiView};

pub mod client;
mod convert;
pub mod functions;
mod host;
pub mod pool;

pub use dbdcx_test_core::{Report, Status, Wait};

/// The interfaces of the world of extensions.
pub mod bindings {
    wasmtime::component::bindgen!({
        path: ["../../spec/runtime/runtime.wit", "../../spec/functions/functions.wit"],
        world: "dbdcx:functions/extension",
        imports: { default: trappable },
        exports: { default: async },
    });
}

/// How the host runs an extension.
#[derive(Clone, Copy, Debug, Default)]
pub struct RuntimeOptions {
    /// Epoch interruption: stores start with a distant deadline, tests set their own policy.
    pub epoch_interruption: bool,
}

/// The component of an extension and its host functions.
pub struct Runtime {
    engine: Engine,
    extension: bindings::ExtensionPre<State>,
    imports: Arc<Imports>,
    /// The resources of the extension that the host has not dropped
    live: Arc<AtomicUsize>,
    options: RuntimeOptions,
}

/// Whether the host wants the thread of an instance back: the answer of `should-yield`. Every call resets it.
pub type YieldFlag = Arc<AtomicBool>;

/// What the functions of the host know about the instance that calls them.
pub struct State {
    /// Its number for the host core, which knows who runs on it
    index: usize,
    yield_flag: YieldFlag,
    imports: Arc<Imports>,
    wasi: WasiCtx,
    table: ResourceTable,
}

impl WasiView for State {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

/// A resource of the extension, by its interface.
#[derive(Clone, Copy, Debug)]
enum Resource {
    Planner(Kind, ResourceAny),
    Executor(Kind, ResourceAny),
    Worker(ResourceAny),
    MorselGenerator(ResourceAny),
}

impl Resource {
    fn any(self) -> ResourceAny {
        match self {
            Self::Planner(_, any) | Self::Executor(_, any) | Self::Worker(any) | Self::MorselGenerator(any) => any,
        }
    }
}

/// One instance of a runtime in its own store, with its own memory.
pub struct Instance {
    store: Store<State>,
    extension: bindings::Extension,
    /// By handle
    resources: Vec<Option<Resource>>,
    live: Arc<AtomicUsize>,
}

/// Epoch ticks that stores of an epoch-interrupted runtime may run before their policy applies.
const DISTANT_DEADLINE: u64 = 1 << 40;

impl Runtime {
    /// Compiles the component of an extension.
    pub fn load(bytes: &[u8]) -> Result<Self> {
        Self::load_with(bytes, RuntimeOptions::default())
    }

    pub fn load_with(bytes: &[u8], options: RuntimeOptions) -> Result<Self> {
        let mut config = Config::new();
        config.epoch_interruption(options.epoch_interruption);
        let engine = Engine::new(&config)?;
        let component = Component::from_binary(&engine, bytes).context("compiling the extension")?;
        let mut linker = Linker::new(&engine);
        wasmtime_wasi::p2::add_to_linker_async(&mut linker)?;
        bindings::Extension::add_to_linker::<_, HasSelf<_>>(&mut linker, |state: &mut State| state)?;
        let extension = bindings::ExtensionPre::new(linker.instantiate_pre(&component)?)?;
        Ok(Self {
            engine,
            extension,
            imports: Arc::default(),
            live: Arc::default(),
            options,
        })
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// What the functions that the extension imports work on.
    pub fn imports(&self) -> &Imports {
        &self.imports
    }

    /// The HTTP requests of the runtime (`dbdcx:runtime/http`).
    pub fn http(&self) -> &Mutex<HttpTable> {
        &self.imports.http
    }

    /// The secrets that the extension can read (`dbdcx:runtime/secrets`).
    pub fn secrets(&self) -> &Mutex<SecretTable> {
        &self.imports.secrets
    }

    /// The external sources that the extension can read (`dbdcx:runtime/external-sources`).
    pub fn external_sources(&self) -> &Mutex<ExternalSourceTable> {
        &self.imports.external_sources
    }

    /// The resources of the extension that the host has not dropped, on all instances.
    pub fn live_resources(&self) -> usize {
        self.live.load(Ordering::SeqCst)
    }

    /// Instantiates the component in a store of its own.
    pub fn instance(&self) -> Result<Instance> {
        let state = State {
            index: 0,
            yield_flag: YieldFlag::default(),
            imports: self.imports.clone(),
            wasi: WasiCtx::builder().build(),
            table: ResourceTable::new(),
        };
        let mut store = Store::new(&self.engine, state);
        if self.options.epoch_interruption {
            store.set_epoch_deadline(DISTANT_DEADLINE);
        }
        let extension = block_on(self.extension.instantiate_async(&mut store))?;
        Ok(Instance {
            store,
            extension,
            resources: Vec::new(),
            live: self.live.clone(),
        })
    }
}

/// Runs a call of the component to its end on this thread: calls are async, also for epoch interruption.
fn block_on<T>(future: impl Future<Output = T>) -> T {
    struct Unpark(std::thread::Thread);

    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut future = pin!(future);
    loop {
        match future.as_mut().poll(&mut std::task::Context::from_waker(&waker)) {
            Poll::Ready(value) => return value,
            Poll::Pending => std::thread::park(),
        }
    }
}

impl Instance {
    /// The store, e.g. to set an epoch policy.
    pub fn store_mut(&mut self) -> &mut Store<State> {
        &mut self.store
    }

    /// The yield flag, for a host thread that sets it.
    pub fn yield_flag(&self) -> YieldFlag {
        self.store.data().yield_flag.clone()
    }

    /// Gives the instance its number for the host core; the first has 0.
    pub fn set_index(&mut self, index: usize) {
        self.store.data_mut().index = index;
    }

    fn resource(&self, handle: Handle) -> Result<Resource> {
        let resource = self.resources.get(handle.0 as usize).copied().flatten();
        resource.ok_or_else(|| format_err!("there is no resource {}", handle.0))
    }

    /// Creates a resource.
    pub fn create(&mut self, create: Create) -> Result<Handle> {
        block_on(self.create_async(create))
    }

    pub async fn create_async(&mut self, create: Create) -> Result<Handle> {
        let (store, extension) = (&mut self.store, &self.extension);
        let (scalar, table) = (
            extension.dbdcx_functions_scalar_function(),
            extension.dbdcx_functions_table_function(),
        );
        let resource = match create {
            Create::Planner(kind, metadata) => Resource::Planner(
                kind,
                match kind {
                    Kind::Scalar => scalar.planner().call_constructor(store, &metadata).await?,
                    Kind::Table => table.planner().call_constructor(store, &metadata).await?,
                },
            ),
            Create::Executor(kind, metadata) => Resource::Executor(
                kind,
                match kind {
                    Kind::Scalar => scalar.executor().call_constructor(store, &metadata).await?,
                    Kind::Table => table.executor().call_constructor(store, &metadata).await?,
                },
            ),
            Create::Worker(body, state) => {
                let workers = extension.dbdcx_runtime_task_execution().worker();
                Resource::Worker(workers.call_constructor(store, body, &state).await?)
            }
            Create::MorselGenerator(body, state) => {
                let generators = extension.dbdcx_runtime_task_execution().morsel_generator();
                Resource::MorselGenerator(generators.call_constructor(store, body, &state).await?)
            }
        };
        self.resources.push(Some(resource));
        self.live.fetch_add(1, Ordering::SeqCst);
        Ok(Handle(self.resources.len() as u32 - 1))
    }

    /// Calls the function of a resource. A call that failed is an error.
    pub fn start(&mut self, handle: Handle) -> Result<Status> {
        block_on(self.call_async(handle, false))
    }

    /// Continues the call of a function that waits.
    pub fn resume(&mut self, handle: Handle) -> Result<Status> {
        block_on(self.call_async(handle, true))
    }

    /// Like `start`, as an async call: with epoch interruption the call can be parked and resumed.
    pub async fn start_async(&mut self, handle: Handle) -> Result<Status> {
        self.call_async(handle, false).await
    }

    async fn call_async(&mut self, handle: Handle, resume: bool) -> Result<Status> {
        self.store.data().yield_flag.store(false, Ordering::Relaxed);
        let (store, extension) = (&mut self.store, &self.extension);
        let (scalar, table) = (
            extension.dbdcx_functions_scalar_function(),
            extension.dbdcx_functions_table_function(),
        );
        let status = match self.resources.get(handle.0 as usize).copied().flatten() {
            Some(Resource::Planner(kind, planner)) => convert::described(match (kind, resume) {
                (Kind::Scalar, true) => scalar.planner().call_describe_resume(store, planner).await?,
                (Kind::Scalar, false) => scalar.planner().call_describe(store, planner).await?,
                (Kind::Table, true) => table.planner().call_describe_resume(store, planner).await?,
                (Kind::Table, false) => table.planner().call_describe(store, planner).await?,
            }),
            Some(Resource::Executor(kind, executor)) => convert::run_result(match (kind, resume) {
                (Kind::Scalar, true) => scalar.executor().call_run_resume(store, executor).await?,
                (Kind::Scalar, false) => scalar.executor().call_run(store, executor).await?,
                (Kind::Table, true) => table.executor().call_run_resume(store, executor).await?,
                (Kind::Table, false) => table.executor().call_run(store, executor).await?,
            }),
            Some(Resource::Worker(worker)) => {
                let workers = extension.dbdcx_runtime_task_execution().worker();
                convert::worker_result(match resume {
                    true => workers.call_run_resume(store, worker).await?,
                    false => workers.call_run(store, worker).await?,
                })
            }
            Some(Resource::MorselGenerator(generator)) => {
                let generators = extension.dbdcx_runtime_task_execution().morsel_generator();
                convert::generator_result(match resume {
                    true => generators.call_run_resume(store, generator).await?,
                    false => generators.call_run(store, generator).await?,
                })
            }
            None => return Err(format_err!("there is no resource {}", handle.0)),
        };
        status.map_err(wasmtime::Error::msg)
    }

    /// Continues a worker that waits for a morsel with the next one, or with the end.
    pub fn consume(&mut self, worker: Handle, morsel: Option<&[u8]>) -> Result<Status> {
        block_on(self.consume_async(worker, morsel))
    }

    async fn consume_async(&mut self, worker: Handle, morsel: Option<&[u8]>) -> Result<Status> {
        self.store.data().yield_flag.store(false, Ordering::Relaxed);
        let Resource::Worker(resource) = self.resource(worker)? else {
            return Err(format_err!("resource {} is no worker", worker.0));
        };
        let workers = self.extension.dbdcx_runtime_task_execution().worker();
        let result = workers.call_consume(&mut self.store, resource, morsel).await?;
        convert::worker_result(result).map_err(wasmtime::Error::msg)
    }

    /// Drops a resource, which cancels its call.
    pub fn drop(&mut self, handle: Handle) -> Result<()> {
        block_on(self.drop_async(handle))
    }

    async fn drop_async(&mut self, handle: Handle) -> Result<()> {
        let resource = self.resource(handle)?;
        self.resources[handle.0 as usize] = None;
        self.live.fetch_sub(1, Ordering::SeqCst);
        resource.any().resource_drop_async(&mut self.store).await
    }
}
