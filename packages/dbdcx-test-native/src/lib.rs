//! The reference host of the dbdcx contracts.
//!
//! A [`Runtime`] is an extension module with its shared heap. The host instantiates it once as the owner and attaches
//! further instances to threads reserved through the handshake of the runtime contract (`docs/contract/runtime`).
//! Every instance has its own store, so instances can run on different OS threads. Calls are plain synchronous calls
//! (`Instance::start`, `Instance::resume`) or, for preemption with epoch interruption, async calls.

use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use wasmtime::error::Context;
use wasmtime::{Caller, Config, Engine, Extern, ExternType, Linker, MemoryType, Module, SharedMemory, Store, Val};
use wasmtime::{Result, bail, ensure, format_err};

mod call;
pub mod client;
mod external_sources;
pub mod functions;
mod heap;
pub mod http;
pub mod pool;
mod resources;
mod secrets;
pub mod trampoline;

use dbdcx_test_core::interfaces::runtime::heap::YIELD_FLAG;
use dbdcx_test_core::{ExternalSourceTable, ResourceTable, SecretTable};
pub use dbdcx_test_core::{Report, Status, Wait};
pub use heap::Heap;

/// WASI errno `ENOSYS`, returned by every preview1 function the host does not provide.
const ENOSYS: i32 = 52;
/// Highest thread id a host may assign.
const MAX_THREAD_ID: u32 = 0x1fff_ffff;

/// The state of thread reservations, shared by every instance of a runtime.
#[derive(Default)]
struct Reservations {
    /// Set while the host expects exactly one `thread-spawn`.
    open: bool,
    /// The descriptor recorded by `thread-spawn` of the open reservation.
    start_argument: Option<u32>,
    last_thread_id: u32,
}

/// How the host runs an extension.
#[derive(Clone, Copy, Debug, Default)]
pub struct RuntimeOptions {
    /// Epoch interruption: stores start with a distant deadline, tests set their own policy.
    pub epoch_interruption: bool,
    /// Handles of resources are their addresses, without a table: for components, whose handles wasmtime keeps.
    pub address_handles: bool,
}

/// An extension module, its shared heap and its host functions.
pub struct Runtime {
    engine: Engine,
    module: Module,
    heap: Heap,
    linker: Linker<()>,
    reservations: Arc<Mutex<Reservations>>,
    http: Arc<Mutex<http::HttpTable>>,
    secrets: Arc<Mutex<SecretTable>>,
    external_sources: Arc<Mutex<ExternalSourceTable>>,
    resources: Arc<Mutex<ResourceTable>>,
    options: RuntimeOptions,
}

/// One instance of a runtime in its own store.
pub struct Instance {
    store: Store<()>,
    instance: wasmtime::Instance,
    heap: Heap,
    resources: Arc<Mutex<ResourceTable>>,
    /// The address of the yield flag of this instance
    yield_flag: u32,
    /// The exports that trampolines called, with the number of their results (`trampoline`)
    exports: Vec<Option<(wasmtime::Func, usize)>>,
}

/// Epoch ticks that stores of an epoch-interrupted runtime may run before their policy applies.
const DISTANT_DEADLINE: u64 = 1 << 40;

/// A thread reserved by the owner, ready to be attached.
#[derive(Clone, Copy, Debug)]
pub struct ReservedThread {
    pub handle: u32,
    pub thread_id: u32,
    pub start_argument: u32,
}

impl Runtime {
    /// Compiles an extension module and creates its shared heap with the limits the module declares.
    /// Calls it directly, without the trampoline; [`trampoline::TrampolineRuntime`] uses the trampoline.
    pub fn load(bytes: &[u8]) -> Result<Self> {
        Self::load_with(bytes, RuntimeOptions::default())
    }

    pub fn load_with(bytes: &[u8], options: RuntimeOptions) -> Result<Self> {
        let mut config = Config::new();
        config.wasm_threads(true);
        config.shared_memory(true);
        config.epoch_interruption(options.epoch_interruption);
        let engine = Engine::new(&config)?;
        Self::with_engine(engine, bytes, options)
    }

    fn with_engine(engine: Engine, bytes: &[u8], options: RuntimeOptions) -> Result<Self> {
        let module = Module::from_binary(&engine, bytes).context("compiling the extension")?;
        let memory_type = shared_memory_import(&module)?;
        let heap = Heap::new(SharedMemory::new(&engine, memory_type)?);
        let reservations = Arc::new(Mutex::new(Reservations::default()));
        let http = Arc::new(Mutex::new(http::HttpTable::default()));
        let mut linker = host_functions(&engine, &module, &heap, &reservations)?;
        http::define(&mut linker, &heap, &http)?;
        let secrets = Arc::new(Mutex::new(SecretTable::default()));
        secrets::define(&mut linker, &heap, &secrets)?;
        let external_sources = Arc::new(Mutex::new(ExternalSourceTable::default()));
        external_sources::define(&mut linker, &heap, &external_sources)?;
        let resources = Arc::new(Mutex::new(ResourceTable::default()));
        if options.address_handles {
            resources::define_addresses(&mut linker, &module)?;
        } else {
            resources::define(&mut linker, &module, &resources)?;
        }
        Ok(Self {
            engine,
            module,
            heap,
            linker,
            reservations,
            http,
            secrets,
            external_sources,
            resources,
            options,
        })
    }

    pub fn heap(&self) -> &Heap {
        &self.heap
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// The HTTP requests of the runtime (`dbdcx:runtime/http`).
    pub fn http(&self) -> &Arc<Mutex<http::HttpTable>> {
        &self.http
    }

    /// The secrets that the extension can read (`dbdcx:runtime/secrets`).
    pub fn secrets(&self) -> &Arc<Mutex<SecretTable>> {
        &self.secrets
    }

    /// The external sources that the extension can read (`dbdcx:runtime/external-sources`).
    pub fn external_sources(&self) -> &Arc<Mutex<ExternalSourceTable>> {
        &self.external_sources
    }

    /// The resources of the extension, which the host has not dropped yet.
    pub fn resources(&self) -> &Arc<Mutex<ResourceTable>> {
        &self.resources
    }

    /// Instantiates the module on the shared heap without initializing it.
    fn instantiate(&self) -> Result<Instance> {
        let mut store = Store::new(&self.engine, ());
        let mut linker = self.linker.clone();
        linker.define(
            &store,
            "env",
            "memory",
            Extern::SharedMemory(self.heap.memory().clone()),
        )?;
        if self.options.epoch_interruption {
            store.set_epoch_deadline(DISTANT_DEADLINE);
        }
        let instance = linker.instantiate(&mut store, &self.module)?;
        Ok(Instance {
            store,
            instance,
            heap: self.heap.clone(),
            resources: self.resources.clone(),
            yield_flag: 0,
            exports: Vec::new(),
        })
    }

    /// Instantiates the owner and runs `_initialize` once.
    pub fn owner(&self) -> Result<Instance> {
        let mut owner = self.instantiate()?;
        owner.call::<(), ()>("_initialize", ())?;
        owner.prepare()?;
        Ok(owner)
    }

    /// Reserves a thread with the owner's `dbdcx_thread_create`.
    pub fn reserve(&self, owner: &mut Instance, stack_bytes: u32) -> Result<ReservedThread> {
        self.reservations.lock().unwrap().open = true;
        let handle = owner.call::<u32, u32>("dbdcx_thread_create", stack_bytes);
        let (start_argument, thread_id) = {
            let mut reservations = self.reservations.lock().unwrap();
            reservations.open = false;
            (reservations.start_argument.take(), reservations.last_thread_id)
        };
        let handle = handle?;
        ensure!(handle != 0, "dbdcx_thread_create returned 0");
        let start_argument = start_argument.context("dbdcx_thread_create did not call thread-spawn")?;
        Ok(ReservedThread {
            handle,
            thread_id,
            start_argument,
        })
    }

    /// Instantiates the module again and attaches it to a reserved thread.
    pub fn attach(&self, thread: &ReservedThread) -> Result<Instance> {
        let mut instance = self.instantiate()?;
        instance.call::<u32, ()>("dbdcx_thread_attach", thread.start_argument)?;
        instance.prepare()?;
        Ok(instance)
    }

    /// Runs the exit path of a reserved thread on its instance and joins it on the owner.
    pub fn release(&self, owner: &mut Instance, mut attached: Instance, thread: ReservedThread) -> Result<()> {
        attached.call::<(u32, u32), ()>("wasi_thread_start", (thread.thread_id, thread.start_argument))?;
        drop(attached);
        let status = owner.call::<u32, u32>("dbdcx_thread_join", thread.handle)?;
        ensure!(status == 0, "dbdcx_thread_join returned {status}");
        Ok(())
    }
}

impl Instance {
    /// Calls an export with typed parameters and results.
    pub fn call<P, R>(&mut self, name: &str, params: P) -> Result<R>
    where
        P: wasmtime::WasmParams,
        R: wasmtime::WasmResults,
    {
        let func = self
            .instance
            .get_typed_func::<P, R>(&mut self.store, name)
            .with_context(|| format!("export {name}"))?;
        func.call(&mut self.store, params)
            .with_context(|| format!("calling {name}"))
    }

    /// The store, e.g. to set an epoch policy.
    pub fn store_mut(&mut self) -> &mut Store<()> {
        &mut self.store
    }

    /// Looks up this instance's yield flag.
    fn prepare(&mut self) -> Result<()> {
        self.yield_flag = self.call_export(YIELD_FLAG, &[])?;
        ensure!(self.yield_flag != 0, "the instance has no yield flag");
        Ok(())
    }

    /// Asks the instance to yield (runtime contract, Yield Flag).
    pub fn request_yield(&self) -> Result<()> {
        self.heap.write_u32(self.yield_flag, 1)
    }

    /// The address of the yield flag, for a host thread that sets it.
    pub fn yield_flag(&self) -> u32 {
        self.yield_flag
    }
}

/// The type of the single shared `env.memory` the extension must import.
fn shared_memory_import(module: &Module) -> Result<MemoryType> {
    let mut memories = module.imports().filter_map(|import| match import.ty() {
        ExternType::Memory(memory) => Some((import.module().to_owned(), import.name().to_owned(), memory)),
        _ => None,
    });
    let Some((module_name, name, memory)) = memories.next() else {
        bail!("the extension imports no memory");
    };
    ensure!(memories.next().is_none(), "the extension imports more than one memory");
    ensure!(
        module_name == "env" && name == "memory",
        "the memory import is {module_name}.{name}, not env.memory"
    );
    ensure!(memory.is_shared(), "env.memory is not shared");
    ensure!(!memory.is_64(), "env.memory is a memory64");
    ensure!(memory.maximum().is_some(), "env.memory has no maximum");
    Ok(memory)
}

/// Defines `wasi.thread-spawn` and the preview1 functions the extension imports.
fn host_functions(
    engine: &Engine,
    module: &Module,
    heap: &Heap,
    reservations: &Arc<Mutex<Reservations>>,
) -> Result<Linker<()>> {
    let mut linker = Linker::new(engine);

    let spawn_reservations = reservations.clone();
    linker.func_wrap("wasi", "thread-spawn", move |start_argument: u32| -> i32 {
        let mut reservations = spawn_reservations.lock().unwrap();
        if !reservations.open || reservations.start_argument.is_some() || start_argument == 0 {
            return -1;
        }
        if reservations.last_thread_id == MAX_THREAD_ID {
            return -1;
        }
        reservations.last_thread_id += 1;
        reservations.start_argument = Some(start_argument);
        reservations.last_thread_id as i32
    })?;

    for import in module.imports() {
        if import.module() != "wasi_snapshot_preview1" {
            continue;
        }
        let ExternType::Func(ty) = import.ty() else {
            bail!("wasi_snapshot_preview1.{} is not a function", import.name());
        };
        let heap = heap.clone();
        let name = import.name().to_owned();
        linker.func_new(
            "wasi_snapshot_preview1",
            import.name(),
            ty.clone(),
            move |caller, params, results| preview1(caller, &heap, &name, params, results),
        )?;
    }
    Ok(linker)
}

/// The limited preview1 services of the runtime contract: clocks and randomness, empty arguments and environment,
/// discarded output. Everything else returns `ENOSYS`.
fn preview1(_caller: Caller<'_, ()>, heap: &Heap, name: &str, params: &[Val], results: &mut [Val]) -> Result<()> {
    let arg = |i: usize| -> u32 { params[i].unwrap_i32() as u32 };
    let errno = match name {
        "clock_time_get" => {
            let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
            heap.write_u64(arg(2), now)?;
            0
        }
        "random_get" => {
            let mut bytes = vec![0; arg(1) as usize];
            getrandom::fill(&mut bytes).map_err(|e| format_err!("{e}"))?;
            heap.write(arg(0), &bytes)?;
            0
        }
        "fd_write" => {
            let (iovs, count) = (arg(1), arg(2));
            let mut written = 0u32;
            let mut text = Vec::new();
            for i in 0..count {
                let iov = iovs + i * 8;
                let (pointer, length) = (heap.read_u32(iov)?, heap.read_u32(iov + 4)?);
                text.extend(heap.read(pointer, length)?);
                written += length;
            }
            if std::env::var_os("DBDCX_RUNTIME_OUTPUT").is_some() {
                eprint!("{}", String::from_utf8_lossy(&text));
            }
            heap.write_u32(arg(3), written)?;
            0
        }
        "environ_sizes_get" | "args_sizes_get" => {
            heap.write_u32(arg(0), 0)?;
            heap.write_u32(arg(1), 0)?;
            0
        }
        "environ_get" | "args_get" | "sched_yield" => 0,
        "proc_exit" => bail!("the extension called proc_exit({})", params[0].unwrap_i32()),
        _ => ENOSYS,
    };
    match results {
        [] => Ok(()),
        [result] => {
            *result = Val::I32(errno);
            Ok(())
        }
        _ => bail!("unexpected results of wasi_snapshot_preview1.{name}"),
    }
}
