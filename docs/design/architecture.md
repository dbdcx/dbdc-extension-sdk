# dbdcx SDK Architecture

dbdcx is an SDK for WebAssembly extensions of a SQL engine. The contracts are normative:
[runtime](../contract/runtime/v0.1.0.md) (packaging, module, memory, threads, calls that wait, HTTP, external sources)
and [functions](../contract/functions/v0.1.0.md) (scalar and table functions as steps and morsels). This document is the
map of the SDK that implements them for Rust, C++ and later Go.

## Layers

| Layer | Shared by | Package |
| --- | --- | --- |
| Packing (manifest) and validation of extensions | every language | `dbdcx-cli` |
| Test hosts: the host side of the contracts, for tests and as an example (not a production host) | every language | `dbdcx-test-core`, `dbdcx-test-native`, `dbdcx-test-web` |
| Thread attach on wasi-libc: stack pointer and TLS of a reserved thread | C++, Rust | `dbdcx-wasi-threads` |
| Guest side of the runtime contract: allocator, calls that wait, HTTP client | one language | inside each SDK (`dbdcx::runtime` in Rust) |
| The interfaces of the capabilities for the author's functions | one language | inside each SDK (`dbdcx::functions` in Rust) |
| Authoring API: executor, step and local state, steps, Arrow views and builders, metadata | one language | inside each SDK |

Most of the contract is language independent, so most of the tooling is written once. The test hosts are the
executable form of the contracts: every SDK builds the same reference extensions and runs the same cases against them.
The production host is the SQL engine itself (C++), which implements the host side of the contracts on its own.

## Repository

```
spec/<area>/*.wit                interfaces: the functions of the extension and of the host
spec/<area>/*.fbs                documents: manifest, metadata, descriptions (structure only; types and values are Arrow)
docs/contract/<capability>/      normative contracts, versioned
docs/design/                     how the SDK is built
docs/agents/                     instructions for coding agents
docs/reports/                    results of spikes and experiments
packages/
  dbdcx-cli/                     `dbdcx pack | validate | inspect | run`
  dbdcx-test-core/               test host core in Rust: results of calls, HTTP table, coroutine scheduler
  dbdcx-test-native/             test host on wasmtime: instances on blocking threads, preemption tests
  dbdcx-test-web/                test host in browsers: TypeScript, the host module (host/), Mocha tests in a Vite site
  dbdcx-test-extensions/         the extensions under test, one file for both test hosts
  dbdcx-trampoline/               the trampoline of extensions, and the packer that makes their files
  dbdcx-wasi-threads/            wasm assembly for the thread attach on wasi-libc (guest side)
  dbdcx-rust/                    crate `dbdcx`
  dbdcx-rust-macros/             proc macros of `dbdcx`
  dbdcx-cpp/                     headers, library, wasi-sdk toolchain file, `dbdcx_add_extension()`
  dbdcx-go/                      after the Go spike
examples/<extension>/<language>/ double, echo, integers, sort, enrich, geocode (HTTP)
bazel/                           rules (defs.bzl: the public ones), platforms, crate universes, patches
tests/conformance/               cases: metadata, Arrow inputs, expected outputs, scripts of calls
```

The repository builds with Bazel, like dashql: one build graph across languages and targets, with pinned toolchains
(rules_rust with the wasm targets, wasi-sdk, flatc). `bazel/defs.bzl` holds the public rules. `dbdcx_rust` builds an
extension `<name>.wasm` from Rust sources: for the platform `wasm32-wasip1-threads`, which it checks, linked with the
thread attach of `dbdcx-wasi-threads`, and packed with the trampoline. Host tests depend on the extensions as data.
`dbdcx_browser_test` runs the tests of an extension in browsers. Planned are `dbdcx_cc`, the same as `dbdcx_rust` for
C++, and `dbdcx_test`, which runs one set of tests natively and in browsers. Crates come from isolated crate universes
(`bazel/crates/*.MODULE.bazel`). rustfmt and clippy are tests tagged `lint`. The published packages additionally carry
the native manifests their users need (a `Cargo.toml` for the `dbdcx` crate, CMake files for C++), checked in CI to
build the examples outside Bazel. People who use the SDK need `cargo add dbdcx` and `find_package(dbdcx)` to work, and
crates.io needs plain Cargo.

### Extensions in other repositories

An extension in its own repository depends on the Bazel module `dbdcx`, e.g.
[snowflake](https://github.com/dbdcx/snowflake). It loads `dbdcx_rust`, `dbdcx_browser_test`, `rustfmt_test` and
`clippy_test` from `@dbdcx//bazel:defs.bzl`. Natively it tests with `dbdcx-test-native`, against scripted responses or,
with its `HttpClient`, against emulators and services.

In browsers it tests with `dbdcx_browser_test`, which needs neither npm nor a bundler in that repository: the SDK builds
the page (`extension_tests` of `dbdcx-test-web`) and the Playwright driver. The driver serves the extension and the tests,
JavaScript modules, next to the page and starts the server that the tests talk to, e.g. an emulator. That server needs
CORS, because the page has another origin.

- **From the root module only.** Bazel ignores the overrides of a dependency, and rules_rust its toolchains. The
  extension repeats the Rust toolchain with `wasm32-wasip1-threads`, and `wasm32-unknown-unknown`, for the trampoline
  and browser tests, the patch of rules_rust and `--experimental_isolated_extension_usages`.
- **Crates.** The crate universe of the SDK needs its `cargo-bazel-lock.json`, because rules_rust does not resolve the
  crates of a dependency. Extensions declare a universe for their own crates, but use the Arrow crates that `dbdcx`
  re-exports: a `RecordBatch` of another copy of Arrow is another type.

## Extensions And Test Hosts

An extension is one file: its core module, with the manifest and the trampoline in custom sections. Hosts run instances
of the module on a shared heap. They call its functions directly, as browsers do, or through the trampoline, a component
that gives native hosts typed functions. [Packaging](packaging.md) explains the file, how it is built and how hosts load
it.

The production host is the SQL engine (C++); the hosts in this repository exist to test the SDKs and to show the host
side of the contracts. `dbdcx-test-core` is the part that does not depend on an engine: it reads the results of calls
from the heap (`canonical`), with the types and functions that `spec/bindgen` generates from the WIT for hosts
(`interfaces`), keeps the HTTP table and schedules morsels as one coroutine, on any `Engine` and HTTP `Transport`.
Between the morsels, `Host::complete` runs a function that may wait, e.g. `describe`, a `prepare` or `begin-work`, to
its end, through HTTP waits and yields. Calls of the engine are asynchronous: the coroutine keeps every idle instance
busy, so calls on different instances run in parallel. It runs natively on wasmtime, each instance called on a blocking
thread, and, compiled to wasm32, in browsers, each instance in a Web Worker. Both test hosts run the same files
(`dbdcx-test-extensions`).

The wasmtime test host runs Wasmtime synchronously: a call is short and runs on one of its threads, a function that
waits returns from it, and what it keeps is in the shared heap. Native I/O (HTTP) runs on an async runtime; the host
resumes the calls whose requests are ready. Preemption follows the three levels of the runtime contract (yield flag,
parking with epoch interruption, deadline).

## The Guest Side Of The SDKs

Each SDK implements the guest side of the contracts:

- **Target.** `wasm32-wasip1-threads`, linked with `--import-memory --shared-memory --max-memory=…` and the exports of
  the runtime contract. The SDK build tooling sets the flags; the result is checked by `dbdcx validate`, not trusted
  from the target triple.
- **Threads** (why, in [concurrency](concurrency.md)). `dbdcx_thread_create` uses `pthread_create`, whose
  `thread-spawn` the host intercepts. `attach` sets `__stack_pointer` and the TLS base from the pthread start arguments
  without running the thread function. Setting a Wasm global needs assembly and depends on wasi-libc internals, so it
  lives in `dbdcx-wasi-threads` and is shared by C++ and Rust. Verified for Rust's wasi-libc in
  [the threads spike](../reports/spike_threads.md).
- **Interfaces.** `wit-bindgen` generates the exports and imports from `spec/*/*.wit`. It returns records through a
  static area, which the instances on one heap would share. In Rust, `spec/bindgen` (side `guest`) runs the generator and makes the area thread-local; C and C++ need the same. The test `instances_return_records_at_the_same_time` fails without it. A
  patch of the crate would not work: rules_rust looks for patches in the root module, so not for extensions in other
  repositories. `functions/interfaces.rs` implements the interfaces for every extension, with one type per resource. The
  host keeps the table of handles (runtime contract, Resources); in the test hosts, `ResourceTable`.
- **Shared state in the heap.** The allocator (wasi-libc's, thread-safe), the resources and the input buffers of the
  locals live in the shared heap. Wasm globals and TLS hold only per-instance data.
- **Calls that wait.** What a function does is a stackless task: a Rust future, a C++ coroutine. A call polls it once
  with a no-op waker; the leaf futures record why they are pending: `emit` its output, an HTTP wait its request, a yield
  nothing. The call returns the reason, and the task stays in its resource until `-resume` polls it again or the host
  drops the resource. Tasks hold no stack or TLS references and no locks across awaits (in Rust they are `Send`), so
  they can resume on any instance. This is inside the SDK: other languages can use a state machine.
- **Yielding.** The context exposes `should_yield()`, an atomic load of the instance's yield flag, and
  `yield_now()`; the SDK's loops and iteration helpers check the flag.
- **Documents.** Metadata, descriptions and the manifest are FlatBuffers of `spec/*/*.fbs`, generated with a pinned
  `flatc` per language: they grow with new versions, and tables can gain fields. The records of the WIT cannot, so a new
  version of an interface adds functions, or is another interface. The FlatBuffers runtime is needed for Arrow IPC
  anyway.
- **Errors.** Expected failures are `failed` with a message. Panics in Rust abort (trap); C++ builds without exceptions.
- **Reports.** The context collects progress, metrics and status during a morsel and returns them at its end. The SDK
  adds metrics of its own (live heap bytes, HTTP requests and bytes).

## Authoring APIs

Rust functions are registered with `dbdcx::export!`:

| Form | Trait | For |
| --- | --- | --- |
| `scalar "name" => T` | `ScalarFunction` | Scalar functions: `evaluate` turns a batch of arguments into a column |
| `table "name" => T` | `Function`, with `WorkStep` and `InputStep` | Table functions: any inputs and steps |

In both, the type is the executor state: `describe_call` plans a call, `prepare_executor` creates the state. A scalar
function and a table function without inputs (`Result<T>` stands for `Result<T, dbdcx::Error>`):

```rust
struct Double;

impl ScalarFunction for Double {
    type LocalState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description> {
        Description::scalar(DataType::Int64)
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self> { Ok(Self) }

    async fn evaluate(&self, _: &mut (), batch: &RecordBatch, _: &mut Reporter) -> Result<ArrayRef> {
        let values = batch.column(0).as_primitive::<Int64Type>();
        Ok(Arc::new(values.iter().map(|v| v.map(|v| 2 * v)).collect::<Int64Array>()))
    }
}

struct Integers { next: AtomicI64, stop: i64 }

impl Function for Integers {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description> { /* one BigInt column */ }
    async fn prepare_executor(meta: &Metadata, _: &HostContext) -> Result<Self> { /* read `count` */ }
    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>> { Ok(Some(self.boxed())) }
}

impl WorkStep for Integers {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("integers").unit(Unit::Rows).estimate(self.stop as u64)
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel> {
        let first = self.next.fetch_add(1024, Ordering::Relaxed);
        if first >= self.stop { return Ok(Morsel::Done) }
        let last = (first + 1024).min(self.stop);
        cx.emit_batch(&batch_of(first..last)?).await?;
        cx.progress((last - first) as u64);
        Ok(Morsel::More)
    }
}

dbdcx::export! { scalar "double" => Double, table "integers" => Integers }
```

There is no simpler form for table functions with one step, because a function would have to be rewritten once it needs
more. `Integers` is its own first step, and what it needs later is added to it:

| Need | Addition |
| --- | --- |
| State of a local, e.g. a scratch buffer or an open reader | `LocalState` and `prepare_local_state` |
| How the host runs the step | `prepare` |
| At most n morsels at once | `prepare_local_state` keeps whether `setup.index < n`; `work` of the other locals returns `Morsel::Done` |
| Flush a local, or merge it into the step | `finish_local_state` |
| Another step | `finish` returns it |
| A table input | `input_step` and an `InputStep` |
| Another first step | `begin_work` returns it instead of the function |

Helpers for common cases should therefore create a step, which can be replaced on its own, and not be another form of
functions. Scalar functions have a trait of their own because the contract fixes their shape: one pipelined input and no
work.

The contract in Rust:

| Contract | Rust |
| --- | --- |
| `planner.describe` | `describe_call` of the `Function` or `ScalarFunction` |
| `executor.prepare`, `executor.begin-work` | `prepare_executor`; `Function::begin_work` |
| `input-step.prepare` | `Function::input_step` creates the `InputStep`, then its `prepare` |
| `work-step.prepare` | `prepare` of the `WorkStep` that `begin_work` or a `finish` returned |
| `step.prepare`, `step.finish` | Nothing: a `ScalarFunction` has no state of its own for its step |
| `prepare` and `finish` of a local | `prepare_local_state`, `finish_local_state` of the step or the `ScalarFunction` |
| `consume`, `work`, `evaluate` | `InputStep::consume`, `WorkStep::work`, `ScalarFunction::evaluate` |
| `input-step.finish`, `work-step.finish` | `finish` of the step |
| Dropping a resource | Dropping the local, the step, the function, with what a call that waits owns |

A step is the state that its locals share, and owns what it needs. `begin_work` takes the function by value and `finish`
the step, so each moves its state into the next step without locks. Input steps run while the function still exists.
They share with it what they leave for `begin_work` or another input, e.g. an `Arc<OnceLock<_>>`. A returned step
belongs to the host, which prepares it or drops it. A canceled `prepare`, `begin_work` or `finish` has consumed its
state: the host only drops.

A `LocalState` can be `()`, and `prepare_local_state` is then left out. With another type, leaving it out does not
compile. The host decides how many locals there are and which batches they get, so the results of a scalar function must
not depend on its local state. A thread-local is no replacement: a batch that waits can continue on another instance.

Steps emit unless their options are `silent()`. Batches are Arrow record batches: `read_batch` decodes the input of
`consume`, `Context::emit_batch` encodes an output. `evaluate` gets a `Reporter`, so it can wait on HTTP and report, but
not emit; the SDK returns the column and checks that it has one value per row.

`describe_call`, the prepare hooks, `begin_work` and `finish` are asynchronous too. They get a `HostContext` (HTTP,
external sources and yielding) instead of the `Context` of a morsel, which can also emit and report, so emitting outside
a morsel does not compile. `describe_call` plans one call: it may infer the schema over HTTP and return plan data, which
`prepare_executor` reads with `Metadata::plan_data`.

External sources are arguments that the host reads. `Metadata::external_sources` returns those of an argument, and the
`HostContext` opens them:

```rust
let sources = metadata.external_sources(0)?;             // path, size and random_access of each
let reader = cx.open_external_source(&sources[0]).await?;
let footer = reader.read(reader.size().await? - 8, 8).await?;
let ahead = reader.start_read(0, MAX_READ);              // the host reads while the function goes on
let first = ahead.finish().await?;
let mut stream = cx.stream_external_source(&sources[0]).await?; // also without random access
while let Some(piece) = stream.next().await? { /* … */ }
```

The executor keeps the sources, a step an `ExternalSourceReader` that its locals share, e.g. with a row group per morsel.

C++ follows the same shapes with `dbdcx::functions::Task<Result<T>>` coroutines and
`DBDCX_TABLE("integers", Integers)`.

## Testing

- **Unit tests** of each SDK run natively where they need no Wasm (metadata, types and values, Arrow codecs,
  reports).
- **Cases are readable.** Conformance cases write metadata as JSON or YAML; the runner converts them with the schema.
- **Conformance.** `dbdcx-test-native` instantiates the packed extension like a host: an owner and attached
  instances, morsels scheduled over instances, resumption on other instances, cancellation wherever a call waits, mock
  HTTP. Cases in `tests/conformance/` are language neutral; each language builds the reference extensions in
  `examples/` and the runner checks them all.
- **No timing.** Tests wait for conditions, not durations (see `AGENTS.md`): the test extensions in
  `dbdcx-test-extensions` spin until their yield flag is set or until their partners arrive, the mock HTTP of both test
  hosts holds responses until enough requests are in flight.
- **Validation.** `dbdcx validate` and `wasm-tools validate` on every packed example.
- **Native test host.** `dbdcx-test-native` runs the extension on wasmtime: the thread handshake, the scheduler of
  `dbdcx-test-core` with instances in parallel and HTTP on tokio, the yield flag, preemption with epoch interruption,
  deadlines, a parked lock holder, scalar functions, table inputs, HTTP waits around the morsels, and cancellation.
- **Browser test host.** `dbdcx-test-web` is a TypeScript package around the host module (`dbdcx-test-core` compiled
  to wasm32 with wasm-bindgen). The page talks to a host worker that runs the host module; the host worker starts one
  instance worker per instance of the extension on a shared `WebAssembly.Memory`, with the real thread handshake.
  Calls are messages to the instance workers and run in parallel; the extension's HTTP imports reach the host
  worker as synchronous calls (a message and `Atomics.wait`); HTTP goes through `fetch`, in the tests of the host to
  static pages. The tests (`test/`, Mocha with its HTML reporter) are a static Vite site with relative paths that
  Playwright opens in Chromium, Firefox and WebKit; `tsc` type checks the package. The same site can be published on
  GitHub Pages; Pages cannot send the cross-origin isolation headers that shared memory needs, so a published site needs
  a service worker that adds them.

## CI

GitHub Actions, structured like dashql: trigger workflows (`on_pull_request.yml`, `on_push_main.yml`,
`on_push_tag.yml`) call reusable ones (`build.yml`, `publish.yml`). `build.yml` runs `bazel test //...` on Ubuntu 26.04 with
the system libraries of WebKit: lint, the SDKs, the native test host and the browser tests in all three browsers. Toolchain
versions are pinned in `MODULE.bazel`, so CI only needs Bazel. Tags
publish the crates, the CLI binaries and the C++ package.

## Roadmap

1. Spikes, written up in `docs/reports/`: a raw Rust module with the exact imports and exports and the thread
   attach on wasi-libc (done); TinyGo feasibility.
2. The interfaces on the guest side of the Rust SDK (resources, calls that wait, yield flag) and the async host
   tests (native I/O on tokio, resumption on other instances, yield flag, preemption, deadlines, a parked lock holder,
   cancellation): done, see `packages/dbdcx-test-native/tests/`; browser tests of the same host core in Chromium,
   Firefox and WebKit, one Web Worker per instance: done, see `packages/dbdcx-test-web/`. Table inputs in both: done.
   Scalar functions (`double`) with Arrow batches: done. Next: `dbdcx-cli` (pack, validate).
3. Rust authoring API, Arrow and metadata, multiple instances and migration, all step shapes, reports.
4. C++ SDK on `dbdcx-wasi-threads`.
5. HTTP in both SDKs.
6. Go decision, publishing.

## Open Questions

- Breaking inputs in parallel in the test hosts: they consume one input after the other, which the contract allows.
- Preparing locals in parallel in the test hosts: they prepare one after the other, so HTTP waits add up.
- Wait-any for HTTP fan-out, and consuming several inputs at once with backpressure.
- Component Model native async for the trampoline, if a host needs it.
- Spilling materialized state beyond the guest heap.
- Go: the TinyGo GC scans only its own instance, which breaks a heap shared by several instances.
