# dbdcx SDK Architecture

dbdcx is an SDK for WebAssembly extensions of a SQL engine. The contracts are normative:
[runtime](../contract/runtime/v0.1.0.md) (packaging, module, memory, threads, calls that wait, HTTP, external sources)
and [functions](../contract/functions/v0.1.0.md) (scalar and table functions as generators of tasks). This
document is the map of the SDK that implements them for Rust, C++ and later Go.

## Layers

| Layer | Shared by | Package |
| --- | --- | --- |
| Packing (manifest) and validation of extensions | every language | `dbdcx-cli` |
| Test hosts: the host side of the contracts, for tests and as an example (not a production host) | every language | `dbdcx-test-core`, `dbdcx-test-native`, `dbdcx-test-web` |
| Thread attach on wasi-libc: stack pointer and TLS of a reserved thread | C++, Rust | `dbdcx-wasi-threads` |
| Guest side of the runtime contract: allocator, calls that wait, HTTP client | one language | inside each SDK (`dbdcx::runtime` in Rust) |
| The interfaces of the capabilities for the author's functions | one language | inside each SDK (`dbdcx::functions` in Rust) |
| Authoring API: functions as coroutines, tasks and workers, Arrow views and builders, metadata | one language | inside each SDK |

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
  dbdcx-cpp/                     the library `dbdcx` in C++23, on nanoarrow; later CMake files for it
  dbdcx-go/                      after the Go spike
examples/<extension>/<language>/ double, echo, integers, sort, enrich, geocode (HTTP)
bazel/                           rules (defs.bzl: the public ones), platforms, crate universes, patches
tests/conformance/               cases: metadata, Arrow inputs, expected outputs, scripts of calls
```

The repository builds with Bazel, like dashql: one build graph across languages and targets, with pinned toolchains
(rules_rust with the wasm targets, wasi-sdk, flatc). `bazel/defs.bzl` holds the public rules. `dbdcx_rust` builds an
extension `<name>.wasm` from Rust sources: for the platform `wasm32-wasip1-threads`, which it checks, linked with the
thread attach of `dbdcx-wasi-threads`, and packed with the trampoline. Host tests depend on the extensions as data.
`dbdcx_cc` is the same for C++ sources. Its toolchain is wasi-sdk (`bazel/wasi_toolchain.bzl`), for a platform of its
own, `wasm32_wasip1_threads_cc`, because rules_rust would link with it otherwise. `dbdcx_browser_test` runs the tests of
an extension in browsers. Planned is `dbdcx_test`, which runs one set of tests natively and in browsers. Crates come
from isolated crate universes (`bazel/crates/*.MODULE.bazel`). rustfmt, clippy and clang-format are tests tagged `lint`.
The published packages additionally carry the native manifests their users need (a `Cargo.toml` for the `dbdcx` crate,
CMake files for C++), checked in CI to build the examples outside Bazel. People who use the SDK need `cargo add dbdcx`
and `find_package(dbdcx)` to work, and crates.io needs plain Cargo.

### Extensions in other repositories

An extension in its own repository depends on the Bazel module `dbdcx`, e.g.
[snowflake](https://github.com/dbdcx/snowflake). It loads `dbdcx_rust`, `dbdcx_browser_test`, `rustfmt_test` and
`clippy_test` from `@dbdcx//bazel:defs.bzl`, or `dbdcx_cc` and `clang_format_test`. Natively it tests with
`dbdcx-test-native`, against scripted responses or, with its `HttpClient`, against emulators and services.

In browsers it tests with `dbdcx_browser_test`, which needs neither npm nor a bundler in that repository: the SDK builds
the page (`extension_tests` of `dbdcx-test-web`) and the Playwright driver. The driver serves the extension and the
tests, JavaScript modules, next to the page and starts the server that the tests talk to, e.g. an emulator. That server
needs CORS, because the page has another origin.

- **From the root module only.** Bazel ignores the overrides of a dependency, and rules_rust its toolchains. The
  extension repeats the Rust toolchain with `wasm32-wasip1-threads`, and `wasm32-unknown-unknown`, for the trampoline
  and browser tests, the patch of rules_rust and `--experimental_isolated_extension_usages`. An extension in C++ needs
  the Rust toolchain only with `wasm32-unknown-unknown`, and no patch. The toolchain of C++ comes with the SDK.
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
(`interfaces`), keeps what the extension asked for (`ExecutionTable`, `HttpTable`) and runs a call as one coroutine, on
any `Engine` and HTTP `Transport`: the executor on the first instance, workers on all of them.
Calls of the engine are asynchronous: the scheduler keeps every idle instance busy, so calls on different instances run
in parallel. It runs natively on wasmtime, each instance called on a blocking
thread, and, compiled to wasm32, in browsers, each instance in a Web Worker. Both test hosts run the same files
(`dbdcx-test-extensions`).

The wasmtime test host runs Wasmtime synchronously: a call is short and runs on one of its threads, a function that
waits returns from it, and what it keeps is in the shared heap. Native I/O (HTTP) runs on an async runtime; the host
resumes the calls whose requests are ready. Preemption follows the three levels of the runtime contract (`should-yield`,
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
  static area, which the instances on one heap would share. In Rust, `spec/bindgen` (side `guest`) runs the generator
  and makes the area thread-local. The C++ SDK uses the bindings in C (side `guest-c`), which get the same change. The
  test `instances_return_records_at_the_same_time` fails without it. A patch of the crate would not work: rules_rust
  looks for patches in the root module, so not for extensions in other repositories. `functions/interfaces.rs`
  implements the interfaces for every extension, with one type per resource. The host keeps the table of handles
  (runtime contract, Resources); in the test hosts, `ResourceTable`.
- **State in the heap.** The allocator (wasi-libc's, thread-safe) and the resources live in the heap, which the
  instances share until each has its own. Wasm globals and TLS hold only per-instance data.
- **Calls that wait.** What a function does is a stackless coroutine: a Rust future, a C++ coroutine. A call polls it
  once with a no-op waker; the leaf futures record why they are pending: an HTTP wait its request, a morsel the task.
  The call returns the reasons, and the future stays in its resource until `-resume` polls it again or the host drops
  the resource. It stays on its instance, so it can keep anything across an await, but no lock. This is inside the SDK:
  other languages can use a state machine.
- **Tasks.** `run` of the executor polls the future of `Function::run` like any other call. `Scheduler::schedule_task`
  leaves the task where the executor finds it and suspends the future, so the call returns the task instead of reasons
  to wait. `run-resume` takes the results and polls the future again. With stable generators in Rust, this could be a
  `yield`. The body of a task is the address of a function that captures nothing, as every instance has the same
  functions. State, morsels, results and plan data are bytes, for the SDK as well as for the host: the format is up to
  the extension.
- **Yielding.** The `HostContext` has `should_yield()`, which asks the host, and `yield_now()`. Extensions check it in
  their long loops; the SDK has none.
- **Documents.** Metadata, descriptions and the manifest are FlatBuffers of `spec/*/*.fbs`, generated with a pinned
  `flatc` per language: they grow with new versions, and tables can gain fields. The records of the WIT cannot, so a new
  version of an interface adds functions, or is another interface. The FlatBuffers runtime is needed for Arrow IPC
  anyway.
- **Errors.** Expected failures are `failed` with a message. Panics in Rust abort (trap); C++ builds without exceptions.
- **Reports.** The `Reporter` collects progress, metrics and status. They are sent with the next morsel or task,
  and at the end of a worker.

## Authoring APIs

Rust functions are registered with `dbdcx::export!`:

| Form | Trait | For |
| --- | --- | --- |
| `scalar "name" => T` | `ScalarFunction` | Scalar functions: `evaluate` turns a batch of arguments into a column |
| `table "name" => T` | `Function` | Table functions: `run` schedules one task after the other |

A scalar function and a table function without inputs (`Result<T>` stands for `Result<T, dbdcx::Error>`):

```rust
struct Double;

impl ScalarFunction for Double {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description> {
        Description::scalar(DataType::Int64)
    }

    async fn prepare_evaluator(_: &Metadata, _: &Buffer, _: &HostContext) -> Result<Self> { Ok(Self) }

    async fn evaluate(&mut self, batch: &RecordBatch, _: &mut Reporter) -> Result<ArrayRef> {
        let values = batch.column(0).as_primitive::<Int64Type>();
        Ok(Arc::new(values.iter().map(|v| v.map(|v| 2 * v)).collect::<Int64Array>()))
    }
}

struct Integers;

impl Function for Integers {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description> { /* one BigInt column */ }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<()> {
        let batches = /* read `batches` */;
        let numbers = (0..batches).map(i64::to_le_bytes);
        let mut task = Task::new(emit_integers).consumes_morsel_list(numbers).produces_output();
        scheduler.schedule_task(&mut task).await
    }
}

async fn emit_integers(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>> {
    while let Some(number) = worker.next_morsel().await? {
        let number = i64::from_le_bytes(number.as_slice().try_into().map_err(|_| "a morsel is no number")?);
        worker.emit_rows(&batch_of(number * 1024..(number + 1) * 1024)?).await?;
        worker.progress(1024);
    }
    Ok(Vec::new())
}

dbdcx::export! { scalar "double" => Double, table "integers" => Integers }
```

`run` is the generator of the tasks. What it needs is in the `Scheduler` and the `Task`:

| Need | |
| --- | --- |
| Work for any number of workers | `Task::new(function)` with `.consumes_morsels(generator, state)`, `.consumes_morsel_list(…)` or `.consumes_input(number)`; without either, it has one worker |
| Morsels that are produced while workers consume them, e.g. downloads | `.consumes_morsels(generator, state)`: a `MorselGenerator` with `yield_morsel`, which keeps what it started between morsels |
| Output | `.produces_output()`; workers of other tasks cannot emit |
| What every worker reads | `.constant_state(bytes)`, its first argument |
| The settings or external sources in a worker | `.constant_state(metadata.bytes())`, and `Metadata::parse` in the worker |
| At most n workers | `.max_workers(n)` |
| What the workers returned | `task.results()`, after `scheduler.schedule_task(&mut task).await?` |
| Work that was found while working | The results of the workers, as morsels of the next task |

A worker has `next_morsel` or `next_input`, which decodes a batch of an input, and `emit_stream` and `emit_rows`. The
host consumes morsels into the worker, and takes what it emits when the call returns, so emitting returns at once. `run`
has none of them, so reading or emitting there does not compile. Here the workers of one task read footers, and those
of the next one the row groups:

```rust
async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<()> {
    let mut footers = Task::new(read_footers).constant_state(metadata.bytes()).consumes_morsel_list(files(metadata)?);
    scheduler.schedule_task(&mut footers).await?;

    let row_groups = plan(footers.results())?;               // alone, e.g. skips some by their statistics
    let mut read = Task::new(read_row_groups)
        .constant_state(metadata.bytes())
        .consumes_morsel_list(row_groups)
        .produces_output();
    scheduler.schedule_task(&mut read).await
}
```

Scalar functions have a trait of their own because their shape is fixed: every batch becomes one column. The SDK runs
them like a table function with one task, whose workers are the evaluators. `Self` is an evaluator: `prepare_evaluator`
creates it, and it evaluates one batch at a time, so it can keep a parser or a scratch buffer. The host decides how many
evaluators there are and which batches they get, so results must not depend on them. What is expensive and the same for
all, e.g. a model that is downloaded, is prepared once by `prepare_call`. The evaluators get its bytes.

What a worker runs is a function or a closure that captures nothing, which the compiler checks. What it needs is in the
state of the task.

The SDK has no serialization, only bytes in and out, so it does not choose a format for extensions or bring crates for
it. A few numbers need none, e.g. `to_le_bytes`. JSON or another format of serde fits structures. Large state is best
flat, e.g. a sorted array or Arrow IPC: it arrives as an aligned `Buffer`, which can be read in place, while everything
else is deserialized by every worker.

Batches are Arrow record batches: `next_input` decodes them without a copy, `emit_rows` encodes an
output. `evaluate` gets a `Reporter`, so it can wait on HTTP and report, but not emit; the SDK emits the column and checks
that it has one value per row. `describe_call` gets a `HostContext` (HTTP, external sources and yielding), so reading,
emitting or scheduling while planning does not compile. It may infer the schema over HTTP and leave what it found as
`plan_data` in the description, which `run` reads with `Metadata::plan_data`.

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

Workers get the metadata as the state of their task, and the number of a source in a morsel, e.g. with that of a row
group. Each opens the source for itself.

### C++

C++ has the same shapes and names. What differs:

| | Rust | C++ |
| --- | --- | --- |
| Registration | `dbdcx::export!` | `DBDCX_TABLE("integers", Integers)`, `DBDCX_SCALAR("double", Double)` |
| A coroutine | `async fn` | `Future<T>` |
| Errors | `?` | `co_await`, of a `Future<T>` or a `Result<T>`, which is a `std::expected` |
| A task of `run` | `scheduler.schedule_task(&mut task).await?` | `co_yield task`, in a `TaskGenerator` |
| Bytes | `Vec<u8>`, `Buffer` | `Buffer`, which takes over vectors and strings |
| Batches and columns | `RecordBatch`, `ArrayRef` | `Array` with the types of nanoarrow, and `ArrayBuilder` |
| Waiting for several things | The combinators of `futures` | `FutureSet` |

- **Errors without exceptions.** When a coroutine fails, the SDK never resumes those that await it, and destroys them
  from the outermost one. So everything that they own is released, like at a `return`.
- **Only `run` yields tasks.** `co_yield` exists only in a `TaskGenerator`, which needs a `Scheduler` among its
  arguments. A worker that yields a task does not compile.
- **Tail calls.** Coroutines continue each other with tail calls (`-mtail-call`). Without them, every `co_await` that
  does not wait would leave a frame on the stack of the instance, and a long loop would exhaust it.
- **Arguments by reference.** A coroutine keeps references to its arguments, and C++ does not check that they live long
  enough. Await a coroutine in the statement that calls it, or put it into a `FutureSet` that does not outlive them.

## Testing

- **Unit tests** of each SDK run natively where they need no Wasm (metadata, types and values, Arrow codecs,
  reports).
- **Cases are readable.** Conformance cases write metadata as JSON or YAML; the runner converts them with the schema.
- **Conformance.** `dbdcx-test-native` instantiates the packed extension like a host: an owner and attached instances,
  workers on several instances, cancellation wherever a call waits, mock HTTP. Cases in `tests/conformance/` are
  language neutral; each language builds the reference extensions in `examples/` and the runner checks them all.
- **No timing.** Tests wait for conditions, not durations (see `AGENTS.md`): the test extensions in
  `dbdcx-test-extensions` spin until the host wants its thread back, which it does when enough of them run at once, and
  the mock HTTP of both test hosts holds responses until enough requests are in flight.
- **Validation.** `dbdcx validate` and `wasm-tools validate` on every packed example.
- **Native test host.** `dbdcx-test-native` runs the extension on wasmtime: the thread handshake, the scheduler of
  `dbdcx-test-core` with instances in parallel and HTTP on tokio, `should-yield`, preemption with epoch interruption,
  deadlines, scalar functions, table inputs, waits of executors and workers, and cancellation. Most tests run the same
  call on one and on several instances.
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

GitHub Actions, structured like dashql: trigger workflows (`on_pull_request.yml`, `on_push_main.yml`, `on_push_tag.yml`)
call reusable ones (`build.yml`, `publish.yml`). `build.yml` runs `bazel test //...` on Ubuntu 26.04 with the system
libraries of WebKit: lint, the SDKs, the native test host and the browser tests in all three browsers. Toolchain
versions are pinned in `MODULE.bazel`, so CI only needs Bazel. Tags publish the crates, the CLI binaries and the C++
package.

## Roadmap

1. Spikes, written up in `docs/reports/`: a raw Rust module with the exact imports and exports and the thread
   attach on wasi-libc (done); TinyGo feasibility.
2. The interfaces on the guest side of the Rust SDK (resources, calls that wait, tasks and workers, `should-yield`) and
   the async host tests (native I/O on tokio, workers on any number of instances, `should-yield`, preemption, deadlines,
   cancellation): done, see `packages/dbdcx-test-native/tests/`; browser tests of the same host core in Chromium,
   Firefox and WebKit, one Web Worker per instance: done, see `packages/dbdcx-test-web/`. Table inputs in both: done.
   Scalar functions (`double`) with Arrow batches: done. Next: `dbdcx-cli` (pack, validate).
3. A memory of its own for every instance, and `wasm32-wasip1` without threads. Until then, instances share a memory
   (see [concurrency](concurrency.md)).
4. C++ SDK: done, with the same test extensions as the Rust SDK. Next: CMake files.
5. HTTP in both SDKs: done.
6. Go decision, publishing.

## Open Questions

- State that does not change, in a loop of tasks: every task sends it again to every instance.
- Consuming several pipelined inputs at once, driven by the data.
- Component Model native async for the trampoline, if a host needs it.
- Spilling materialized state beyond the guest heap.
- Go: the TinyGo GC scans only its own instance, which breaks a heap shared by several instances. It works once every
  instance has a memory of its own.
