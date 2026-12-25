# dbdcx SDK Architecture

dbdcx is an SDK for WebAssembly extensions of a SQL engine. The contracts are normative:
[runtime](../contract/runtime/v0.2.0.md) (the component and its instances, calls that wait, work, HTTP, external
sources) and [functions](../contract/functions/v0.2.0.md) (scalar and table functions that submit work). This
document is the map of the SDK that implements them for Rust, C++ and later Go.

## Layers

| Layer | Shared by | Package |
| --- | --- | --- |
| Packing: a component of the module that the language built | every language | `wasm-tools` (`bazel/wasm.bzl`) |
| Contract versions: reference components, checks of extensions | every language | `dbdcx-loader-contract` |
| The manifest: checked against the functions that the extension registers, written into the file | every language | `dbdcx-manifest` |
| Test hosts: the host side of the contracts, for tests and as an example (not a production host) | every language | `dbdcx-test-core`, `dbdcx-test-native`, `dbdcx-test-web` |
| Guest side of the runtime contract: calls that wait, HTTP client, external sources | one language | inside each SDK (`dbdcx::runtime` in Rust) |
| The interfaces of the capabilities for the author's functions | one language | inside each SDK (`dbdcx::functions` in Rust) |
| Authoring API: functions as coroutines, work and workers, Arrow views and builders, metadata | one language | inside each SDK |

Most of the contract is language independent, so most of the tooling is written once. The test hosts are the
executable form of the contracts: every SDK builds the same reference extensions and runs the same cases against them.
The production host is the SQL engine itself (C++), which implements the host side of the contracts on its own.

## Repository

```
spec/current/<area>/*.wit        interfaces: the functions of the extension and of the host
spec/current/<area>/*.fbs        documents: manifest, metadata, descriptions (structure; types and values are Arrow)
spec/released/<version>/         the released versions of current/, frozen (docs/design/versioning.md)
spec/bindgen/                    the bindings in C of the WIT for the C++ SDK, which wit-bindgen generates
docs/contract/<capability>/      normative contracts, versioned
docs/design/                     how the SDK is built
docs/agents/                     instructions for coding agents
docs/reports/                    results of spikes and experiments
packages/
  dbdcx-manifest/                 the manifest of an extension: checks dbdcx.yaml, writes it into the file, reads it back
  dbdcx-loader-contract/         the versions of the contract: reference components, checks of extensions
  dbdcx-loader/                  @dbdcx/loader: runs extensions in JavaScript, with glue for every contract version
  dbdcx-test-core/               test host core in Rust: tables of what the extension asked for, coroutine cx
  dbdcx-test-native/             test host on wasmtime's component API: instances on blocking threads, preemption tests
  dbdcx-test-web/                test host in browsers: TypeScript, @dbdcx/loader, the host module (host/), Mocha tests
  dbdcx-test-extensions/         the extensions under test, one file for both test hosts
  dbdcx-rust/                    crate `dbdcx`
  dbdcx-cpp/                     the library `dbdcx` in C++23, on nanoarrow; later CMake files for it
bazel/                           rules (defs.bzl: the public ones), platforms, crate universes
```

Planned: `dbdcx-cli` (`dbdcx pack | validate | inspect | run`), `dbdcx-go` after the Go spike, reference extensions in
`examples/<extension>/<language>/` and language neutral cases in `tests/conformance/`.

The repository builds with Bazel, like dashql: one build graph across languages and targets, with pinned toolchains
(rules_rust with the wasm targets, wasi-sdk, flatc). `bazel/defs.bzl` holds the public rules. `dbdcx_rust` builds an
extension `<name>.wasm` from Rust sources: a module for the platform `wasm32-wasip1`, with an explicit memory maximum,
which `wasm-tools` makes a component. Host tests depend on the extensions as data. `dbdcx_cc` is the same for C++
sources. Its toolchain is wasi-sdk (`bazel/wasi_toolchain.bzl`), for a platform of its own, `wasm32_wasip1_cc`, because
rules_rust would link with it otherwise. `dbdcx_browser_test` runs the tests of
an extension in browsers. Planned is `dbdcx_test`, which runs one set of tests natively and in browsers. Crates come
from isolated crate universes (`bazel/crates/*.MODULE.bazel`). rustfmt, clippy and clang-format are tests tagged `lint`.
The published packages additionally carry the native manifests their users need (a `Cargo.toml` for the `dbdcx` crate,
CMake files for C++), checked in CI to build the examples outside Bazel. People who use the SDK need `cargo add dbdcx`
and `find_package(dbdcx)` to work, and crates.io needs plain Cargo.

### Extensions in other repositories

An extension in its own repository depends on the Bazel module `dbdcx`, e.g.
[snowflake](https://github.com/dbdcx/snowflake). It loads `dbdcx_rust`, `dbdcx_browser_test`, `rustfmt_test` and
`clippy_test` from `@dbdcx//bazel:defs.bzl`, or `dbdcx_cc` and `clang_format_test`.
[`dbdcx_driver_case`](../../packages/dbdcx-driver/README.md#run-a-case-with-bazel) defines targets to run, debug
and test a call with Wasmtime. Append `.hyper` to run the call as SQL on native Hyper. The `.hyper_wasm_chrome`,
`.hyper_wasm_firefox` and `.hyper_wasm_webkit` variants run Hyper Wasm in the same Playwright browsers as
`dbdcx_browser_test`. The two Hyper backends share SQL generation and Arrow IPC decoding.
Tests can grant HTTP access to a local emulator on all three backends. Scripted responses require Wasmtime.

In browsers it tests with `dbdcx_browser_test`, which needs neither npm nor a bundler in that repository: the SDK builds
the page (`extension_tests` of `dbdcx-test-web`) and the Playwright driver. The driver serves the extension and the
tests, JavaScript modules, next to the page and starts the server that the tests talk to, e.g. an emulator. That server
needs CORS, because the page has another origin.

Both test hosts bind a call to the signature of its function in the manifest, as hosts do: an argument for each
parameter, of its kind, a value in the type of its parameter if SQL converts it to that type, and NULL for optional
parameters that the call leaves out. So extensions read their arguments in the types that they declare, e.g. a boolean
with `boolean_argument`, and the tests give values of those types: `run({name, arguments})` for a table function and
`scalar({name, rows, constants})` for a scalar function in browsers, `Argument` of `dbdcx-driver` natively.

- **From the root module only.** rules_rust ignores the toolchains of a dependency. The extension repeats the Rust
  toolchain with `wasm32-wasip1`, for the extension, and `wasm32-unknown-unknown`, for the host module of the browser
  tests, and `--experimental_isolated_extension_usages`. An extension in C++ needs the Rust toolchain only with
  `wasm32-unknown-unknown`. The toolchain of C++ comes with the SDK.
- **Crates.** The crate universe of the SDK needs its `cargo-bazel-lock.json`, because rules_rust does not resolve the
  crates of a dependency. Extensions declare a universe for their own crates, but use the Arrow crates that `dbdcx`
  re-exports: a `RecordBatch` of another copy of Arrow is another type.

## Extensions And Test Hosts

An extension is one file: a WebAssembly component, with the manifest in a custom section. Hosts run instances of it,
each with a memory of its own. [Packaging](packaging.md) explains the file, how it is built and how hosts load it.

The production host is the SQL engine (C++); the hosts in this repository exist to test the SDKs and to show the host
side of the contracts. `dbdcx-test-core` is the part that does not depend on an engine: its types are those of the WIT
(`types`), it keeps what the extension asked for (`ExecutionTable`, `HttpTable`, `ExternalSourceTable`) and what it
logged, and runs a call as one coroutine, on any `Engine` and HTTP `Transport`: the executor and the
morsel generator on the first instance, workers on all of them. An `Engine` creates the resources of the extension,
calls their functions and drops them, and converts the types of its bindings into those of the host core. Its calls are
asynchronous: the cx keeps every idle instance busy, so calls on different instances run in parallel. It runs
natively on wasmtime, each instance called on a blocking thread, and, compiled to wasm32, in browsers, each instance in
a Web Worker. Both test hosts run the same files (`dbdcx-test-extensions`).

The wasmtime test host runs Wasmtime's component API with the bindings that `wasmtime::component::bindgen!` generates
from the WIT: a call is short and runs on one of its threads, a function that waits returns from it, and what it keeps
is in the memory of its instance. Native I/O (HTTP) runs on an async runtime; the host resumes the calls whose requests
are ready. Preemption follows the three levels of the runtime contract (`should-yield`, parking with epoch
interruption, deadline).

## The Guest Side Of The SDKs

Each SDK implements the guest side of the contracts:

- **Target.** A module for `wasm32-wasip1`, linked with `--max-memory=…`, without threads or a shared memory. The
  build tooling makes it a component of the world `dbdcx:functions/extension` (see [packaging](packaging.md)).
- **Interfaces.** `wit-bindgen` generates the exports and imports from `spec/current/*/*.wit`: in Rust with its macro,
  in C++ as bindings in C, which `spec/bindgen` generates and adapts. `functions/interfaces.rs` implements the interfaces for
  every extension, with one type per resource. The Canonical ABI copies lists and strings between the host and the
  instance, so the SDK works on its own memory only.
- **State in the instance.** Every instance has a memory of its own: its allocator and its resources are there. What it
  shares with others goes through the host as bytes.
- **Calls that wait.** What a function does is a stackless coroutine: a Rust future, a C++ coroutine. A call polls it
  once with a no-op waker; the leaf futures record why they are pending, such as an HTTP request or a morsel.
  The call returns the reasons, and the future stays in its resource until `-resume` polls it again or the host drops
  the resource. It stays on its instance, so it can keep anything across an await, but no lock. This is inside the SDK:
  other languages can use a state machine.
- **Work.** `run` of the executor polls the future of `Function::run` like any other call. `RunContext::yield_work`
  leaves the work where the executor finds it and suspends the future, so the executor returns work to the host.
  `run-resume` takes the worker results and polls the future again, which returns them from `yield_work`. The body of
  the work is the index of a function that captures nothing in the table of functions, which is the same in every
  instance. State, morsels, results and plan data are bytes; the format is up to the extension.
- **Yielding.** The `HostContext` has `should_yield()`, which asks the host, and `yield_now()`. Extensions check it in
  their long loops; the SDK has none.
- **Documents.** Metadata, descriptions and the manifest are FlatBuffers of `spec/current/*/*.fbs`, generated with a
  pinned `flatc` per language: they grow with new versions, and tables can gain fields. The records of the WIT cannot,
  so a new version of an interface adds functions, or is another interface. The FlatBuffers runtime is needed for Arrow
  IPC anyway.
- **Errors.** Expected failures are `failed` with a message. Panics in Rust abort (trap); C++ builds without exceptions.
- **Reports.** The `Reporter` collects progress, metrics and status, and sends them with `report-metrics` before the
  next morsel, output or work submission, and at the end of a worker.

## Authoring APIs

The `0.3.0-draft` component contract describes each submission with the shared `work` record. Its `morsel-source`
chooses between running once, generating morsels, and reading an input. The guest imports `dbdcx:runtime/work` from
the host and exports `dbdcx:runtime/work-execution`. The host `scheduler` interface still answers `should-yield`.
Released versions use their original names.

Rust functions are registered with `dbdcx::export!`:

| Form | Trait | For |
| --- | --- | --- |
| `scalar "name" => T` | `ScalarFunction` | Supply an evaluator for batches in the query pipeline |
| `table "name" => T` | `Function` | `run` can submit successive `TableWork` values |

A scalar function and a table function without inputs (`Result<T>` stands for `Result<T, dbdcx::Error>`):

```rust
struct Double;

impl ScalarFunction for Double {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description> {
        Description::scalar(DataType::Int64)
    }

    async fn run(_: &Metadata, cx: &mut ScalarRunContext<'_>) -> Result<()> {
        cx.yield_work(ScalarWork::map(double_batch)).await?;
        Ok(())
    }
}

async fn double_batch(batch: &RecordBatch, _: &mut Reporter) -> Result<ArrayRef> {
    let values = batch.column(0).as_primitive::<Int64Type>();
    Ok(Arc::new(values.iter().map(|v| v.map(|v| 2 * v)).collect::<Int64Array>()))
}

struct Integers;

impl Function for Integers {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description> { /* one BigInt column */ }

    async fn run(metadata: &Metadata, cx: &mut RunContext) -> Result<()> {
        let batches = /* read `batches` */;
        let numbers = (0..batches).map(i64::to_le_bytes);
        cx.yield_work(TableWork::new(emit_integers).consumes_morsel_list(numbers).produces_output()).await?;
        Ok(())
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

For tables, `RunContext` submits `TableWork` and waits for worker results. The host decides how it runs:

| Need | |
| --- | --- |
| Work for any number of workers | `TableWork::new(function)` with `.consumes_morsels(generator, state)`, `.consumes_morsel_list(…)` or `.consumes_input(number)`; without either, it has one worker |
| Morsels that are produced while workers consume them, e.g. downloads | `.consumes_morsels(generator, state)`: a `MorselGenerator` with `yield_morsel`, which keeps what it started between morsels |
| Output | `.produces_output()` lets workers emit |
| What every worker reads | `.constant_state(bytes)`, its first argument |
| The arguments or external sources in a worker | `.constant_state(metadata.bytes())`, and `Metadata::parse` in the worker |
| At most n workers | `.max_workers(n)` |
| What the workers returned | `cx.yield_work(work).await?`, a result for each worker |
| New work discovered by workers | Pass their results as morsels in the next submission |

A worker has `next_morsel` or `next_input`, which decodes a batch of an input, and `emit_stream` and `emit_rows`. The
worker takes morsels from the host with `produce-morsel`, and the host takes what it emits when the call returns. `run`
has none of them, so reading or emitting there does not compile. Here one submission reads footers and the next reads
the row groups:

```rust
async fn run(metadata: &Metadata, cx: &mut RunContext) -> Result<()> {
    let footers = TableWork::new(read_footers).constant_state(metadata.bytes()).consumes_morsel_list(files(metadata)?);
    let footers = cx.yield_work(footers).await?;

    let row_groups = plan(&footers)?;                         // alone, e.g. skips some by their statistics
    let read = TableWork::new(read_row_groups)
        .constant_state(metadata.bytes())
        .consumes_morsel_list(row_groups)
        .produces_output();
    cx.yield_work(read).await?;
    Ok(())
}
```

The database evaluates the scalar expression inside the query pipeline. The scalar's `run` sets up the call and uses
`ScalarRunContext::yield_work` to supply one evaluator for input 0. The host feeds argument batches as the pipeline
runs and uses each result column in that same pipeline. The call awaits all worker results.

`ScalarWork::map` takes a batch callback. For worker setup use `ScalarWork::new(worker)`: `run` can prepare shared bytes
with `constant_state`, cap worker count with `max_workers`, and the worker can keep local state across calls to its batch
callback in `ScalarWorker::map_batches`. The SDK checks and emits each result before requesting the next batch. Worker
count and batch boundaries are up to the host, so results must not depend on either.

Use `run` for call-level setup and pass only what the workers need in `constant_state`. Code before `map_batches`
runs once per worker; code after it runs when that worker finishes its input. `ScalarEvaluator` remains a compatibility
adapter for existing implementations that use `prepare_call`, `prepare_evaluator`, `evaluate`, and `finish_evaluator`.

What a worker runs is a function or a closure that captures nothing, which the compiler checks. What it needs is in the
state of the submission.

The SDK has no serialization, only bytes in and out, so it does not choose a format for extensions or bring crates for
it. A few numbers need none, e.g. `to_le_bytes`. JSON or another format of serde fits structures. Large state is best
flat, e.g. a sorted array or Arrow IPC: it arrives as a `Buffer`, which can be read where it is, while everything
else is deserialized by every worker.

Batches are Arrow record batches: `next_input` decodes them without a copy, `emit_rows` encodes an output. `evaluate`
gets a `Reporter`, so it can wait on HTTP and report, but not emit; the SDK emits the column and checks that it has one
value per row. `describe_call` gets a `HostContext` (HTTP, external sources and yielding), so reading, emitting or
scheduling while planning does not compile. It may infer the schema over HTTP and leave what it found as `plan_data` in
the description, which `run` reads with `Metadata::plan_data`.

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

Workers get the metadata as shared state, and the number of a source in a morsel, e.g. with that of a row
group. Each opens the source for itself.

Events for the log of the host have a topic, what happened, and a JSON object, what there is to know about it. They
are for those who run the host, not for users, and the host adds the time and the context, e.g. the call and the worker.
What the extension and its dependencies log with the `log` crate goes there too, as `{"message": …}` under its target:

```rust
log(Level::Warning, "request-retried", &format!(r#"{{"url": "{url}", "status": {status}}}"#));
dbdcx::log::trace!(target: "footer-read", "{} bytes", footer.len());
```

### C++

C++ has the same shapes and names. What differs:

| | Rust | C++ |
| --- | --- | --- |
| Registration | `dbdcx::export!` | `DBDCX_TABLE("integers", Integers)`, `DBDCX_SCALAR("double", Double)` |
| A coroutine | `async fn` | `Future<T>` |
| Errors | `?` | `co_await`, of a `Future<T>` or a `Result<T>`, which is a `std::expected` |
| Yield table work | `let results = cx.yield_work(work).await?` | `auto results = co_yield work` (or `co_await cx.yield_work(work)`), in a `WorkGenerator` |
| Yield scalar work | `cx.yield_work(ScalarWork::map(evaluate)).await?` | `co_await cx.yield_work(ScalarWork::map<evaluate>())`, in a `Future<void>` |
| Bytes | `Vec<u8>`, `Buffer` | `Buffer`, which takes over vectors and strings |
| Batches and columns | `RecordBatch`, `ArrayRef` | `Array` with the types of nanoarrow, and `ArrayBuilder` |
| Waiting for several things | The combinators of `futures` | `FutureSet` |
| Logging | `logging::log`, and the macros of `log` | `log::info(topic, json)` and the other levels |

- **Errors without exceptions.** When a coroutine fails, the SDK never resumes those that await it, and destroys them
  from the outermost one. So everything that they own is released, like at a `return`.
- **`co_yield` is shorthand for table work.** It works in a `WorkGenerator`, which needs a `RunContext` among its
  arguments. A scalar executor calls `yield_work` on `ScalarRunContext`; a worker has neither context.
- **Tail calls.** Coroutines continue each other with tail calls (`-mtail-call`). Without them, every `co_await` that
  does not wait would leave a frame on the stack of the instance, and a long loop would exhaust it.
- **Arguments by reference.** A coroutine keeps references to its arguments, and C++ does not check that they live long
  enough. Await a coroutine in the statement that calls it, or put it into a `FutureSet` that does not outlive them.

## Testing

- **Unit tests** of each SDK run natively where they need no Wasm (metadata, types and values, Arrow codecs,
  reports).
- **Cases are readable.** Conformance cases write metadata as JSON or YAML; the runner converts them with the schema.
- **Conformance.** `dbdcx-test-native` instantiates the packed extension like a host: several instances, workers on all
  of them, cancellation wherever a call waits, mock HTTP. Planned are language neutral cases in `tests/conformance/`,
  which each language runs against the reference extensions in `examples/`.
- **No timing.** Tests wait for conditions, not durations (see `AGENTS.md`): the test extensions in
  `dbdcx-test-extensions` spin until the host wants its thread back, which it does when enough of them run at once, and
  the mock HTTP of both test hosts holds responses until enough requests are in flight.
- **Validation.** `wasm-tools component new` validates every component that it makes; `contract check` checks that
  an extension fits its contract version; `dbdcx validate` is planned.
- **Native test host.** `dbdcx-test-native` runs the extension on wasmtime: the cx of `dbdcx-test-core` with
  instances in parallel and HTTP on tokio, `should-yield`, preemption with epoch interruption,
  deadlines, scalar functions, table inputs, waits of executors and workers, and cancellation. Most tests run the same
  call on one and on several instances.
- **Browser test host.** `dbdcx-test-web` is a TypeScript package around the host module (`dbdcx-test-core` compiled to
  wasm32 with wasm-bindgen). The page talks to a host worker that runs the host module; the host worker starts one
  instance worker per instance of the extension, which runs the component with `@dbdcx/loader`
  ([versioning](versioning.md)), as other JavaScript hosts do. Calls are messages to
  the instance workers and run in parallel; the functions that the extension imports reach the host worker as
  synchronous calls (a message and `Atomics.wait` on a `SharedArrayBuffer`); HTTP goes through `fetch`, in the tests of
  the host to static pages. The tests (`test/`, Mocha with its HTML reporter) are a static Vite site with relative paths
  that Playwright opens in Chromium, Firefox and WebKit; `tsc` type checks the package. The same site can be published
  on GitHub Pages; Pages cannot send the cross-origin isolation headers that `SharedArrayBuffer` needs, so a published
  site needs a service worker that adds them.

## CI

GitHub Actions, structured like dashql: trigger workflows (`on_pull_request.yml`, `on_push_main.yml`, `on_push_tag.yml`)
call reusable ones (`build.yml`, `publish.yml`). `build.yml` runs `bazel test //...` on Ubuntu 26.04 with the system
libraries of WebKit: lint, the SDKs, the native test host and the browser tests in all three browsers. Toolchain
versions are pinned in `MODULE.bazel`, so CI only needs Bazel. Tags publish the crates, the CLI binaries and the C++
package. Extensions build, test and publish their versions with the reusable workflow `extension.yml` of the SDK (see
[publishing](publishing.md)).

## Roadmap

1. Spikes, written up in `docs/reports/`: the thread attach on wasi-libc (done, then replaced by components); TinyGo
   feasibility.
2. The interfaces on the guest side of the Rust SDK (resources, calls that wait, work and workers, `should-yield`) and
   the async host tests (native I/O on tokio, workers on any number of instances, `should-yield`, preemption, deadlines,
   cancellation): done, see `packages/dbdcx-test-native/tests/`; browser tests of the same host core in Chromium,
   Firefox and WebKit, one Web Worker per instance: done, see `packages/dbdcx-test-web/`. Table inputs in both: done.
   Scalar functions (`double`) with Arrow batches: done. Next: `dbdcx-cli` (pack, validate).
3. A memory of its own for every instance, and `wasm32-wasip1` without threads: done. Extensions are components, which
   both test hosts run (see [concurrency](concurrency.md)).
4. C++ SDK: done, with the same test extensions as the Rust SDK. Next: CMake files.
5. HTTP in both SDKs: done.
6. Go decision, publishing.

## Open Questions

- State that does not change across submissions: each submission sends it again to every worker.
- Consuming several pipelined inputs at once, driven by the data.
- Component Model native async, if a host needs it.
- Spilling materialized state beyond the memory of an instance.
- Several chunks of output in one `output` of a worker, once Hyper's consumer can take them.
