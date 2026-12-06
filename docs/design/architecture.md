# dbdcx SDK Architecture

dbdcx is an SDK for WebAssembly extensions of a SQL engine. The contracts are normative:
[worker](../contract/worker/v0.1.0.md) (packaging, worker, memory, threads, step ABI, reports, HTTP) and
[functions](../contract/functions/v0.1.0.md) (scalar and table functions as steps and morsels). This document is the
map of the SDK that implements them for Rust, C++ and later Go.

## Layers

| Layer | Shared by | Package |
| --- | --- | --- |
| Packing (manifest) and validation of extensions | every language | `dbdcx-cli` |
| Test hosts: the host side of the contracts, for tests and as an example (not a production host) | every language | `dbdcx-test-core`, `dbdcx-test-native`, `dbdcx-test-web` |
| Thread attach on wasi-libc: stack pointer and TLS of a reserved thread | C++, Rust | `dbdcx-wasi-threads` |
| Worker side: allocator, handle registry, step dispatch, executor, reports, HTTP client | one language | inside each SDK (`dbdcx::worker` in Rust) |
| Authoring API: query, step and local state, steps, Arrow views and builders, metadata | one language | inside each SDK |

Most of the contract is language independent, so most of the tooling is written once. The test hosts are the
executable form of the contracts: every SDK builds the same reference extensions and runs the same cases against them.
The production host is the SQL engine itself (C++), which implements the host side of the contracts on its own.

## Repository

```
spec/<area>/*.fbs                payload schemas (structure only; types and values are Arrow)
docs/contract/<capability>/      normative contracts, versioned
docs/design/                     how the SDK is built
docs/agents/                     instructions for coding agents
docs/reports/                    results of spikes and experiments
packages/
  dbdcx-cli/                     `dbdcx pack | validate | inspect | run`
  dbdcx-test-core/               test host core in Rust: step decoding, HTTP table, coroutine scheduler; native and browser
  dbdcx-test-native/             test host on wasmtime: instances on blocking threads, preemption tests
  dbdcx-test-web/                test host in browsers: TypeScript, the host module (host/), Mocha tests in a Vite site
  dbdcx-test-extensions/         the extensions under test, one module output for both test hosts
  dbdcx-wasi-threads/            wasm assembly for the thread attach on wasi-libc (guest side)
  dbdcx-rust/                    crate `dbdcx`
  dbdcx-rust-macros/             proc macros of `dbdcx`
  dbdcx-cpp/                     headers, library, wasi-sdk toolchain file, `dbdcx_add_extension()`
  dbdcx-go/                      after the Go spike
examples/<extension>/<language>/ double, echo, integers, sort, enrich, geocode (HTTP)
bazel/                           rules (defs.bzl: the public ones), platforms, crate universes, patches
tests/conformance/               cases: metadata, Arrow inputs, expected outputs, operation scripts
```

The repository builds with Bazel, like dashql: one build graph across languages and targets, with pinned toolchains
(rules_rust with the wasm targets, wasi-sdk, flatc). `bazel/defs.bzl` holds the public rules. `dbdcx_rust` builds an
extension `<name>.wasm` from Rust sources: for the platform `wasm32-wasip1-threads`, which it checks, and linked with
the thread attach of `dbdcx-wasi-threads`. Host tests depend on the extensions as data. `dbdcx_browser_test` runs the
tests of an extension in browsers. Planned are `dbdcx_cc`, the same as `dbdcx_rust` for C++, and `dbdcx_test`, which runs
one set of tests natively and in browsers. Crates come from isolated
crate universes (`bazel/crates/*.MODULE.bazel`). rustfmt and clippy are tests tagged `lint`. The published packages
additionally carry the native manifests their users need (a `Cargo.toml` for the `dbdcx` crate, CMake files for C++),
checked in CI to build the examples outside Bazel. People who use the SDK need `cargo add dbdcx` and
`find_package(dbdcx)` to work, and crates.io needs plain Cargo.

### Extensions in other repositories

An extension in its own repository depends on the Bazel module `dbdcx`, e.g.
[snowflake](https://github.com/dbdcx/snowflake). It loads `dbdcx_rust`, `dbdcx_browser_test`, `rustfmt_test` and
`clippy_test` from `@dbdcx//bazel:defs.bzl`. Natively it tests with `dbdcx-test-native`, against scripted responses or,
with its `HttpClient`, against emulators and services.

In browsers it tests with `dbdcx_browser_test`, which needs neither npm nor a bundler in that repository: the SDK builds
the page (`extension_tests` of `dbdcx-test-web`) and the Playwright driver. The driver serves the extension and the tests,
JavaScript modules, next to the page and starts the server that the tests talk to, e.g. an emulator. That server needs
CORS, because the page has another origin.

- **From the root module only.** Bazel ignores the overrides of a dependency, and rules_rust its toolchains. The extension
  repeats the Rust toolchain with `wasm32-wasip1-threads`, and with `wasm32-unknown-unknown` for browser tests, the patch
  of rules_rust and `--experimental_isolated_extension_usages`.
- **Crates.** The crate universe of the SDK needs its `cargo-bazel-lock.json`, because rules_rust does not resolve the
  crates of a dependency. Extensions declare a universe for their own crates, but use the Arrow crates that `dbdcx`
  re-exports: a `RecordBatch` of another copy of Arrow is another type.

## Extensions And Test Hosts

An extension is one core module, the worker, with its manifest in a custom section. Hosts drive it directly through
the step ABI; there is no component wrapper, because a wrapper would only forward calls and would make every
suspended call hold a parked call of its own. `dbdcx pack` embeds the manifest, `dbdcx validate` checks the module.

The production host is the SQL engine (C++); the hosts in this repository exist to test the SDKs and to show the host
side of the contracts. `dbdcx-test-core` is the part that does not depend on an engine: it decodes steps, keeps the HTTP
table and schedules morsels as one coroutine, on any `Engine` and HTTP `Transport`. Between the morsels,
`Host::complete` runs `describe-call`, a prepare operation, `begin-work` or `finish-step` to its end, through HTTP waits
and yields. Engine calls are asynchronous: the coroutine keeps every idle instance busy, so steps on different instances
run in parallel. It runs natively on wasmtime, each instance called on a blocking thread, and, compiled to wasm32, in
browsers, each instance in a Web Worker. Both test hosts run the same extension module output (`dbdcx-test-extensions`).

The wasmtime test host runs Wasmtime synchronously: a step is a short call on one of its threads, every suspension
(`-1`, `-2`, `-3`) returns from it, and suspended operations live in the shared heap. Native I/O (HTTP) runs on an async
runtime that resumes continuations when they are ready. Preemption follows the three levels of the worker contract
(yield flag, parking with epoch interruption, deadline).

## The Worker Side Of The SDKs

Each SDK implements the worker side of the contracts:

- **Target.** `wasm32-wasip1-threads`, linked with `--import-memory --shared-memory --max-memory=…` and the exports of
  the worker contract. The SDK build tooling sets the flags; the result is checked by `dbdcx validate`, not trusted
  from the target triple.
- **Threads** (why, in [concurrency](concurrency.md)). `dbdcx_thread_create` uses `pthread_create`, whose
  `thread-spawn` the host intercepts. `attach` sets `__stack_pointer` and the TLS base from the pthread start arguments
  without running the thread function. Setting a Wasm global needs assembly and depends on wasi-libc internals, so it
  lives in `dbdcx-wasi-threads` and is shared by C++ and Rust. Verified for Rust's wasi-libc in
  [the threads spike](../reports/spike_threads.md).
- **Shared state in the heap.** The allocator (wasi-libc's, thread-safe), the handle registry, the per-local report
  buffers and input buffers live in the shared heap. Wasm globals and TLS hold only per-instance data.
- **Executor.** Every operation is a stackless task: a Rust future, a C++ coroutine. A step polls it once with a
  no-op waker; the leaf futures record why they are pending: `emit` stores the output (`-1`), an HTTP wait its request
  (`-2`), a yield nothing (`-3`). The continuation id refers to the stored task. Tasks hold no stack or TLS references
  and no locks across awaits (in Rust they are `Send`), so they can resume on any instance.
- **Yielding.** The context exposes `should_yield()`, an atomic load of the instance's yield flag, and
  `yield_now()`; the SDK's loops and iteration helpers check the flag.
- **Payloads.** Metadata, descriptions and steps are FlatBuffers of `spec/<capability>/*.fbs`, generated with a
  pinned `flatc` per language. The FlatBuffers runtime is needed for Arrow IPC anyway.
- **Errors.** Expected failures are error statuses with a message. Panics in Rust abort (trap); C++ builds without
  exceptions.
- **Reports.** The context collects progress, metrics and status during a morsel and writes the report buffer at its
  end. The SDK adds metrics of its own (live heap bytes, HTTP requests and bytes).

## Authoring APIs

Rust has three forms of functions, registered with `dbdcx::export!`:

| Form | Trait | For |
| --- | --- | --- |
| `scalar "name" => T` | `ScalarFunction` | Scalar functions: `evaluate` turns a batch of arguments into a column |
| `source "name" => T` | `SourceFunction` | Table functions without inputs and with one step: `work` claims and emits morsels |
| `table "name" => T` | `Function` | Everything else: table inputs, several steps, local state |

A scalar and a source function (`Result<T>` stands for `Result<T, dbdcx::Error>`):

```rust
struct Double;

impl ScalarFunction for Double {
    type GlobalState = ();
    type LocalState = ();

    async fn result_type(_: &Metadata, _: &HostContext) -> Result<DataType> { Ok(DataType::Int64) }

    async fn evaluate(_: &(), _: &mut (), batch: &RecordBatch, _: &HostContext) -> Result<ArrayRef> {
        let values = batch.column(0).as_primitive::<Int64Type>();
        Ok(Arc::new(values.iter().map(|v| v.map(|v| 2 * v)).collect::<Int64Array>()))
    }
}

struct Integers { next: AtomicI64, stop: i64 }

impl SourceFunction for Integers {
    type GlobalState = Self;
    type LocalState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description> { /* one BigInt column */ }
    async fn prepare_global_state(meta: &Metadata, _: &HostContext) -> Result<Self> { /* read `count` */ }

    fn options(global: &Self) -> StepOptions {
        StepOptions::new("integers").unit(Unit::Rows).estimate(global.stop as u64)
    }

    async fn work(global: &Self, _: &mut (), cx: &mut Context) -> Result<Morsel> {
        let first = global.next.fetch_add(1024, Ordering::Relaxed);
        if first >= global.stop { return Ok(Morsel::Done) }
        let last = (first + 1024).min(global.stop);
        cx.emit_batch(&batch_of(first..last)?).await?;
        cx.progress((last - first) as u64);
        Ok(Morsel::More)
    }
}

dbdcx::export! { scalar "double" => Double, source "integers" => Integers }
```

The SDK supplies the steps of both. They have two states:

| State | Prepared by | Contract | Use |
| --- | --- | --- | --- |
| `GlobalState` | `prepare_global_state`, once per query | Query state | Shared by every local at the same time, e.g. a model or the counter that claims morsels |
| `LocalState` | `prepare_local_state`, once per local | Local step state | One batch or morsel at a time without locks, e.g. a parser, a scratch buffer, an open reader |

A state can be `()`, and its hook is then left out. With another type, leaving out the hook does not compile. The host
decides how many locals there are and which batches they get, so the results of a scalar function must not depend on its
local state. A thread-local is no replacement: a batch that waits can continue on another instance.

`evaluate` gets a `HostContext`, so it can wait on HTTP, but not emit; the SDK emits the column and checks that it has
one value per row. Batches are Arrow record batches: `read_batch` decodes the input of `consume`, `Context::emit_batch`
encodes an output.

In the general form, a function and its steps are separate types. The function is the query state; a step owns what it
needs and is the state that its locals share. Its `prepare_local_state` can be left out for `()` too:

| Contract | Rust |
| --- | --- |
| `describe-call`, `prepare-query`, `begin-work` | `Function::describe_call`, `prepare_query`, `begin_work` |
| `prepare-step` of an input | `Function::input_step` creates the `InputStep`, then its `prepare` |
| `prepare-step` of a work step | `prepare` of the `WorkStep` that `begin_work` or a `finish` returned |
| `prepare-local-step-state`, `finish-local-step-state` | `prepare_local_state`, `finish_local_state` of the step |
| `consume`, `work` | `InputStep::consume`, `WorkStep::work` |
| `finish-step` | `finish` of the step |
| `destroy-*` | Dropping the local, the step, the function |

`finish` takes the step by value, so a step moves its state into the next one without locks. It also gets the function,
where an input leaves what `begin_work` or another input needs. The SDK gives every returned step a new id and keeps the
step until the host prepares it. If that is canceled or fails, the step is kept for another attempt.

`describe_call`, the prepare hooks, `begin_work` and `finish` are asynchronous too. They get a `HostContext` (HTTP and
yielding) instead of the `Context` of a morsel, which can also emit and report, so emitting outside a morsel does not
compile. `describe_call` plans one call: it may infer the schema over HTTP and return plan data, which `prepare_query`
reads with `Metadata::plan_data`.

C++ follows the same shapes with `dbdcx::functions::Task<Result<T>>` coroutines and
`DBDCX_SOURCE("integers", Integers)`.

## Testing

- **Unit tests** of each SDK run natively where they need no Wasm (metadata, types and values, Arrow codecs,
  reports).
- **Cases are readable.** Conformance cases write metadata as JSON or YAML; the runner converts them with the schema.
- **Conformance.** `dbdcx-test-native` instantiates the packed extension like a host: an owner and attached
  instances, morsels scheduled over instances, resumption on other instances, cancellation at every suspension, mock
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
  instance worker per instance of the extension on a shared `WebAssembly.Memory`, with the real thread handshake. Steps
  are messages to the instance workers and run in parallel; the extension's HTTP imports reach the host worker as
  synchronous calls (a message and `Atomics.wait`); HTTP goes through `fetch`, in the tests of the host to static pages. The tests (`test/`,
  Mocha with its HTML reporter) are a static Vite site with relative paths that Playwright opens in Chromium, Firefox
  and WebKit; `tsc` type checks the package. The same site can be published on GitHub
  Pages; Pages cannot send the cross-origin isolation headers that shared memory needs, so a published site needs a
  service worker that adds them.

## CI

GitHub Actions, structured like dashql: trigger workflows (`on_pull_request.yml`, `on_push_main.yml`,
`on_push_tag.yml`) call reusable ones (`build.yml`, `publish.yml`). `build.yml` runs `bazel test //...` on Ubuntu 26.04 with
the system libraries of WebKit: lint, the SDKs, the native test host and the browser tests in all three browsers. Toolchain
versions are pinned in `MODULE.bazel`, so CI only needs Bazel. Tags
publish the crates, the CLI binaries and the C++ package.

## Roadmap

1. Spikes, written up in `docs/reports/`: a raw Rust worker with the exact imports and exports and the thread
   attach on wasi-libc (done); TinyGo feasibility.
2. The step ABI on the worker side of the Rust SDK (dispatch, executor, suspension, yield flag) and the async host tests (native
   I/O on tokio, resumption on other instances, yield flag, preemption, deadlines, a parked lock holder,
   cancellation): done, see `packages/dbdcx-test-native/tests/`; browser tests of the same host core in Chromium,
   Firefox and WebKit, one Web Worker per instance: done, see `packages/dbdcx-test-web/`. Table inputs
   in both: done. Scalar functions (`double`) with
   Arrow batches: done. Next: `dbdcx-cli` (pack, validate).
3. Rust authoring API, Arrow and metadata, multiple instances and migration, all step shapes, reports.
4. C++ SDK on `dbdcx-wasi-threads`.
5. HTTP in both SDKs.
6. Go decision, publishing.

## Open Questions

- Breaking inputs in parallel in the test hosts: they consume one input after the other, which the contract allows.
- Preparing locals in parallel in the test hosts: they prepare one after the other, so HTTP waits add up.
- Wait-any for HTTP fan-out, and consuming several inputs at once with backpressure.
- A component wrapper with Component Model native async, if a host ever needs one.
- Spilling materialized state beyond the guest heap.
- Go: the TinyGo GC scans only its own instance, which breaks a heap shared by several instances.
