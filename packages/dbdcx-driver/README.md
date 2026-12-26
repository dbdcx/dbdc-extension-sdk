# Run and debug an extension with `dbdcx-driver`

By default, `dbdcx-driver` embeds Wasmtime and uses the SDK's native host and task scheduler.
Give it a WebAssembly component and a call.
It calls `describe_call`, passes the plan data to `run`, and drives submitted work, morsel generators, workers and
resumptions until the call finishes.
You can debug the same component you ship if you retain its DWARF information.

## Run the same tests on three backends

Wasmtime is built in. Enable either or both SQL engines at build time. The SDK fetches each optional
engine only when a target needs it.

| `DBDCX_BACKEND` | Bazel build flag in the SDK | Runtime override |
| --- | --- | --- |
| `wasmtime` | None | None |
| `hyper` | `--//packages/dbdcx-driver:hyper` | `HYPERD_PATH` points to a `hyperd` executable |
| `hyper-wasm` | `--//packages/dbdcx-driver:hyper_wasm` | `HYPER_WASM_PATH` points to a local npm package directory |

For native Hyper, Rust and the CLI use [Hyper API for Rust](https://github.com/tableau/hyper-api-rust).
The C++ binding uses the [C++ Hyper API](https://tableau.github.io/hyper-db/docs/releases/).
Both default to the server bundled with the C++ package. The pinned public release (0.0.27579) lacks Wasm UDFs.
For now, set `HYPERD_PATH` to a build with `LANGUAGE wasm`, its matching `wasm_udf_compiler` and the SDK's
contract 0.3.0. Keep the helper beside `hyperd` or in its Bazel output tree.

Hyper Wasm runs the experimental [hyperdb-wasm](https://www.npmjs.com/package/hyperdb-wasm) package
in the SDK's Playwright browsers. With `--//packages/dbdcx-driver:hyper_wasm`, choose `DBDCX_BROWSER=chromium`
(the default), `firefox` or `webkit` at runtime. The [named Bazel cases](#run-a-case-with-bazel) each bring
only their specified browser. The Chrome target uses Playwright's Chromium headless shell.

Playwright serves a private page on loopback. Hyper and the extension run in Web Workers. The page mounts
the component and each call's input files in memory, then returns the query result as Arrow IPC. A loaded
extension reuses the engine while the settings stay the same. To override the [pinned package](../../bazel/hyper.MODULE.bazel),
set `HYPER_WASM_PATH` to the output of Hyper's `//hyper/wasm:npm_package` target, the directory containing
`package.json` and `dist/raw.browser.js`. Keep the whole `dist` directory together.

Keep the build flags fixed across runs. Bazel's `--test_env` changes the runtime selection for Rust
`#[test]`, C++ `cc_test` and CLI tests without recompiling. For a local npm build, export
`HYPER_WASM_PATH` and add `--test_env=HYPER_WASM_PATH`. Disable test caching when a local build changes in place.

```sh
export HYPERD_PATH=/absolute/path/to/hyperd
driver_tests() {
  bazel test //packages/dbdcx-driver:all --//packages/dbdcx-driver:hyper --//packages/dbdcx-driver:hyper_wasm \
    --test_env=DBDCX_BACKEND="$1" --test_env=HYPERD_PATH --nocache_test_results "${@:2}"
}
driver_tests wasmtime
driver_tests hyper
for browser in chromium firefox webkit; do
  driver_tests hyper-wasm --test_env=DBDCX_BROWSER="$browser"
done
```

In an extension repository, prefix the flag labels with `@dbdcx`, as in
`--@dbdcx//packages/dbdcx-driver:hyper_wasm`. Selecting a backend that was left out of the build returns an error.

`Extension::load`, `Extension::load_file` and the normal C++ constructor read `DBDCX_BACKEND` at load time.
To choose inside a test, pass `Backend::Hyper(None)` or `Backend::HyperWasm(None)` to
`Extension::load_with_backend` in Rust. Supply `Some(path)` to override the environment for this extension.
C++ accepts `Extension(component, Backend::Hyper, path)` or `Extension(component, Backend::HyperWasm, path)`.
The path is optional. The CLI accepts `--backend wasmtime|hyper|hyper-wasm` on `run` and `test`.
`--hyperd PATH` and `--hyper-wasm-path DIR` select the corresponding backend and override its path.

Hyper registers a temporary SQL function from the manifest, reads Arrow inputs and local files from a private
directory, and returns the query result as Arrow IPC. A source's path includes its temporary directory.
Compare column names and row values across hosts. SQL may change row order and batch boundaries.
Hyper controls its own Wasm instances. `parallelism` sets its query thread limits.
Output callbacks see result batches after the query finishes. An error stops delivery of further batches.

When an extension returns an error, Hyper puts the extension's message in the SQL error's `DETAIL` field.
The primary message identifies the phase that failed. A Wasm trap produces a generic error.
Hyper Wasm and the C++ binding show the detail. Rust and the CLI do not show it for native Hyper yet.

Use Wasmtime for LLDB, sequential-only files, changing files between planning and execution, and exact batch sizes.
On Hyper, progress, source byte counts and live handles stay zero, and guest logs stay empty.

## Test SQL In Hyper

An extension's own repository should also test how SQL uses it, with `dbdcx_hyper_test`. It installs the extension in
the pinned Hyper Wasm with `installExtension`, as an application does, and runs files of SQL with the expected results.
The targets, one per browser and Chromium by default, are part of `bazel test //...`.

```starlark
dbdcx_hyper_test(
    name = "hyper_test",
    srcs = glob(["tests/hyper/*.test"]),
    extension = ":greetings",
)
```

The files use a part of the format of Hyper's own `.test` files, so Hyper's test runner reads them the same way.
An empty line ends a record, and comments go between records.

```text
# Greets each word
query N rowsort
SELECT hello(word) FROM words('Ada Grace')
----
Hello, Ada!
Hello, Grace!

query tsv NN
SELECT word, length(word) FROM words('Ada') ORDER BY word
----
Ada	3

# Words may not have digits
statement error 22000 user
SELECT hello(word) FROM words('R2D2')
```

- `query <signature>` compares the results after `----`, one value per line, row after row. The signature has a letter
  per column that says how to render its values. It does not check their type:
  - `N`: as they are. The default choice.
  - `I`: numbers as the nearest integer, with halves away from zero, for results that are not exact.
- `query tsv <signature>` has one line per row instead, with tabs between the values. Use it for several columns.
- `rowsort` after the signature sorts the rows of the query as text, so 10 comes before 9. Write them in that order.
- NULL is `NULL` and an empty text `(empty)`. Cast dates, numerics and lists to text.
- `statement ok` only has to run. `statement error <SQLSTATE> <source>` has to fail like that. Both are optional, but
  without the SQLSTATE the test also passes if the SQL has a mistake. Hyper fails with `22000 user` if a scalar function
  fails, and with `42P13 user` if a table function fails before it has its columns. The message of the extension is
  the detail of the error: a test that fails prints it, but none can check it, so test those on the other hosts.
- `${files}` is the folder of the files in `data`, for external sources. `${server}` is the URL of the `server`, the
  only origin that the extension can send requests to, and `${server_port}` its port.
- All statements of a target share one connection, in the order of `srcs`.

## Test against an HTTP server

The default host denies HTTP. To use the same test server on all three backends, pass its URL to the extension
and grant its origin to the driver. The grant permits any path at that exact scheme, host and effective port.
These examples use a mock listening on `127.0.0.1:8080`.

```rust
let client = dbdcx_driver::HttpClient::for_origins(["http://127.0.0.1:8080"])?;
let output = extension.run(&call, &client)?;
```

```cpp
dbdcx::driver::Host host;
host.http_allowed_origins = {"http://127.0.0.1:8080"};
auto result = extension.run(call, host);
```

In the CLI, repeat `--allow-http ORIGIN` for each server. The flag applies to every case in a `test` run.

```sh
dbdcx-driver run extension.wasm --case case.json --allow-http http://127.0.0.1:8080
```

Origins cannot contain credentials, wildcards, paths (even a trailing slash), queries or fragments.
The [loopback test](tests/http.rs) exercises both bindings and the CLI with two concurrent requests.
Wasmtime and native Hyper use their respective HTTP clients. Hyper Wasm uses the browser's Fetch API.
Enable CORS on the mock server for the driver's page on a different loopback port. For example, return
`Access-Control-Allow-Origin: *` for requests without credentials and handle any required preflight requests.
The driver sets the UDF's `http_allowed_origins` and derives the server's `http_location_allowlist`
from the same origins.

With Wasmtime, `HttpClient::default()` in Rust and `host.use_http_client = true` in C++ allow unrestricted
requests. Hyper requires explicit origins. Choose one HTTP mode per call. Scripted `http` fixtures and
in-process HTTP callbacks require Wasmtime and never fall back to the network.

## Step Through A C++ Coroutine

Run this from the SDK root with the host's native LLDB on your path.
The LLDB bundled with the WASI toolchain can fail while unwinding the native host.

```sh
bazel run --config=debug //packages/dbdcx-driver:debug_integers_cpp -- --trace
```

Bazel builds the driver and the C++ component, then opens LLDB with the [integers case](examples/integers.json).
The SDK's [debug configuration](../../.bazelrc) keeps source locations in the example extensions.

Set breakpoints in [Integers::run and emit_integers](../dbdcx-test-extensions/cpp/simple.cc).
They stay pending until Wasmtime compiles the component and registers the generated code with LLDB.

```text
(lldb) breakpoint set --one-shot true -f simple.cc -l 162
(lldb) breakpoint set -f simple.cc -l 141
(lldb) run
(lldb) frame variable count
(lldb) continue
(lldb) continue
(lldb) next
(lldb) breakpoint disable
(lldb) continue
```

The first stop shows `count = 10` in `run`. The one-shot breakpoint stops only on the first pass through the loop.
The next two stops are in the worker, before it emits the first batch and after it resumes to process the next range.
Use a breakpoint in the resumed code to follow a coroutine across a suspension.
LLDB may label that frame `.resume`.
Some guest references are hard to inspect.
For example, LLDB 14 on Linux showed `count` but could not dereference the structured bindings `first` and `end`.

For an IDE, launch `dbdcx-driver` with `run <component.wasm> --case <case.json> --debug` and issue
`settings set plugin.jit-loader.gdb.enable on` in LLDB before starting the process.
This is LLDB's loader for the JIT registration protocol used by Wasmtime.
Debug mode disables JIT optimization, registers source locations, enables detailed Wasm backtraces and forwards guest stderr.
The guest compiler must still emit debug information.

## Step Through A Rust Extension

Run the same case against the [Rust example](../dbdcx-test-extensions/simple/src/lib.rs).

```sh
bazel run --config=debug //packages/dbdcx-driver:debug_integers_rust
```

```text
(lldb) breakpoint set -f packages/dbdcx-test-extensions/simple/src/lib.rs -l 160
(lldb) breakpoint set -f packages/dbdcx-test-extensions/simple/src/lib.rs -l 174
(lldb) run
(lldb) frame variable count
(lldb) continue
(lldb) breakpoint disable
(lldb) continue
```

The first stop shows `count = 10`. The next stop is in `emit_integers` before it emits a batch.
Apple LLDB may warn that it lacks a Rust plugin. You can still step through the source and inspect `count`.

## Run A Case With Bazel

From the SDK root, try any of the [example cases](BUILD.bazel).

```sh
bazel run //packages/dbdcx-driver:run_integers_cpp
bazel run //packages/dbdcx-driver:run_integers_rust -- --output-dir batches
bazel run //packages/dbdcx-driver:run_http -- --trace
bazel test //packages/dbdcx-driver:sources_test
```

In an extension repository, declare each case once in `BUILD.bazel`. This example pairs a `dbdcx_cc` or
`dbdcx_rust` target named `greetings` with a [JSON case](#reproduce-a-call) and a reference Arrow stream.

```starlark
load("@dbdcx//bazel:defs.bzl", "dbdcx_driver_case")

dbdcx_driver_case(
    name = "words",
    case = "tests/words.json",
    extension = ":greetings",
    fixtures = ["tests/words.arrow"],
)
```

List every file the case reads in `fixtures`, including inputs, HTTP bodies, source files and expected output.
Paths inside the JSON are relative to the case file. Omit `fixtures` for a self-contained case.

```sh
bazel run //:run_words -- --trace
bazel run //:run_words -- --output-dir batches
bazel test //:words_test
bazel run --config=debug //:debug_words
```

Append `.hyper`, `.hyper_wasm_chrome`, `.hyper_wasm_firefox` or `.hyper_wasm_webkit` to a run or test target.
These targets are tagged `manual` so wildcard builds and tests keep their normal dependencies.
Each browser target selects its own browser regardless of `DBDCX_BROWSER`.

```sh
bazel run //:run_words.hyper_wasm_chrome
HYPERD_PATH=/path/to/hyperd bazel run //:run_words.hyper
bazel test //:words_test.hyper_wasm_firefox //:words_test.hyper_wasm_webkit
bazel test //:words_test.hyper --test_env=HYPERD_PATH=/path/to/hyperd
```

Use `wasmtime_only = True` for cases with scripted HTTP responses. The macro then generates only the
unsuffixed targets. Debugging with LLDB always uses Wasmtime.

All targets build the component and the driver. The run and test targets execute the same call and fail
if an `expected` check fails. Arguments after `--` go to the driver. A relative output directory starts at
the directory where you invoked Bazel.

The debug target starts `dbdcx-driver lldb`. Set breakpoints and type `run` in LLDB.
The `--config=debug` option requires a debug configuration in your own `.bazelrc` that keeps DWARF in the guest.
If you have no such configuration, replace `--config=debug` with `-c dbg`.
Leave `split_debug` off so the component still contains the source locations.

## Reproduce A Call

```sh
bazel build //packages/dbdcx-driver:dbdcx-driver \
  //packages/dbdcx-test-extensions/cpp:lifecycle //packages/dbdcx-test-extensions/cpp:external_sources
export PATH="$PWD/bazel-bin/packages/dbdcx-driver:$PATH"
cpp=bazel-bin/packages/dbdcx-test-extensions/cpp
dbdcx-driver run "$cpp/lifecycle.wasm" --case packages/dbdcx-driver/examples/http.json --trace
dbdcx-driver run "$cpp/external_sources.wasm" --case packages/dbdcx-driver/examples/sources.json
```

The [HTTP case](examples/http.json) serves the three requests issued before, during and after a work submission.
The [source case](examples/sources.json) reads four bytes from a local file starting at offset two.
All fixture paths are relative to the case file.

- `function` names the export to call.
  `kind` defaults to `table` and can also be `scalar`.
  `parallelism` defaults to one instance for repeatable stepping.
- `arguments` is an ordered list of strings, signed 64-bit integers, doubles, booleans, `null`, inputs and source
  sets.
  The driver binds them to the parameters of the function in the manifest, as a host does: a value gets the type of
  its parameter if SQL converts it, e.g. an integer for a double, and is an error otherwise, e.g. text for a boolean.
  Optional parameters can be left out and get NULL.
  Use `{"input":"rows.arrow"}` for an Arrow IPC **stream**.
  Each batch supplies a morsel.
  Pass one stream per table input, or one stream with all varying argument columns for a scalar function.
- Each `http` entry matches an exact `method` and `url`.
  The first match supplies a `status`, optional `headers` as pairs of strings, and either `body` or `body_file`.
  Add `delay_ms` to exercise waits.
  An unmatched request fails the call without contacting a server.
- `{"sources":"parts"}` selects the array under `external_sources.parts`.
  Each entry has a logical `path` and a local `file`.
  Omit `file` to simulate a missing object or set `sequential` to true for a stream without random access.
- `expected` can check `rows`, `batches` and `output`, a reference Arrow IPC stream.
  The comparison includes batch boundaries and row order.

`run` prints tab-separated rows.
Use `--output-dir DIR` to save one IPC stream per emission in a new or empty directory instead.
`--trace` shows scheduler events, HTTP requests and logs on stderr.
Use `dbdcx-driver test component.wasm --cases cases` for a suite targeting **one** extension.
It runs `*.json` and `*/case.json` in sorted order and exits unsuccessfully if any case fails.

## Embed `dbdcx-driver`

Depend on `//packages/dbdcx-driver:dbdcx_driver` for Rust.

```rust
use dbdcx_driver::{Argument, Call, Extension, Kind, Result};

fn check(component: &[u8]) -> Result<()> {
    let extension = Extension::load(component)?;
    let mut call = Call::new(Kind::Table, "integers");
    call.arguments.push(Argument::Integer(10));
    let output = extension.run(&call, &())?;
    assert_eq!(output.row_count()?, 10);
    assert_eq!(output.schema().field(0).name(), "value");
    Ok(())
}
```

`output.schema()` includes the Arrow field metadata even if the result is empty.
`output.outputs()` borrows the raw Arrow IPC streams. Use `output.batches()?` to decode them.
Use `run_async` inside a Tokio runtime.
Implement [Host](src/lib.rs) for synchronous `http`, asynchronous `start_http`, source sets via `sources`,
or scheduler events via `event`.
Returning an error from an output event stops delivery. With Wasmtime it also stops the emitting worker.

For a test with in-memory files, pass them directly to the call. The same compiled extension can run many calls.

```rust
use dbdcx_driver::{Argument, Call, Extension, ExternalSourceFile, Kind, Result};

fn check_sources(path: &str) -> Result<()> {
    let extension = Extension::load_file(path)?;
    let mut call = Call::new(Kind::Table, "read_external_sources");
    call.arguments.push(Argument::Files(vec![ExternalSourceFile::new("part.csv", "id\n1")]));
    let output = extension.run(&call, &())?;
    assert_eq!(output.columns(), ["id"]);
    assert_eq!(output.one_batch()?.num_rows(), 1);
    assert_eq!(output.live_external_sources, 0);
    Ok(())
}
```

With Wasmtime, use `Argument::ChangingFiles { planned, executed }` to replace the files after planning. Execution gets the original
plan and the updated paths, sizes and access modes. `source_bytes_read` counts bytes returned across both phases.
`row_count()` counts rows without retaining all the decoded batches. `batches()` decodes the Arrow batches in
emission order. `one_batch()` requires a single emission containing a single batch.

Arguments are bound to the parameters of the function in the manifest of the extension, as a host binds them: a
constant gets the type of its parameter if SQL converts it, numbers to numbers and text to text, dates and times, and
optional parameters that a call leaves out get NULL. `Argument::Null` is NULL of the type of its parameter. Use
`Argument::Constant` with a one-element Arrow array for a value that the others do not give, such as a list.

With Wasmtime, `output.progress()` sums the workers' progress reports and `output.live_http_requests` counts
requests the guest has yet to drop. A custom Rust host can implement `Host::http_client` to combine a
scoped client with source and output callbacks.

With Wasmtime, `Extension::run` creates fresh Wasm instances on every call. Use a session when calls can share guest
memory or when more workers than instances should be able to wait for I/O.

```rust
let mut session = extension.session(3)?;
call.parallelism = 16;
let output = session.run(&call, &host)?;
```

Calls on one Wasmtime session run serially. Each gets fresh source and HTTP tables. A failed or cancelled call, or a call
that leaves resources open, discards the pool. Use separate sessions for calls that must not share guest state.

For C++17, depend on `//packages/dbdcx-driver:driver`, which links the Rust implementation.

```cpp
#include <dbdcx/driver.h>

dbdcx::driver::Result run(std::string_view component) {
    using namespace dbdcx::driver;
    Extension extension(component, Mode::Debug);
    Call call{"integers"};
    call.arguments = {{DBDCX_INTEGER, "10"}};
    return extension.run(call);
}
```

Pass a [Host](include/dbdcx/driver.h) as the second argument to `run` to supply `http`, `sources` or `output`.
Views passed to callbacks are valid only during that callback.
The wrapper rethrows callback exceptions after the Rust call returns.
See the [C++ test](tests/cpp.cc) and [Rust tests](tests/driver.rs) for examples.
Run `bazel test //packages/dbdcx-driver:all` to exercise both bindings and the CLI.

With Wasmtime, calls reuse the compiled component.
`dbdcx-driver` buffers fixture data and results in memory and resolves named source sets before planning.
The Wasmtime host models the extension interface without running a SQL engine or reproducing production scheduling and timeouts.
A callback cannot interrupt guest code that never yields.
