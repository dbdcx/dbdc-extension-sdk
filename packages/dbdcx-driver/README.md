# Debug an extension with `dbdcx-driver` and LLDB

`dbdcx-driver` embeds Wasmtime and uses the SDK's native host and task scheduler.
Give it a WebAssembly component and a call.
It calls `describe_call`, passes the plan data to `run`, and drives tasks, morsel generators, workers and
resumptions until the call finishes.
You can debug the same component you ship if you retain its DWARF information.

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

All three targets build the component and the driver. The run and test targets execute the same call and fail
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

The [HTTP case](examples/http.json) serves the three requests issued before, during and after a task.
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
`--trace` shows scheduler events, HTTP requests, logs and wait counts on stderr.
Use `dbdcx-driver test component.wasm --cases cases` for a suite targeting **one** extension.
It runs `*.json` and `*/case.json` in sorted order and exits unsuccessfully if any case fails.

## Embed `dbdcx-driver`

Depend on `//packages/dbdcx-driver:dbdcx_driver` for Rust.

```rust
use dbdcx_driver::{Argument, Call, Extension, Kind, Result};

fn check(component: &[u8]) -> Result<()> {
    let extension = Extension::debug(component)?;
    let mut call = Call::new(Kind::Table, "integers");
    call.arguments.push(Argument::Integer(10));
    let output = extension.run(&call, &())?;
    assert_eq!(output.run.outputs.len(), 3);
    Ok(())
}
```

Use `Extension::load` for ordinary execution and `run_async` inside a Tokio runtime.
Implement [Host](src/lib.rs) for synchronous `http`, asynchronous `start_http`, source sets via `sources`,
or scheduler events via `event`.
Returning an error from an output event stops the call before the worker resumes.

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

Use `Argument::ChangingFiles { planned, executed }` to replace the files after planning. Execution gets the original
plan and the updated paths, sizes and access modes. `source_bytes_read` counts bytes returned across both phases.
`row_count()` counts rows without retaining all the decoded batches. `batches()` decodes the Arrow batches in
emission order. `one_batch()` requires a single emission containing a single batch.

Arguments are bound to the parameters of the function in the manifest of the extension, as a host binds them: a
constant gets the type of its parameter if SQL converts it, numbers to numbers and text to text, dates and times, and
optional parameters that a call leaves out get NULL. `Argument::Null` is NULL of the type of its parameter. Use
`Argument::Constant` with a one-element Arrow array for a value that the others do not give, such as a list. `output.progress()` sums the progress reports of the workers. `output.live_http_requests` counts
requests the guest has yet to drop. To contact a test server explicitly, pass `&HttpClient::default()` as the host.
The default host `&()` rejects HTTP requests.

By default, `Extension::run` creates fresh Wasm instances on every call. Use a session when calls can share guest
memory or when more workers than instances should be able to wait for I/O.

```rust
let mut session = extension.session(3)?;
call.parallelism = 16;
let output = session.run(&call, &host)?;
```

Calls on one session run serially. Each gets fresh source and HTTP tables. A failed or cancelled call, or a call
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

Calls reuse the compiled component.
`dbdcx-driver` buffers fixture data and results in memory and resolves named source sets before planning.
It models the extension interface without running a SQL engine or reproducing production scheduling and timeouts.
A callback cannot interrupt guest code that never yields.
