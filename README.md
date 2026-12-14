# dbdcx

dbdcx is an SDK for WebAssembly extensions of a SQL engine: scalar and table functions today, further capabilities
later. An extension is one core Wasm module that native engines and browsers run. Its functions are coroutines that can
spawn tasks. The host decides how many run at the same time, on one thread or on many.

## An Extension

A table function in Rust that generates integers, in tasks that the host may run in parallel:

```rust
use std::sync::Arc;

use dbdcx::Error;
use dbdcx::arrow_array::{ArrayRef, Int64Array, RecordBatch};
use dbdcx::arrow_schema::{DataType, Field, Schema};
use dbdcx::functions::{Context, Description, Function, HostContext, Metadata};

struct Integers;

impl Function for Integers {
    /// While the query is planned: the output columns
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("value", DataType::Int64, false)]))
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        let batches = metadata.setting_i64("batches").ok_or("set batches")?;
        for number in 0..batches {
            cx.spawn(emit_integers, &number.to_le_bytes())?;
        }
        Ok(())
    }
}

/// A task. Its argument and its result are bytes, because it may run on another instance.
async fn emit_integers(argument: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    let number = i64::from_le_bytes(argument.try_into().map_err(|_| "the argument is no number")?);
    let values = Arc::new(Int64Array::from_iter_values(number * 1024..(number + 1) * 1024)) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("value", values)]).map_err(|e| Error::new(e.to_string()))?;
    cx.emit_batch(&batch).await?;
    Ok(Vec::new())
}

dbdcx::export! { table "integers" => Integers }
```

Larger examples are the extensions for [TPC-H](https://github.com/dbdcx/dbdcx-tpch),
[Excel files](https://github.com/dbdcx/dbdcx-xlsx) and [Snowflake](https://github.com/dbdcx/snowflake).

## How A Table Function Runs

The host calls two functions of the extension: `describe` while it plans the query, and `run`. In `run`, the extension
asks the host for batches of its inputs, gives output and spawns tasks, which can do the same. A join of two inputs, in
pseudocode:

```python
async def run(metadata, cx):
    builds = [cx.spawn(collect, input=1) for _ in range(cx.parallelism())]
    table = build_hash_table([await build for build in builds])      # alone
    table = cx.share(table)                                          # as bytes, for every instance
    for _ in range(cx.parallelism()):
        cx.spawn(probe, table)

async def collect(input, cx):
    rows = []
    while batch := await cx.next_batch(input):                       # every batch goes to one reader
        rows.extend(batch)
    return rows                                                      # as bytes, through the host

async def probe(table, cx):
    table = await cx.load(table)                                     # once per instance
    while batch := await cx.next_batch(0):
        await cx.emit(table.join(batch))
```

- **Nothing blocks.** What waits, e.g. for HTTP, a batch or a task, returns to the host, which resumes it later. Until
  then it holds no thread.
- **The host decides the parallelism.** `run` and its tasks take turns on a single thread, or run on as many as the host
  has for them. It can change that during a call.
- **Scalar functions** have the same shape: their tasks answer each batch of arguments with one column.

## Build And Test

The repository builds with [Bazel](https://bazel.build), which downloads the toolchains and the browsers. On Linux it
also needs an installed clang and lld, and the [libraries of WebKit](.github/actions/install-webkit-libraries) for the
browser tests.

```
bazel test //...                                    # natively, and in Chromium, Firefox and WebKit
bazel build //packages/dbdcx-test-extensions/simple # an extension, as a .wasm file
bazel run //bazel:rustfmt                           # formats the code
```

[Architecture](docs/design/architecture.md) explains how extensions in other repositories use the SDK.

## Documentation

| | |
| --- | --- |
| Interfaces (WIT) | [runtime](spec/runtime/runtime.wit), [functions](spec/functions/functions.wit) |
| Contracts between host and extension | [runtime](docs/contract/runtime/v0.1.0.md), [functions](docs/contract/functions/v0.1.0.md) |
| Design | [architecture](docs/design/architecture.md), [concurrency](docs/design/concurrency.md), [flows](docs/design/flows.md), [packaging](docs/design/packaging.md) |

## Status

Experimental: the interfaces still change, and hosts and extensions have to be updated together.

- The Rust SDK and two test hosts work, on Wasmtime and in browsers. They are no production hosts.
- The instances of an extension share a memory today. Each is going to get its own, so extensions must not rely on it
  (see [concurrency](docs/design/concurrency.md)).
- Still missing: the manifest of extensions and its tools, and SDKs for other languages.
