# dbdcx

dbdcx is an SDK for WebAssembly extensions of a SQL engine: scalar and table functions today, further capabilities
later. An extension is one core Wasm module that native engines and browsers run. Its functions return one task after
the other, and the host decides how many workers each gets, on one thread or on many.

## An Extension

A table function in Rust that generates integers, with as many workers as the host wants:

```rust
use std::sync::Arc;

use dbdcx::Error;
use dbdcx::arrow_array::{ArrayRef, Int64Array, RecordBatch};
use dbdcx::arrow_buffer::Buffer;
use dbdcx::arrow_schema::{DataType, Field, Schema};
use dbdcx::functions::{Description, Function, HostContext, Metadata, Scheduler, Task, Worker};

struct Integers;

impl Function for Integers {
    /// While the query is planned: the output columns
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("value", DataType::Int64, false)]))
    }

    /// While the query runs: schedules one task after the other, here only one
    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let batches = metadata.setting_i64("batches").ok_or("set batches")?;
        let morsels = (0..batches).map(i64::to_le_bytes);
        let mut task = Task::new(emit_integers).consumes_morsel_list(morsels).produces_output();
        scheduler.schedule_task(&mut task).await
    }
}

/// A worker of the task. Each morsel goes to one of them, as bytes, because they may be on different instances.
async fn emit_integers(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    while let Some(number) = worker.next_morsel().await? {
        let number = i64::from_le_bytes(number.as_slice().try_into().map_err(|_| "a morsel is no number")?);
        let values = Arc::new(Int64Array::from_iter_values(number * 1024..(number + 1) * 1024)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("value", values)]).map_err(|e| Error::new(e.to_string()))?;
        worker.emit_rows(&batch).await?;
    }
    Ok(Vec::new())
}

dbdcx::export! { table "integers" => Integers }
```

The same in C++:

```cpp
#include <dbdcx/functions.h>

using namespace dbdcx;

/// A worker of the task
static Future<Buffer> emit_integers(const Buffer&, Worker& worker) {
    while (auto morsel = co_await worker.next_morsel()) {
        int64_t first = morsel->values<int64_t>()[0] * 1024;
        ArrayBuilder batch(co_await make_schema({{"value", NANOARROW_TYPE_INT64, false}}));
        for (int64_t value = first; value < first + 1024; value++) batch.column(0).append(value);
        co_await worker.emit_rows(co_await batch.finish());
    }
    co_return {};
}

struct Integers {
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::from_fields({{"value", NANOARROW_TYPE_INT64, false}});
    }

    static TaskGenerator run(const Metadata& metadata, Scheduler&) {
        auto batches = metadata.setting_int("batches");
        if (!batches) co_await fail("set batches");
        std::vector<Buffer> morsels;
        for (int64_t number = 0; number < *batches; number++) morsels.push_back(std::vector{number});
        co_yield Task(emit_integers).consumes_morsels(morsels).produces_output();
    }
};

DBDCX_TABLE("integers", Integers)
```

Larger examples are the extensions for [TPC-H](https://github.com/dbdcx/dbdcx-tpch),
[Excel files](https://github.com/dbdcx/dbdcx-xlsx) and [Snowflake](https://github.com/dbdcx/snowflake).

## How A Table Function Runs

The host calls two functions of the extension: `describe` while it plans the query, and then `run`, which returns one
task after the other. For an author, that is a generator. A join of two inputs, in pseudocode:

```python
def run(metadata):
    build = Task(collect, consumes_input=1)
    yield build                                          # any number of workers, until input 1 ends
    table = build_hash_table(build.results)              # alone
    yield Task(probe, consumes_input=0, constant_state=table, produces_output=True)  # any number again

async def collect(state, worker):
    rows = []
    while batch := await worker.next_input():   # every batch is a morsel of one worker
        rows.extend(batch)
    return rows                                          # as bytes, through the host

async def probe(table, worker):
    while batch := await worker.next_input():
        await worker.emit_stream(table.join(batch))   # rows for the query, which the host takes when it returns
```

- **Nothing blocks.** What waits, e.g. for HTTP or a batch, returns to the host, which resumes it later. Until then it
  holds no thread.
- **The host decides the parallelism.** It can let more workers join a task, or take them back, while the task runs. On
  a single thread, one worker does everything.
- **Data go in as morsels and come out as results.** A worker asks the host for each batch, and the host takes the
  output from what it returns. A worker in the pipeline of its input is called once per batch, like an operator.
- **Morsels can be generated.** The morsels of a task can come from a morsel generator, which runs while the workers
  do, e.g. starts downloads and hands each over as it begins, while workers decode the ones before.
- **Scalar functions** have the same shape: one task, whose workers answer each batch of arguments with one column.

## Build And Test

The repository builds with [Bazel](https://bazel.build), which downloads the toolchains and the browsers. On Linux it
also needs an installed clang and lld, with the sanitizers (`libclang-rt-dev`) for the tests of the C++ SDK, and the
[libraries of WebKit](.github/actions/install-webkit-libraries) for the browser tests.

```
bazel test //...                                    # natively, and in Chromium, Firefox and WebKit
bazel build //packages/dbdcx-test-extensions/simple # an extension, a component in a .wasm file
bazel run //bazel:rustfmt                           # formats the Rust code
bazel run //bazel:clang_format                      # formats the C++ code
bazel run //bazel/compile_commands                  # compile_commands.json of the C++ code, for clangd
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

- The SDKs for Rust and C++ and two test hosts work, on Wasmtime and in browsers. They are no production hosts.
- An extension is a WebAssembly component, and every instance has a memory of its own (see
  [packaging](docs/design/packaging.md) and [concurrency](docs/design/concurrency.md)).
- Still missing: the manifest of extensions and its tools, CMake files for the C++ SDK, and SDKs for other languages.
