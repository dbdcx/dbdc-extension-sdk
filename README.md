# dbdcx

dbdcx is an SDK for WebAssembly extensions of a SQL engine: scalar and table functions today, further capabilities
later. An extension is one WebAssembly component that native engines and browsers run. Its functions return one task
after the other, and the host decides how many workers each gets, on one thread or on many.

## An Extension

A table function in C++ that runs a query in a remote database. The database answers with the URLs of the parts of the
result, Arrow streams. A morsel generator downloads them, and as many workers as the host wants process those that are
there. It logs every download for those who run the host:

```cpp
#include <dbdcx/functions.h>
#include <format>
#include <sstream>

using namespace dbdcx;

/// The morsel generator: downloads one part after the other
static Future<void> download_parts(const Buffer& urls, MorselGenerator& generator) {
    std::istringstream lines{std::string(urls.text())};
    for (std::string url; std::getline(lines, url);) {
        auto part = co_await generator.http({.url = url});
        log::trace("part-downloaded", std::format(R"({{"url": "{}", "bytes": {}}})", url, part.body.size()));
        co_await generator.yield_morsel(part.body);
    }
}

/// What the extension does with a part, an Arrow stream, e.g. convert its types; here nothing
static Buffer process(Buffer part) { return part; }

/// A worker: as many as the host wants process the parts that are there, while the next ones download
static Future<Buffer> process_parts(const Buffer&, Worker& worker) {
    while (auto part = co_await worker.next_morsel()) co_await worker.emit_stream(process(*part));
    co_return {};
}

/// `remote_query(sql)`: runs a query in a remote database, whose result comes in parts
struct RemoteQuery {
    /// While the query is planned: the output columns
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::from_fields({{"value", NANOARROW_TYPE_INT64, false}});
    }

    /// While the query runs: submits the query, and schedules a task for the parts of its result
    static TaskGenerator run(const Metadata& metadata, Scheduler& scheduler) {
        auto sql = co_await metadata.string_argument(0);
        auto urls = co_await scheduler.http({.method = "POST", .url = "https://example.dbdc.dev/queries", .body = sql});
        co_yield Task(process_parts).consumes_morsels(download_parts, urls.body).produces_output();  // one URL per line
    }
};

DBDCX_TABLE("remote_query", RemoteQuery)
```

The same in Rust:

```rust
use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::arrow_schema::{DataType, Field, Schema};
use dbdcx::functions::{Description, Function, HostContext, Metadata, MorselGenerator, Scheduler, Task, Worker};
use dbdcx::runtime::http::Request;
use dbdcx::runtime::logging::{Level, log};

/// `remote_query(sql)`: runs a query in a remote database, whose result comes in parts
struct RemoteQuery;

impl Function for RemoteQuery {
    /// While the query is planned: the output columns
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("value", DataType::Int64, false)]))
    }

    /// While the query runs: submits the query, and schedules a task for the parts of its result
    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let query = Request {
            method: "POST".into(),
            url: "https://example.dbdc.dev/queries".into(),
            body: metadata.string_argument(0)?.into_bytes(),
            ..Request::default()
        };
        let urls = scheduler.http(query).await?.body; // one URL per line
        let task = Task::new(process_parts).consumes_morsels(download_parts, urls).produces_output();
        scheduler.schedule_task(task).await?;
        Ok(())
    }
}

/// The morsel generator: downloads one part after the other
async fn download_parts(urls: &Buffer, generator: &mut MorselGenerator) -> Result<(), Error> {
    for url in String::from_utf8_lossy(urls).lines() {
        let part = generator.http(Request::get(url)).await?.body;
        log(Level::Trace, "part-downloaded", &format!(r#"{{"url": "{url}", "bytes": {}}}"#, part.len()));
        generator.yield_morsel(part).await;
    }
    Ok(())
}

/// A worker: as many as the host wants process the parts that are there, while the next ones download
async fn process_parts(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    while let Some(part) = worker.next_morsel().await? {
        worker.emit_stream(process(&part)).await?;
    }
    Ok(Vec::new())
}

/// What the extension does with a part, an Arrow stream, e.g. convert its types; here nothing
fn process(part: &[u8]) -> Vec<u8> {
    part.to_vec()
}

dbdcx::export! { table "remote_query" => RemoteQuery }
```

Next to the code, `dbdcx.yaml` declares the extension: its name, title, description, version, functions and
examples of them. The build writes it into the file, the manifest that hosts and the registry read, and fails if its
functions are not those that the code registers ([packaging](docs/design/packaging.md)):

```yaml
name: remote
title: Remote Queries
description: Runs queries on a remote server.
version: 0.1.0

functions:
  - name: remote_query
    kind: table
    description: Runs a query and returns its result.
    parameters:
      - name: sql
        type: varchar
```

Larger examples are the extensions for [TPC-H](https://github.com/dbdcx/dbdcx-tpch),
[Excel files](https://github.com/dbdcx/dbdcx-excel) and [Snowflake](https://github.com/dbdcx/dbdcx-snowflake).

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
  output from what it returns. A worker in the pipeline of its input works like an operator.
- **Morsels can be generated.** The morsels of a task can come from a morsel generator, which runs while the workers
  do, e.g. starts downloads and hands each over as it begins, while workers decode the ones before.
- **Scalar functions** have the same shape: one task, whose workers answer each batch of arguments with one column.

### Query Federation

A table function such as `remote_query` can act as a federation driver. It takes SQL as its first argument,
executes it on a remote system and returns the rows to the host. The function runs the query the same way
whether the user wrote the SQL or the host generated it.

To generate SQL, the host asks the function's planner to describe remote tables and queries. The planner returns
the output schema, the SQL dialect and, for a table, its resolved name. The planner also identifies the arguments
that must match, such as the connection URL and credentials. If the targets match, the host can ask the remote
system to join two tables and transfer only the result.

See the [C++](packages/dbdcx-test-extensions/cpp/federation.cc) and
[Rust](packages/dbdcx-test-extensions/federation/src/lib.rs) examples.

## Build And Test

The repository builds with [Bazel](https://bazel.build), which downloads the toolchains and the browsers. On Linux it
also needs an installed clang and lld, with the sanitizers (`libclang-rt-dev`) for the tests of the C++ SDK, and the
[libraries of WebKit](bazel/install_webkit_libraries.sh) for the browser tests.

```
bazel test //...                                    # natively, and in Chromium, Firefox and WebKit
bazel build //packages/dbdcx-test-extensions/simple # an extension, a component in a .wasm file
bazel run //bazel:rustfmt                           # formats the Rust code
bazel run //bazel:clang_format                      # formats the C++ code
bazel run //bazel/compile_commands                  # compile_commands.json of the C++ code, for clangd
```

[`dbdcx-driver`](packages/dbdcx-driver/README.md) runs a component under LLDB, with local fixtures
from the command line or callbacks from Rust and C++.

[Architecture](docs/design/architecture.md) explains how extensions in other repositories use the SDK.

## Resolving Guest Stack Frames

Build with `-c dbg` to include DWARF in C++ and Rust extensions. Set `split_debug = True` on `dbdcx_cc` or
`dbdcx_rust` to remove DWARF before packaging. Request the `dbdcx_core` output group to keep the original linked
module. Archive it with the SHA-256 of the component you register.

```sh
bazel build -c dbg --output_groups=+dbdcx_core //packages/dbdcx-test-extensions/cpp:simple
bazel cquery -c dbg --output_groups=dbdcx_core --output=files //packages/dbdcx-test-extensions/cpp:simple
```

Use the core module for frames in the extension's own code. A function index and offset are local to one core module.
The WASI adapter has separate indices. Keep debug artifacts private because they may contain source paths and names.

For a native Hyper `wasm-udf-trap` event, find the `code` section containing the frame's `component-offset` in
`wasm-tools objdump extension.wasm`. Subtract that section's start and add the start of `code` from
`wasm-tools objdump guest-core.wasm`. Pass the resulting byte offset to the WASI SDK's `llvm-addr2line` to
resolve the frame against the original linked module.

```sh
# Example with component-offset 429815 and code starting at 14141 and 10020, respectively
llvm-addr2line -C -f -e guest-core.wasm "$(printf '0x%x' "$((429815 - 14141 + 10020))")"
```

## Documentation

| | |
| --- | --- |
| Interfaces (WIT) | [runtime](spec/current/runtime/runtime.wit), [functions](spec/current/functions/functions.wit) |
| Contracts between host and extension | [runtime](docs/contract/runtime/v0.2.0.md), [functions](docs/contract/functions/v0.2.0.md) |
| Design | [architecture](docs/design/architecture.md), [concurrency](docs/design/concurrency.md), [flows](docs/design/flows.md), [packaging](docs/design/packaging.md), [publishing](docs/design/publishing.md), [versioning](docs/design/versioning.md) |

## Status

Experimental: the interfaces still change, and hosts and extensions have to be updated together.

- The SDKs for Rust and C++ and two test hosts work, on Wasmtime and in browsers. They are no production hosts.
- An extension is a WebAssembly component, and every instance has a memory of its own (see
  [packaging](docs/design/packaging.md) and [concurrency](docs/design/concurrency.md)).
- Still missing: the manifest of extensions and its tools, CMake files for the C++ SDK, and SDKs for other languages.
