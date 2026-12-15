# dbdcx

dbdcx is an SDK for WebAssembly extensions of a SQL engine: scalar and table functions today, further capabilities
later. An extension is one WebAssembly component that native engines and browsers run. Its functions return one task
after the other, and the host decides how many workers each gets, on one thread or on many.

## An Extension

A table function in Rust that runs a query in a remote database over its HTTP API. The database splits the result
into parts and answers with their URLs. The morsel generator downloads the parts, four at a time, and hands each to the
workers as soon as it is there. As many workers as the host wants parse the parts into rows, while the next ones are
still on their way. It uses the `futures` crate for the downloads in flight:

```rust
use std::sync::Arc;

use dbdcx::Error;
use dbdcx::arrow_array::{ArrayRef, Int64Array, RecordBatch};
use dbdcx::arrow_buffer::Buffer;
use dbdcx::arrow_schema::{DataType, Field, Schema};
use dbdcx::functions::{Description, Function, HostContext, Metadata, MorselGenerator, Scheduler, Task, Worker};
use dbdcx::runtime::http::{Request, Response};
use futures::{StreamExt, stream};

/// The HTTP API of the remote database
const API: &str = "https://db.example.com/api";

/// `remote_query(sql)`: runs a query in a remote database and returns its result, a column of numbers. The database
/// splits the result into parts, which are downloaded while workers parse the ones before.
struct RemoteQuery;

impl Function for RemoteQuery {
    /// While the query is planned: the output columns
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("value", DataType::Int64, false)]))
    }

    /// While the query runs: submits the query, then schedules one task for its result
    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let request = Request {
            method: "POST".into(),
            url: format!("{API}/queries"),
            body: metadata.string_argument(0)?.into_bytes(),
            // The host adds the user's token, which the extension never sees
            secret: metadata.secret("token").ok_or("create a secret of type token")?,
            ..Request::default()
        };
        // The database answers with the URLs of the parts of the result, one per line
        let parts = checked(scheduler.http(request).await?)?;
        let mut task = Task::new(parse_part).consumes_morsels(download_parts, parts).produces_output();
        scheduler.schedule_task(&mut task).await
    }
}

/// The morsel generator of the task: downloads four parts at a time, and hands each over as soon as it is there. Their
/// URLs are signed, so they need no token.
async fn download_parts(urls: &Buffer, generator: &mut MorselGenerator) -> Result<(), Error> {
    let urls = std::str::from_utf8(urls).map_err(|_| "the URLs are no text")?;
    let host = generator.host();
    let mut parts = stream::iter(urls.lines()).map(|url| host.http(Request::get(url))).buffer_unordered(4);
    while let Some(part) = parts.next().await {
        generator.yield_morsel(checked(part?)?).await;
    }
    Ok(())
}

/// A worker of the task: as many as the host wants parse the parts, one number per line
async fn parse_part(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    while let Some(part) = worker.next_morsel().await? {
        let text = std::str::from_utf8(&part).map_err(|_| "a part is no text")?;
        let numbers = text.lines().map(str::parse::<i64>).collect::<Result<Vec<_>, _>>();
        let values = Arc::new(Int64Array::from(numbers.map_err(|_| "a line is no number")?)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("value", values)]).map_err(|e| Error::new(e.to_string()))?;
        worker.emit_rows(&batch).await?;
    }
    Ok(Vec::new())
}

/// The body of a successful response
fn checked(response: Response) -> Result<Vec<u8>, Error> {
    match response.status {
        200 => Ok(response.body),
        status => Err(Error::new(format!("the database answered with HTTP {status}"))),
    }
}

dbdcx::export! { table "remote_query" => RemoteQuery }
```

The same in C++:

```cpp
#include <charconv>
#include <dbdcx/functions.h>
#include <ranges>

using namespace dbdcx;

/// The HTTP API of the remote database
static const std::string API = "https://db.example.com/api";

/// The body of a successful response
static Result<Buffer> checked(const http::Response& response) {
    if (response.status != 200) return fail("the database answered with HTTP " + std::to_string(response.status));
    return response.body;
}

/// The morsel generator of the task: downloads four parts at a time, and hands each over as soon as it is there. Their
/// URLs are signed, so they need no token.
static Future<void> download_parts(const Buffer& urls, MorselGenerator& generator) {
    std::vector<std::string> pending;
    for (auto url : std::views::split(urls.text(), '\n'))
        if (!url.empty()) pending.emplace_back(std::string_view(url));
    FutureSet<http::Response> parts;
    for (size_t next = 0; next < pending.size() || !parts.empty();) {
        while (next < pending.size() && parts.size() < 4) parts.push(generator.http({.url = pending[next++]}));
        co_await generator.yield_morsel(co_await checked(*co_await parts.next()));
    }
}

/// A worker of the task: as many as the host wants parse the parts, one number per line
static Future<Buffer> parse_part(const Buffer&, Worker& worker) {
    while (auto part = co_await worker.next_morsel()) {
        ArrayBuilder batch(co_await make_schema({{"value", NANOARROW_TYPE_INT64, false}}));
        for (auto line : std::views::split(part->text(), '\n')) {
            if (line.empty()) continue;
            int64_t value = 0;
            auto [end, error] = std::from_chars(line.data(), line.data() + line.size(), value);
            if (error != std::errc() || end != line.data() + line.size()) co_await fail("a line is no number");
            batch.column(0).append(value);
        }
        co_await worker.emit_rows(co_await batch.finish());
    }
    co_return {};
}

/// `remote_query(sql)`: runs a query in a remote database and returns its result, a column of numbers. The database
/// splits the result into parts, which are downloaded while workers parse the ones before.
struct RemoteQuery {
    /// While the query is planned: the output columns
    static Future<Description> describe_call(const Metadata&, const HostContext&) {
        co_return co_await Description::from_fields({{"value", NANOARROW_TYPE_INT64, false}});
    }

    /// While the query runs: submits the query, then schedules one task for its result
    static TaskGenerator run(const Metadata& metadata, Scheduler& scheduler) {
        auto token = metadata.secret("token");
        if (!token) co_await fail("create a secret of type token");
        auto sql = co_await metadata.string_argument(0);
        // The host adds the user's token, which the extension never sees
        http::Request request{.method = "POST", .url = API + "/queries", .body = sql, .secret = *token};
        auto response = co_await scheduler.http(std::move(request));
        // The database answers with the URLs of the parts of the result, one per line
        auto parts = co_await checked(response);
        co_yield Task(parse_part).consumes_morsels(download_parts, parts).produces_output();
    }
};

DBDCX_TABLE("remote_query", RemoteQuery)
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
  output from what it returns. A worker in the pipeline of its input works like an operator.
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
