# dbdcx

dbdcx is an SDK for WebAssembly extensions of a SQL engine: scalar and table functions today, further capabilities
later. An extension is a core Wasm module with a manifest, which native engines and browsers run. A function is a
coroutine that can spawn tasks; the host decides how many run at the same time, on one thread or on many.

## How A Table Function Runs

The host calls two functions through typed resources, which are WIT interfaces
([`spec/functions/functions.wit`](spec/functions/functions.wit)): `describe` while it plans the query, and `run`. In
`run`, the extension asks for batches of its inputs, gives output and spawns tasks, which can do the same. Whatever
waits returns, and the host continues it with its `-resume`, so it holds no thread. The [functions
contract](docs/contract/functions/v0.1.0.md) has the exact rules.

A join of two inputs, as an extension would write it:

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

The host runs `run` and the tasks on as many threads as it wants, also on a single one, where they take turns whenever
one waits. A scalar function has the same shape: its tasks answer each batch of arguments with one column.
