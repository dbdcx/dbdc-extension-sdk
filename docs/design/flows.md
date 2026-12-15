# Flows

Representative data flows during execution, from the contracts ([runtime](../contract/runtime/v0.1.0.md),
[functions](../contract/functions/v0.1.0.md)) and of the test hosts. GitHub renders the diagrams; they are Mermaid.

## A Call Is Planned

While the database plans the query, `describe` returns the output schema of the call. A function that infers its schema
from the data waits on HTTP here. The plan data travels with the plan, as bytes, to the `executor`, possibly in another
runtime.

```mermaid
sequenceDiagram
    participant P as Planner of the host
    participant R as Runtime
    participant E as Execution of the host
    P->>R: planner(Metadata): describe
    opt the schema depends on the data, e.g. a file header
        R-->>P: waiting(http request)
        Note over P: sends the request, keeps the metadata
        P->>R: planner: describe-resume
    end
    R-->>P: done(Description {schema, inputs, metrics, plan_data})
    P->>R: drop the planner
    P->>P: plan the query with the schema and the input modes
    P->>E: plan, with plan_data
    E->>R: executor(Metadata + plan_data): run
```

## A Call Runs

The metadata travel once more, to the `executor`, now with the plan data; the guest copies what it keeps, the host frees
them with the executor. The executor returns one task after the other. It is one coroutine: whatever it waits for, it
returns, and the host resumes it.

```mermaid
sequenceDiagram
    participant H as Host
    participant M as Memory of the main instance
    participant R as Main instance
    H->>R: heap: alloc(n)
    H->>M: write Metadata (name, arguments, settings) and Arrow parts
    H->>R: executor: constructor(metadata)
    R->>H: [resource-new]executor(address) → handle
    R-->>H: handle
    H->>R: executor: run
    opt the function loads something, e.g. a model
        R-->>H: waiting(http request)
        Note over H: sends the request
        H->>R: executor: run-resume
    end
    loop until there are no more tasks
        R-->>H: task(body, state, work, produces-output, max-workers)
        Note over H: workers do the work, see A Task
        H->>R: heap: alloc(n), write the results of the workers
        H->>R: executor: run-resume
        R->>H: tasks.take-result → buffer, for each of them
    end
    R-->>H: done
    H->>R: drop the executor, heap: free(metadata)
```

## A Task

The host creates workers on the instances that it chooses, as long as there is work that nobody took. The morsels come
from the morsel generator of the task, which the host calls when workers wait for more than it has. Between its calls,
its downloads go on.

```mermaid
sequenceDiagram
    participant H as Host
    participant G as Morsel generator
    participant A as Instance A
    participant B as Instance B
    H->>G: morsel-generator: constructor(body, state), run
    G->>H: http.start → 1, http.start → 2
    G-->>H: waiting(http 1, http 2)
    H->>A: heap: alloc(n), write the state
    H->>A: worker: constructor(body, state), run
    A-->>H: waiting(morsel)
    Note over H: request 1 is there
    H->>G: run-resume
    G-->>H: morsel(1)
    H->>A: heap: alloc(n), write morsel 1
    H->>A: worker: consume(morsel 1)
    Note over H: a thread is free: another worker joins
    H->>B: the same; the generator hands morsel 2 over, it starts request 3
    H->>G: run-resume, when request 3 is there
    G-->>H: morsel(3)
    H->>A: worker: consume(morsel 3)
    H->>G: run-resume
    G-->>H: done
    Note over H: copies the morsels it needed, drops the generator
    H->>B: worker: consume(none)
    B-->>H: done(result)
    Note over H: copies the result, drops the worker
    H->>A: worker: consume(none)
    A-->>H: done(result)
    Note over H: no work and no workers are left: the task is finished
```

## A Batch And Its Output

A worker of a task that reads an input waits for a morsel, which is a batch of the input. The host writes it into the
memory of the instance and consumes it into the worker, which decodes it in place. The worker returns its output in its
own memory: the host can pass it on without a copy, because it does not change until the host calls the worker again.
With the output, the worker says what it waits for next, so a worker that answers every batch needs one call per batch,
like an operator in the pipeline.

```mermaid
sequenceDiagram
    participant H as Host
    participant M as Memory of the instance
    participant R as Worker
    R-->>H: waiting(morsel)
    Note over H: takes a batch of the input's pipeline
    H->>M: heap: alloc(n), write the batch (Arrow IPC stream)
    H->>R: consume(batch)
    R->>M: decode the batch in place, build an output stream
    R-->>H: output(stream, waiting: morsel)
    H->>M: pass the output downstream
    Note over H: takes the next batch
    H->>M: heap: alloc(n), write the batch
    H->>R: consume(batch)
    R->>M: free the last output
```

## Instances

The owner initializes the heap once; every further instance attaches to a thread reserved by the owner and gets its
own stack and TLS. A coroutine stays on the instance where it began. Once every instance has a memory of its own, the
attach goes away (see [concurrency](concurrency.md)).

```mermaid
sequenceDiagram
    participant H as Host
    participant O as Owner instance
    participant N as New instance
    H->>O: dbdcx_thread_create(stack_bytes)
    O->>H: wasi.thread-spawn(start_argument)
    H-->>O: thread id
    O-->>H: thread handle
    H->>N: instantiate on the shared memory (data initialized once, not again)
    H->>N: dbdcx_thread_attach(start_argument)
    Note over N: stack pointer and TLS of the reserved thread
    Note over H,N: ... calls ...
    H->>N: wasi_thread_start(thread id, start_argument)
    H->>O: dbdcx_thread_join(thread handle)
```

## A Table Function: One Task After The Other

What a function does is its own code. This is a join: workers do the tasks, and the code of the executor between them
runs alone. Any part may wait.

```mermaid
flowchart TD
    run[executor: run] --> build
    subgraph build [read the breaking input 1]
        b1[worker: collect] & b2[worker: collect] & b3[worker: collect]
    end
    build -- results --> merge[executor: build the hash table, the state of the next task]
    merge --> probe
    subgraph probe [read the pipelined input 0]
        p1[worker: probe, emit] & p2[worker: probe, emit] & p3[worker: probe, emit]
    end
    probe --> done[executor: done]
```

The host decides how many workers each task has, and can change that while they work. On one thread, one worker reads
the whole input.

## A Call That Waits

A function that waits returns: its instance is free for others, what the function keeps is in the heap, and its
`-resume` continues it on the same instance, on any thread. All reasons to wait work alike.

```mermaid
stateDiagram-v2
    [*] --> Running: describe or run
    Running --> Waiting: waiting(reasons)
    Waiting --> Running: one reason is gone → -resume
    Waiting --> Canceled: dropped
    Running --> [*]: done or failed
    Canceled --> [*]
```

## Preemption

A call that never returns is handled in three levels (runtime contract, Scheduling).

```mermaid
stateDiagram-v2
    [*] --> Running
    Running --> Soft: time slice over
    Soft --> Waiting: guest asks should-yield → waiting(turn)
    Soft --> Hard: grace period over
    Hard --> Parked: epoch tick parks the call (same instance)
    Parked --> Running: resumed before new calls start
    Parked --> Kill: deadline
    Running --> Kill: deadline
    Kill --> [*]: trap, discard the runtime and its memory
    Waiting --> [*]
```

## HTTP With A Secret

The extension names a secret binding; the host resolves the user's secret and adds the credentials. The values never
enter guest memory.

```mermaid
sequenceDiagram
    participant R as Runtime
    participant H as Host
    participant S as Secrets of the host
    participant API as https://api.example.com
    R->>H: http.start(binding 3, GET https://api.example.com/v1/items)
    H->>S: binding 3 → secret of type ext.api_key, longest scope match for the URL
    S-->>H: secret "team_key", scope https://api.example.com/v1/
    H->>H: URL within scope and granted origins
    H->>API: GET /v1/items, Authorization: Bearer ••••
    H-->>R: request id
    R-->>H: the call returns waiting(http request)
    API-->>H: 200
    H->>R: the function's -resume
    R->>H: http.get-response, http.read-body, http.close
```

## An External Source

The user names the file in the call; the host resolves it and keeps the credentials. The extension sees a binding and a
path without credentials, and reads ranges.

```mermaid
sequenceDiagram
    participant R as Runtime
    participant H as Host
    participant S as s3://bucket/report.xlsx
    H->>R: executor(Metadata: argument 0 is {binding 7, sources: [report.xlsx]})
    R->>H: open-random-reader(7, 0) → random-reader
    R->>H: random-reader.opened() → pending
    R-->>H: the call returns waiting(external-source random-reader)
    H->>S: HEAD, signed, or from the cache
    S-->>H: exists
    H->>R: the function's -resume
    R->>H: random-reader.opened() → open
    R->>H: random-reader.start-read(offset, length) → pending-read
    H->>S: GET with a range, signed, or from the cache
    R->>H: pending-read.get(empty buffer) → pending
    R-->>H: the call returns waiting(external-source pending-read)
    S-->>H: bytes
    H->>R: the function's -resume
    R->>H: pending-read.get(empty buffer) → too-small(n)
    R->>H: pending-read.get(buffer of n bytes) → read(n)
    R->>H: drop the pending-read
```

## The Test Hosts

The same host core runs natively and in browsers, on the same extension module. Natively each wasmtime instance is
called on a blocking thread; in a browser the host core is a WebAssembly module in the host worker, and each instance
of the extension runs in an instance worker of its own.

```mermaid
flowchart LR
    ext[(Extension module<br/>dbdcx-test-extensions)]
    subgraph native [Native test host]
        core1[dbdcx-test-core<br/>scheduler coroutine] -- calls in parallel --> wt[wasmtime instances<br/>blocking threads, shared memory]
        core1 --> tokio[HTTP on tokio]
    end
    subgraph browser [Browser test page]
        mocha[Mocha in the page] -- scenarios --> hw
        subgraph hw [Host worker]
            core2[host module: dbdcx-test-core<br/>compiled to wasm32] --> engine[engine.ts]
            core2 --> fetch[HTTP through fetch]
        end
        engine -- calls as messages --> iw[Instance workers<br/>one per instance, shared WebAssembly.Memory]
        iw -- host functions: message + Atomics.wait --> engine
    end
    ext --> wt
    ext --> iw
```
