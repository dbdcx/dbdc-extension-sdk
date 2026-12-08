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
        P->>R: planner: describe-resume, on any instance
    end
    R-->>P: done(Description {schema, inputs, metrics, plan_data})
    P->>R: drop the planner
    P->>P: plan the query with the schema and the input modes
    P->>E: plan, with plan_data
    E->>R: executor(Metadata + plan_data): prepare
    R-->>E: done
```

## A Call Site Starts

The metadata travels once more, to the `executor`, now with the plan data; the guest copies what it keeps, the host
frees them when `prepare` ended. Creating a resource returns its handle at once. Every `prepare` may wait on HTTP or
yield; the diagram shows it once, for the executor.

```mermaid
sequenceDiagram
    participant H as Host
    participant M as Shared heap
    participant R as Runtime (instance 0)
    H->>R: heap: alloc(n)
    H->>M: write Metadata (name, kind, arguments) and Arrow parts (scalar arguments, settings, schemas)
    H->>R: executor: constructor(metadata)
    R->>H: [resource-new]executor(address) → handle
    R-->>H: handle
    H->>R: executor: prepare
    R->>M: parse Metadata, decode Arrow settings and constants
    opt the function loads something, e.g. a model
        R-->>H: waiting(http request)
        Note over H: sends the request, keeps the metadata
        H->>R: executor: prepare-resume, on any instance
    end
    R-->>H: done
    H->>R: heap: free(metadata)
    H->>R: executor: begin-work
    R-->>H: done(work step, label, emits, serial), or done(none)
    H->>M: read the result, then free it with cabi_post
    H->>R: work-step: prepare(locals)
    R-->>H: done
    H->>R: work-step: create-local(index), then its prepare
    R-->>H: done
```

## An Input Morsel With Output

The input's pipeline calls `consume` when a batch arrives. The batch goes into the local's input buffer, the guest
decodes it in place, builds an output stream in its own memory and offers it. The host copies the output before it
resumes; the guest frees it afterwards. The report closes the morsel.

```mermaid
sequenceDiagram
    participant H as Host
    participant M as Shared heap
    participant R as Runtime
    H->>R: input-step-local: reserve(n)
    R-->>H: the local's input buffer
    H->>M: write the batch (Arrow IPC stream)
    H->>R: input-step-local: consume(buffer)
    R->>M: decode the batch in place (borrowed views)
    R->>M: build an output stream (Arrow IPC)
    R-->>H: output(buffer)
    H->>M: copy the output, pass it downstream
    H->>R: input-step-local: consume-resume
    R->>M: free the output
    R-->>H: done(report {progress, metrics, status})
    H->>M: read the report, then free it with cabi_post
    Note over H,M: the input buffer is the local's again: the next batch reuses it
```

## Instances

The owner initializes the heap once; every further instance attaches to a thread reserved by the owner and gets its
own stack, TLS and yield flag. Any instance can then run any call.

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
    H->>N: heap: yield-flag()
    Note over H,N: ... calls ...
    H->>N: wasi_thread_start(thread id, start_argument)
    H->>O: dbdcx_thread_join(thread handle)
```

## A Call Site: Steps And Morsels

A table function is made of steps, each parallel inside. The input steps belong to the pipelines of the
plan, whose threads call `consume` as batches arrive; `finish` of a step names at most one next work step; `begin-work`
begins the final chain once every input is done. `finish` runs on the success path, dropping always. Everything in the
diagram may wait, except creating and dropping.

```mermaid
flowchart TD
    executor[executor: prepare] --> breaking
    subgraph inputs [input steps, planned by the host]
        breaking[breaking inputs, possibly in parallel] --> pipelined[pipelined inputs]
        subgraph input [one input step]
            inputstep[input-step: prepare] --> inputlocal[input-step-local × n: prepare]
            inputlocal --> consume[reserve, consume batch]
            consume --> consume
            consume -- input exhausted --> inputfinish[input-step-local: finish, drop]
            inputfinish --> inputend[input-step: finish → work step?, drop]
        end
    end
    pipelined --> first[executor: begin-work → work step?]
    first -- work step --> workstep
    subgraph one [one work step]
        workstep[work-step: prepare] --> worklocal[work-step-local × n: prepare]
        worklocal --> work[work]
        work -- more --> work
        work -- done --> workfinish[work-step-local: finish, drop]
        workfinish --> workend[work-step: finish → work step?, drop]
    end
    workend -- next work step --> workstep
    workend -- none --> dropped[drop the executor]
    first -- none --> dropped
```

The work steps that follow an input step, its tail, run like those of `begin-work`.

## A Call That Waits

A function that waits returns: the instance is free, what the function keeps is in the heap, and its `-resume` continues
it on any instance. The diagram shows a morsel. `describe`, `prepare`, `begin-work` and `finish` of a step have the same
states without Output. A call that waits for several things is resumed when the first is ready. The functions contract
has the full sequence of a table function.

```mermaid
stateDiagram-v2
    [*] --> Running: work
    Running --> Output: output(buffer)
    Running --> Http: waiting(http)
    Running --> Source: waiting(external-source)
    Running --> Yielded: waiting(turn), after the yield flag
    Output --> Running: host took the output → work-resume (any instance)
    Http --> Running: request ready → work-resume (any instance)
    Source --> Running: bytes there → work-resume (any instance)
    Yielded --> Running: rescheduled → work-resume (any instance)
    Output --> Canceled: local dropped
    Http --> Canceled: local dropped
    Source --> Canceled: local dropped
    Yielded --> Canceled: local dropped
    Running --> [*]: more(report), done(report) or failed
    Canceled --> [*]
```

## Preemption

A call that never returns is handled in three levels (runtime contract, Scheduling).

```mermaid
stateDiagram-v2
    [*] --> Running
    Running --> Soft: time slice over
    Soft --> Waiting: guest checks the yield flag → waiting(turn)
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
    H->>R: executor(Metadata: argument 0 is {binding 7, sources: [report.xlsx]}): prepare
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
