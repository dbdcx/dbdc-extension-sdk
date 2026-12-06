# Flows

Representative data flows during execution, from the contracts ([worker](../contract/worker/v0.1.0.md),
[functions](../contract/functions/v0.1.0.md)) and of the test hosts. GitHub renders the diagrams; they are Mermaid.

## Where The Bytes Live

Everything crosses between host and worker through the shared heap. Who allocates a region also decides when it is
released; the host never frees what the guest keeps, and the guest never frees what the host owns.

```mermaid
flowchart LR
    subgraph heap [Shared heap of the worker]
        meta[Operation input<br/>Metadata FlatBuffer + Arrow parts]
        input[Input buffer of a local<br/>one Arrow IPC stream]
        record[Result record<br/>one per instance, 16 bytes]
        output[Offered output<br/>Arrow IPC stream]
        payload[Terminal payload<br/>Step, Description, error text]
        report[Report buffer<br/>one per local]
        flag[Yield flag<br/>one per instance]
        state[Shared and local state<br/>suspended futures]
    end
    host((Host))
    guest((Worker))
    host -- "alloc, write, free after the operation" --> meta
    host -- "dbdcx_worker_input, write" --> input
    host -- "read after every step" --> record
    host -- "copy at -1" --> output
    host -- "copy, then dbdcx_worker_free" --> payload
    host -- "read at morsel boundaries" --> report
    host -- "write 0 or 1" --> flag
    guest -- "parse, copy what it keeps" --> meta
    guest -- "decode, borrowed until the morsel ends" --> input
    guest -- "write on every step" --> record
    guest -- "keeps until resume or cancel" --> output
    guest -- "allocates" --> payload
    guest -- "rewrites, valid until the next operation" --> report
    guest -- "atomic load" --> flag
    guest -- "owns" --> state
```

## A Call Site Starts

The metadata travels once, to `setup-query`; the guest copies what it keeps, the host frees the input when the step
returns. Handles and steps come back through the result record; the host tells each step and local what it knows in
`StepSetup` and `LocalSetup`.

```mermaid
sequenceDiagram
    participant H as Host
    participant M as Shared heap
    participant W as Worker (instance 0)
    H->>W: dbdcx_worker_alloc(n)
    H->>M: write Metadata (name, kind, arguments; Arrow: scalar arguments, settings, schemas)
    H->>W: step(setup-query, input = metadata)
    W->>M: parse Metadata, decode Arrow settings and constants
    W->>M: query state, registered under a handle
    W-->>H: 0, record.value = query handle
    H->>W: dbdcx_worker_free(metadata)
    H->>W: step(start, query)
    W->>M: Step FlatBuffer as terminal payload (or none)
    W-->>H: 0, record = {payload, length}
    H->>M: copy Step
    H->>W: dbdcx_worker_free(payload)
    H->>W: step(setup-step, query, input = StepSetup {work, step, parallelism})
    W-->>H: 0, record.value = step handle
    H->>W: step(setup-local, step, input = LocalSetup {index})
    W-->>H: 0, record.value = local handle
```

## An Input Morsel With Output

A batch goes into the local's input buffer, the guest decodes it in place, builds an output stream in its own memory
and offers it. The host copies the output before it resumes; the guest frees it afterwards. The report closes the
morsel.

```mermaid
sequenceDiagram
    participant H as Host
    participant M as Shared heap
    participant W as Worker
    H->>W: dbdcx_worker_input(local, n)
    W-->>H: offset of the local's input buffer
    H->>M: write the batch (Arrow IPC stream)
    H->>W: step(consume, local, offset, n)
    W->>M: decode the batch in place (borrowed views)
    W->>M: build an output stream (Arrow IPC)
    W-->>H: -1, record = {output offset, length, continuation}
    H->>M: copy the output, pass it downstream
    H->>W: step(resume, continuation)
    W->>M: free the output, write the report (progress, metrics, status)
    W-->>H: 0, record.report = report offset
    H->>M: read the report
    Note over H,M: the input buffer is the local's again: the next batch reuses it
```

## Instances

The owner initializes the heap once; every further instance attaches to a thread reserved by the owner and gets its
own stack, TLS and yield flag. Any instance can then run any step.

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
    H->>N: dbdcx_worker_yield_flag()
    Note over H,N: ... steps ...
    H->>N: wasi_thread_start(thread id, start_argument)
    H->>O: dbdcx_thread_join(thread handle)
```

## A Call Site: Steps And Morsels

A function is an operator made of steps, each parallel inside. The host runs the input steps of its plan; each step's
`finish-step` names at most one next work step; `start` begins the final chain once every input is done. `finish-*`
runs on the success path, `destroy-*` always.

```mermaid
flowchart TD
    query[setup-query] --> inputs
    subgraph inputs [input steps, planned by the host]
        breaking[breaking inputs, possibly in parallel] --> pipelined[pipelined input]
    end
    inputs --> start[start → step?]
    start -- step --> setupstep
    subgraph one [one step]
        setupstep[setup-step] --> locals[setup-local × n]
        locals --> morsels{input step?}
        morsels -- yes --> consume[consume batch]
        morsels -- no --> work[work → report]
        consume --> consume
        work -- more --> work
        consume -- input exhausted --> finishlocal[finish-local, destroy-local]
        work -- done --> finishlocal
        finishlocal --> finishstep[finish-step → next step?]
        finishstep --> destroystep[destroy-step]
    end
    destroystep -- next step --> setupstep
    destroystep -- none --> destroy[destroy-query]
    start -- none --> destroy
```

## A Morsel That Suspends

Every suspension returns from the step: the instance is free, the morsel's state is a future in the heap, and the
continuation resumes on any instance. The functions contract has the full sequence of a table function.

```mermaid
stateDiagram-v2
    [*] --> Running: step(work)
    Running --> Output: -1 output offered
    Running --> Http: -2 waiting on HTTP
    Running --> Yielded: -3 yield flag
    Output --> Running: host took the output → resume (any instance)
    Http --> Running: request ready → resume (any instance)
    Yielded --> Running: rescheduled → resume (any instance)
    Output --> Canceled: cancel
    Http --> Canceled: cancel
    Yielded --> Canceled: cancel
    Running --> [*]: 0 report
    Canceled --> [*]
```

## Preemption

A step that never suspends is handled in three levels (worker contract, Scheduling).

```mermaid
stateDiagram-v2
    [*] --> Running
    Running --> Soft: time slice over
    Soft --> Suspended: guest checks the yield flag → -3
    Soft --> Hard: grace period over
    Hard --> Parked: epoch tick parks the step (same instance)
    Parked --> Running: resumed before new steps start
    Parked --> Kill: deadline
    Running --> Kill: deadline
    Kill --> [*]: trap, discard the worker and its memory
    Suspended --> [*]
```

## HTTP With A Secret

The worker names a secret binding; the host resolves the user's secret and adds the credentials. The values never
enter guest memory.

```mermaid
sequenceDiagram
    participant W as Worker
    participant H as Host
    participant S as Secrets of the host
    participant API as https://api.example.com
    W->>H: http.start(binding 3, GET https://api.example.com/v1/items)
    H->>S: binding 3 → secret of type ext.api_key, longest scope match for the URL
    S-->>H: secret "team_key", scope https://api.example.com/v1/
    H->>H: URL within scope and granted origins
    H->>API: GET /v1/items, Authorization: Bearer ••••
    H-->>W: request id
    W-->>H: step returns -2
    API-->>H: 200
    H->>W: resume: ready, take_response, read_body
```

## The Test Hosts

The same host core runs natively and in browsers, on the same extension module. Natively each wasmtime instance is
called on a blocking thread; in a browser the host core is a WebAssembly module in the host worker, and each instance
of the extension runs in an instance worker of its own.

```mermaid
flowchart LR
    ext[(Extension module<br/>dbdcx-test-extensions)]
    subgraph native [Native test host]
        core1[dbdcx-test-core<br/>scheduler coroutine] -- steps in parallel --> wt[wasmtime instances<br/>blocking threads, shared memory]
        core1 --> tokio[HTTP on tokio]
    end
    subgraph browser [Browser test page]
        mocha[Mocha in the page] -- scenarios --> hw
        subgraph hw [Host worker]
            core2[host module: dbdcx-test-core<br/>compiled to wasm32] --> engine[engine.ts]
            core2 --> fetch[HTTP through fetch]
        end
        engine -- steps as messages --> iw[Instance workers<br/>one per instance, shared WebAssembly.Memory]
        iw -- HTTP imports: message + Atomics.wait --> engine
    end
    ext --> wt
    ext --> iw
```
