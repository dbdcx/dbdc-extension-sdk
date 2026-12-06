# Flows

Representative data flows during execution, from the contracts ([worker](../contract/worker/v0.1.0.md),
[functions](../contract/functions/v0.1.0.md)) and of the test hosts. GitHub renders the diagrams; they are Mermaid.

## A Call Is Planned

While the database plans the query, `describe-call` returns the output schema of the call. A function that infers its
schema from the data waits on HTTP here. The plan data travels with the plan, as bytes, to `prepare-query`, possibly in
another worker.

```mermaid
sequenceDiagram
    participant P as Planner of the host
    participant W as Worker
    participant E as Execution of the host
    P->>W: step(describe-call, input = Metadata)
    opt the schema depends on the data, e.g. a file header
        W-->>P: -2, record = {request, continuation}
        Note over P: sends the request, keeps the metadata
        P->>W: step(resume, continuation), on any instance
    end
    W-->>P: 0, Description {schema, inputs, metrics, plan_data}
    P->>P: plan the query with the schema and the input modes
    P->>E: plan, with plan_data
    E->>W: step(prepare-query, input = Metadata + plan_data)
    W-->>E: 0, query handle
```

## A Call Site Starts

The metadata travels once more, to `prepare-query`, now with the plan data; the guest copies what it keeps, the host
frees the input when the operation ended. Handles and steps come back through the result record; the host tells each
step and local what it knows in `StepSetup` and `LocalStepSetup`. Every prepare operation may wait on HTTP or yield
before it returns its handle; the diagram shows it once, for the query state.

```mermaid
sequenceDiagram
    participant H as Host
    participant M as Shared heap
    participant W as Worker (instance 0)
    H->>W: dbdcx_worker_alloc(n)
    H->>M: write Metadata (name, kind, arguments) and Arrow parts (scalar arguments, settings, schemas)
    H->>W: step(prepare-query, input = metadata)
    W->>M: parse Metadata, decode Arrow settings and constants
    opt the function loads something, e.g. a model
        W-->>H: -2, record = {request, continuation}
        Note over H: sends the request, keeps the metadata
        H->>W: step(resume, continuation), on any instance
    end
    W->>M: query state, registered under a handle
    W-->>H: 0, record.value = query handle
    H->>W: dbdcx_worker_free(metadata)
    H->>W: step(begin-work, query)
    W->>M: Step FlatBuffer as terminal payload (or none)
    W-->>H: 0, record = {payload, length}
    H->>M: copy Step
    H->>W: dbdcx_worker_free(payload)
    H->>W: step(prepare-step, query, input = StepSetup {work, step, parallelism})
    W-->>H: 0, record.value = step handle
    H->>W: step(prepare-local-step-state, step, input = LocalStepSetup {index})
    W-->>H: 0, record.value = local handle
```

## An Input Morsel With Output

The input's pipeline calls `consume` when a batch arrives. The batch goes into the local's input buffer, the guest
decodes it in place, builds an output stream in its own memory and offers it. The host copies the output before it
resumes; the guest frees it afterwards. The report closes the morsel.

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

A function is an operator made of steps, each parallel inside. The input steps belong to the pipelines of the plan,
whose threads call `consume` as batches arrive; each step's `finish-step` names at most one next work step; `begin-work`
begins the final chain once every input is done. `finish-*` runs on the success path, `destroy-*` always. Everything in
the diagram may suspend, except `destroy-*`.

```mermaid
flowchart TD
    query[prepare-query] --> inputs
    subgraph inputs [input steps, planned by the host]
        breaking[breaking inputs, possibly in parallel] --> pipelined[pipelined input]
    end
    inputs --> first[begin-work → step?]
    first -- step --> preparestep
    subgraph one [one step]
        preparestep[prepare-step] --> locals[prepare-local-step-state × n]
        locals --> morsels{input step?}
        morsels -- yes --> consume[consume batch]
        morsels -- no --> work[work → report]
        consume --> consume
        work -- more --> work
        consume -- input exhausted --> finishlocal[finish-local-step-state, destroy-local-step-state]
        work -- done --> finishlocal
        finishlocal --> finishstep[finish-step → next step?]
        finishstep --> destroystep[destroy-step]
    end
    destroystep -- next step --> preparestep
    destroystep -- none --> destroy[destroy-query]
    first -- none --> destroy
```

## An Operation That Suspends

Every suspension returns from the step: the instance is free, the operation's state is a future in the heap, and the
continuation resumes on any instance. The diagram shows a morsel. `describe-call`, the prepare operations, `begin-work`
and `finish-step` have the same states without Output, and end with a description, a handle or the next step instead of
a report. The functions contract has the full sequence of a table function.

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
