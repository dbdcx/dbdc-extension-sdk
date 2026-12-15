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

The metadata travel once more, to the `executor`, now with the plan data; the guest keeps what it needs. The executor
returns one task after the other. It is one coroutine: whatever it waits for, it returns, and the host resumes it.

```mermaid
sequenceDiagram
    participant H as Host
    participant R as Main instance
    H->>R: executor: constructor(Metadata: name, arguments, settings, Arrow parts) → handle
    H->>R: executor: run
    opt the function loads something, e.g. a model
        R-->>H: waiting(http request)
        Note over H: sends the request
        H->>R: executor: run-resume
    end
    loop until there are no more tasks
        R-->>H: task(body, state, work, produces-output, max-workers)
        Note over H: workers do the work, see A Task
        H->>R: executor: run-resume
        R->>H: tasks.take-result → the result of a worker, for each of them
    end
    R-->>H: done
    H->>R: drop the executor
```

## A Task

The host creates workers on the instances that it chooses, as long as there is work that nobody took. The morsels come
from the morsel generator of the task, which runs on the instance of the executor and which the host calls when workers
wait for more than it has. Between its calls, its downloads go on.

```mermaid
sequenceDiagram
    participant H as Host
    participant G as Morsel generator, on the main instance
    participant A as Instance A
    participant B as Instance B
    H->>G: morsel-generator: constructor(body, state), run
    G->>H: http.start → 1, http.start → 2
    G-->>H: waiting(http 1, http 2)
    H->>A: worker: constructor(body, state), run
    A->>H: tasks.produce-morsel → pending
    A-->>H: waiting(morsel)
    Note over H: request 1 is there
    H->>G: run-resume
    G-->>H: morsel(1)
    H->>A: worker: run-resume
    A->>H: tasks.produce-morsel → morsel 1
    Note over H: a thread is free: another worker joins
    H->>B: the same; the generator hands morsel 2 over, it starts request 3
    H->>G: run-resume, when request 3 is there
    G-->>H: morsel(3)
    H->>A: worker: run-resume
    A->>H: tasks.produce-morsel → morsel 3
    H->>G: run-resume
    G-->>H: done
    Note over H: drops the generator
    B->>H: tasks.produce-morsel → end
    B-->>H: done(result)
    Note over H: keeps the result, drops the worker
    A->>H: tasks.produce-morsel → end
    A-->>H: done(result)
    Note over H: no work and no workers are left: the task is finished
```

## A Batch And Its Output

A worker of a task that reads an input asks for a morsel, which is a batch of the input. The host takes a batch of the
input's pipeline when the worker waits for it, and `produce-morsel` copies it into the memory of the instance. The
worker returns its output, which the host copies and passes on. Then the host calls the worker again, and it asks for
the next batch.

```mermaid
sequenceDiagram
    participant H as Host
    participant R as Worker
    R->>H: tasks.produce-morsel → pending
    R-->>H: waiting(morsel)
    Note over H: takes a batch of the input's pipeline
    H->>R: run-resume
    R->>H: tasks.produce-morsel → batch (Arrow IPC stream)
    Note over R: decodes the batch, builds an output stream
    R-->>H: output(stream)
    Note over H: passes the output downstream
    H->>R: run-resume
    R->>H: tasks.produce-morsel → pending
    R-->>H: waiting(morsel)
    Note over H: takes the next batch
    H->>R: run-resume
    R->>H: tasks.produce-morsel → batch
```

## Instances

Every instance is the component, instantiated once more, with a memory of its own. The host creates them up front or
when it has a thread for them. A coroutine stays on the instance where it began, and so does every resource.

```mermaid
sequenceDiagram
    participant H as Host
    participant A as Instance A
    participant B as Instance B
    H->>A: instantiate the component
    H->>B: instantiate the component
    H->>A: executor: constructor(metadata), run
    A-->>H: task(body, state, …)
    H->>B: worker: constructor(body, state), run
    Note over A,B: nothing of A is in B: state, morsels and results are copies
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

A function that waits returns: its instance is free for others, what the function keeps is in its memory, and its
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
    Parked --> Running: resumed on the same instance
    Parked --> Kill: deadline
    Running --> Kill: deadline
    Kill --> [*]: trap, discard the instance and its memory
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
    R-->>H: the call returns waiting(external-source)
    H->>S: HEAD, signed, or from the cache
    S-->>H: exists
    H->>R: the function's -resume
    R->>H: random-reader.opened() → open
    R->>H: random-reader.start-read(offset, length) → pending-read
    H->>S: GET with a range, signed, or from the cache
    R->>H: pending-read.get() → pending
    R-->>H: the call returns waiting(external-source)
    S-->>H: bytes
    H->>R: the function's -resume
    R->>H: pending-read.get() → read(bytes)
    R->>H: drop the pending-read
```

## The Test Hosts

The same host core runs natively and in browsers, on the same extension component. Natively each wasmtime instance is
called on a blocking thread; in a browser the host core is a WebAssembly module in the host worker, and each instance
of the extension runs, transpiled by jco, in an instance worker of its own.

```mermaid
flowchart LR
    ext[(Extension component<br/>dbdcx-test-extensions)]
    subgraph native [Native test host]
        core1[dbdcx-test-core<br/>scheduler coroutine] -- calls in parallel --> wt[wasmtime component instances<br/>blocking threads, a memory each]
        core1 --> tokio[HTTP on tokio]
    end
    subgraph browser [Browser test page]
        mocha[Mocha in the page] -- scenarios --> hw
        subgraph hw [Host worker]
            core2[host module: dbdcx-test-core<br/>compiled to wasm32] --> engine[engine.ts]
            core2 --> fetch[HTTP through fetch]
        end
        engine -- calls as messages --> iw[Instance workers<br/>one per instance, transpiled by jco]
        iw -- host functions: message + Atomics.wait --> engine
    end
    ext --> wt
    ext --> iw
```
