# Concurrency

How an extension runs on any number of threads: coroutines and instances, what workers share, why every instance has a
memory of its own, how calls, waiting and preemption fit together, and what that means for hosts, browsers and
isolation. The normative rules are in the [runtime contract](../contract/runtime/v0.1.0.md) (Execution Model, Tasks,
Scheduling); this document explains them.

## Coroutines, Instances And Threads

Three numbers that are independent of each other:

| | What it is | Bounded by |
| --- | --- | --- |
| Coroutines | The executor of a call and the workers of its task, running or waiting | The host, which creates as many workers as it wants; memory |
| Instances | Instances of the component, each with a memory of its own; each runs one call at a time | The calls that run at the same time |
| Host threads | The threads that call into instances | The host's thread pool |

A call is short and synchronous. A function that waits on HTTP or for a batch, or that yields, returns from it: the
instance's stack is empty again, and what the function keeps is in the memory of the instance, as a stackless coroutine
(a Rust future, a C++ coroutine frame) or a state machine. So a waiting coroutine holds no thread and no stack, and its
instance runs others meanwhile.

That makes the number of threads a decision of the host, which it can change at any time:

- **One thread.** One instance runs everything: the executor returns a task, one worker does all of its work, and the
  executor goes on. If the worker waits for HTTP, another one can join and use the time.
- **Several threads.** Each has an instance with a worker. They share the work of the task through the host, morsel by
  morsel, so a slow one gets less of it.
- **More during a call.** Another instance gets a worker, also in the middle of a task.
- **Fewer during a call.** The host answers `end` to a worker, which returns its result. Or a thread serves several
  instances in turn.

The executor is a generator: it returns a task, and goes on when the task is finished. So there is one task at a time
that the host has to divide its threads for, like a pipeline of the query. If an extension could start any number of
tasks at any time instead, it would have to guess how many are worth it before it knows the threads, and the host would
see many small things instead of one that more threads can join. The price is a barrier after every task: the next one
begins when the slowest worker is done. Small morsels help.

A coroutine can also wait for several things at once and go on with the first that is ready. In Rust these are the usual
combinators of futures, e.g. `buffer_unordered` for requests that are sent ahead. Its futures run one after the other,
on its instance: they overlap waits, while workers run computations in parallel.

A coroutine stays on its instance, because what it keeps is in that memory. So does the morsel generator of a task: it
runs on the instance of the executor, which has nothing else to do while its task runs.

## What Workers Share

The state of a task, its morsels and the results of its workers are bytes, which go through the host. So nothing depends
on where a worker runs, and every instance can have a memory of its own. A result is copied to the host, then to the
executor, and again to every instance if it is part of the state of the next task. So large data should be emitted, not
returned, and a morsel should have what only one worker needs.

The alternative was to share the whole memory of the executor with the workers, as a copy or a copy-on-write mapping for
every instance. Pointers stay valid then, and nothing is serialized. But the host needs snapshots, what workers write
into the state is lost silently, and browsers copy the whole heap for every worker. What explicit state costs: every
instance has a copy of it, and deserializes it. Flat layouts avoid the latter, e.g. sorted arrays instead of trees:
workers read them in place.

## Why Every Instance Has A Memory Of Its Own

The first version ran every instance of a runtime on one shared memory, with `wasm32-wasip1-threads`: a module whose
instances attached to the memory of the first, each with a stack and thread-locals of its own. It worked, but it had
costs that a memory per instance does not have:

- **Engines.** Shared memories are the weakest part of Wasmtime: they have
  [known gaps](https://github.com/bytecodealliance/wasmtime/issues/4245), epoch interruption does not reach
  [`memory.atomic.wait`](https://github.com/bytecodealliance/wasmtime/issues/12809), and `wasm32-wasip1-threads` gets
  no further development. The Component Model has no shared memories at all.
- **Glue.** Every instance needed a stack and a TLS block in the shared heap, set with assembly that depends on
  wasi-libc. Returned records needed a thread-local area, which the generators of `wit-bindgen` do not have. Native
  hosts needed a trampoline, a component in a custom section, to use the component API of their engine.
- **Locks.** The allocator of the shared heap took real cross-thread locks, and a parked call that held one could stop
  every other instance. Killing a call meant discarding the whole runtime.
- **Accidents.** Statics of an extension were shared by accident, and an extension could depend on it without noticing.

Now the extension is a component, and each of its instances is an ordinary single-threaded program. What workers share
are bytes, which the host copies. Native hosts use the component API of their engine; browsers transpile the component,
e.g. with jco.

## Waiting And Preemption

An instance is one thread and takes no locks: a call runs until it returns, and what it keeps is its own. A coroutine
that waits holds nothing that another instance needs.

A native host may park a call that never returns (with wasmtime: epoch interruption yields the call's fiber). Hence the
three levels of the runtime contract:

1. **Soft**: answer `should-yield` with true; a cooperating call returns `waiting(turn)`, nothing is parked.
2. **Hard**: park the call and resume it later on the same instance, which runs nothing else meanwhile.
3. **Kill**: trap at a deadline and discard the instance; its memory may be inconsistent. The calls that have resources
   there fail, the other instances go on.

A parked call blocks its instance and, on wasmtime, keeps a fiber stack; canceling it means discarding the instance. A
waiting call blocks nothing and can be canceled safely.

## In Browsers

The browser test host maps the same model onto Web Workers:

- `@dbdcx/loader` runs the component with glue that jco generated for its version of the contract
  ([versioning](versioning.md)).
- The **host worker** runs the host module (the scheduler) and owns the tables of HTTP and external sources.
- Each **instance worker** runs one instance of the extension, with the WASI of `@dbdcx/loader`.
- A call is a message to an instance worker; calls in different workers run in parallel.
- The extension's imports are synchronous, but the tables are in the host worker: the instance worker posts the call
  and waits with `Atomics.wait` on a small shared channel until the host worker has written the outcome into it.
  Waiting is allowed in workers, never on the page's main thread.
- The host worker keeps a reference to every instance worker until it terminates it. Firefox may collect a worker that
  only its own pending calls refer to, and those calls then never complete.
- The host worker loads the extension once, with `loadStreaming` of `@dbdcx/loader`, and posts its code module to
  every instance worker, which gets the extension back with `fromModule`, without compiling it again. An earlier host
  compiled synchronously in each instance worker because WebKit failed to wake an idle worker when
  `WebAssembly.compile` was done; the WebKit suites now pass repeatedly without that, but a WebKit worker that hangs
  after loading is the first thing to suspect.
- The page is cross-origin isolated (COOP and COEP headers), because the channels are `SharedArrayBuffer`s.
- There is no preemption: `should-yield` and short calls are all a browser host has. Browsers also throttle timers
  in workers (WebKit heavily), so nothing may depend on them.

## Isolation

Every instance has a memory of its own, so a bug in one corrupts only that instance, never another one, the host or its
control flow. Separate extensions, call sites and queries get separate runtimes. An instance has no threads and no
shared memory, so it has no precise clock of its own either: a timing side channel needs two threads that share memory.

## Where It Is Tested

- `dbdcx-test-native/tests/scheduler.rs` and the browser tests: the same calls on one and on several instances, workers
  that run at the same time (they spin until enough of them do), limits of the host and of the task, workers that leave
  and join while a task runs, state and results, waiting workers that hold no instance, workers that consume downloads
  while a morsel generator downloads.
- `dbdcx-test-native/tests/lifecycle.rs` and the browser tests: one task after the other, and waits before, in and after
  a task.
- `dbdcx-test-native/tests/inputs.rs` and the browser tests: breaking inputs before pipelined ones, parallel and serial
  readers, and readers that wait on HTTP while they have a batch.
- `dbdcx-test-native/tests/cancellation.rs`: dropping an executor, a worker and a planner while they wait.
- `dbdcx-test-native/tests/preemption.rs`: parking a call that never yields, and the deadline.
