# Concurrency

How an extension runs on any number of threads: coroutines and instances, what workers share, why each instance needs
its own stack and TLS (the thread attach), how calls, waiting and preemption fit together, and what that means for
hosts, browsers and isolation. The normative rules are in the [runtime contract](../contract/runtime/v0.1.0.md)
(Execution Model, Threads And Stacks, Tasks, Scheduling); this document explains them.

## Coroutines, Instances And Threads

Three numbers that are independent of each other:

| | What it is | Bounded by |
| --- | --- | --- |
| Coroutines | The executor of a call and the workers of its task, running or waiting | The host, which creates as many workers as it wants; memory |
| Instances | Instances of the module with their own stack; each runs one call at a time | The calls that run at the same time |
| Host threads | The threads that call into instances | The host's thread pool |

A call is short and synchronous. A function that waits on HTTP or for a batch, or that yields, returns from it: the
instance's stack is empty again, and what the function keeps is in the heap, as a stackless coroutine (a Rust future, a
C++ coroutine frame) or a state machine. So a waiting coroutine holds no thread and no stack, and its instance runs
others meanwhile.

That makes the number of threads a decision of the host, which it can change at any time:

- **One thread.** One instance runs everything: the executor returns a task, one worker does all of its work, and the
  executor goes on. If the worker waits for HTTP, another one can join and use the time.
- **Several threads.** Each has an instance with a worker. They share the work of the task through the host, morsel by
  morsel or batch by batch, so a slow one gets less of it.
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

A coroutine stays on its instance. It could move between instances of a shared memory, but not between instances with
memories of their own.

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

Today every instance of a runtime still uses the same memory. The contract does not rely on it, because shared memories
are the weakest part of Wasmtime: they have [known gaps](https://github.com/bytecodealliance/wasmtime/issues/4245),
epoch interruption does not reach [`memory.atomic.wait`](https://github.com/bytecodealliance/wasmtime/issues/12809), and
`wasm32-wasip1-threads` gets no further development. The plan is one memory per instance. Everything below about the
attach, shared allocators and locks goes away then.

Until then, statics of an extension are shared by accident. Do not count on them: test on one and on several instances,
like the test hosts do.

## Several Instances On One Memory

A Wasm instance runs one call at a time: wasmtime does not enter a store twice, a browser runs an instance on the
thread that called it. To run an extension on several host threads at once, a host creates several instances of the
same module, today all on one shared memory, and calls each from its own thread.

```
          host thread 1        host thread 2        host thread 3
               │                    │                    │
          instance A (owner)   instance B           instance C
               └────────────┬───────┴────────────────────┘
                            ▼
              one shared linear memory: the extension's heap
           (executors and workers, calls that wait, allocator)
```

Everything the extension keeps across calls lives in that memory. What must not be shared is the per-thread state of the
code that runs: its stack and its thread-locals.

## Stacks And Thread-Locals Live In Linear Memory

Wasm has a call stack of its own, managed by the engine and invisible to the program. Compiled Rust and C need more:
the address of a local (`let mut buf = [0u8; 64]; read(&mut buf)`) or a large value on the stack. Wasm locals have
no addresses, so the compiler keeps such locals in a region of linear memory, the **shadow stack**, whose top is the
mutable global `__stack_pointer`:

```
function entry:  __stack_pointer -= 64          reserve 64 bytes
                 buf is memory[__stack_pointer .. +64]
function exit:   __stack_pointer += 64
```

Thread-locals work the same way: `thread_local!` values and the per-thread state of the C library (thread id,
`errno`, lock owners) live in a block of linear memory found through the global `__tls_base`. In the Rust SDK the reason
of the current wait and the area for returned records are such thread-locals.

## Why New Instances Need The Attach

The linker bakes the initial values of these globals into the module: the top of the main stack and the address of
the main TLS block. Globals belong to the instance, not to the memory, so **every** new instance starts with those
same values. Without further setup, two instances that run at the same time collide:

```
instance A: __stack_pointer = 1 MiB, __tls_base = 2048
instance B: __stack_pointer = 1 MiB, __tls_base = 2048     the same stack and the same thread-locals
```

Both put their locals at the same addresses and overwrite each other; both return their records in one area. The result
is corruption that shows only under parallelism.

So every instance besides the owner gets a stack area and a TLS block of its own, allocated in the heap, and its two
globals are pointed at them:

```
instance A (owner):    __stack_pointer = 1 MiB,      __tls_base = 2048
instance B (attached): __stack_pointer = 3.2 MiB,    __tls_base = its own block
```

That is the thread attach of the runtime contract, in two parts:

1. **Reserve** (`dbdcx_thread_create` on the owner): the guest allocates the stack, the TLS block and the C library's
   per-thread state. With wasi-libc this is `pthread_create`, which calls the host import `wasi.thread-spawn`; the
   host records the descriptor and starts nothing.
2. **Attach** (`dbdcx_thread_attach` on the new instance): sets `__stack_pointer` and `__tls_base` from the
   descriptor. After that the instance can run calls in parallel with every other instance.

At shutdown `wasi_thread_start` runs the reserved thread's exit path on its instance and `dbdcx_thread_join` on the
owner frees what the reservation allocated.

Instantiating again must not reset the shared state: the module initializes its data segments once, behind an atomic
flag (`__wasm_init_memory`), and constructors run only in the owner's `_initialize`.

### Why not the standard way, and why assembly

- **Standard wasi-threads does the same,** inside `wasi_thread_start`: it sets the same two globals and then runs the
  thread function until it returns. The instance is then tied to that one function for the thread's lifetime. Hosts of
  dbdcx call into instances repeatedly from their own threads, so the attach takes only the
  first half: set up stack and TLS, run nothing.
- **The host could set the globals itself** if the module exported them, since wasmtime and JavaScript can write
  exported mutable globals. Hosts would then depend on toolchain internals: the global names and how a particular C
  library lays out its thread state. With a guest export, the contract is one call, and how a C++, Rust or Go runtime
  sets up a thread stays inside its SDK.
- **Assembly**, because neither stable Rust nor C can set a Wasm global, and the attach must not touch the stack before
  it has set it: a new instance starts with the owner's stack pointer. It is ten lines in `dbdcx-wasi-threads`.

## Locks, Waiting And Preemption

Locks of the shared heap (the allocator's, the extension's own) are real cross-thread locks: an instance that finds one
taken waits with `memory.atomic.wait`, which blocks the host thread that runs it. When calls wait only cooperatively,
that wait is short: locks are held only while a call runs, and every call returns. A coroutine must not hold a lock
while it waits: its instance runs others, and one of them could want the lock.

Preemption changes that. A native host may park a call that never returns (with wasmtime: epoch interruption
yields the call's fiber). A parked call may hold a lock, and the threads waiting for it are blocked. If every host
thread ends up waiting, nothing resumes the holder: a deadlock. Hence the three levels of the runtime contract:

1. **Soft**: answer `should-yield` with true; a cooperating call returns `waiting(turn)`, nothing is parked.
2. **Hard**: park the call, but resume parked ones before starting new ones, and run fewer instances than threads,
   so a thread is always free to resume a lock holder.
3. **Kill**: trap at a deadline and discard the runtime with its memory; the heap may be inconsistent. A call that waits
   for a lock cannot be trapped in Wasmtime, which is one more reason for memories of their own.

A parked call blocks its instance and, on wasmtime, keeps a fiber stack; canceling it means discarding the runtime. A
waiting call blocks nothing and can be canceled safely.

## In Browsers

The browser test host maps the same model onto Web Workers:

- The **host worker** runs the host module (the scheduler) and owns the HTTP table.
- Each **instance worker** runs one instance of the extension on the shared `WebAssembly.Memory`; the owner's
  instance worker reserves threads, every other one attaches.
- A call is a message to an instance worker; calls in different workers run in parallel.
- The extension's imports are synchronous, but the HTTP table is in the host worker: the instance worker posts the
  call and waits with `Atomics.wait` on a small shared channel until the host worker answers. Waiting is allowed in
  workers, never on the page's main thread.
- The host worker keeps a reference to every instance worker until it terminates it. Firefox may collect a worker that
  only its own pending calls refer to, and those calls then never complete.
- Both kinds of workers compile and instantiate modules synchronously, which is allowed in workers. WebKit can fail to
  wake an idle worker when `WebAssembly.compile` is done; the worker then sleeps until another event arrives.
- The page is cross-origin isolated (COOP and COEP headers), because shared memory needs it. Hosts can rely on that,
  also once every instance has a memory of its own: the channels of the instance workers and the shared state of a call
  stay in `SharedArrayBuffer`s, from which each worker copies the state into its instance once.
- There is no preemption: `should-yield` and short calls are all a browser host has. Browsers also throttle timers
  in workers (WebKit heavily), so nothing may depend on them.

## Isolation

The attach changes only the extension's own state: it is guest code setting two globals of its own instance from its
own memory, bounds-checked like every access. The shadow stack is data in linear memory, not the engine's call stack,
so a broken attach can corrupt only the extension's heap, never the host or its control flow. Instances share memory
only within one runtime; separate extensions, call sites and queries get separate memories. The host decides whether a
thread exists at all: `thread-spawn` succeeds only within a reservation that the host opened.

What threads do add is a precise clock: with two threads and shared memory, one can count while the other reads,
which helps timing side channels (the reason browsers require cross-origin isolation for shared memory). A host that
must not give an extension that power runs it with the owner instance alone; the contract allows a single instance.

## Where It Is Tested

- `dbdcx-test-native/tests/threads.rs`: distinct stacks and TLS per instance, independent thread-locals, shared state
  kept across attaching, `thread-spawn` refused outside a reservation, concurrent allocation, exit and join.
- `dbdcx-test-native/tests/scheduler.rs` and the browser tests: the same calls on one and on several instances, workers
  that run at the same time (they spin until enough of them do), limits of the host and of the task, workers that leave
  and join while a task runs, state and results, waiting workers that hold no instance.
- `dbdcx-test-native/tests/trampoline.rs`: a scheduler with a thread per instance, on one and on several threads.
- `dbdcx-test-native/tests/lifecycle.rs` and the browser tests: one task after the other, and waits before, in and after
  a task.
- `dbdcx-test-native/tests/inputs.rs` and the browser tests: breaking inputs before pipelined ones, parallel and serial
  readers, and readers that wait on HTTP while they have a batch.
- `dbdcx-test-native/tests/cancellation.rs`: dropping an executor, a worker and a planner while they wait.
- `dbdcx-test-native/tests/preemption.rs`: parking a call that never yields, and the deadline.
