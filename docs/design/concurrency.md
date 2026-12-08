# Concurrency

How an extension runs in parallel: instances on one shared memory, why each needs its own stack and TLS (the thread
attach), how calls, waiting and preemption fit together, and what that means for hosts, browsers and
isolation. The normative rules are in the [runtime contract](../contract/runtime/v0.1.0.md) (Threads And Stacks,
Execution Model, Scheduling); this document explains them.

## Parallelism Means Several Instances On One Memory

A Wasm instance runs one call at a time: wasmtime does not enter a store twice, a browser runs an instance on the
thread that called it. To run an extension on several host threads at once, a host creates several instances of the
same module that all import the same shared memory, and calls each from its own thread.

```
          host thread 1        host thread 2        host thread 3
               │                    │                    │
          instance A (owner)   instance B           instance C
               └────────────┬───────┴────────────────────┘
                            ▼
              one shared linear memory: the extension's heap
       (executors, steps and locals, calls that wait, allocator)
```

Everything the extension keeps across calls lives in that memory, so any instance can work on any morsel. What must
not be shared is the per-thread state of the code that runs: its stack and its thread-locals.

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
`errno`, lock owners) live in a block of linear memory found through the global `__tls_base`. In the Rust SDK the yield
flag of an instance, the reason of the current wait and the area for returned records are such thread-locals.

## Why New Instances Need The Attach

The linker bakes the initial values of these globals into the module: the top of the main stack and the address of
the main TLS block. Globals belong to the instance, not to the memory, so **every** new instance starts with those
same values. Without further setup, two instances that run at the same time collide:

```
instance A: __stack_pointer = 1 MiB, __tls_base = 2048
instance B: __stack_pointer = 1 MiB, __tls_base = 2048     the same stack and the same thread-locals
```

Both put their locals at the same addresses and overwrite each other; both read and write one yield flag. The result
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

## Threads, Instances, Morsels

Three numbers that are independent of each other:

| | What it is | Bounded by |
| --- | --- | --- |
| Host threads | The threads that call into instances | The host's thread pool |
| Instances | Instances of the module with their own stack and TLS; each runs one call at a time | Calls that run at the same time |
| Morsels in flight | Locals with a morsel that is running or waiting | The locals the host creates, one for a serial step; memory |

A call is short and synchronous. A function that waits on HTTP, yields or offers output returns from it: the instance's
stack is empty again, and what the morsel keeps is in the heap, as a stackless coroutine (a Rust future, a C++ coroutine
frame) or a state machine. So a waiting morsel holds no instance, no stack and no thread, and can resume on any
instance. Many morsels can wait on HTTP while a few instances run.

A morsel can also wait for several things at once and go on with the first that is ready. In Rust these are the usual
combinators of futures, e.g. `buffer_unordered` for requests that are sent ahead. The futures of a morsel run one after
the other, on the instance that resumed it: they overlap waits, while locals run computations in parallel.

The functions around the morsels work the same way: describing a call, preparing an executor, step or local, beginning
work and finishing a step may wait on HTTP or yield, but not offer output. A resource has one call at a time, and
dropping the resource cancels it.

Two rules follow, and the SDKs enforce them:

- **No stack or TLS pointers across an await.** A call may resume on another instance, with another stack and other
  thread-locals.
- **No lock across an await.** A waiting call must not hold a lock of the shared heap; otherwise another instance
  could wait for a lock that nobody will release soon. In Rust the futures of functions must be `Send`, and the guards of
  locks are not.

## Locks, Waiting And Preemption

Locks of the shared heap (the allocator's, the extension's own) are real cross-thread locks: an instance that finds
one taken waits with `memory.atomic.wait`, which blocks the host thread that runs it. When calls wait only
cooperatively, that wait is short: locks are held only while a call runs, and every call returns.

Preemption changes that. A native host may park a call that never returns (with wasmtime: epoch interruption
yields the call's fiber). A parked call may hold a lock, and the threads waiting for it are blocked. If every host
thread ends up waiting, nothing resumes the holder: a deadlock. Hence the three levels of the runtime contract:

1. **Soft**: set the instance's yield flag; a cooperating call returns `waiting(turn)`, nothing is parked.
2. **Hard**: park the call, but resume parked ones before starting new ones, and run fewer instances than threads,
   so a thread is always free to resume a lock holder.
3. **Kill**: trap at a deadline and discard the runtime with its memory; the heap may be inconsistent.

A parked call keeps its instance and, on wasmtime, a fiber stack, and resumes only on that instance; canceling it
means discarding the runtime. A waiting call holds no instance and can be canceled safely.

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
- Shared memory needs cross-origin isolation (COOP and COEP headers).
- There is no preemption: the yield flag and short calls are all a browser host has. Browsers also throttle timers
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
- `dbdcx-test-native/tests/scheduler.rs` and the browser tests: calls in parallel (two morsels that meet only if
  they run at the same time), calls resumed on another instance, waiting morsels that hold no instance.
- `dbdcx-test-native/tests/lifecycle.rs` and the browser tests: every `prepare`, `begin-work` and `finish` of a step
  waits on HTTP and resumes on another instance.
- `dbdcx-test-native/tests/inputs.rs` and the browser tests: breaking inputs and their tails finish before pipelined
  ones, a serial input gets one local, and morsels wait on HTTP while they consume a batch.
- `dbdcx-test-native/tests/cancellation.rs`: dropping a local while its morsel waits, for every reason, and the other
  resources while `describe`, `prepare`, `begin-work` or `finish` waits.
- `dbdcx-test-native/tests/preemption.rs`: parking a call that never yields, the deadline, and a parked lock
  holder resumed while another instance waits for its lock.
