# Concurrency

How an extension runs in parallel: instances on one shared memory, why each needs its own stack and TLS (the thread
attach), how steps, suspensions and preemption fit together, and what that means for hosts, browsers and isolation.
The normative rules are in the [worker contract](../contract/worker/v0.1.0.md) (Threads And Stacks, Execution Model,
Scheduling); this document explains them.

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
       (query, step and local states, suspended operations, allocator)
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
flag of an instance and the suspension reason of the current poll are such thread-locals.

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

That is the thread attach of the worker contract, in two parts:

1. **Reserve** (`dbdcx_thread_create` on the owner): the guest allocates the stack, the TLS block and the C library's
   per-thread state. With wasi-libc this is `pthread_create`, which calls the host import `wasi.thread-spawn`; the
   host records the descriptor and starts nothing.
2. **Attach** (`dbdcx_thread_attach` on the new instance): sets `__stack_pointer` and `__tls_base` from the
   descriptor. After that the instance can run steps in parallel with every other instance.

At shutdown `wasi_thread_start` runs the reserved thread's exit path on its instance and `dbdcx_thread_join` on the
owner frees what the reservation allocated.

Instantiating again must not reset the shared state: the module initializes its data segments once, behind an atomic
flag (`__wasm_init_memory`), and constructors run only in the owner's `_initialize`.

### Why not the standard way, and why assembly

- **Standard wasi-threads does the same,** inside `wasi_thread_start`: it sets the same two globals and then runs the
  thread function until it returns. The instance is then tied to that one function for the thread's lifetime. Hosts of
  dbdcx call into instances repeatedly from their own threads (`dbdcx_worker_step`), so the attach takes only the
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
| Instances | Executors with their own stack and TLS; each runs one step at a time | Steps that run at the same time |
| Morsels in flight | Locals with a morsel that is running or suspended | The locals the host creates, one for a serial step; memory |

A step is a short synchronous call into an instance. Every suspension (`-1` output, `-2` HTTP, `-3` yield) returns
from that call: the instance's stack is empty again, and the morsel's state is a stackless coroutine (a Rust future, a
C++ coroutine frame) in the heap. So a suspended morsel holds no instance, no stack and no thread, and its continuation
can resume on any instance. Many morsels can wait on HTTP while a few instances run.

The operations around the morsels work the same way: preparing a query, step or local state, beginning work and
finishing a step may wait on HTTP or yield, but not offer output. A suspended one keeps the states it uses alive, so the
host finishes or cancels it before it destroys them.

Two rules follow, and the SDKs enforce them:

- **No stack or TLS pointers across an await.** A continuation may resume on another instance, with another stack and
  other thread-locals.
- **No lock across an await.** A suspended operation must not hold a lock of the shared heap; otherwise another instance
  could wait for a lock that nobody will release soon. In Rust the futures of functions must be `Send`, and the guards of
  locks are not.

## Locks, Waiting And Preemption

Locks of the shared heap (the allocator's, the extension's own) are real cross-thread locks: an instance that finds
one taken waits with `memory.atomic.wait`, which blocks the host thread that runs it. With cooperative suspension
that wait is short: locks are held only while a step runs, and every step ends.

Preemption changes that. A native host may park a step that never suspends (with wasmtime: epoch interruption yields
the call's fiber). A parked step may hold a lock, and the threads waiting for it are blocked. If every host thread ends
up waiting, nothing resumes the holder: a deadlock. Hence the three levels of the worker contract:

1. **Soft**: set the instance's yield flag; a cooperating step yields with `-3`, nothing is parked.
2. **Hard**: park the step, but resume parked steps before starting new ones, and run fewer instances than threads,
   so a thread is always free to resume a lock holder.
3. **Kill**: trap at a deadline and discard the worker with its memory; the heap may be inconsistent.

A parked step keeps its instance and, on wasmtime, a fiber stack, and resumes only on that instance; canceling it
means discarding the worker. A suspended step holds nothing and can be canceled safely.

## In Browsers

The browser test host maps the same model onto workers:

- The **host worker** runs the host module (the scheduler) and owns the HTTP table.
- Each **instance worker** runs one instance of the extension on the shared `WebAssembly.Memory`; the owner's
  instance worker reserves threads, every other one attaches.
- A step is a message to an instance worker; steps in different workers run in parallel.
- The extension's imports are synchronous, but the HTTP table is in the host worker: the instance worker posts the
  call and waits with `Atomics.wait` on a small shared channel until the host worker answers. Waiting is allowed in
  workers, never on the page's main thread.
- The host worker keeps a reference to every instance worker until it terminates it. Firefox may collect a worker that
  only its own pending calls refer to, and those calls then never complete.
- Both kinds of workers compile and instantiate modules synchronously, which is allowed in workers. WebKit can fail to
  wake an idle worker when `WebAssembly.compile` is done; the worker then sleeps until another event arrives.
- Shared memory needs cross-origin isolation (COOP and COEP headers).
- There is no preemption: the yield flag and short steps are all a browser host has. Browsers also throttle timers in
  workers (WebKit heavily), so nothing may depend on them.

## Isolation

The attach changes only the extension's own state: it is guest code setting two globals of its own instance from its
own memory, bounds-checked like every access. The shadow stack is data in linear memory, not the engine's call stack,
so a broken attach can corrupt only the extension's heap, never the host or its control flow. Instances share memory
only within one worker; separate extensions, call sites and queries get separate memories. The host decides whether a
thread exists at all: `thread-spawn` succeeds only within a reservation that the host opened.

What threads do add is a precise clock: with two threads and shared memory, one can count while the other reads,
which helps timing side channels (the reason browsers require cross-origin isolation for shared memory). A host that
must not give an extension that power runs it with the owner instance alone; the contract allows a single instance.

## Where It Is Tested

- `dbdcx-test-native/tests/threads.rs`: distinct stacks and TLS per instance, independent thread-locals, shared state
  kept across attaching, `thread-spawn` refused outside a reservation, concurrent allocation, exit and join.
- `dbdcx-test-native/tests/scheduler.rs` and the browser tests: steps in parallel (two morsels that meet only if they
  run at the same time), continuations resumed on another instance, waiting morsels that hold no instance.
- `dbdcx-test-native/tests/lifecycle.rs` and the browser tests: every prepare operation, `begin-work` and `finish-step`
  waits on HTTP and resumes on another instance.
- `dbdcx-test-native/tests/inputs.rs` and the browser tests: breaking inputs and their tails finish before pipelined
  ones, a serial input gets one local, and morsels wait on HTTP while they consume a batch.
- `dbdcx-test-native/tests/cancellation.rs`: canceling a morsel at every kind of suspension, and every prepare
  operation, `begin-work` and `finish-step` while it waits; what a suspended operation uses cannot be destroyed.
- `dbdcx-test-native/tests/preemption.rs`: parking a step that never yields, the deadline, and a parked lock holder
  resumed while another instance waits for its lock.
