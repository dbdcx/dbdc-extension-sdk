# Spike: Rust Module And Thread Attach

Superseded: extensions are components now, and every instance has a memory of its own (see
[concurrency](../design/concurrency.md)). The thread attach is gone; this report records why it worked.

December 6, 2026. Rust 1.100.1, `wasm32-wasip1-threads`, wasmtime 51, wasm-tools 1.264.

## Question

Can a Rust module satisfy the runtime contract's memory and thread rules with stable Rust, and can an attached
instance get its own stack and TLS on top of the wasi-libc that Rust ships?

## Findings

- A plain `cdylib` for `wasm32-wasip1-threads` already imports one shared `env.memory`, exports `_initialize` and
  `wasi_thread_start`, and starts with `__wasm_init_memory`, which initializes data once behind an atomic flag, so
  further instances leave shared data alone. `--max-memory` (`.cargo/config.toml`) sets the explicit maximum.
- It also exports `memory`; the contract allows extra exports.
- Under Bazel, rules_rust 0.75 misparses the triple `wasm32-wasip1-threads` (system "threads");
  `bazel/patches/rules_rust_wasip1_threads.patch` parses it like `wasm32-wasip1`.
- Stable Rust cannot set Wasm globals (inline assembly is unstable on wasm32), so `dbdcx_thread_attach` is assembly in
  `packages/dbdcx-wasi-threads`, assembled by the clang of wasi-sdk and exported with `.export_name`. It must not use the
  stack: a fresh instance starts with the owner's stack pointer.
- `dbdcx_thread_create` is `std::thread::Builder::spawn` of an empty closure: wasi-libc's `pthread_create` calls
  `thread-spawn`, which the host intercepts. Its start descriptor begins with the stack pointer and the TLS base, as
  the contract expects. `wasi_thread_start` runs the closure and the exit path at shutdown; `JoinHandle::join` joins.
- Rust's allocator on this target is wasi-libc's malloc, which lives in linear memory and is thread-safe.

## Evidence

`packages/dbdcx-test-native/tests/threads.rs` on the probe extension: distinct stacks and TLS for the owner and two
attached instances, independent thread-locals, shared state kept across attaching, `thread-spawn` rejected outside a
reservation, 3 × 2,000 concurrent allocations across instances, exit and join of every reserved thread.

## Consequences

- Rust extensions need only the clang of wasi-sdk, for the assembly.
- The layout of wasi-libc's start descriptor is an assumption; the conformance test catches a change.
