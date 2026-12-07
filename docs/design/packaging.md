# Packaging

What is in the `.wasm` file of an extension, how it is built, and how browsers and Wasmtime load it. The normative rules
are in the [runtime contract](../contract/runtime/v0.1.0.md) (Artifact, Trampoline); this document explains them. Why
several instances share a memory, and how they attach to threads, is in [Concurrency](concurrency.md).

## The File

An extension is one file for all hosts. The file is the extension itself, a core Wasm module. What else belongs to it is
in custom sections, which engines ignore:

```
xlsx.wasm                         a core module: the extension
├── imports                       the shared memory `env.memory`, HTTP, secrets, external sources, WASI threads
├── exports                       the functions of the WIT interfaces, the thread attach
├── code, data, …
├── section "dbdcx-manifest"      a FlatBuffer: name, version, capabilities, settings, secret types
└── section "dbdcx-trampoline"    a component, about 100 KB, the same for every extension
```

A custom section is not the data section: its bytes are never validated, compiled or copied into the memory.

The module is complete without the trampoline. A host that calls the exports of the module directly never reads it.

`dbdcx-manifest` is not written yet: it needs `dbdcx pack`.

## Why There Are Two Parts

An extension runs on several threads at once, so it needs several instances on one shared memory. A component cannot do
this: it cannot import a memory, and its typed functions do not work with a shared one. So the extension is a core
module.

But a core module has no types. Its functions take and return numbers and addresses, and the host has to read records,
variants and strings from the heap and keep the handles of resources. Engines with a component API generate typed
functions for exactly this, but only for components.

The trampoline connects the two. It is a small component with a memory of its own, and imports the same interfaces that
it exports ([`spec/trampoline/trampoline.wit`](../../spec/trampoline/trampoline.wit)):

```wit
world trampoline {
    import dbdcx:functions/scalar-function@0.1.0;
    import dbdcx:functions/table-function@0.1.0;
    import transfer;

    export dbdcx:functions/scalar-function@0.1.0;
    export dbdcx:functions/table-function@0.1.0;
    export transfer;
}
```

Every export calls the import with the same name, and does nothing else. The host implements the imports with the
module.

## Building

`dbdcx_rust` (`bazel/defs.bzl`) makes the file:

```
sources of the extension ──► wasm32-wasip1-threads ──► core module ────────────┐
                                                                               ├─ pack ──► <name>.wasm
spec/*/*.wit ──► spec/bindgen ──► wasm32-unknown-unknown ──► trampoline module ┘
```

1. The extension is compiled for `wasm32-wasip1-threads`, with the shared memory as an import.
2. The trampoline (`packages/dbdcx-trampoline`) is compiled for `wasm32-unknown-unknown`, without threads. All of its
   code is generated from the WIT by `spec/bindgen`.
3. `packages/dbdcx-trampoline/pack` makes a component of the trampoline with `wit-component`, and appends it to the
   module as the section `dbdcx-trampoline`.

A repository with an extension needs both Rust targets in its toolchain (see [Architecture](architecture.md), Extensions
in other repositories).

Tools that remove custom sections, e.g. `wasm-tools strip`, can remove the manifest and the trampoline. The module stays
valid and still runs in hosts that call it directly, so such a mistake shows only in hosts that use the trampoline.

## Loading In Every Host

The module is loaded the same way everywhere:

1. **Compile** the file, once.
2. **Create the shared memory** with the limits that the module declares for `env.memory`. This is the heap.
3. **Instantiate the owner** on it and call `_initialize`, which initializes the heap.
4. **Instantiate the module again for every further thread**, on the same memory. The owner first reserves a stack and
   thread-locals in the heap (`dbdcx_thread_create`), and the new instance attaches to them (`dbdcx_thread_attach`).

| | Browser | Wasmtime |
| --- | --- | --- |
| Compile | `WebAssembly.compileStreaming(fetch(url))` | `Module::from_binary(&engine, file)` |
| Heap | `new WebAssembly.Memory({ shared: true, … })` | `SharedMemory::new(&engine, …)` |
| Thread | A Web Worker, which gets the compiled module and the memory with `postMessage` | An OS thread; every instance has a `Store` |
| Calls | The exports of the module | The exports of the module, or the trampoline |

## Browsers

Browsers have no components. They compile the file as it is, ignore the trampoline and call the exports of the module.
The host reads the results from the heap (`canonical` and `interfaces` of `dbdcx-test-core`).

- **Streaming.** The file is a plain module, so `WebAssembly.compileStreaming(fetch(url))` takes it as it is, without
  code that separates the parts. Chromium, Firefox and WebKit do.
- **`compileStreaming`, not `instantiateStreaming`.** The host needs the compiled module for the instance of every
  worker. It also needs the memory before it can create the first instance.
- **Memory limits.** The memory must fit the limits that the module declares, and JavaScript cannot ask a compiled
  module for them. The host reads them from the import section, at the beginning of the file, or knows them.
- **Isolation.** Shared memory needs a page that is cross-origin isolated (COOP and COEP headers).

The browser test host downloads the whole file and compiles it synchronously in a worker, because WebKit can fail to
wake an idle worker when an asynchronous compilation is done. It reads the limits from the same bytes.

## Wasmtime

A native host can call the exports directly, too. With the trampoline it has typed functions and handles instead:

5. **Compile the trampoline** from its section: `Component::from_binary(&engine, section)`. The module and the
   trampoline are compiled independently, each once.
6. **Implement its imports.** For hosts in Rust, `spec/bindgen trampoline-host` generates this from the WIT: every
   function calls the export of the module with the same name and reads the result from the heap.
7. **Instantiate the trampoline** once for an executor and its steps, and once for every local.

The module and the trampoline are never linked to each other. They meet in the host:

```
host ── work() ──► trampoline ── work() ──► generated code ── work() ──► instance of the module
                   a component               of the host                  of this thread, on the heap
```

Arrow batches and documents do not take this path. The functions pass their addresses, and the host reads and writes
them in the heap.

### One trampoline per local

An instance of a component runs one call at a time, like a local does. So every local has a trampoline of its own, in a
`Store` of its own, and locals run in parallel. A trampoline is bound to no thread: for every call, the host chooses the
instance of the module that runs it. When a local waited for HTTP, it continues on whichever thread is free. Its
trampoline goes with it, and its state is in the heap anyway.

A step creates its locals in the trampoline of the step. `transfer` moves them: `detach-work-step-local` there returns
the address of the local in the heap, and `attach-work-step-local` in the new trampoline makes a resource of it.

### Handles

A resource is an object in the heap, and its address represents it. With the trampoline, Wasmtime keeps the typed
handles, so the functions `[resource-new]` and `[resource-rep]` that the module imports return the address. A host that
calls the module directly keeps a table of handles instead (`ResourceTable` of `dbdcx-test-core`).

### Cost

Measured with the test host on one machine, optimized:

| | Time |
| --- | --- |
| Direct call, with the code of the test host that reads the result | 1.05 µs |
| The same call through the trampoline | 1.15 µs |
| Creating a trampoline | 20 µs |

### Engines in C++

The C API of Wasmtime has no typed bindings for components. An engine in C++ therefore uses an adapter in Rust behind a
C ABI of its own, as Hyper does. The adapter has the bindings that Wasmtime generates and the generated imports, and
knows the threads and the HTTP client of the engine. It belongs to the engine, not to the SDK. `trampoline.rs` of
`dbdcx-test-native` shows what it needs, in about 150 lines.

## Alternatives

- **The component outside, the module in a custom section**, as in Hyper. Tools see a component, but no host can use it
  as one: it has to take the module out first. Browsers then cannot compile the file as it is. A filter for the stream
  costs little (about 1 ms per MB), but is code for every web host.
- **The component outside, the module as a core module that it exports.** The same, and the C API of Wasmtime (51)
  cannot return the exported module.
- **Two files.** They have to be published, versioned and loaded together.
- **No trampoline in the file.** It is the same for every extension, so a host could bring its own. But it has to match
  the versions of the interfaces that the extension exports. In the file, it always does.
- **No trampoline at all.** Every native host then needs code for layouts and handles. It still can: the trampoline is
  optional for hosts.
- **One generic import** that calls any export by its name, instead of the typed ones. The host has less code, but no
  types in between, and a call was slower (1.34 µs), because the arguments went through a list.
- **Threads within components** (shared-everything-threads) would make the two parts one. Engines do not have them yet.
