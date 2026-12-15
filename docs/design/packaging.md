# Packaging

What is in the `.wasm` file of an extension, how it is built, and how browsers and Wasmtime load it. The normative rules
are in the [runtime contract](../contract/runtime/v0.1.0.md) (Artifact, Imports And Exports); this document explains
them. Why every instance has a memory of its own is in [Concurrency](concurrency.md).

## The File

An extension is one file for all hosts: a WebAssembly component of the world `dbdcx:functions/extension`.

```
xlsx.wasm                         a component: the extension
├── imports                       dbdcx:runtime/tasks, http, …, dbdcx:functions/execution, and WASI 0.2
├── exports                       dbdcx:runtime/task-execution, dbdcx:functions/scalar-function, table-function
├── core modules                  the module that the language built, and those of the WASI adapter
└── section "dbdcx-manifest"      a FlatBuffer: id, title, description, version, capabilities, settings
```

A component imports only the interfaces that it uses: an extension without HTTP does not import `dbdcx:runtime/http`.

`dbdcx-manifest` is not written yet: it needs `dbdcx pack`.

## Building

`dbdcx_rust` and, from C++ sources, `dbdcx_cc` (`bazel/defs.bzl`) make the file:

```
sources of the extension ──► wasm32-wasip1 ──► core module ──┐
spec/*/*.wit ──────────────────────────────────────────────────┼─ dbdcx-pack ──► <name>.wasm
wasi_snapshot_preview1.reactor.wasm ──────────────────────────┘
```

1. The extension is compiled for `wasm32-wasip1`, without threads, with an explicit memory maximum
   (`max_memory_bytes`, 64 MiB by default). The bindings are generated from the WIT: in Rust by the macro of
   `wit-bindgen`, in C++ as bindings in C by `spec/bindgen`.
2. `packages/dbdcx-pack` embeds the world of the WIT into the module and makes a component of it with `wit-component`.
   The adapter of WASI preview 1 to WASI 0.2, that of the Wasmtime release in `MODULE.bazel`, turns the imports of
   `wasi_snapshot_preview1` into those of WASI 0.2. `dbdcx-pack` validates the component.

A repository with an extension needs the Rust target `wasm32-wasip1` in its toolchain, and `wasm32-unknown-unknown`
for the browser tests (see [Architecture](architecture.md), Extensions in other repositories).

Tools that remove custom sections, e.g. `wasm-tools strip`, can remove the manifest. Strip the module before it is
packed.

## Wasmtime

Native hosts use the component API of their engine:

1. **Compile** the file, once: `Component::from_binary(&engine, file)`.
2. **Link** the imports: the dbdcx interfaces, which the host implements, and WASI 0.2, e.g. with `wasmtime-wasi`. Then
   prepare the component for instantiation, once.
3. **Instantiate** it for every call that should run at the same time, each in a `Store` of its own.

`wasmtime::component::bindgen!` generates typed functions and resources from the WIT. The host keeps the handles of the
extension's resources as `ResourceAny`, and gives its own, e.g. the readers of external sources, as `Resource<T>`.
`dbdcx-test-native` shows this: `host.rs` implements the imports on the tables of the host core, and `convert.rs`
converts the types of the bindings into those of the host core.

### Engines in C++

The C API of Wasmtime has no typed bindings for components. An engine in C++ therefore uses an adapter in Rust behind a
C ABI of its own, as Hyper does. The adapter has the bindings that Wasmtime generates and the implementations of the
imports, and knows the threads and the HTTP client of the engine. It belongs to the engine, not to the SDK.

## Browsers

Browsers have no components. A host transpiles the component, e.g. with jco, into its core modules and JavaScript that
instantiates them and converts between the Canonical ABI and JavaScript values. The browser test host does it at build
time (`bazel/jco.bzl`):

```
<name>.wasm ── jco transpile ──► extension.js, extension.core.wasm, extension.core2.wasm, …
```

`extension.js` exports `instantiate(getCoreModule, imports, instantiateCore)`. The imports are objects by interface,
e.g. `imports['dbdcx:runtime/http'].start`, and those of WASI come from `@bytecodealliance/preview2-shim`. An instance
worker calls it once, and creates the resources of the extension with the classes that it exports.

- **Synchronous imports.** jco calls the imports synchronously. The browser test host implements them in the host
  worker, so the instance worker posts a message and waits with `Atomics.wait` until the host worker answers. The page
  must be cross-origin isolated (COOP and COEP headers) for that.
- **Synchronous compilation.** The test host fetches the core modules and compiles them with `new WebAssembly.Module`
  in the worker, because WebKit can fail to wake an idle worker when an asynchronous compilation is done.
- **Values.** jco gives variants as `{tag, val}`, records as objects with fields in camel case, options as the value or
  `undefined`, `list<u8>` as `Uint8Array`, 64 bits as bigints, and the error of a `result` that an import returns as an
  exception with a `payload`.

## Alternatives

- **A core module on a shared memory**, the first version. Instances of one module shared a memory, so workers could
  share pointers, and browsers compiled the file as it is. Native hosts needed a trampoline in a custom section for the
  typed bindings of their engine, and both the SDKs and the hosts needed code for threads, the heap and the layouts of
  the Canonical ABI. [Concurrency](concurrency.md) explains why it is gone.
- **The module in a custom section of the component**, as in Hyper. The component would be a container that no host can
  use as it is.
- **Two files.** They have to be published, versioned and loaded together.
- **Transpiling in the browser.** jco can transpile at run time too, but it is large, and every page would do the same
  work. The host that publishes an extension can transpile it once.
- **Threads within components** (shared-everything-threads) would let instances share a memory again. Engines do not
  have them yet, and the contract does not need them.
