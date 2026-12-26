# Packaging

What is in the `.wasm` file of an extension, how it is built, and how browsers and Wasmtime load it. The normative rules
are in the [runtime contract](../contract/runtime/v0.3.0.md) (Artifact, Imports And Exports); this document explains
them. Why every instance has a memory of its own is in [Concurrency](concurrency.md).

## The File

An extension is one file for all hosts: a WebAssembly component of the world `dbdcx:functions/extension`.

```
xlsx.wasm                         a component: the extension
├── section "dbdcx-manifest"      a FlatBuffer: id, title, description, version, capabilities, functions with
│                                 their kind and description, examples
├── imports                       dbdcx:runtime/work, http, …, dbdcx:functions/execution, and WASI 0.2
├── exports                       dbdcx:runtime/work-execution, dbdcx:functions/scalar-function, table-function
└── core modules                  the module that the language built, and those of the WASI adapter
```

A component imports only the interfaces that it uses: an extension without HTTP does not import `dbdcx:runtime/http`.

The manifest comes first, so a host or the registry reads it from the first bytes of the file.

## Building

`dbdcx_rust` and, from C++ sources, `dbdcx_cc` (`bazel/defs.bzl`) make the file:

```
sources of the extension ──► wasm32-wasip1 ──► core module ──┐
spec/current/*/*.wit ────────────────────────────────────────┼─ wasm-tools ──► component ─┐
wasi_snapshot_preview1.reactor.wasm ─────────────────────────┘                            ├─ manifest ──► <name>.wasm
dbdcx.yaml ───────────────────────────────────────────────────────────────────────────────┘
```

1. The extension is compiled for `wasm32-wasip1`, without threads, with an explicit memory maximum
   (`max_memory_bytes`, 64 MiB by default). The bindings are generated from the WIT: in Rust by the macro of
   `wit-bindgen`, in C++ as bindings in C by `spec/bindgen`.
2. `wasm-tools component embed` embeds the world of the WIT into the module, also for modules whose bindings do not
   carry it (C), and `wasm-tools component new` makes a component of it. The adapter of WASI preview 1 to WASI 0.2,
   that of the Wasmtime release in `MODULE.bazel`, turns the imports of `wasi_snapshot_preview1` into those of WASI
   0.2. `wasm-tools` validates the component. It is built from crates.io in a crate universe of its own (`@wasm_tools`),
   so that its features do not change the crates that extensions are built with.
3. `packages/dbdcx-manifest` writes the manifest of `dbdcx.yaml` (the `manifest` of the rule) into the component. It
   checks the manifest, and that its functions are those that the extension registers: `dbdcx::export!` and
   `DBDCX_SCALAR`/`DBDCX_TABLE` list them as lines `<kind> <name>` in the custom section `dbdcx-registered` of the
   module. The version of the capability `functions` is that of the interfaces of the component.

`dbdcx.yaml` of an extension:

```yaml
name: excel
title: Excel Files
description: >
  Reads the sheets of Excel files. A long description is a folded block, whose lines YAML joins with spaces.
version: 0.3.0
logo:
  light_theme: logo/light.svg
  dark_theme: logo/dark.svg
  monochrome: logo/monochrome.svg

functions:
  - name: read_xlsx
    kind: table
    description: Reads a sheet of an Excel file.
    parameters:
      - name: source
        kind: external_source
        description: The file, e.g. 's3://bucket/report.xlsx'.
      - name: sheet
        type: varchar
        optional: true
        description: The name of the sheet. Without it, the first sheet of the file.

  - name: cell_values
    kind: scalar
    description: The values of a range of cells, e.g. B3:F3, as numbers.
    parameters:
      - name: cells
        type: {name: varchar, length: 20}
    returns:
      name: array
      element: {name: numeric, precision: 18, scale: 2}

examples:
  - title: Read a sheet
    description: Reads the first sheet of a file.
    function: read_xlsx
    statements:
      - |
        SELECT *
        FROM read_xlsx('s3://bucket/report.xlsx')
```

A function declares its signature, which the host registers without running the extension:

- `parameters`, in SQL order, `[]` for none. A call has an argument for each, in this order (functions contract,
  Metadata). The `kind` of a parameter is that of its argument: `scalar` (the default), `table_input`, `schema`,
  `table_reference` or `external_source`. Table inputs are numbered in their order.
- A scalar parameter has a `type`. It can be `optional`, after the parameters that are not: a call may leave it out,
  and the function then gets NULL, a constant in the metadata. Defaults are up to the extension.
- A parameter can have a `description`, which hosts show in completions and the hub on the page of the extension. It says
  what the name and the type do not: the meaning, the unit or the values that it takes, and for an optional parameter
  what a call gets that leaves it out.
- `returns`: the type of the result of a scalar function. A table function has none: its planner describes the output
  of every call.

A type is a map with its `name` and its attributes, or only the name of a type without attributes, e.g. `bigint`. The
manifest has its Arrow field (functions contract, Types And Values), nullable, named after the parameter, or `result`:

| Type | Arrow field |
| --- | --- |
| `bool` | Boolean |
| `smallint`, `integer`, `bigint` | Int16, Int32, Int64 |
| `oid` | UInt32, `dbdcx:type` `Oid` |
| `float`, `double` | Float32, Float64 |
| `varchar`, `{name: varchar, length: n}` | Utf8; with a length, `dbdcx:max_string_length` `n` |
| `{name: char, length: n}`, `char1` | Utf8, `dbdcx:type` `Char` and `dbdcx:max_string_length` `n`, or `Char1` |
| `json` | Utf8, `dbdcx:type` `JSON` |
| `bytea`, `geography` | Binary; `geography` with `dbdcx:type` `Geography` |
| `{name: numeric, precision: p, scale: s}` | Decimal128(p, s), p 1 to 38, s at most p |
| `{name: bignumeric, precision: p, scale: s}` | The same, with `dbdcx:type` `BigNumeric` |
| `date`, `time` | Date64, Time64 microseconds |
| `timestamp`, `timestamptz` | Timestamp microseconds, without a time zone, or `Utc` |
| `interval` | Interval MonthDayNano |
| `{name: array, element: <type>}` | List with the field `element` of the type |

Types of more kinds, e.g. structs, will be maps with attributes of their own. `manifest print` writes every type as a
map.

The `logo` is optional: images that hosts show next to the title, `light_theme` on a light background and, optionally,
`dark_theme` on a dark one, for which hosts otherwise take `light_theme`. They are files next to `dbdcx.yaml` or below
it, which the manifest carries: an SVG or a PNG of at most 64 KiB, square. A PNG has 64 to 1024 pixels on each side.
An SVG has no scripts, `javascript:` URLs or event attributes such as `onload`, which would run where a link opens the
file. The rules pass the `.svg` and `.png` files in `logo/`, and those next to `dbdcx.yaml` whose names start with
`logo`, to the manifest tool, or those of `logos`. `manifest print` writes them as data URLs.

`monochrome` (from contract 0.3.0) is an optional third image, for hosts that draw the logo in a color of their theme:
an SVG that paints only with `currentColor`, on a transparent background. Hosts use only its alpha channel, e.g. as a CSS
mask, so a background would become a filled square. The manifest tool checks that it is an SVG with `currentColor`.

Fields of `dbdcx.yaml` and of `logo` that the manifest tool does not know are warnings, not errors, so a manifest with a
field of a newer SDK builds with an older one, without the field. Unknown fields of functions, parameters and examples
are errors.

The contract lets a scalar and a table function have the same name, but the manifest tool does not write such a
manifest: Hyper finds their calls ambiguous, and applications install functions by name. Every value is a string as
written: the manifest tool asks for strings, so `version: 0.10.0` or `title: yes` need no quotes, as they would for a
YAML reader that guesses types. Multi-line SQL is a literal block (`|`), which keeps only the indentation within it;
descriptions and statements lose trailing whitespace and the blank lines around them, e.g. the final newline of a block.
A key twice and a key that the manifest does not have are errors.
`bazel run @dbdcx//packages/dbdcx-manifest:manifest -- print <file>` prints the manifest of an extension as JSON.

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

Browsers have no components. JavaScript hosts run the code module of the component with `@dbdcx/loader`, which has glue
that jco generated for every version of the contract, and a WASI of its own ([versioning](versioning.md)):

```
<name>.wasm ── load ──► code module + glue/<version>/ of @dbdcx/loader ── instantiate(imports) ──► exports
```

The imports are objects by interface, e.g. `imports['dbdcx:runtime/http'].start`. An instance worker of the browser test
host instantiates the extension once, and creates its resources with the classes that the instance exports.

- **Synchronous imports.** jco calls the imports synchronously. The browser test host implements them in the host
  worker, so the instance worker posts a message and waits with `Atomics.wait` until the host worker answers. The page
  must be cross-origin isolated (COOP and COEP headers) for that.
- **Streaming compilation.** The test host loads the extension with `loadStreaming(fetch(url))`, which compiles the
  code module while it downloads, once: its instance workers get the compiled module.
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
- **Transpiling per extension**, at build time or in the browser. Pages would run JavaScript that comes with each
  extension, or evaluate generated JavaScript ([versioning](versioning.md)).
- **Threads within components** (shared-everything-threads) would let instances share a memory again. Engines do not
  have them yet, and the contract does not need them.
