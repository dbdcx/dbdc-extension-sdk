# Versioning

Extensions and hosts meet at the contract: the WIT and the FlatBuffers schemas in `spec/current/`, which the SDKs build
from, and every released version in `spec/released/<version>/`. The version is in the name of every import and export of
an extension, e.g. `dbdcx:runtime/tasks@0.1.0`, so a host knows from the module alone what an
extension needs. This document explains how versions are made and frozen, how an extension is checked against its
version, and how JavaScript hosts run every version with `@dbdcx/loader`.

## The Contract Version

- **One version.** `dbdcx:runtime` and `dbdcx:functions` always have the same version, and their schemas belong to it. A
  host supports contract 0.1.0, not a pair of versions. The tool `contract` (`packages/dbdcx-loader-contract`) fails if
  the two packages differ.
- **Released versions are frozen.** A release copies `spec/current/` to `spec/released/<version>/`.
  `//packages/dbdcx-loader-contract:contract_test` fails if `spec/current/` has the version of a release but differs
  from its copy. Doc comments are left out of the comparison, and so are the comments and the spacing of the schemas,
  so fixing docs needs no new version. The failure lists the lines that changed.
- **The manifest can grow.** The one change that a released version allows is a new optional field at the end of a table
  of the manifest, e.g. the `description` of a parameter in 0.3.0. Older readers skip it, newer ones take a file without
  it, and no call depends on it, so a new version would only keep extensions from hosts that could run them. The field
  goes into `spec/current/` and the contract documents of the version; `spec/released/<version>/` stays as it was
  released. The test allows nothing else: no required field, none before another one, and none in the metadata of calls.
- **The next version is a draft.** The first change after a release makes `spec/current/` `<next>-draft`, e.g.
  `0.4.0-draft`, in both packages, and a release removes the suffix. A draft can still change without a new name, so
  nothing that stays depends on one: the registry rejects extensions of drafts (Checking Extensions), and releases of
  `@dbdcx/loader` run none.
- **Exact versions.** A version matches only itself: before 1.0 every change to the interfaces is a minor version, and
  the patch number stays 0. Old extensions keep working because hosts run several versions side by side, not because a
  version accepts another.

Releasing a version: remove `-draft` from both packages in `spec/current/`, copy `spec/current/` to
`spec/released/<version>/`, and name the contract documents after it (`docs/contract/*/v<version>.md`).

## Checking Extensions

`contract check <extension>…` checks the code module of each extension, the first core module of its component,
against the reference of its version (Reference Components):

- the version in the names of its imports and exports of dbdcx interfaces is one released version;
- every function that it imports, of dbdcx and of WASI preview 1, is a function of the reference, with the same type;
- every function that the reference exports, the exports of the world and their post-returns, it exports with the same
  type;
- the component itself imports only interfaces that the reference component imports, of WASI with a compatible version
  (`0.2` for 0.2.x), since a newer adapter imports newer patch versions. A component of the SDK cannot import more, as
  its adapter implements preview 1 with those interfaces; one made with another adapter or of more modules could, e.g.
  `wasi:sockets`, which native hosts need not provide;
- it has a valid manifest (`dbdcx-manifest`, see [packaging](packaging.md)) whose capability `functions` is of the
  same version.

The test extensions in Rust and C++ pass it in `contract_test`. The registry is to run it on every artifact before it
publishes one, and to record the version in its index, so hosts can tell which extensions they run. An extension that
passes runs with the glue of its version: it imports nothing that the glue lacks and exports everything that the glue
calls.

## Reference Components

The reference component of a version is the component of a module that imports every function of the world and every
function of WASI preview 1 that the adapter implements, and exports every function of the world:

```
spec/released/<version>/*.wit ── dummy module ──► + every import of WASI preview 1 ── pack ──► <version>.wasm
```

wit-component trims the adapter to the functions of WASI that the module imports, and jco generates glue only for what
a component imports. Importing everything keeps the whole adapter and all of the glue, so the glue of the reference runs
the code module of any extension of that version, which imports a subset. The dummy module exports post-returns for
constructors, which the bindings of Rust and C++ do not have, because a constructor returns a handle and frees nothing;
the reference leaves them out.

`contract references <folder>` writes the reference of every released version, and of `spec/current/` if it is a draft.

## @dbdcx/loader

JavaScript hosts run extensions with `@dbdcx/loader` (`packages/dbdcx-loader`), in browsers, Node.js and other runtimes.
An extension brings no JavaScript: the package has the glue of every version, generated by jco from the references.

```js
const extension = await loadStreaming(fetch(url)); // the component, or load(bytes)
extension.contract; // e.g. '0.1.0'
const instance = await extension.instantiate({ 'dbdcx:runtime/tasks': { produceMorsel, takeResult }, … });
```

The example uses the released `0.1.0` contract. In `0.3.0` the work interface is `dbdcx:runtime/work` and the
guest exports `workExecution`. An embedding that runs components from both versions supplies the import name for
each version.

`load` takes the code module out of the component, compiles it and reads its version. `loadStreaming` does the same with
a response while it downloads: it reads the component's own sections before the code module, about 3.5 KB in 40
sections, which takes microseconds, passes the code module to `WebAssembly.compileStreaming` as it arrives, and stops
the download at its end, before the adapter and the wiring (about 24 KB). `instantiate` loads the glue of that version,
gives it the code module of the extension in place of the reference's, and the adapter and the helper modules of the
reference for the rest. The glue of each version is a module of its own, loaded when an extension needs it, so bundlers
split it and a page downloads only the versions that it runs. The helper modules are in base64 in JavaScript, so every
runtime and bundler loads them alike. `build.mjs` removes two fallbacks of jco's glue that never run in the loader but
that bundlers follow: fetching core modules next to the glue, for which webpack copies the whole folder, and importing
`node:fs/promises`. Vite, esbuild and webpack each make a chunk of the glue and one of the helper modules for every
version, without warnings. Nothing is evaluated from text, so pages need `'wasm-unsafe-eval'` but not `'unsafe-eval'`.

- **WASI of its own.** An instance gets clocks and random bytes, and writes stdout and stderr to the host. It has no
  environment variables, arguments, stdin, files or terminal, in every runtime. `exit` traps. The WASI of
  `@bytecodealliance/preview2-shim` differs per runtime: in Node.js it gives an extension `process.env` and the real
  stdin.
- **Types.** `glue/<version>/` has the types that jco generates for the imports and exports of the version.
- **Versions of the package.** A release `v<version>` of the SDK publishes `<version>` under the npm tag `latest`; its
  version is that of `packages/dbdcx-loader/package.json` and of `MODULE.bazel`. A push to main publishes
  `<version>-main.<run>` under `next`, if its files differ from the last one under `next`: the build is deterministic,
  so the same sources give the same files. After a release, the version of `package.json` must move on, or builds of
  main fail. Dropping a contract version is a major release.

`.github/workflows/publish_loader.yml` publishes with npm's trusted publishing, so builds have provenance. npm checks
the workflow that calls it: the package trusts `on_push_main.yml` and `on_push_tag.yml` of `dbdcx/dbdc-extension-sdk`.

## Alternatives

- **Glue per extension.** jco generates glue for what a component imports, so every extension had its own, generated
  at build time. The extension would have to ship it, and a page would run JavaScript that comes with the extension,
  which a signature does not make safe.
- **Transpiling in the browser.** jco can run in the page, 6 MB of Wasm, and transpile each extension. The generated
  JavaScript then has to be evaluated, which needs `'unsafe-eval'` or `blob:` scripts.
- **Semver ranges.** The component model can treat `0.1.1` as compatible with `0.1.0`. The glue matches import names
  exactly, so every version needs its own glue anyway, and ranges would only add rules about which versions match.
- **A version per package.** `dbdcx:functions` could move on without `dbdcx:runtime`. Hosts would then support pairs of
  versions, for little gain: the packages are released together.
