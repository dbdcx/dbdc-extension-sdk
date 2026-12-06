# AGENTS

Guidance for coding agents. Paths are relative to `docs/` unless they start with another top-level folder.

## Rules

- The contracts in `contract/` are normative. A change of behavior changes the contract first, in the same commit.
- Names fixed by the contracts (the `dbdcx-manifest` section, `dbdcx_*` exports, operation numbers, statuses,
  layouts) change only with a new contract version.
- Every SDK builds the reference extensions of `../examples/` and passes `../tests/conformance/`.

## Index

- Contracts: `contract/worker/v0.1.0.md` (artifact, manifest, worker, memory, threads, step ABI, scheduling,
  reports, settings, secrets, HTTP),
  `contract/functions/v0.1.0.md` (steps, morsels, metadata, Arrow); FlatBuffers schemas in `../spec/`
  (`worker/worker.fbs`: manifest, secrets, report layout; `functions/functions.fbs`); every type and value is Arrow
- Design: `design/architecture.md` (layers, packages, the worker side of the SDKs, test hosts, CI, roadmap),
  `design/flows.md` (diagrams: loading, attaching, steps and morsels, suspension, preemption, secrets, test hosts)
- Reports: `reports/spike_threads.md` (Rust worker and thread attach on wasi-libc)

## Build and test

Everything builds and tests with Bazel: `bazel test //...` runs every test, including rustfmt and clippy (tag `lint`).
`bazel run //bazel:rustfmt` formats the Rust files. After editing a crate spec in `bazel/crates/*.MODULE.bazel`,
repin with `CARGO_BAZEL_REPIN=1 bazel build //...`. Run `bazel test //...` before calling a change done.
The browser tests are `//packages/dbdcx-testhost-web/test:test_{chromium,firefox,webkit}`; `bazel build
//packages/dbdcx-testhost-web/test:site` builds the static test site. npm packages come from `pnpm-lock.yaml`; after
editing `package.json`, run `bazel run -- @pnpm//:pnpm --dir $PWD install --lockfile-only`.
