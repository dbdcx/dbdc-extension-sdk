# AGENTS

Guidance for coding agents. Paths are relative to `docs/` unless they start with another top-level folder.

## Rules

- The contracts in `contract/` are normative. A change of behavior changes the contract first, in the same commit.
- Names fixed by the contracts (the `dbdcx-manifest` section, `dbdcx_*` exports, operation numbers, statuses,
  layouts) change only with a new contract version.
- Every SDK builds the reference extensions of `../examples/` and passes `../tests/conformance/`.
- Tests must not depend on timing. Wait for conditions, never for durations: a test passes because the host or the
  extension established a condition (a response held until enough requests are in flight, a morsel that spins until
  its yield flag is set, morsels that wait for each other), and a broken implementation makes it fail or hang until
  the test timeout. Assert what is guaranteed, e.g. bounds that follow from the protocol, not counts that depend on
  scheduling. Timers are allowed only to keep something eventually happening (a thread that keeps setting a flag) or
  as a safety release on the failure path; browsers may throttle them heavily.

## Index

- Contracts: `contract/worker/v0.1.0.md` (artifact, manifest, worker, memory, threads, step ABI, scheduling,
  reports, settings, secrets, HTTP),
  `contract/functions/v0.1.0.md` (lifecycle, steps, morsels, what may suspend, metadata, Arrow);
  FlatBuffers schemas in `../spec/` (`worker/worker.fbs`: manifest, secrets, report layout;
  `functions/functions.fbs`); every type and value is Arrow
- Design: `design/architecture.md` (layers, packages, the worker side of the SDKs, test hosts, CI, roadmap),
  `design/concurrency.md` (instances on shared memory, why the thread attach, suspension, locks and preemption,
  browsers, isolation),
  `design/flows.md` (diagrams: loading, attaching, steps and morsels, suspension, preemption, secrets, test hosts)
- Reports: `reports/spike_threads.md` (Rust worker and thread attach on wasi-libc)

## Build and test

Everything builds and tests with Bazel: `bazel test //...` runs every test, including rustfmt and clippy (tag `lint`).
`bazel run //bazel:rustfmt` formats the Rust files. After editing a crate spec in `bazel/crates/*.MODULE.bazel`,
repin with `CARGO_BAZEL_REPIN=1 bazel build //...`. Run `bazel test //...` before calling a change done.
The browser tests are `//packages/dbdcx-test-web:test_{chromium,firefox,webkit}`, the type check
`//packages/dbdcx-test-web:typecheck`; `bazel build //packages/dbdcx-test-web:site` builds the static test site. npm packages come from `pnpm-lock.yaml`; after
editing `package.json`, run `bazel run -- @pnpm//:pnpm --dir $PWD install --lockfile-only`.
