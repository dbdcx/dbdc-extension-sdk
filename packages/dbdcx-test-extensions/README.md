# dbdcx-test-extensions

The extensions under test, built once for `wasm32-wasip1-threads`. Both test hosts run the same modules: the native host
(`dbdcx-test-native`) loads them from Bazel, the browser site (`dbdcx-test-web`) serves copies of them. Each extension
covers one topic, so a test loads only what it needs:

- `external_sources`: reads external sources in ranges and as streams, also while the call is planned
- `inputs`: table functions that read breaking and pipelined table inputs, also in tasks
- `lifecycle`: phases of tasks, HTTP waits around a task and while the call is planned, plan data, live states
- `preemption`: a function that spins without suspending
- `probe`: stack, TLS and shared-state probes of the thread handshake
- `scheduler`: tasks that wait on HTTP and for a yield request, spawn tasks, read shared state, return results and fail
- `secrets`: reads a field of a secret
- `simple`: scalar functions, and a table function without inputs, with Arrow outputs

`common` is no extension but a library with what several of them share.
