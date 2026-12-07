# dbdcx-test-extensions

The extensions under test, built once for `wasm32-wasip1-threads`. Both test hosts run the same modules: the native host
(`dbdcx-test-native`) loads them from Bazel, the browser site (`dbdcx-test-web`) serves copies of them. Each extension
covers one topic, so a test loads only what it needs:

- `external_sources`: reads external sources in ranges and as streams, also while the call is planned
- `inputs`: table functions that consume breaking and pipelined table inputs
- `lifecycle`: chains of steps, serial steps, HTTP waits around the morsels and while the call is planned, live states
- `preemption`: morsels that spin and hold locks without suspending
- `probe`: stack, TLS and shared-state probes of the thread handshake
- `scheduler`: morsels that wait on HTTP, for each other and for a yield request
- `secrets`: reads a field of a secret
- `simple`: scalar functions, and a table function without inputs, with Arrow outputs

`common` is no extension but a library with what several of them share.
