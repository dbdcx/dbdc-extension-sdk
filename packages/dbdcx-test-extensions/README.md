# dbdcx-test-extensions

The extensions under test, built once for `wasm32-wasip1-threads`. Both test hosts run the same module output: the
native host (`dbdcx-test-native`) loads it from Bazel, the browser site (`dbdcx-test-web`) serves a copy of it.

- `probe`: stack, TLS and shared-state probes of the thread handshake
- `suspend`: scalar functions, and table functions that consume table inputs, suspend on HTTP (in morsels, around them
  and while the call is planned), read external sources, emit, yield, chain steps, spin and hold locks
