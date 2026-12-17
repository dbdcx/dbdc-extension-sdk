# dbdcx-test-extensions

The extensions under test, built once for `wasm32-wasip1` and packed as components. Both test hosts run the same
components: the native host (`dbdcx-test-native`) loads them from Bazel, the browser site (`dbdcx-test-web`) serves them
as jco transpiled them. Each extension covers one topic, so a test loads only what it needs:

- `arguments`: reads a string argument
- `external_sources`: reads external sources in ranges and as streams, also while the call is planned
- `federation` ([Rust](federation/src/lib.rs), [C++](cpp/federation.cc)): resolves remote tables and checks the
  credentials and projection of a combined query. `public_query` demonstrates an empty target selection.
- `inputs`: table functions that read breaking and pipelined table inputs
- `lifecycle`: one task after the other, HTTP waits around a task and while the call is planned, plan data, live states
- `logging`: logs at every level while the call is planned, in `run` and in a worker
- `preemption`: a function that spins without suspending
- `scheduler`: workers that wait on HTTP and for a yield request, read the state of their task, return results and fail
- `simple`: scalar functions, and a table function without inputs, with Arrow outputs

`cpp/` has the same extensions in C++, with the same functions. Both test hosts run the same tests on them: the tests
`<name>_cpp_test` natively and `test_cpp_<browser>` in browsers.

`common` is no extension but a library with what several of them share.
