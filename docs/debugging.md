# Resolving Guest Stack Frames

Build with `-c dbg` to include DWARF in C++ and Rust extensions. Set `split_debug = True` on `dbdcx_cc` or
`dbdcx_rust` to remove DWARF before packaging. Request the `dbdcx_core` output group to keep the original linked
module. Archive it with the SHA-256 of the component you register.

```sh
bazel build -c dbg --output_groups=+dbdcx_core //packages/dbdcx-test-extensions/cpp:simple
bazel cquery -c dbg --output_groups=dbdcx_core --output=files //packages/dbdcx-test-extensions/cpp:simple
```

Use the core module for frames in the extension's own code. A function index and offset are local to one core module.
The WASI adapter has separate indices. Keep debug artifacts private because they may contain source paths and names.

For a native Hyper `wasm-udf-trap` event, find the `code` section containing the frame's `component-offset` in
`wasm-tools objdump extension.wasm`. Subtract that section's start and add the start of `code` from
`wasm-tools objdump guest-core.wasm`. Pass the resulting byte offset to the WASI SDK's `llvm-addr2line` to
resolve the frame against the original linked module.

```sh
# Example with component-offset 429815 and code starting at 14141 and 10020, respectively
llvm-addr2line -C -f -e guest-core.wasm "$(printf '0x%x' "$((429815 - 14141 + 10020))")"
```
