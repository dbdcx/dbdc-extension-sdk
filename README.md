<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="misc/logo/banner-dark-theme.svg">
    <img src="misc/logo/banner-light-theme.svg" alt="dbdcx" width="180">
  </picture>
</p>
<p align="center"><strong>SDK</strong></p>

---

dbdcx is an SDK for WebAssembly extensions of a SQL engine, written in Rust or C++. An extension is one WebAssembly
component with scalar and table functions, which native engines and browsers run. It is experimental: the interfaces
still change.

```sh
bazel test //...                                     # natively, in Chromium, Firefox and WebKit, and in Hyper
bazel build //packages/dbdcx-test-extensions/simple  # an extension, a component in a .wasm file
bazel run //packages/dbdcx-driver:run_integers_cpp   # call a function with the native driver
bazel run //packages/dbdcx-driver:run_integers_cpp.hyper_wasm_chrome  # the same call on Hyper in Chromium
bazel run //bazel:rustfmt                            # formats the Rust code
bazel run //bazel:clang_format                       # formats the C++ code
bazel run //bazel/compile_commands                   # compile_commands.json for clangd
```

Bazel downloads the toolchains and browsers. On Linux it also needs clang and lld, `libclang-rt-dev` and the
[libraries of WebKit](bazel/install_webkit_libraries.sh).

- [Overview](docs/overview.md): an extension in C++ and Rust, and how a table function runs
- [Design](docs/design/architecture.md) and the contracts of [runtime](docs/contract/runtime/v0.3.0.md) and
  [functions](docs/contract/functions/v0.3.0.md)
- [Debugging](docs/debugging.md) and [`dbdcx-driver`](packages/dbdcx-driver/README.md)
- Extensions: [TPC-H](https://github.com/dbdcx/dbdcx-tpch), [Excel](https://github.com/dbdcx/dbdcx-excel),
  [Snowflake](https://github.com/dbdcx/dbdcx-snowflake)
