"""The public rules of dbdcx. Extensions load them from here; the other files of this folder are internal."""

load(":browser_test.bzl", _dbdcx_browser_test = "dbdcx_browser_test")
load(":lint.bzl", _clippy_test = "clippy_test", _rustfmt_test = "rustfmt_test")
load(":wasm.bzl", _dbdcx_rust = "dbdcx_rust")

clippy_test = _clippy_test
dbdcx_browser_test = _dbdcx_browser_test
dbdcx_rust = _dbdcx_rust
rustfmt_test = _rustfmt_test
