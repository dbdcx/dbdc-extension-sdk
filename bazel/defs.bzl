"""The public rules of dbdcx. Extensions load them from here; the other files of this folder are internal."""

load(":browser_test.bzl", _dbdcx_browser_test = "dbdcx_browser_test", _dbdcx_hyper_test = "dbdcx_hyper_test")
load(":driver_case.bzl", _dbdcx_driver_case = "dbdcx_driver_case")
load(":lint.bzl", _clang_format_test = "clang_format_test", _clippy_test = "clippy_test", _rustfmt_test = "rustfmt_test")
load(":wasm.bzl", _dbdcx_cc = "dbdcx_cc", _dbdcx_rust = "dbdcx_rust")

clang_format_test = _clang_format_test
clippy_test = _clippy_test
dbdcx_browser_test = _dbdcx_browser_test
dbdcx_cc = _dbdcx_cc
dbdcx_driver_case = _dbdcx_driver_case
dbdcx_hyper_test = _dbdcx_hyper_test
dbdcx_rust = _dbdcx_rust
rustfmt_test = _rustfmt_test
