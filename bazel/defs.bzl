"""The public rules of dbdcx. Extensions load them from here; the other files of this folder are internal."""

load(":wasm.bzl", _dbdcx_rust = "dbdcx_rust")

dbdcx_rust = _dbdcx_rust
