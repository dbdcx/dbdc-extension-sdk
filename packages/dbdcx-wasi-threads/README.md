# dbdcx-wasi-threads

The language-independent part of the worker side of the SDKs that needs assembly: attaching a worker instance to a reserved
thread on wasi-libc (`dbdcx_thread_attach`). The Rust and C++ SDKs link it; see `docs/design/architecture.md`.
