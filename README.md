# dbdcx

dbdcx is an SDK for WebAssembly extensions of a SQL engine: scalar and table functions today, further capabilities
later. An extension is a core Wasm module with a manifest, run on a shared heap; functions are operators made of steps that
are worked on in parallel morsels.

- Contracts: [worker](docs/contract/worker/v0.1.0.md), [functions](docs/contract/functions/v0.1.0.md)
- Design: [architecture](docs/design/architecture.md)
- SDKs: Rust and C++ (in progress), Go (under evaluation)
