# dbdcx

dbdcx is an SDK for WebAssembly extensions of a SQL engine: scalar and table functions today, further capabilities
later. An extension is a core Wasm module with a manifest, run on a shared heap; functions are operators made of steps that
are worked on in parallel morsels.
