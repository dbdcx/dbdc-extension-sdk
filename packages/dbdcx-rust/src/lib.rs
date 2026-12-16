//! dbdcx: the SDK for WebAssembly extensions.
//!
//! The contracts in `docs/contract/` are normative. `runtime` implements the guest side of the runtime contract
//! (calls that wait, HTTP, external sources, logging), `functions` the functions capability. Events for the
//! log of the host go through [`runtime::logging`], also what the extension and its dependencies log with the macros of
//! [`log`]. The interfaces are in `spec/current/*/*.wit`.

// Allowed only where the extension meets the host: the generated bindings and the names of exports
#![deny(unsafe_code)]

#[allow(unsafe_code, clippy::all, missing_docs, reason = "generated")]
#[doc(hidden)]
pub mod bindings {
    wit_bindgen::generate!({
        path: ["../../spec/current/runtime/runtime.wit", "../../spec/current/functions/functions.wit"],
        world: "dbdcx:functions/extension",
        generate_all,
        pub_export_macro: true,
        export_macro_name: "export_interfaces",
        default_bindings_module: "dbdcx::bindings",
        // `_initialize` runs the constructors of every instance
        disable_run_ctors_once_workaround: true,
    });
}
pub mod functions;
pub mod runtime;

// The crates of the API: extensions must use the same ones, also in other repositories. `log` is the logger of the host
pub use {arrow_array, arrow_buffer, arrow_ipc, arrow_schema, log};

pub use dbdcx_schemas as schemas;
pub use runtime::Error;
