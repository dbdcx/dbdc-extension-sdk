//! The trampoline of an extension. It has a memory of its own, so it can be a component, and passes every call on to
//! the import of the same name, which the host implements with the shared module. It is the same for all extensions.
//!
//! All of its code is generated: `bindings` by wit-bindgen, `trampoline` by `//spec/bindgen`.

#[allow(clippy::all, missing_docs)]
mod bindings {
    wit_bindgen::generate!({
        // Copies of spec/*/*.wit next to the generated `trampoline` (BUILD.bazel)
        path: ["wit/runtime.wit", "wit/functions.wit", "wit/trampoline.wit"],
        world: "dbdcx:trampoline/trampoline",
        generate_all,
    });
}
#[allow(clippy::all)]
mod trampoline;

struct Trampoline;

bindings::export!(Trampoline with_types_in bindings);
