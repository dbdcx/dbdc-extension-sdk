"""Extensions: Rust crates built for wasm32-wasip1-threads with the guest side of dbdcx.

`dbdcx_rust` builds a `rust_shared_library` for the platform //bazel/platforms:wasm32_wasip1_threads, linked with the
thread attach of dbdcx-wasi-threads and an explicit memory maximum (runtime contract), and names the module `<name>.wasm`.
BUILD files load it from defs.bzl.
"""

load("@rules_rust//rust:defs.bzl", "rust_shared_library")

_WASIP1_THREADS = Label("//bazel/platforms:wasm32_wasip1_threads")
_THREAD_ATTACH = Label("//packages/dbdcx-wasi-threads:thread_attach")
_DBDCX = Label("//packages/dbdcx-rust:dbdcx")
_TRIPLE = "wasm32-wasip1-threads"

def _wasip1_threads_transition_impl(_settings, _attr):
    return {"//command_line_option:platforms": str(_WASIP1_THREADS)}

_wasip1_threads_transition = transition(
    implementation = _wasip1_threads_transition_impl,
    inputs = [],
    outputs = ["//command_line_option:platforms"],
)

def _extension_module_impl(ctx):
    # wasm32-wasip1 has the same constraints, so Bazel selects it silently if the threads toolchain is not registered.
    # rules_rust reads toolchains only from the root module.
    triple = ctx.attr._rust_toolchain[0][platform_common.ToolchainInfo].target_triple.str
    if triple != _TRIPLE:
        fail(("%s needs the Rust target %s, but the registered toolchain builds %s: add \"%s\" to the " +
              "extra_target_triples of rust.toolchain in the MODULE.bazel of the root module") %
             (ctx.label, _TRIPLE, triple, _TRIPLE))
    modules = [f for f in ctx.attr.library[0][DefaultInfo].files.to_list() if f.extension == "wasm"]
    if len(modules) != 1:
        fail("expected one .wasm file of %s, got %s" % (ctx.attr.library[0].label, modules))
    output = ctx.actions.declare_file(ctx.label.name + ".wasm")
    ctx.actions.symlink(output = output, target_file = modules[0])
    return [DefaultInfo(files = depset([output]), runfiles = ctx.runfiles([output]))]

extension_module = rule(
    implementation = _extension_module_impl,
    doc = "The .wasm of a rust_shared_library built for wasm32-wasip1-threads.",
    attrs = {
        "library": attr.label(mandatory = True, cfg = _wasip1_threads_transition),
        "_rust_toolchain": attr.label(
            default = "@rules_rust//rust/toolchain:current_rust_toolchain",
            cfg = _wasip1_threads_transition,
        ),
    },
)

def dbdcx_rust(name, srcs, deps = [], crate_name = None, max_memory_bytes = 64 * 1024 * 1024, visibility = None, **kwargs):
    """An extension `<name>.wasm` from Rust sources.

    Args:
        name: The name of the module target; the library is `<name>_library`
        srcs: The Rust sources
        deps: Rust dependencies besides dbdcx
        crate_name: The crate name, by default the name with `_` for `-`
        max_memory_bytes: The explicit maximum of the shared memory, a multiple of 64 KiB
        visibility: The visibility of the module target
        **kwargs: Passed to the library
    """
    rust_shared_library(
        name = name + "_library",
        crate_name = crate_name or name.replace("-", "_"),
        srcs = srcs,
        deps = deps + [_DBDCX],
        compile_data = [_THREAD_ATTACH],
        rustc_flags = [
            "-Clink-arg=--max-memory=%d" % max_memory_bytes,
            "-Clink-arg=$(execpath %s)" % _THREAD_ATTACH,
        ],
        # Only meaningful for wasm32-wasip1-threads; built through the module target
        tags = ["manual"],
        **kwargs
    )
    extension_module(
        name = name,
        library = ":" + name + "_library",
        visibility = visibility,
    )
