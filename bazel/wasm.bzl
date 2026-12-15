"""Extensions: modules for wasm32-wasip1-threads with the guest side of dbdcx.

`dbdcx_rust` builds a `rust_shared_library` for the platform //bazel/platforms:wasm32_wasip1_threads, `dbdcx_cc` a
`cc_binary` for //bazel/platforms:wasm32_wasip1_threads_cc. Both link the thread attach of dbdcx-wasi-threads and an
explicit memory maximum (runtime contract), and pack the trampoline of dbdcx-trampoline, which is built for
wasm32-unknown-unknown, into a custom section of the module `<name>.wasm` (runtime contract, Artifact). BUILD files load
them from defs.bzl.
"""

load("@rules_cc//cc:cc_binary.bzl", "cc_binary")
load("@rules_rust//rust:defs.bzl", "rust_shared_library")

_WASIP1_THREADS = Label("//bazel/platforms:wasm32_wasip1_threads")
_WASIP1_THREADS_CC = Label("//bazel/platforms:wasm32_wasip1_threads_cc")
_WASM32 = Label("//bazel/platforms:wasm32_unknown_unknown")
_THREAD_ATTACH = Label("//packages/dbdcx-wasi-threads:thread_attach")
_DBDCX = Label("//packages/dbdcx-rust:dbdcx")
_DBDCX_CC = Label("//packages/dbdcx-cpp:dbdcx")
_TRAMPOLINE = Label("//packages/dbdcx-trampoline:dbdcx_trampoline")
_PACK = Label("//packages/dbdcx-trampoline:pack")
_TRIPLE = "wasm32-wasip1-threads"

def _wasip1_threads_transition_impl(_settings, _attr):
    return {"//command_line_option:platforms": str(_WASIP1_THREADS)}

_wasip1_threads_transition = transition(
    implementation = _wasip1_threads_transition_impl,
    inputs = [],
    outputs = ["//command_line_option:platforms"],
)

def _wasip1_threads_cc_transition_impl(_settings, _attr):
    return {"//command_line_option:platforms": str(_WASIP1_THREADS_CC)}

_wasip1_threads_cc_transition = transition(
    implementation = _wasip1_threads_cc_transition_impl,
    inputs = [],
    outputs = ["//command_line_option:platforms"],
)

def _wasm32_transition_impl(_settings, _attr):
    return {"//command_line_option:platforms": str(_WASM32)}

_wasm32_transition = transition(
    implementation = _wasm32_transition_impl,
    inputs = [],
    outputs = ["//command_line_option:platforms"],
)

def _wasm_file(target):
    files = [f for f in target[DefaultInfo].files.to_list() if f.extension == "wasm"]
    if len(files) != 1:
        fail("expected one .wasm file of %s, got %s" % (target.label, files))
    return files[0]

def _pack(ctx):
    """Packs the trampoline into the module of `library`."""
    trampoline = _wasm_file(ctx.attr._trampoline[0])
    module = _wasm_file(ctx.attr.library[0])
    output = ctx.actions.declare_file(ctx.label.name + ".wasm")
    ctx.actions.run(
        executable = ctx.executable._pack,
        arguments = [trampoline.path, module.path, output.path],
        inputs = [trampoline, module],
        outputs = [output],
        mnemonic = "DbdcxPack",
    )
    return [DefaultInfo(files = depset([output]), runfiles = ctx.runfiles([output]))]

_PACK_ATTRS = {
    "_trampoline": attr.label(default = _TRAMPOLINE, cfg = _wasm32_transition),
    "_pack": attr.label(default = _PACK, executable = True, cfg = "exec"),
}

def _rust_extension_impl(ctx):
    # wasm32-wasip1 has the same constraints, so Bazel selects it silently if the threads toolchain is not registered.
    # rules_rust reads toolchains only from the root module.
    triple = ctx.attr._rust_toolchain[0][platform_common.ToolchainInfo].target_triple.str
    if triple != _TRIPLE:
        fail(("%s needs the Rust target %s, but the registered toolchain builds %s: add \"%s\" to the " +
              "extra_target_triples of rust.toolchain in the MODULE.bazel of the root module") %
             (ctx.label, _TRIPLE, triple, _TRIPLE))
    return _pack(ctx)

rust_extension = rule(
    implementation = _rust_extension_impl,
    doc = "The module of a rust_shared_library for wasm32-wasip1-threads, with the trampoline.",
    attrs = dict(
        _PACK_ATTRS,
        library = attr.label(mandatory = True, cfg = _wasip1_threads_transition),
        _rust_toolchain = attr.label(
            default = "@rules_rust//rust/toolchain:current_rust_toolchain",
            cfg = _wasip1_threads_transition,
        ),
    ),
)

cc_extension = rule(
    implementation = _pack,
    doc = "The module of a cc_binary for wasm32-wasip1-threads, with the trampoline.",
    attrs = dict(
        _PACK_ATTRS,
        library = attr.label(mandatory = True, cfg = _wasip1_threads_cc_transition),
    ),
)

def dbdcx_rust(name, srcs, deps = [], crate_name = None, max_memory_bytes = 64 * 1024 * 1024, visibility = None, **kwargs):
    """An extension `<name>.wasm` from Rust sources.

    Args:
        name: The name of the extension; the library is `<name>_library`
        srcs: The Rust sources
        deps: Rust dependencies besides dbdcx
        crate_name: The crate name, by default the name with `_` for `-`
        max_memory_bytes: The explicit maximum of the shared memory, a multiple of 64 KiB
        visibility: The visibility of the extension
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
        # Only meaningful for wasm32-wasip1-threads; built through the extension
        tags = ["manual"],
        **kwargs
    )
    rust_extension(
        name = name,
        library = ":" + name + "_library",
        visibility = visibility,
    )

def dbdcx_cc(name, srcs, deps = [], max_memory_bytes = 64 * 1024 * 1024, visibility = None, **kwargs):
    """An extension `<name>.wasm` from C++ sources, in C++23 and without exceptions.

    Args:
        name: The name of the extension; the module without the trampoline is `<name>_library`
        srcs: The C++ sources
        deps: C++ dependencies besides dbdcx. They are built with wasi-sdk
        max_memory_bytes: The explicit maximum of the shared memory, a multiple of 64 KiB
        visibility: The visibility of the extension
        **kwargs: Passed to the binary
    """
    cc_binary(
        name = name + "_library",
        srcs = srcs,
        deps = deps + [_DBDCX_CC],
        additional_linker_inputs = [_THREAD_ATTACH],
        linkopts = [
            "-Wl,--max-memory=%d" % max_memory_bytes,
            "$(execpath %s)" % _THREAD_ATTACH,
        ],
        # Only meaningful for wasm32-wasip1-threads; built through the extension
        tags = ["manual"],
        **kwargs
    )
    cc_extension(
        name = name,
        library = ":" + name + "_library",
        visibility = visibility,
    )
