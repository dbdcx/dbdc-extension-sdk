"""Extensions: modules for wasm32-wasip1 with the guest side of dbdcx.

`dbdcx_rust` builds a `rust_shared_library` for the platform //bazel/platforms:wasm32_wasip1, `dbdcx_cc` a `cc_binary`
for //bazel/platforms:wasm32_wasip1_cc. Both link an explicit memory maximum (runtime contract), and pack the module into
the component `<name>.wasm` with wasm-tools and the manifest of `dbdcx.yaml` and its logo (runtime contract, Artifact).
BUILD files load them from defs.bzl.
"""

load("@rules_cc//cc:cc_binary.bzl", "cc_binary")
load("@rules_rust//rust:defs.bzl", "rust_shared_library")

_WASIP1 = Label("//bazel/platforms:wasm32_wasip1")
_WASIP1_CC = Label("//bazel/platforms:wasm32_wasip1_cc")
_DBDCX = Label("//packages/dbdcx-rust:dbdcx")
_DBDCX_CC = Label("//packages/dbdcx-cpp:dbdcx")
_WASM_TOOLS = Label("@wasm_tools//:wasm-tools__wasm-tools")
_MANIFEST = Label("//packages/dbdcx-manifest:manifest")
_ADAPTER = Label("@wasi_preview1_adapter//file")
_WIT = Label("//spec:wit")
_WORLD = "dbdcx:functions/extension"
_TRIPLE = "wasm32-wasip1"

def _wasip1_transition_impl(_settings, _attr):
    return {"//command_line_option:platforms": str(_WASIP1)}

_wasip1_transition = transition(
    implementation = _wasip1_transition_impl,
    inputs = [],
    outputs = ["//command_line_option:platforms"],
)

def _wasip1_cc_transition_impl(_settings, _attr):
    return {"//command_line_option:platforms": str(_WASIP1_CC)}

_wasip1_cc_transition = transition(
    implementation = _wasip1_cc_transition_impl,
    inputs = [],
    outputs = ["//command_line_option:platforms"],
)

def _wasm_file(target):
    files = [f for f in target[DefaultInfo].files.to_list() if f.extension == "wasm"]
    if len(files) != 1:
        fail("expected one .wasm file of %s, got %s" % (target.label, files))
    return files[0]

def _pack(ctx):
    """Makes a component of the module of `library`: wasm-tools embeds the world of the WIT into the module, also for
    modules whose bindings do not carry it (C), and makes a component of it with the adapter of WASI preview 1, which
    implements the functions of WASI preview 1 that the module imports with WASI 0.2. It validates the component. The
    manifest tool writes the manifest into it, after checking that its functions are those that the module registers."""
    core = _wasm_file(ctx.attr.library[0])
    module = core
    if ctx.executable.strip_tool:
        module = ctx.actions.declare_file(ctx.label.name + ".stripped.wasm")
        ctx.actions.run(
            executable = ctx.executable.strip_tool,
            arguments = ["--strip-debug", core.path, "-o", module.path],
            inputs = [core],
            outputs = [module],
            mnemonic = "DbdcxStripDwarf",
        )
    wit = ctx.files._wit
    folder = [file for file in wit if file.basename == "functions.wit"][0].dirname
    embedded = ctx.actions.declare_file(ctx.label.name + ".embedded.wasm")
    ctx.actions.run(
        executable = ctx.executable._wasm_tools,
        arguments = ["component", "embed", folder, "--world", _WORLD, module.path, "-o", embedded.path],
        inputs = [module] + wit,
        outputs = [embedded],
        mnemonic = "WasmToolsEmbed",
        progress_message = "Embedding the world into %{label}",
    )
    component = ctx.actions.declare_file(ctx.label.name + ".component.wasm")
    ctx.actions.run(
        executable = ctx.executable._wasm_tools,
        arguments = [
            "component",
            "new",
            embedded.path,
            "--adapt",
            "wasi_snapshot_preview1=" + ctx.file._adapter.path,
            # The names of the adapter's functions and of the wiring add about 10 KB, for traces through the adapter
            "--debug-names=false",
            "-o",
            component.path,
        ],
        inputs = [embedded, ctx.file._adapter],
        outputs = [component],
        mnemonic = "WasmToolsComponent",
        progress_message = "Making the component of %{label}",
    )
    output = ctx.actions.declare_file(ctx.label.name + ".wasm")
    ctx.actions.run(
        executable = ctx.executable._manifest,
        arguments = ["embed", ctx.file.manifest.path, component.path, output.path],
        inputs = [ctx.file.manifest, component] + ctx.files.logos,
        outputs = [output],
        mnemonic = "DbdcxManifest",
        progress_message = "Writing the manifest into %{output}",
    )
    return [
        DefaultInfo(files = depset([output]), runfiles = ctx.runfiles([output])),
        OutputGroupInfo(dbdcx_core = depset([core])),
    ]

_PACK_ATTRS = {
    "strip_tool": attr.label(allow_single_file = True, executable = True, cfg = "exec"),
    "manifest": attr.label(
        mandatory = True,
        allow_single_file = [".yaml"],
        doc = "The manifest of the extension, dbdcx.yaml: name, title, description, version, functions, examples, logo",
    ),
    "logos": attr.label_list(
        allow_files = [".svg", ".png"],
        doc = "The files of the logo that dbdcx.yaml names, next to it or below it",
    ),
    "_manifest": attr.label(default = _MANIFEST, executable = True, cfg = "exec"),
    "_wasm_tools": attr.label(default = _WASM_TOOLS, executable = True, cfg = "exec"),
    "_adapter": attr.label(default = _ADAPTER, allow_single_file = True),
    "_wit": attr.label(default = _WIT, allow_files = True),
}

def _rust_extension_impl(ctx):
    # rules_rust reads toolchains only from the root module.
    triple = ctx.attr._rust_toolchain[0][platform_common.ToolchainInfo].target_triple.str
    if triple != _TRIPLE:
        fail(("%s needs the Rust target %s, but the registered toolchain builds %s: add \"%s\" to the " +
              "extra_target_triples of rust.toolchain in the MODULE.bazel of the root module") %
             (ctx.label, _TRIPLE, triple, _TRIPLE))
    return _pack(ctx)

rust_extension = rule(
    implementation = _rust_extension_impl,
    doc = "The component of a rust_shared_library for wasm32-wasip1.",
    attrs = dict(
        _PACK_ATTRS,
        library = attr.label(mandatory = True, cfg = _wasip1_transition),
        _rust_toolchain = attr.label(
            default = "@rules_rust//rust/toolchain:current_rust_toolchain",
            cfg = _wasip1_transition,
        ),
    ),
)

cc_extension = rule(
    implementation = _pack,
    doc = "The component of a cc_binary for wasm32-wasip1.",
    attrs = dict(
        _PACK_ATTRS,
        library = attr.label(mandatory = True, cfg = _wasip1_cc_transition),
    ),
)

def _logos(logos):
    if logos == None:
        return native.glob(
            ["logo/*.svg", "logo/*.png", "logo*.svg", "logo*.png"],
            allow_empty = True,
        )
    return logos

def dbdcx_rust(
        name,
        srcs,
        deps = [],
        crate_name = None,
        manifest = "dbdcx.yaml",
        logos = None,
        max_memory_bytes = 64 * 1024 * 1024,
        visibility = None,
        split_debug = False,
        **kwargs):
    """An extension `<name>.wasm` from Rust sources.

    Args:
        name: The name of the extension; the library is `<name>_library`
        srcs: The Rust sources
        manifest: The manifest of the extension, written into its file; its functions are those of `dbdcx::export!`
        logos: The files of the logo that the manifest names, by default the `.svg` and `.png` files in `logo/`
            and those of the package whose names start with `logo`
        deps: Rust dependencies besides dbdcx
        crate_name: The crate name, by default the name with `_` for `-`
        max_memory_bytes: The explicit maximum of the memory of every instance, a multiple of 64 KiB
        visibility: The visibility of the extension
        split_debug: Remove DWARF from the packaged module and keep the original in the dbdcx_core output group
        **kwargs: Passed to the library
    """
    rust_shared_library(
        name = name + "_library",
        crate_name = crate_name or name.replace("-", "_"),
        srcs = srcs,
        deps = deps + [_DBDCX],
        rustc_flags = ["-Clink-arg=--max-memory=%d" % max_memory_bytes],
        # Only meaningful for wasm32-wasip1; built through the extension
        tags = ["manual"],
        **kwargs
    )
    rust_extension(
        name = name,
        library = ":" + name + "_library",
        manifest = manifest,
        logos = _logos(logos),
        strip_tool = Label("//bazel:wasi_strip") if split_debug else None,
        visibility = visibility,
    )

def dbdcx_cc(
        name,
        srcs,
        deps = [],
        manifest = "dbdcx.yaml",
        logos = None,
        max_memory_bytes = 64 * 1024 * 1024,
        visibility = None,
        split_debug = False,
        **kwargs):
    """An extension `<name>.wasm` from C++ sources, in C++23 and without exceptions.

    Args:
        name: The name of the extension; its module is `<name>_library`
        srcs: The C++ sources
        manifest: The manifest of the extension, written into its file; its functions are those of `DBDCX_SCALAR` and
            `DBDCX_TABLE`
        logos: The files of the logo that the manifest names, by default the `.svg` and `.png` files in `logo/`
            and those of the package whose names start with `logo`
        deps: C++ dependencies besides dbdcx. They are built with wasi-sdk
        max_memory_bytes: The explicit maximum of the memory of every instance, a multiple of 64 KiB
        visibility: The visibility of the extension
        split_debug: Remove DWARF from the packaged module and keep the original in the dbdcx_core output group
        **kwargs: Passed to the binary
    """
    cc_binary(
        name = name + "_library",
        srcs = srcs,
        deps = deps + [_DBDCX_CC],
        linkopts = ["-Wl,--max-memory=%d" % max_memory_bytes],
        # Only meaningful for wasm32-wasip1; built through the extension
        tags = ["manual"],
        **kwargs
    )
    cc_extension(
        name = name,
        library = ":" + name + "_library",
        manifest = manifest,
        logos = _logos(logos),
        strip_tool = Label("//bazel:wasi_strip") if split_debug else None,
        visibility = visibility,
    )
