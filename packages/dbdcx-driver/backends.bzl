"""Build the driver with the selected SQL transports. Named case targets use fixed variants."""

load("@rules_rust//rust:defs.bzl", "rust_binary", "rust_library")

_NODE = "@rules_nodejs//nodejs:runtime_toolchain_type"

def _node(ctx):
    # The toolchain also contains npm. Only the executable belongs in the runfiles.
    return [DefaultInfo(files = depset([ctx.toolchains[_NODE].nodeinfo.node]))]

node_runtime = rule(implementation = _node, toolchains = [_NODE])

def _options(native, wasm, cpp):
    srcs = ["src/lib.rs", "src/metadata.rs"]
    features = []
    data = []
    env = {}
    deps = []
    if native or wasm:
        srcs.append("src/hyper.rs")
        deps.extend([
            "@crates//:arrow-cast",
            "@crates//:serde_json",
            "@hyper_crates//:tempfile",
            "@rules_rust//rust/runfiles",
        ])
    if native:
        srcs.append("src/hyper/cpp.rs" if cpp else "src/hyper/rust.rs")
        features.append("hyper")
        data.append(":hyperd")
        env["DBDCX_BUNDLED_HYPERD"] = "$(rlocationpath :hyperd)"
        if cpp:
            features.append("cpp_hapi")
        else:
            deps.append("@hyper_crates//:hyperdb-api")
    if wasm:
        srcs.append("src/hyper/node.rs")
        features.append("hyper_wasm")
        data.extend([
            ":node",
            "src/hyper/node.mjs",
            "@hyperdb_wasm//:dist/raw.node.js",
            "@hyperdb_wasm//:runtime",
        ])
        env.update({
            "DBDCX_NODE": "$(rlocationpath :node)",
            "DBDCX_NODE_RUNNER": "$(rlocationpath src/hyper/node.mjs)",
            "DBDCX_HYPER_WASM": "$(rlocationpath @hyperdb_wasm//:dist/raw.node.js)",
        })
    return struct(srcs = srcs, features = features, data = data, env = env, deps = deps)

def driver_library(name, cpp = False, backend = None):
    """Use build flags for tests and fixed dependencies for the manual case binaries."""
    variants = {
        ":with_both": _options(True, True, cpp),
        ":with_hyper": _options(True, False, cpp),
        ":with_hyper_wasm": _options(False, True, cpp),
        "//conditions:default": _options(False, False, cpp),
    }

    def option(key):
        if backend:
            return getattr(variants[":with_" + backend], key)
        return select({condition: getattr(opts, key) for condition, opts in variants.items()})

    rust_library(
        name = name,
        srcs = option("srcs"),
        crate_root = "src/lib.rs",
        crate_name = "dbdcx_driver",
        crate_features = option("features"),
        data = option("data"),
        rustc_env = option("env"),
        tags = ["manual"] if cpp or backend else [],
        visibility = ["//visibility:private"] if cpp or backend else ["//visibility:public"],
        deps = [
            "//packages/dbdcx-manifest:dbdcx_manifest",
            "//packages/dbdcx-test-core:dbdcx_test_core",
            "//packages/dbdcx-test-native:dbdcx_test_native",
            "//spec:schemas",
            "@crates//:arrow-array",
            "@crates//:arrow-ipc",
            "@crates//:arrow-schema",
            "@crates//:tokio",
            "@crates//:wasmtime",
        ] + option("deps"),
    )

def driver_binary(backend = None):
    """Keep the rest of the build in its normal configuration when selecting a case backend."""
    suffix = "." + backend if backend else ""
    if backend:
        driver_library(name = "dbdcx_driver" + suffix, backend = backend)
    rust_binary(
        name = "dbdcx-driver" + suffix,
        crate_name = "dbdcx_driver_cli",
        srcs = ["src/main.rs"],
        tags = ["manual"] if backend else [],
        deps = [
            ":dbdcx_driver" + suffix,
            "@crates//:arrow-array",
            "@crates//:arrow-cast",
            "@crates//:serde",
            "@crates//:serde_json",
            "@crates//:tokio",
        ],
    )
