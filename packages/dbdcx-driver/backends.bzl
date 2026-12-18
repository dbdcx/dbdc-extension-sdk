"""Build the driver with the selected SQL transports. Named case targets use fixed variants."""

load("@aspect_rules_js//js:defs.bzl", "js_binary")
load("@rules_rust//rust:defs.bzl", "rust_binary", "rust_library")
load("//bazel:browser_test.bzl", "browser_runtime")
load("//bazel:driver_case.bzl", "HYPER_WASM_BROWSERS")

def browser_runner(browser):
    """Run Playwright with the same pinned browser as the SDK's web tests."""
    spec = browser_runtime(browser)
    js_binary(
        name = "playwright_" + browser,
        entry_point = "src/hyper/playwright.mjs",
        data = ["//:node_modules/playwright-core", "src/hyper/browser.mjs"] + spec.files,
        env = select({
            condition: dict(spec.env, DBDCX_BROWSER = browser, DBDCX_BROWSER_EXECUTABLE = executable)
            for condition, executable in spec.executable.items()
        }),
        copy_data_to_bin = False,
        tags = ["manual"],
        visibility = ["//visibility:private"],
    )

def _options(native, browsers, cpp):
    srcs = ["src/lib.rs", "src/metadata.rs"]
    features = []
    data = []
    env = {}
    deps = []
    if native or browsers:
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
    if browsers:
        srcs.append("src/hyper/browser.rs")
        features.append("hyper_wasm")
        data.extend(["@hyperdb_wasm//:dist/raw.browser.js", "@hyperdb_wasm//:runtime"])
        env["DBDCX_HYPER_WASM"] = "$(rlocationpath @hyperdb_wasm//:dist/raw.browser.js)"
        for browser in browsers:
            runner = ":playwright_" + browser
            data.append(runner)
            key = "DBDCX_PLAYWRIGHT" if len(browsers) == 1 else "DBDCX_PLAYWRIGHT_" + browser.upper()
            env[key] = "$(rlocationpath {})".format(runner)
    return struct(srcs = srcs, features = features, data = data, env = env, deps = deps)

def driver_library(name, cpp = False, backend = None):
    """Use build flags for tests and fixed dependencies for the manual case binaries."""
    browsers = HYPER_WASM_BROWSERS.values()
    variants = {
        ":with_both": _options(True, browsers, cpp),
        ":with_hyper": _options(True, [], cpp),
        ":with_hyper_wasm": _options(False, browsers, cpp),
        "//conditions:default": _options(False, [], cpp),
    }
    if backend:
        browser = HYPER_WASM_BROWSERS.get(backend)
        fixed = _options(backend == "hyper", [browser] if browser else [], cpp)

    def option(key):
        if backend:
            return getattr(fixed, key)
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
        # Concurrent rustc invocations write temporary object files named after the crate.
        crate_name = "dbdcx_driver_cli" + suffix.replace(".", "_"),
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
