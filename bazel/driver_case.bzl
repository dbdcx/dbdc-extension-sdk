"""Run a driver case from Bazel or step through it in LLDB."""

load("@rules_shell//shell:sh_binary.bzl", "sh_binary")
load("@rules_shell//shell:sh_test.bzl", "sh_test")

# Resolve these in the SDK even when an extension loads the macro in another repository.
_DRIVER = Label("//packages/dbdcx-driver:dbdcx-driver")
_RUNNER = Label("//bazel:driver_case.sh")

# The Chrome target uses the same pinned Chromium headless shell as dbdcx_browser_test.
HYPER_WASM_BROWSERS = {
    "hyper_wasm_chrome": "chromium",
    "hyper_wasm_firefox": "firefox",
    "hyper_wasm_webkit": "webkit",
}

def dbdcx_driver_case(name, extension, case, fixtures = [], tags = [], wasmtime_only = False):
    """Define run_<name>, debug_<name> and <name>_test for one dbdcx-driver call.

    Args:
        name: The name of the case
        extension: A component built by dbdcx_cc or dbdcx_rust
        case: The JSON file describing the call and its expected result
        fixtures: Files the case reads relative to the JSON file, including expected Arrow output
        tags: Tags for the generated targets
        wasmtime_only: For cases using in-process features such as scripted HTTP responses
    """
    files = [_DRIVER, extension, case]
    paths = ["$(rootpath {})".format(file) for file in files]
    common = dict(
        srcs = [_RUNNER],
        data = files + fixtures,
        tags = tags,
        testonly = True,
    )
    args = ["run"] + paths + (["--backend", "wasmtime"] if wasmtime_only else [])
    sh_binary(name = "run_" + name, args = args, **common)
    sh_binary(name = "debug_" + name, args = ["lldb"] + paths + ["--backend", "wasmtime"], **common)
    sh_test(name = name + "_test", size = "small", args = args, **common)
    if wasmtime_only:
        return
    for variant in ["hyper"] + HYPER_WASM_BROWSERS.keys():
        suffix = "." + variant
        browser = HYPER_WASM_BROWSERS.get(variant)
        backend = "hyper-wasm" if browser else "hyper"
        driver = Label("//packages/dbdcx-driver:dbdcx-driver" + suffix)
        args = ["run", "$(rootpath {})".format(driver)] + paths[1:] + ["--backend", backend]
        # Wildcard builds and tests must not bring in the optional engines.
        options = dict(
            common,
            data = [driver, extension, case] + fixtures,
            tags = tags + ["manual"] + ([browser] if browser else []),
        )
        sh_binary(name = "run_" + name + suffix, args = args, **options)
        sh_test(name = name + "_test" + suffix, size = "large" if browser else "small", args = args, **options)
