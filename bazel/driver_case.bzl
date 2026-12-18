"""Run a native driver case from Bazel or step through it in LLDB."""

load("@rules_shell//shell:sh_binary.bzl", "sh_binary")
load("@rules_shell//shell:sh_test.bzl", "sh_test")

# Resolve these in the SDK even when an extension loads the macro in another repository.
_DRIVER = Label("//packages/dbdcx-driver:dbdcx-driver")
_RUNNER = Label("//bazel:driver_case.sh")

def dbdcx_driver_case(name, extension, case, fixtures = [], tags = []):
    """Define run_<name>, debug_<name> and <name>_test for one dbdcx-driver call.

    Args:
        name: The name of the case
        extension: A component built by dbdcx_cc or dbdcx_rust
        case: The JSON file describing the call and its expected result
        fixtures: Files the case reads relative to the JSON file, including expected Arrow output
        tags: Tags for the generated targets
    """
    files = [_DRIVER, extension, case]
    paths = ["$(rootpath {})".format(file) for file in files]
    common = dict(
        srcs = [_RUNNER],
        data = files + fixtures,
        tags = tags,
        testonly = True,
    )
    sh_binary(name = "run_" + name, args = ["run"] + paths, **common)
    sh_binary(name = "debug_" + name, args = ["lldb"] + paths, **common)
    sh_test(name = name + "_test", size = "small", args = ["run"] + paths, **common)
