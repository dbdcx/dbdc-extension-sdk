"""Lint tests, tagged `lint`: `rustfmt_test` and `clippy_test` of the Rust code, `clang_format_test` of the C++ code.

Those for Rust run the tools of the Rust toolchain of rules_rust, clang-format is that of wasi-sdk. The rustfmt test of rules_rust is not used: its runner
transitions to the host platform a second time, which crashes Bazel 9.
"""

load("@rules_rust//rust:defs.bzl", "rust_clippy")
load("@rules_shell//shell:sh_test.bzl", "sh_test")

# Labels of this repository, also when another one calls the macros
_RUSTFMT_TEST = Label("//bazel:rustfmt_test.sh")
_CLIPPY_TEST = Label("//bazel:clippy_test.sh")
_CLANG_FORMAT_TEST = Label("//bazel:clang_format_test.sh")
_CLANG_FORMAT = Label("//bazel:wasi_clang_format")
_RUSTFMT = Label("@rules_rust//rust/toolchain:current_rustfmt_toolchain")

def rustfmt_test(name = "rustfmt_test", srcs = None, **kwargs):
    """Passes when rustfmt leaves the Rust files of the package unchanged, with the rustfmt.toml at the root of its repository.

    Args:
        name: The name of the test
        srcs: The checked-in Rust files to check, by default `glob(["**/*.rs"])`
        **kwargs: Passed to the test
    """
    if srcs == None:
        srcs = native.glob(["**/*.rs"])
    sh_test(
        name = name,
        size = "small",
        srcs = [_RUSTFMT_TEST],
        tags = kwargs.pop("tags", []) + ["lint"],
        args = [
            "$(rootpath %s)" % _RUSTFMT,
            "$(rootpath //:rustfmt.toml)",
        ] + ["$(rootpath %s)" % src for src in srcs],
        data = [
            "//:rustfmt.toml",
            _RUSTFMT,
        ] + srcs,
        **kwargs
    )

def clippy_test(name = "clippy_test", deps = [], **kwargs):
    """Passes when clippy reports no warning in the crates (clippy_flags of .bazelrc deny them).

    Args:
        name: The name of the test, the clippy target is `<name>_clippy`
        deps: The Rust targets to check
        **kwargs: Passed to the test
    """
    rust_clippy(
        name = name + "_clippy",
        testonly = True,
        deps = deps,
    )
    sh_test(
        name = name,
        size = "small",
        srcs = [_CLIPPY_TEST],
        tags = kwargs.pop("tags", []) + ["lint"],
        args = ["$(rootpaths :" + name + "_clippy)"],
        data = [":" + name + "_clippy"],
        **kwargs
    )

def clang_format_test(name = "clang_format_test", srcs = None, **kwargs):
    """Passes when clang-format leaves the C++ files of the package unchanged, with the .clang-format at the root of its repository.

    Args:
        name: The name of the test
        srcs: The checked-in C++ files to check, by default `glob(["**/*.cc", "**/*.h"])`
        **kwargs: Passed to the test
    """
    if srcs == None:
        srcs = native.glob(["**/*.cc", "**/*.h"])
    sh_test(
        name = name,
        size = "small",
        srcs = [_CLANG_FORMAT_TEST],
        tags = kwargs.pop("tags", []) + ["lint"],
        args = [
            "$(rootpath %s)" % _CLANG_FORMAT,
            "$(rootpath //:.clang-format)",
        ] + ["$(rootpath %s)" % src for src in srcs],
        data = [
            "//:.clang-format",
            _CLANG_FORMAT,
        ] + srcs,
        **kwargs
    )
