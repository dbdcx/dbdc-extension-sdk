# BUILD file of a wasi-sdk archive (MODULE.bazel)
load("@dbdcx//bazel:wasi_toolchain.bzl", "wasi_toolchain_config")
load("@rules_cc//cc/toolchains:cc_toolchain.bzl", "cc_toolchain")

package(default_visibility = ["//visibility:public"])

exports_files([
    "bin/clang",
    "bin/clang-format",
    "bin/llvm-strip",
])

filegroup(
    name = "all",
    srcs = glob(["**"]),
)

wasi_toolchain_config(name = "config")

# The C++ toolchain of extensions, registered by //bazel/toolchains
cc_toolchain(
    name = "cc_toolchain",
    all_files = ":all",
    ar_files = ":all",
    as_files = ":all",
    compiler_files = ":all",
    dwp_files = ":all",
    linker_files = ":all",
    objcopy_files = ":all",
    strip_files = ":all",
    toolchain_config = ":config",
)
