# BUILD file of nanoarrow (MODULE.bazel): the C library with IPC, and its C++ helpers
load("@rules_cc//cc:cc_library.bzl", "cc_library")

# What its CMake build configures
genrule(
    name = "config",
    srcs = ["src/nanoarrow/nanoarrow_config.h.in"],
    outs = ["src/nanoarrow/nanoarrow_config.h"],
    cmd = """sed -e 's/@NANOARROW_VERSION_MAJOR@/0/' -e 's/@NANOARROW_VERSION_MINOR@/9/' \
        -e 's/@NANOARROW_VERSION_PATCH@/0/' -e 's/@NANOARROW_VERSION@/0.9.0/' \
        -e '/@NANOARROW_NAMESPACE_DEFINE@/d' $< > $@""",
)

cc_library(
    name = "flatcc",
    srcs = ["thirdparty/flatcc/src/runtime/%s.c" % name for name in [
        "builder",
        "emitter",
        "refmap",
        "verifier",
    ]],
    hdrs = glob(["thirdparty/flatcc/include/**/*.h"]),
    copts = ["-w"],
    includes = ["thirdparty/flatcc/include"],
)

cc_library(
    name = "nanoarrow",
    srcs = [
        "src/nanoarrow/common/array.c",
        "src/nanoarrow/common/array_stream.c",
        "src/nanoarrow/common/schema.c",
        "src/nanoarrow/common/utils.c",
        "src/nanoarrow/ipc/codecs.c",
        "src/nanoarrow/ipc/decoder.c",
        "src/nanoarrow/ipc/encoder.c",
        "src/nanoarrow/ipc/flatcc_generated.h",
        "src/nanoarrow/ipc/reader.c",
        "src/nanoarrow/ipc/writer.c",
    ],
    hdrs = [
        "src/nanoarrow/common/inline_array.h",
        "src/nanoarrow/common/inline_buffer.h",
        "src/nanoarrow/common/inline_types.h",
        "src/nanoarrow/nanoarrow.h",
        "src/nanoarrow/nanoarrow.hpp",
        "src/nanoarrow/nanoarrow_config.h",
        "src/nanoarrow/nanoarrow_ipc.h",
        "src/nanoarrow/nanoarrow_ipc.hpp",
    ] + glob(["src/nanoarrow/hpp/*.hpp"]),
    copts = ["-w"],
    includes = ["src"],
    visibility = ["//visibility:public"],
    deps = [":flatcc"],
)
