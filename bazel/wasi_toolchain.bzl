"""The C++ toolchain of extensions: the clang of wasi-sdk for wasm32-wasip1 (wasi_sdk.BUILD)."""

load("@rules_cc//cc:action_names.bzl", "ACTION_NAMES", "ALL_CC_COMPILE_ACTION_NAMES", "ALL_CC_LINK_ACTION_NAMES")
load(
    "@rules_cc//cc:cc_toolchain_config_lib.bzl",
    "artifact_name_pattern",
    "feature",
    "flag_group",
    "flag_set",
    "tool_path",
    "with_feature_set",
)
load("@rules_cc//cc/common:cc_common.bzl", "cc_common")
load("@rules_cc//cc/toolchains:cc_toolchain_config_info.bzl", "CcToolchainConfigInfo")

_TRIPLE = "wasm32-wasip1"

# The same for every file, and for linking. The default config of the archive has an absolute path to the sysroot
_TARGET = ["--target=" + _TRIPLE, "-no-canonical-prefixes", "--no-default-config"]

_COMPILE = [
    # Paths and times must not depend on the machine
    "-Wno-builtin-macro-redefined",
    "-D__DATE__=\"redacted\"",
    "-D__TIMESTAMP__=\"redacted\"",
    "-D__TIME__=\"redacted\"",
    # Coroutines that continue each other without it use the stack for every co_await that does not wait
    "-mtail-call",
]

_CPP = ["-std=c++23", "-fno-exceptions"]

_LINK = [
    # `_initialize` instead of `main`
    "-mexec-model=reactor",
    "-fno-exceptions",
]

_CPP_ACTIONS = [
    action
    for action in ALL_CC_COMPILE_ACTION_NAMES
    if action not in [ACTION_NAMES.c_compile, ACTION_NAMES.assemble, ACTION_NAMES.preprocess_assemble]
]

def _flags(actions, flags, **kwargs):
    return flag_set(actions = actions, flag_groups = [flag_group(flags = flags)], **kwargs)

def _config_impl(ctx):
    def tool(name, path):
        return tool_path(name = name, path = path)

    sysroot = ctx.label.workspace_root + "/share/wasi-sysroot"
    target = _TARGET + ["--sysroot=" + sysroot]

    # The libc++ without exceptions. clang looks for it only next to a folder that is empty, so Bazel does not create it
    cpp = _CPP + ["-stdlib++-isystem" + sysroot + "/include/" + _TRIPLE + "/noeh/c++/v1"]
    link = _LINK + ["-L" + sysroot + "/lib/" + _TRIPLE + "/noeh"]
    optimized = [with_feature_set(features = ["opt"])]
    return cc_common.create_cc_toolchain_config_info(
        ctx = ctx,
        toolchain_identifier = _TRIPLE,
        target_system_name = _TRIPLE,
        target_cpu = "wasm32",
        target_libc = "wasi",
        compiler = "clang",
        tool_paths = [
            # It links C++, also if there are only C files
            tool("gcc", "bin/clang++"),
            tool("ar", "bin/llvm-ar"),
            tool("cpp", "bin/clang-cpp"),
            tool("gcov", "/bin/false"),
            tool("ld", "bin/wasm-ld"),
            tool("nm", "bin/llvm-nm"),
            tool("objdump", "bin/llvm-objdump"),
            tool("strip", "bin/llvm-strip"),
        ],
        cxx_builtin_include_directories = [
            "%package(@@{}//)%/{}".format(ctx.label.workspace_name, path)
            for path in ["lib/clang", "share/wasi-sysroot/include"]
        ],
        artifact_name_patterns = [
            artifact_name_pattern(category_name = "executable", prefix = "", extension = ".wasm"),
        ],
        features = [
            feature(name = "opt"),
            feature(name = "dbg"),
            feature(name = "fastbuild"),
            feature(
                name = "extension",
                enabled = True,
                flag_sets = [
                    _flags(ALL_CC_COMPILE_ACTION_NAMES + ALL_CC_LINK_ACTION_NAMES, target),
                    _flags(ALL_CC_COMPILE_ACTION_NAMES, _COMPILE),
                    _flags(ALL_CC_COMPILE_ACTION_NAMES, ["-O2", "-DNDEBUG"], with_features = optimized),
                    _flags(ALL_CC_COMPILE_ACTION_NAMES, ["-g"], with_features = [with_feature_set(features = ["dbg"])]),
                    _flags(_CPP_ACTIONS, cpp),
                    # Bazel calls one tool for both languages
                    _flags([ACTION_NAMES.c_compile], ["-xc"]),
                    _flags(ALL_CC_LINK_ACTION_NAMES, link),
                    _flags(ALL_CC_LINK_ACTION_NAMES, ["-Wl,--strip-debug"], with_features = optimized),
                ],
            ),
        ],
    )

wasi_toolchain_config = rule(
    implementation = _config_impl,
    doc = "The flags and the tools of wasi-sdk, whose BUILD file must use it: paths are relative to its package.",
    provides = [CcToolchainConfigInfo],
)
