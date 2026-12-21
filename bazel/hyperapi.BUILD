load("@rules_cc//cc:cc_import.bzl", "cc_import")

package(default_visibility = ["//visibility:public"])

exports_files(["lib/hyper/hyperd"])

cc_import(
    name = "hyperapi",
    hdrs = glob([
        "include/**/*.h",
        "include/**/*.hpp",
    ]),
    includes = ["include"],
    shared_library = select({
        "@platforms//os:macos": "lib/libtableauhyperapi.dylib",
        "@platforms//os:linux": "lib/libtableauhyperapi.so",
    }),
)
