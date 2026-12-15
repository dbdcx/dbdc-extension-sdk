#!/usr/bin/env bash
# The test of `clang_format_test` (bazel/lint.bzl): fails if clang-format would change a file. The arguments are clang-format, the
# .clang-format of the repo and the files.
set -euo pipefail
clang_format=$1
style=$2
shift 2
if ! "$clang_format" --style="file:$style" --dry-run --Werror "$@"; then
    echo "clang-format would change the files above, run: bazel run @dbdcx//bazel:clang_format" >&2
    exit 1
fi
echo "clang-format passed $# files"
