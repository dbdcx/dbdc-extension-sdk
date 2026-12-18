#!/usr/bin/env bash
set -euo pipefail

command=$1
driver="$PWD/$2"
component="$PWD/$3"
case_file="$PWD/$4"
shift 4

# Bazel starts us in runfiles. Resolve --output-dir and LLDB source paths from the caller.
if [[ -n "${BUILD_WORKING_DIRECTORY:-}" ]]; then
    cd "$BUILD_WORKING_DIRECTORY"
fi
exec "$driver" "$command" "$component" --case "$case_file" "$@"
