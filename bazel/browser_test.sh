#!/usr/bin/env bash
# The test of `browser_test` (bazel/browser_test.bzl): runs the driver. The driver changes its directory, so it gets
# absolute paths. Variables with paths are named in DBDCX_PATHS.
set -euo pipefail
for name in $DBDCX_PATHS; do
    absolute=()
    for path in ${!name}; do
        absolute+=("$PWD/$path")
    done
    export "$name=${absolute[*]}"
done
export RUNFILES_DIR="${RUNFILES_DIR:-$TEST_SRCDIR}"
exec "$DBDCX_DRIVER" "$DBDCX_SITE"
