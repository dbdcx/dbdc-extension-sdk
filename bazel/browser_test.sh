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
IFS= read -r executable_path < "$DBDCX_BROWSER_EXECUTABLE_PATH"
export DBDCX_BROWSER_EXECUTABLE="$DBDCX_BROWSER_RUNTIME/$executable_path"
if [[ "$DBDCX_BROWSER" == firefox && "$OSTYPE" == darwin* ]]; then
    # Give headless Firefox an isolated home for its macOS application data.
    export CFFIXED_USER_HOME="$TEST_TMPDIR/firefox-home"
    mkdir "$CFFIXED_USER_HOME"
fi
export RUNFILES_DIR="${RUNFILES_DIR:-$TEST_SRCDIR}"
exec "$DBDCX_DRIVER" "$DBDCX_SITE"
