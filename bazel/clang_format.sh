#!/usr/bin/env bash
# `bazel run //bazel:clang_format [-- <path>...]`: formats the C++ files of the repo that git knows, tracked or new and
# not ignored, under the paths if given.
set -euo pipefail
clang_format="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
shift
cd "$BUILD_WORKSPACE_DIRECTORY"
files=()
while IFS= read -r -d '' file; do
    [ -f "$file" ] && files+=("$file")
done < <(git ls-files -z --cached --others --exclude-standard -- "${@:-.}" | grep -zE '\.(cc|h)$')
if [ "${#files[@]}" -eq 0 ]; then
    echo "no C++ files" >&2
    exit 0
fi
"$clang_format" -i "${files[@]}"
echo "clang-format formatted ${#files[@]} files"
