#!/usr/bin/env bash
# Publishes the folder of @dbdcx/loader (bazel build //packages/dbdcx-loader:package) to npm.
#
#   publish.sh <folder> next <run>     a build of main: <version>-main.<run> under the tag next, unless its files are
#                                      those of the last one
#   publish.sh <folder> latest <tag>   a release: the tag is v<version>, under the tag latest
#
# <version> is the version of packages/dbdcx-loader/package.json. npm authenticates with trusted publishing (OIDC) in
# GitHub Actions, or with the login of a maintainer (npm login). With DRY_RUN=1 it does everything but publish.
set -euo pipefail

folder=$1
channel=$2
NAME=@dbdcx/loader
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# A field of a package.json
field() {
    node -e 'process.stdout.write(String(JSON.parse(require("fs").readFileSync(process.argv[1], "utf8"))[process.argv[2]] ?? ""))' "$1" "$2"
}

# The version of a published version or tag, empty if there is none
published() {
    npm view "$NAME@$1" version 2>/dev/null | tail -n 1 || true
}

# The files of a package folder as npm packs them, with the version 0.0.0, in <destination>/package
unpack() {
    local tarball
    mkdir -p "$2"
    tarball=$(cd "$2" && npm pack "$1" --silent)
    tar -xzf "$2/$tarball" -C "$2"
    rm "$2/$tarball"
    node -e 'const fs = require("fs"); const path = process.argv[1]; const manifest = JSON.parse(fs.readFileSync(path, "utf8")); manifest.version = "0.0.0"; fs.writeFileSync(path, JSON.stringify(manifest, null, 4) + "\n")' "$2/package/package.json"
}

cp -R "$folder" "$work/package"
chmod -R u+w "$work/package"
base=$(field "$work/package/package.json" version)
case "$channel" in
    next)
        run=$3
        if [ -n "$(published "$base")" ]; then
            echo "$NAME $base is released: make packages/dbdcx-loader/package.json the next version" >&2
            exit 1
        fi
        version="$base-main.$run"
        last=$(published next)
        if [ -n "$last" ]; then
            unpack "$NAME@$last" "$work/last"
            unpack "$work/package" "$work/this"
            if diff -r "$work/last/package" "$work/this/package" > /dev/null; then
                echo "$NAME has the files of $last: nothing to publish"
                exit 0
            fi
        fi
        ;;
    latest)
        tag=$3
        version=$base
        if [ "$tag" != "v$version" ]; then
            echo "the tag $tag is not v$version, the version of packages/dbdcx-loader/package.json" >&2
            exit 1
        fi
        module=$(sed -n 's/^    version = "\(.*\)",$/\1/p' MODULE.bazel | head -n 1)
        if [ "$module" != "$version" ]; then
            echo "MODULE.bazel is version $module, not $version: a release has one version" >&2
            exit 1
        fi
        drafts=$(find "$work/package/glue" -mindepth 1 -maxdepth 1 -name '*-*' -printf '%f ')
        if [ -n "$drafts" ]; then
            echo "a release runs only released contracts, not $drafts" >&2
            exit 1
        fi
        ;;
    *)
        echo "usage: publish.sh <folder> next <run> | publish.sh <folder> latest <tag>" >&2
        exit 1
        ;;
esac

if [ -n "$(published "$version")" ]; then
    echo "$NAME $version is published already"
    exit 0
fi
(cd "$work/package" && npm version "$version" --no-git-tag-version --allow-same-version > /dev/null)
contracts=$(ls "$work/package/glue" | tr '\n' ' ')
echo "$NAME $version under $channel, contracts $contracts"
if [ "${DRY_RUN:-}" = 1 ]; then
    exit 0
fi
# Provenance needs a CI provider: in GitHub Actions, where trusted publishing adds it anyway; not from a maintainer's
# machine, e.g. for the first version, before npm trusts the workflows
provenance=()
if [ "${GITHUB_ACTIONS:-}" = true ]; then
    provenance=(--provenance)
fi
npm publish "$work/package" --access public --tag "$channel" ${provenance[@]+"${provenance[@]}"}
