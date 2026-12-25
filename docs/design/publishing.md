# Publishing

How a build of an extension gets from its repository to hosts: the repository builds the file, GitHub signs it, and
the [registry](https://github.com/dbdcx/dbdc-extension-registry) publishes it once a pull request that adds it is
merged. Hosts use `https://extensions.dbdcx.dev/` to install extensions and can browse them through the
[registry index](https://extensions.dbdcx.dev/dbdcx-extensions.parquet). A build is of a channel: `release`, of a tag
`v<version>`, or `main`, of a commit of the branch main.

```
tag v0.3.0 or push to main ──► extension.yml: test, build, package, attest; a tag also releases
                               the files of every target, an attestation of GitHub (Sigstore)
                                    │
                                    ▼
registry: a pull request adds the build to extensions/snowflake.yaml, with its channel and commit and the URLs
          and digests of the files; the check verifies them, a maintainer merges
                                    │ publish: digests, attestations, manifests
                                    ▼
R2: the files and the Parquet files that list the extensions and their builds
```

## The Manifest

Every file of an extension carries its manifest: the custom section `dbdcx-manifest`, which the build writes from
`dbdcx.yaml` in the repository of the extension ([packaging](packaging.md)):

```yaml
name: snowflake
title: Snowflake
description: Runs queries in Snowflake and reads their results.
version: 0.3.0
logo:
  light_theme: logo.svg

functions:
  - name: query
    kind: table
    description: Runs a query in Snowflake and returns its result.
    parameters:
      - name: sql
        type: varchar
      - name: account_url
        type: varchar

examples:
  - title: Run a query
    description: Reads ten orders.
    function: query
    statements:
      - |
        SELECT *
        FROM query('SELECT * FROM orders LIMIT 10', 'https://myorg-myaccount.snowflakecomputing.com')
```

The build checks it: the name of the extension, e.g. `snowflake`, is lowercase letters, digits, `_` and `-`,
starting with a letter, those of functions and parameters without `-`; titles are one line of at most 100 characters,
descriptions at most 1000; 1 or more functions, which are exactly those that the extension registers; at most 20
examples of 1 to 20 statements; the files of the logo are small, square SVG or PNG images without scripts. Nothing runs
the examples: the SDK's test hosts run no SQL, so they are best copied from tests that run in a host.

The manifest is in the file, so the attestation of the file covers it, and nothing else is published: the registry reads
it from the files with `manifest print`, and the artifacts of a build must have the same manifest. The tag of a
release is `v<version>` of the manifest.

## Artifacts

A build has a file for one or more targets, its artifacts, which hosts choose from:

| Target | |
| --- | --- |
| `wasm32-wasip1` | A component of a module with a 32-bit memory, which the SDK builds |
| `wasm64-wasip1` | A component of a module with a 64-bit memory (memory64), for more than 4 GiB; not built yet |

The registry takes only targets that it knows, because hosts have to know them too.

## In The Repository Of An Extension

The SDK has the workflow of extensions, `.github/workflows/extension.yml`, which their repositories call with the commit
of the SDK in their `MODULE.bazel`. It tests the repository, builds the extension with `-c opt`, and makes the files of
a release with `manifest package`: `<name>-<target>.wasm`, e.g. `snowflake-wasm32-wasip1.wasm`, so a file
says what it is without its URL. The artifacts must have the same manifest and the memory of their target. The names
have no version, so `releases/latest/download/<file>` is always the newest, and native hosts can download a release
from its URL.

- **A push to main** keeps the files as artifacts of its run, not zipped, so a download is the file, and attests
  them, so the registry can take them into its channel `main`. Artifacts expire after 90 days and need a token to
  download; the registry keeps what it took.
- **A pull request** only tests.
- **A tag `v<version>`** of the manifest publishes the release of a commit of main whose build passed. It waits for
  the run of `build.yml` of that commit on main, also when the tag was pushed with the commit, and fails if there is
  none or it failed. It does not test again, and builds with the disk cache that this run left, so it mostly packages:
  `manifest package` fails if the tag is another version. `actions/attest-build-provenance` attests the provenance of
  the files: GitHub signs, with Sigstore, that a workflow of the repository built files of these digests at this
  commit. The files go into the release of the tag.

What the workflow needs of the SDK, the WebKit libraries of the browser tests and the manifest tool, it runs with Bazel
from the SDK of `MODULE.bazel` (`bazel run @dbdcx//...`): a reusable workflow cannot name its own commit to check out
the SDK. All runs share one disk cache of Bazel, so a release reuses what the builds of main built.

A repository has two workflows that call it:

```yaml
name: Build

on:
    push:
        branches:
            - 'main'
    pull_request:
        branches:
            - 'main'

permissions:
    contents: read

jobs:
    build:
        permissions:
            contents: read
            id-token: write     # the attestation of a build of main
            attestations: write
        # The commit of the SDK in MODULE.bazel, update both together
        uses: dbdcx/dbdc-extension-sdk/.github/workflows/extension.yml@<commit>
        with:
            extension: snowflake
```

```yaml
name: Release

on:
    push:
        tags:
            - 'v*'

jobs:
    release:
        permissions:
            contents: write     # the release
            id-token: write     # the attestation
            attestations: write
            actions: read       # the build of the commit
        uses: dbdcx/dbdc-extension-sdk/.github/workflows/extension.yml@<commit>
        with:
            extension: snowflake
            release: true
```

As the attestations name the workflow that signed them, the registry requires `extension.yml` of the SDK as the
signer (`--signer-workflow`), not any workflow of the repository.

## In The Registry

The registry is a repository with a list of the extensions, `dbdc-extensions.yaml`, which has the repository of every
name, and a list of the builds of every extension, `extensions/<name>.yaml`, each with its channel, version and commit
and the URLs and digests of its files.
[Its docs](https://github.com/dbdcx/dbdc-extension-registry/blob/main/docs/registry.md) have the formats.

- **A pull request adds builds**, which `registry.py add <name> release <version>` or `registry.py add <name> main`
  writes. Its check verifies the files of every build that it adds, as publishing does, and refuses changes to builds
  that are there. The attestation of a file must name the ref of the channel, the tag `v<version>` or `refs/heads/main`,
  and the commit. A maintainer merges it, and decides what no check can, e.g. whether a new name belongs to who asks
  for it.
- **On every push to main**, a workflow uploads the builds that R2 does not have: it verifies their files again, their
  digests, their attestations and their manifests, which `manifest print` reads, and uploads them. It then writes the
  Parquet files that list the extensions and the builds of every extension, with their manifests, which clients read
  over HTTP. It needs no diff, so a run that failed or that GitHub dropped is caught up by the next one.

## What Is Trusted

A host that downloads from the registry checks the digest of the file of its target against the Parquet file of the
builds. The Parquet files are not signed yet, so the host trusts R2, its domain and any cache in between: whoever can
write them decides what hosts run (Signing The Index). The registry trusts GitHub, whose attestation says which
repository and commit built the file, and its maintainers, who decide which repository has a name. Anyone can check an
attestation without the registry, naming the workflow of the SDK, which signs the attestations of releases:

```
gh attestation verify snowflake-wasm32-wasip1.wasm --repo dbdcx/dbdcx-snowflake \
    --signer-workflow dbdcx/dbdc-extension-sdk/.github/workflows/extension.yml
```

Without `--signer-workflow`, `gh` expects a workflow of the repository itself as the signer, and the check fails.

The attestation does not say what the workflow did: a repository that is compromised can build and sign anything. The
attestations of releases name `extension.yml` of the SDK as the workflow that signed them, so the registry can require
it (`--signer-workflow dbdcx/dbdc-extension-sdk/.github/workflows/extension.yml`): then no other workflow of a
repository can sign files for the registry. What the workflow builds is still the repository's code and its BUILD
files.

## Signing The Index

Not done yet. A host checks the digest of a file against the index, so whoever can write the index decides what hosts
run: anyone with the token of R2, or with access to the bucket, its domain or a cache in between. Signing the index, as
Debian signs the `Release` file of a repository for apt, would leave them only stopping downloads. With Parquet files
as the index, the registry could sign a small file with the digests of the Parquet files, in an envelope of
[DSSE](https://github.com/secure-systems-lab/dsse) with an Ed25519 key, a serial against old indexes and an expiry
against caches that keep them. A host would take only a signature of a key that it knows.

## Alternatives

- **Pull requests that extension repositories open** with an entry of a version, from a job of their release, with a
  token of a GitHub App of the organization. The maintainer would read the functions and examples in the pull request;
  `registry.py add` is one command instead, without an app.
- **An Iceberg table in R2** instead of Parquet files, which clients query by version. A single writer in a workflow
  would also have to compact the table, expire snapshots and delete the files that none references, which outside
  the JVM needs code of its own; a list of versions is small enough to rewrite.
- **The files in the registry.** Binaries in the history of the registry, which grows with every version.
- **Artifacts of the workflow run** instead of releases. They expire, are zipped and need a token to download.
- **Signatures of keys of the authors**, e.g. minisign. Keys have to be distributed, stored as secrets and rotated;
  GitHub's attestations need none, and say where the file was built.
- **[TUF](https://theupdateframework.io/)** (The Update Framework), as Sigstore and PyPI use it. Keys of a root role
  sign which keys sign the targets, the snapshot and the timestamp, so keys can be changed and revoked without new
  hosts, and one stolen key is not enough. That is four roles of keys for a registry with one workflow that signs.
  DSSE, a serial and an expiry are what the metadata of TUF has too, so the registry can move to it.
- **Sigstore without a key** for the index too, as for the files. Hosts would verify a certificate of Fulcio and an
  entry of Rekor, and know the roots of Sigstore, which change: much code in C++ and in the browser for what an Ed25519
  key does with one function.
- **Pushing to R2 from the repositories of extensions.** Every repository would need the credentials of R2, and no one
  would review what is published.
