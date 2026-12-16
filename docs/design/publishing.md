# Publishing

How a version of an extension gets from its repository to hosts: the repository builds the file, GitHub signs it, and
the [registry](https://github.com/dbdcx/dbdc-extension-registry) takes it once a maintainer has merged it and signs
its index.

```
tag v0.3.0 ──► bazel build ──► sign-extension ──────────────────► register-extension ──► pull request on the registry
               a file per      attestation of GitHub (Sigstore)    extensions/snowflake/0.3.0.json
               target          the files in the release                          │ check: manifest, digests,
                                                                                 ▼        attestations, owner
                                        R2: the files and the signed index ◄── merge by a maintainer
```

## The Manifest

Every file of an extension carries its manifest: the custom section `dbdcx-manifest`, which the build writes from
`dbdcx.toml` in the repository of the extension ([packaging](packaging.md)):

```toml
name = "snowflake"
title = "Snowflake"
description = "Runs queries in Snowflake and reads their results."
version = "0.3.0"

[[functions]]
name = "snowflake_query"
kind = "table"
description = "Runs a query in Snowflake and returns its result."

[[examples]]
title = "Run a query"
description = "Runs a query in Snowflake with a secret of the type snowflake.key_pair."
function = "snowflake_query"
statements = [
    "CREATE SECRET sf (TYPE snowflake.key_pair, ACCOUNT 'xy12345', USER 'me', KEY '...')",
    """
    SELECT *
    FROM snowflake_query('SELECT * FROM orders LIMIT 10', secret => 'sf')
    """,
]
```

The build checks it: names are lowercase letters, digits and `_`, starting with a letter, titles one line of at most 100
characters, descriptions at most 1000; 1 to 100 functions, which are exactly those that the extension registers; at
most 20 examples of 1 to 20 statements. Nothing runs the examples: the SDK's test hosts run no SQL, so they are best
copied from tests that run in a host.

The manifest is in the file, so the attestation of the file covers it, and nothing else is published: the registry reads
it from the files with `manifest print`, and the variants of a version must have the same manifest. The tag of a
release is `v<version>` of the manifest.

## Variants

A version has a file for one or more targets, its variants, which hosts choose from:

| Target | |
| --- | --- |
| `wasm32-wasip1` | A component of a module with a 32-bit memory, which the SDK builds |
| `wasm64-wasip1` | A component of a module with a 64-bit memory (memory64), for more than 4 GiB; not built yet |

The registry takes only targets that it knows, because hosts have to know them too.

## In The Repository Of An Extension

Two actions of the SDK:

- **`sign-extension`** takes a line `<target> <path>` for every variant. It reads the manifest of every file with
  `manifest print`, which needs Bazel and the SDK, as the build does: the variants must have the same manifest, and the
  tag must be `v<version>` of it. It names the files `dbdcx-<name>-<target>.wasm`, e.g.
  `dbdcx-snowflake-wasm32-wasip1.wasm`, so a file says what it is without its URL; the name has no version, so
  `releases/latest/download/<file>` is always the newest. It attests their provenance with
  `actions/attest-build-provenance`: GitHub signs, with Sigstore, that a workflow of the repository built files of these
  digests at this commit. Then it attaches them to the release of the tag. Its outputs are `variants`, the URL and the
  digest of every file by target, and `manifest`.
- **`register-extension`** opens a pull request on the registry that adds the entry `extensions/<name>/<version>.json`:
  the repository and the commit, the manifest, and the variants. The pull request shows the functions and the
  examples, so the maintainer reads them. It needs a token that may push branches to the registry and open pull
  requests on it, e.g. of a GitHub App of the organization. It is not in the SDK yet: the registry does not exist
  yet.

Every commit of main can keep its file too, unsigned, as an artifact of its run: the extension repositories build it
with `-c opt` after their tests and upload it with `actions/upload-artifact` and `archive: false`, so the download is
the file, `dbdcx-<name>-<target>.wasm`. Only a tag publishes a release, and only a release goes to the registry.

A workflow that publishes every tag:

```yaml
name: Release

on:
    push:
        tags:
            - 'v*'

jobs:
    release:
        name: Release
        runs-on: ubuntu-26.04
        permissions:
            contents: write     # the release
            id-token: write     # the attestation
            attestations: write
        steps:
            - uses: actions/checkout@v7

            - name: Install clang
              run: sudo apt-get update && sudo apt-get install -y clang lld

            - uses: bazel-contrib/setup-bazel@0.15.0
              with:
                  bazelisk-cache: true
                  repository-cache: true

            - name: Build
              run: bazel build -c opt //:snowflake

            # The commit of the SDK in MODULE.bazel
            - id: sign
              uses: dbdcx/dbdc-extension-sdk/.github/actions/sign-extension@<commit>
              with:
                  files: |
                      wasm32-wasip1 bazel-bin/snowflake.wasm

            - id: token
              uses: actions/create-github-app-token@v3
              with:
                  app-id: ${{ vars.REGISTRY_APP_ID }}
                  private-key: ${{ secrets.REGISTRY_APP_KEY }}
                  owner: dbdcx
                  repositories: dbdc-extension-registry

            - uses: dbdcx/dbdc-extension-sdk/.github/actions/register-extension@<commit>
              with:
                  variants: ${{ steps.sign.outputs.variants }}
                  manifest: ${{ steps.sign.outputs.manifest }}
                  token: ${{ steps.token.outputs.token }}
```

## In The Registry

The registry is a repository of entries, and R2 has the files and an index of all of them. Its README has the formats.

- **Pull requests** are checked: they only add entries, every entry of a name comes from the repository of its first
  entry, every variant has the same manifest, with the version of the entry, every file has the
  digest of its entry, and `gh attestation verify` finds an attestation of that repository and commit from a runner of
  GitHub.
- **A maintainer merges** them, which branch protection requires. The maintainer decides what the check cannot,
  e.g. whether a new name belongs to who asks for it.
- **After the merge**, a workflow uploads the files that R2 does not have, verified again, and then the index, which it
  makes of all entries and signs. It needs no diff, so a run that failed or that GitHub dropped is caught up by the next
  one. It also runs every week, to sign the index again before it expires.

## Signing The Index

A host checks the digest of a file against the index, so whoever can write the index decides what hosts run: anyone
with the token of R2, or with access to the bucket, its domain or a cache in between. The registry therefore signs the
index, as Debian signs the `Release` file of a repository for apt, and a host takes only an index with a signature of a
key that it knows. Who has the token of R2 can then stop downloads, but not change them.

R2 has the index in an envelope of [DSSE](https://github.com/secure-systems-lab/dsse) (Dead Simple Signing Envelope),
the format of Sigstore's attestations:

```
index.json          the envelope of the index, cached for a minute
```

```json
{
    "payloadType": "application/vnd.dbdcx.index+json",
    "payload": "<the index, in base64>",
    "signatures": [
        {
            "keyid": "registry-2026",
            "sig": "<the Ed25519 signature of PAE(payloadType, payload), in base64>"
        }
    ]
}
```

The signature is of the bytes of the index, so no one has to canonicalize JSON, and of its type, so a signature of the
registry for something else is not one of an index. Index and signature are one object, so a cache cannot serve the
signature of another index beside it.

The index has three fields more:

```json
{
    "serial": 412,
    "expires": "2027-01-15T00:00:00Z",
    "extensions": {
        "snowflake": {
            "versions": {
                "0.3.0": {
                    "manifest": {
                        "file": "extensions/snowflake/0.3.0/manifest.json",
                        "sha256": "9b1d6f0c2e..."
                    }
                }
            }
        }
    }
}
```

- **`serial`** is the run number of the publish workflow, which grows with every run. A host that keeps state keeps the
  highest serial that it has seen and rejects an index with a lower one, so an old index, with versions that were
  removed since, cannot be served to it again.
- **`expires`** is 30 days after the index was signed. A host rejects an index that has expired, so a mirror or a cache
  cannot keep hosts at an old index, not even one that never saw a newer one. The weekly run signs the index again
  before then.
- **`manifest`** has the digest of the manifest as JSON, which the registry reads from the files with `manifest print`,
  so clients show functions and examples without downloading a file. Its digest is in the signed index, as that of a
  variant is: the examples are statements that users run.

The key is an Ed25519 key in the secret `INDEX_SIGNING_KEY` of the environment `r2`, to which only `main` deploys, and
`registry.py publish` signs with `openssl pkeyutl -sign -rawin`. Hosts are built with the public keys of the registry
by `keyid`, e.g. Hyper and the JavaScript loader, which has Ed25519 in WebCrypto. A host takes an index if one of its
signatures is of a key that it knows.

To change the key, hosts get the new public key first. The registry then signs with both keys until hosts without the
new key are no longer used, and then with the new key only. A key that leaked is removed from hosts by new releases of
them; until then, whoever has it can sign indexes for the hosts that know it. TUF avoids this with keys that sign which
keys are valid (Alternatives).

## What Is Trusted

A host that downloads from the registry trusts the key of the registry, whose signature says that the publish workflow
made the index, and checks the digest of the file of its target against the index. It does not trust R2, its domain or
a cache in between: they can withhold the index or a file, but not change them. The key is only in the publish
workflow, which runs on `main`, which only maintainers change. The registry trusts GitHub, whose attestation says which
repository and commit built the file, and its maintainers, who decide which repository has a name. Anyone can check an
attestation without the registry:
`gh attestation verify dbdcx-snowflake-wasm32-wasip1.wasm --repo dbdcx/snowflake`.

The attestation does not say what the workflow did: a repository that is compromised can build and sign anything. A
reusable workflow of the SDK that builds the file itself would let the registry require that workflow as the signer
(`--signer-workflow`).

## Alternatives

- **Title and description in the manifest of the file.** Every variant would have them, and the registry would read
  them from a FlatBuffer in a custom section instead of a JSON file of the repository.
- **The file in the pull request.** Binaries in the history of the registry, which grows with every version.
- **Artifacts of the workflow run** instead of releases. They expire, are zipped and need a token to download.
- **Signatures of keys of the authors**, e.g. minisign. Keys have to be distributed, stored as secrets and rotated;
  GitHub's attestations need none, and say where the file was built.
- **A signature in a file of its own**, e.g. `index.json.sig` of minisign, as apt's `Release.gpg`. Index and signature
  are two objects, uploaded one after the other and cached each for itself, so a host can get the new index and the
  signature of the old one.
- **[TUF](https://theupdateframework.io/)** (The Update Framework), as Sigstore and PyPI use it. Keys of a root role
  sign which keys sign the targets, the snapshot and the timestamp, so keys can be changed and revoked without new
  hosts, and one stolen key is not enough. That is four roles of keys for a registry with one workflow that signs.
  DSSE, a serial and an expiry are what the metadata of TUF has too, so the registry can move to it.
- **Sigstore without a key** for the index too, as for the files. Hosts would verify a certificate of Fulcio and an
  entry of Rekor, and know the roots of Sigstore, which change: much code in C++ and in the browser for what an Ed25519
  key does with one function.
- **Pushing to R2 from the repositories of extensions.** Every repository would need the credentials of R2, and no one
  would review what is published.
