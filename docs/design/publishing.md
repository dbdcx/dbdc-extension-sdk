# Publishing

How a version of an extension gets from its repository to hosts: the repository builds the file, GitHub signs it, and
the [registry](https://github.com/dbdcx/dbdc-extension-registry) takes it once a maintainer has merged it and signs
its index.

```
tag v0.3.0 ──► extension.yml: test, build, package, attest, release ──► register ──► pull request on the registry
               the files of every target                                 extensions/dbdcx-snowflake/0.3.0.json
               an attestation of GitHub (Sigstore), the release                         │ check: manifest, digests,
                                                                                        ▼        attestations, owner
                                               R2: the files and the signed index ◄── merge by a maintainer
```

## The Manifest

Every file of an extension carries its manifest: the custom section `dbdcx-manifest`, which the build writes from
`dbdcx.toml` in the repository of the extension ([packaging](packaging.md)):

```toml
name = "dbdcx-snowflake"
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

The build checks it: the name of the extension, e.g. `dbdcx-snowflake`, is lowercase letters, digits, `_` and `-`,
starting with a letter, those of functions and settings without `-`; titles are one line of at most 100 characters,
descriptions at most 1000; 1 to 100 functions, which are exactly those that the extension registers; at most 20
examples of 1 to 20 statements. Nothing runs the examples: the SDK's test hosts run no SQL, so they are best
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

The SDK has the workflow of extensions, `.github/workflows/extension.yml`, which their repositories call with the commit
of the SDK in their `MODULE.bazel`. It tests the repository, builds the extension with `-c opt`, and makes the files of
a release with `manifest package`: `<name>-<target>.wasm`, e.g. `dbdcx-snowflake-wasm32-wasip1.wasm`, so a file
says what it is without its URL. The variants must have the same manifest and the memory of their target. The names
have no version, so `releases/latest/download/<file>` is always the newest, and native hosts can download a release
from its URL.

- **A push to main** keeps the files as artifacts of its run, not zipped, so a download is the file. They are not
  signed: only a tag publishes a release, and only a release goes to the registry.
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

Registering a release is to be a job of the workflow too, once the registry exists: it opens a pull request on the
registry that adds the entry `extensions/<name>/<version>.json`, with the repository and the commit, the manifest, and
the variants. The pull request shows the functions and the examples, so the maintainer reads them. It needs a token
that may push branches to the registry and open pull requests on it, e.g. of a GitHub App of the organization. As the
attestations name the workflow that signed them, the registry can then require `extension.yml` of the SDK as the
signer (`--signer-workflow`), not any workflow of the repository.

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
        "dbdcx-snowflake": {
            "versions": {
                "0.3.0": {
                    "manifest": {
                        "file": "extensions/dbdcx-snowflake/0.3.0/manifest.json",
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
attestation without the registry, naming the workflow of the SDK, which signs the attestations of releases:

```
gh attestation verify dbdcx-snowflake-wasm32-wasip1.wasm --repo dbdcx/dbdcx-snowflake \
    --signer-workflow dbdcx/dbdc-extension-sdk/.github/workflows/extension.yml
```

Without `--signer-workflow`, `gh` expects a workflow of the repository itself as the signer, and the check fails.

The attestation does not say what the workflow did: a repository that is compromised can build and sign anything. The
attestations of releases name `extension.yml` of the SDK as the workflow that signed them, so the registry can require
it (`--signer-workflow dbdcx/dbdc-extension-sdk/.github/workflows/extension.yml`): then no other workflow of a
repository can sign files for the registry. What the workflow builds is still the repository's code and its BUILD
files.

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
