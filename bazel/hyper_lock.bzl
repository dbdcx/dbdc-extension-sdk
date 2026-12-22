"""Resolve the Rust Hyper API patch relative to the SDK in downstream workspaces."""

def _hyper_lock_impl(ctx):
    ctx.file("BUILD.bazel", 'exports_files(["cargo-bazel-lock.json"])\n')
    if not ctx.attr.patch.repo_name:
        # Repinning from the SDK must still update its checked-in lockfile.
        ctx.symlink(ctx.path(ctx.attr.lockfile), "cargo-bazel-lock.json")
        return

    # crate_universe stores patch labels verbatim when generating its lockfile.
    # @@// is the SDK at repin time, but the extension at build time.
    patch = ctx.attr.patch
    ctx.template(
        "cargo-bazel-lock.json",
        ctx.attr.lockfile,
        substitutions = {"@@//%s:%s" % (patch.package, patch.name): str(patch)},
        executable = False,
    )

hyper_lock = repository_rule(
    implementation = _hyper_lock_impl,
    attrs = {
        "lockfile": attr.label(mandatory = True),
        "patch": attr.label(mandatory = True),
    },
)
