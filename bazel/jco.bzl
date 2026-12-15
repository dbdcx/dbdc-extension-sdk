"""Components for browsers: jco transpiles one into core modules and the JavaScript that instantiates them."""

load("@npm//:@bytecodealliance/jco/package_json.bzl", jco_bin = "bin")

def jco_transpile(name, component, visibility = None, tags = []):
    """The folder `<name>` with `extension.js` and its core modules, for the instance workers of the browser test host.

    `extension.js` exports `instantiate(getCoreModule, imports, instantiateCore)`, which takes the imports of the
    component by their interfaces, e.g. `dbdcx:runtime/http`.

    Args:
        name: The name of the target and of the folder
        component: The file of the extension, a component
        visibility: The visibility of the folder
        tags: The tags of the target
    """
    jco_bin.jco(
        name = name,
        srcs = [component],
        args = [
            "transpile",
            "$(rootpath {})".format(component),
            "--out-dir",
            # Relative to the output folder of the repository; the root package has no name
            "/".join([part for part in [native.package_name(), name] if part]),
            "--name",
            "extension",
            "--instantiation",
            "async",
            "--no-nodejs-compat",
            "--no-typescript",
            "--quiet",
        ],
        out_dirs = [name],
        visibility = visibility,
        tags = tags,
    )
