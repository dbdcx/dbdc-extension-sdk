"""The browser tests: a driver of Playwright that runs a site in Chromium, Firefox or WebKit."""

load("@rules_shell//shell:sh_test.bzl", "sh_test")

# Labels of this repository, also when another one calls the macros
_TEST = Label("//bazel:browser_test.sh")
_DRIVER = Label("//packages/dbdcx-test-web:driver")
_EXTENSION_TESTS = Label("//packages/dbdcx-test-web:extension_tests")

def _browser_runtime_impl(ctx):
    runtime = ctx.actions.declare_directory(ctx.label.name)
    ctx.actions.run(
        executable = ctx.file._bsdtar,
        inputs = [ctx.file.archive],
        outputs = [runtime],
        arguments = ["-xf", ctx.file.archive.path, "-C", runtime.path],
        execution_requirements = ctx.attr.execution_requirements,
        mnemonic = "ExtractBrowser",
    )
    return DefaultInfo(files = depset([runtime]))

browser_runtime = rule(
    implementation = _browser_runtime_impl,
    attrs = {
        "archive": attr.label(allow_single_file = [".zip"], mandatory = True),
        "execution_requirements": attr.string_dict(),
        "_bsdtar": attr.label(
            allow_single_file = True,
            cfg = "exec",
            default = Label("@bsd_tar_toolchains//:resolved_toolchain"),
        ),
    },
    doc = "Extracts a Playwright browser ZIP directly into a cacheable directory, preserving relative symlinks.",
)

def browser_test(name, browser, site, paths = {}, env = {}, data = [], tags = []):
    """A test that opens a site in a browser; its page runs Mocha (packages/dbdcx-test-web/src/mocha.ts).

    Args:
        name: The name of the test
        browser: chromium, firefox or webkit
        site: The folder that the driver serves
        paths: More variables of the driver, whose values are paths of files in data
        env: More variables of the driver
        data: More files of the driver
        tags: The tags of the test, the browser is one too (`--test_tag_filters=-webkit`)
    """
    runtime = Label("//bazel:playwright_{}".format(browser))
    executable_path = Label("@playwright_{}//:executable_path".format(browser))
    all_paths = dict(
        paths,
        DBDCX_BROWSER_EXECUTABLE_PATH = "$(rootpath {})".format(executable_path),
        DBDCX_BROWSER_RUNTIME = "$(rootpath {})".format(runtime),
        DBDCX_DRIVER = "$(rootpath {})".format(_DRIVER),
        DBDCX_SITE = "$(rootpath {})".format(site),
    )
    test_env = dict(DBDCX_BROWSER = browser)
    if browser == "firefox":
        test_env["MOZ_DISABLE_CONTENT_SANDBOX"] = "1"
    test_env.update(env)
    test_env.update(all_paths)
    test_env["DBDCX_PATHS"] = " ".join(sorted(all_paths))
    sh_test(
        name = name,
        size = "large",
        srcs = [_TEST],
        data = [_DRIVER, site, runtime, executable_path] + data,
        env = test_env,
        tags = tags + [browser],
    )

def dbdcx_browser_test(name, extension, srcs, server = None, browsers = ["chromium", "firefox", "webkit"], tags = []):
    """Tests of an extension on the browser test host, one test `<name>_<browser>` per browser.

    Args:
        name: The prefix of the names of the tests
        extension: The extension, e.g. of `dbdcx_rust`
        srcs: The tests: JavaScript modules whose default export gets the `TestContext` of
            packages/dbdcx-test-web/src/extension_tests.ts and defines tests with Mocha
        server: An executable that the tests talk to. It prints its port as a line, serves on 127.0.0.1, with CORS because
            the page has another origin, and ends when its stdin is closed
        browsers: The browsers: chromium, firefox, webkit
        tags: The tags of the tests
    """
    # The component of the extension, which the page runs with @dbdcx/loader
    paths = {
        "DBDCX_EXTENSION": "$(rootpath {})".format(extension),
        "DBDCX_TESTS": " ".join(["$(rootpath {})".format(src) for src in srcs]),
    }
    if server:
        paths["DBDCX_SERVER"] = "$(rootpath {})".format(server)
    for browser in browsers:
        browser_test(
            name = name + "_" + browser,
            browser = browser,
            site = _EXTENSION_TESTS,
            paths = paths,
            env = {"DBDCX_PAGE": "extension_tests.html"},
            data = [extension] + srcs + ([server] if server else []),
            tags = tags,
        )
