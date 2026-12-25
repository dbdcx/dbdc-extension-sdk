"""The browser tests: a driver of Playwright that runs a site in Chromium, Firefox or WebKit."""

load("@rules_shell//shell:sh_test.bzl", "sh_test")
load(":playwright.bzl", "FIREFOX_EXECUTABLES", "WEBKIT_EXECUTABLE")

# Labels of this repository, also when another one calls the macros
_TEST = Label("//bazel:browser_test.sh")
_DRIVER = Label("//packages/dbdcx-test-web:driver")
_EXTENSION_TESTS = Label("//packages/dbdcx-test-web:extension_tests")
_HYPER_TESTS = Label("//packages/dbdcx-test-web:hyper_tests")
_HYPER = Label("@hyperdb_wasm//:dist/browser.js")
_HYPER_RUNTIME = Label("@hyperdb_wasm//:runtime")
_CHROMIUM = Label("@playwright_chromium//:chromium")
_CHROMIUM_RUNTIME = Label("@playwright_chromium//:runtime")
_FIREFOX = Label("//bazel:playwright_firefox")
_WEBKIT = Label("//bazel:playwright_webkit")
_WEBKIT_LAUNCHER = Label("@playwright_webkit//:" + WEBKIT_EXECUTABLE)
_WEBKIT_RUNTIME = Label("@playwright_webkit//:runtime")
_MACOS = Label("@platforms//os:macos")

# The files of a browser, the path of its executable per OS and the variables that it needs
_BROWSERS = {
    "chromium": struct(
        files = [_CHROMIUM, _CHROMIUM_RUNTIME],
        executable = {"//conditions:default": "$(rootpath {})".format(_CHROMIUM)},
        env = {},
    ),
    "firefox": struct(
        files = [_FIREFOX],
        executable = {
            _MACOS: "$(rootpath {})/{}".format(_FIREFOX, FIREFOX_EXECUTABLES["darwin"]),
            "//conditions:default": "$(rootpath {})/{}".format(_FIREFOX, FIREFOX_EXECUTABLES["linux"]),
        },
        env = {"MOZ_DISABLE_CONTENT_SANDBOX": "1"},
    ),
    "webkit": struct(
        # copy_to_directory dereferences framework symlinks. On macOS, the driver resolves the
        # launcher's real path so WebKit and its helper processes load the same bundled frameworks.
        files = select({
            _MACOS: [_WEBKIT_LAUNCHER, _WEBKIT_RUNTIME],
            "//conditions:default": [_WEBKIT],
        }),
        executable = {
            _MACOS: "$(rootpath {})".format(_WEBKIT_LAUNCHER),
            "//conditions:default": "$(rootpath {})/{}".format(_WEBKIT, WEBKIT_EXECUTABLE),
        },
        env = {},
    ),
}

def browser_runtime(browser):
    """The Playwright files, executable and environment shared by the SDK and Hyper hosts."""
    return _BROWSERS[browser]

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
    spec = browser_runtime(browser)
    all_paths = dict(
        paths,
        DBDCX_DRIVER = "$(rootpath {})".format(_DRIVER),
        DBDCX_SITE = "$(rootpath {})".format(site),
    )
    test_env = dict(
        DBDCX_BROWSER = browser,
        DBDCX_PATHS = " ".join(sorted(all_paths) + ["DBDCX_BROWSER_EXECUTABLE"]),
    )
    for variables in [spec.env, env, all_paths]:
        test_env.update(variables)
    sh_test(
        name = name,
        size = "large",
        srcs = [_TEST],
        data = [_DRIVER, site] + data + spec.files,
        env = select({
            condition: dict(test_env, DBDCX_BROWSER_EXECUTABLE = executable)
            for condition, executable in spec.executable.items()
        }),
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

    _extension_test(name, extension, srcs, server, browsers, tags, _EXTENSION_TESTS, "extension_tests.html")

def dbdcx_hyper_test(name, extension, srcs, data = [], server = None, browsers = ["chromium"], tags = []):
    """SQL tests of an extension in Hyper, with the hyperdb-wasm of the SDK, one test `<name>_<browser>` per browser.

    Args:
        name: The prefix of the names of the tests
        extension: The extension, e.g. of `dbdcx_rust`
        srcs: The tests: files with SQL and its results, like those of Hyper (packages/dbdcx-driver/README.md, Test SQL In Hyper)
        data: Files that the SQL reads as `${files}/<name>`, without their folders
        server: An executable that the extension sends requests to, as for `dbdcx_browser_test`: `${server}` in the SQL
        browsers: The browsers: chromium, firefox, webkit
        tags: The tags of the tests
    """
    _extension_test(
        name,
        extension,
        srcs,
        server,
        browsers,
        tags,
        _HYPER_TESTS,
        "hyper_tests.html",
        paths = {
            "DBDCX_FILES": " ".join(["$(rootpaths {})".format(file) for file in data]),
            "DBDCX_HYPER": "$(rootpath {})".format(_HYPER),
        },
        data = data + [_HYPER, _HYPER_RUNTIME],
    )

def _extension_test(name, extension, srcs, server, browsers, tags, site, page, paths = {}, data = []):
    # The component of the extension, which the page loads
    paths = paths | {
        "DBDCX_EXTENSION": "$(rootpath {})".format(extension),
        "DBDCX_TESTS": " ".join(["$(rootpath {})".format(src) for src in srcs]),
    }
    if server:
        paths["DBDCX_SERVER"] = "$(rootpath {})".format(server)
    for browser in browsers:
        browser_test(
            name = name + "_" + browser,
            browser = browser,
            site = site,
            paths = paths,
            env = {"DBDCX_PAGE": page},
            data = [extension] + srcs + data + ([server] if server else []),
            tags = tags,
        )
