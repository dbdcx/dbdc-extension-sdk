#include <dbdcx/driver.h>

#include <fstream>
#include <iostream>
#include <iterator>

using namespace dbdcx::driver;

static std::string read(const char* path) {
    std::ifstream file(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(file), {});
}

int main(int argc, char** argv) try {
    if (argc != 4) return 1;
    // In-process HTTP callbacks require Wasmtime.
    Extension lifecycle(read(argv[1]), Backend::Wasmtime);
    Call call{"fetch_around_work"};
    Host host;
    int requests = 0;
    host.http = [&](const Request& request) {
        auto page = std::to_string(requests++);
        if (request.method != "GET" || request.url != "http://mock/pages/" + page)
            throw std::runtime_error("unexpected request");
        return Response{200, "page " + page, {}};
    };
    auto output = lifecycle.run(call, host);
    if (requests != 3 || output.batches.size() != 1 ||
        output.batches.front().find("page 0, page 1, page 2") == std::string::npos)
        return 2;
    Extension sources(read(argv[2]));
    call.function = "read_external_range";
    call.arguments = {{DBDCX_SOURCES, "files"}, {DBDCX_TEXT, "random"}, {DBDCX_INTEGER, "2"}, {DBDCX_INTEGER, "4"}};
    host.sources = [](std::string_view name) {
        if (name != "files") throw std::runtime_error("unexpected binding");
        return std::vector<Source>{{"sample", "abWXYZ0"}};
    };
    host.output = [](std::string_view) { throw std::logic_error("cancel"); };
    try {
        sources.run(call, host);
        return 3;
    } catch (const std::logic_error& error) {
        if (std::string_view(error.what()) != "cancel") throw;
    }
    host.output = {};
    auto result = sources.run(call, host);
    if (result.batches.at(0).find("WXYZ") == std::string::npos) return 4;
    Extension arguments(read(argv[3]));
    Call echo{"echo"};
    echo.arguments = {{DBDCX_TEXT, "O'Brien"}};
    if (arguments.run(echo).batches.at(0).find("O'Brien") == std::string::npos) return 5;
    try {
        Extension missing(read(argv[3]), Backend::Hyper, "missing-hyperd");
        return 6;
    } catch (const std::runtime_error& error) {
        const std::string_view message = error.what();
        if (message.find("missing-hyperd") == message.npos && message.find("Hyper support is disabled") == message.npos)
            throw;
    }
    try {
        Extension missing(read(argv[3]), Backend::HyperWasm, "missing-wasm-package");
        return 7;
    } catch (const std::runtime_error& error) {
        const std::string_view message = error.what();
        if (message.find("missing-wasm-package") == message.npos &&
            message.find("Hyper Wasm support is disabled") == message.npos)
            throw;
    }
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
