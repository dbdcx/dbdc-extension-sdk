#include <dbdcx/driver.h>

#include <fstream>
#include <iostream>
#include <iterator>

using namespace dbdcx::driver;

static Extension load(const char* path) {
    std::ifstream file(path, std::ios::binary);
    return Extension(std::string(std::istreambuf_iterator<char>(file), {}));
}

int main(int argc, char** argv) {
    if (argc != 3) return 1;
    auto lifecycle = load(argv[1]);
    Call call{"fetch_around_task"};
    Host host;
    int requests = 0;
    host.http = [&](const Request& request) {
        auto page = std::to_string(requests++);
        if (request.method != "GET" || request.url != "http://mock/pages/" + page)
            throw std::runtime_error("unexpected request");
        return Response{200, "page " + page, {}};
    };
    auto output = lifecycle.run(call, host);
    if (requests != 3 || output.stats.tasks != 2 || output.batches.size() != 1 ||
        output.batches.front().find("page 0, page 1, page 2") == std::string::npos)
        return 2;
    auto sources = load(argv[2]);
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
    if (!result.stats.source_waits || result.batches.at(0).find("WXYZ") == std::string::npos) return 4;
    return 0;
}
