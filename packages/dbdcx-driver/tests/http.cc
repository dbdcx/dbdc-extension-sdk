#include <dbdcx/driver.h>

#include <fstream>
#include <iostream>
#include <iterator>

using namespace dbdcx::driver;

int main(int argc, char** argv) try {
    if (argc != 4) return 1;
    std::ifstream file(argv[1], std::ios::binary);
    std::string wasm(std::istreambuf_iterator<char>(file), {});
    Call call{"fetch_pair"};
    call.arguments = {{DBDCX_TEXT, argv[2]}};
    Host host;
    const bool native = std::string_view(argv[3]) == "native";
    if (native) {
        host.use_http_client = true;
    } else {
        host.http_allowed_origins = {argv[2]};
    }
    auto extension = native ? Extension(wasm, Backend::Wasmtime) : Extension(wasm);
    auto result = extension.run(call, host);
    if (result.batches.at(0).find("firstsecond") == std::string::npos) return 2;
    host.http = [](const Request&) { return Response{}; };
    try {
        extension.run(call, host);
        return 3;
    } catch (const std::runtime_error& error) {
        if (std::string_view(error.what()).find("cannot combine") == std::string_view::npos) throw;
    }
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
