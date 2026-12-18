#pragma once
#include <dbdcx/driver_abi.h>

#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace dbdcx::driver {

using Headers = std::vector<std::pair<std::string, std::string>>;

struct Request {
    std::string_view method, url, body;
    Headers headers;
};

struct Response {
    uint16_t status = 200;
    std::string body;
    Headers headers;
};

struct Source {
    std::string path;
    /// Missing files have no content. An empty string is an existing, empty file.
    std::optional<std::string> content;
    bool random_access = true;
};

struct Host {
    std::function<Response(const Request&)> http;
    std::function<std::vector<Source>(std::string_view)> sources;
    /// Accept one Arrow IPC batch. Throw to stop delivery. Hyper finishes its query before delivery.
    std::function<void(std::string_view)> output;
    /// Send real requests only to these origins, using the native client or Hyper.
    std::vector<std::string> http_allowed_origins;
    /// Opt in to the unrestricted native client on Wasmtime. Mutually exclusive with origins and http.
    bool use_http_client = false;
};

enum class Kind { Table, Scalar };
enum class Mode { Normal, Debug };
enum class Backend { Wasmtime, Hyper, HyperWasm };

struct Argument {
    DbdcxArgumentKind kind;
    /// Binary Arrow IPC for DBDCX_INPUT, text otherwise.
    std::string value;
};

struct Call {
    std::string function;
    Kind kind = Kind::Table;
    size_t parallelism = 1;
    std::vector<Argument> arguments;
};

struct Result {
    /// Complete Arrow IPC streams, one batch each.
    std::vector<std::string> batches;
};

/// Loads a component once. Normal mode selects DBDCX_BACKEND, defaulting to Wasmtime.
class Extension {
    using Error = std::unique_ptr<char, decltype(&dbdcx_driver_free_error)>;
    std::unique_ptr<DbdcxExtension, decltype(&dbdcx_driver_destroy)> extension{nullptr, dbdcx_driver_destroy};

    static DbdcxBytes bytes(std::string_view value) { return {value.data(), value.size()}; }
    static std::string_view view(DbdcxBytes value) { return {value.data, value.size}; }

    struct Context {
        const Host& host;
        Result& result;
        std::exception_ptr error;

        /// C++ exceptions must stay on this side of the Rust call.
        template <class F> static bool invoke(void* context, F callback) noexcept {
            auto& self = *static_cast<Context*>(context);
            try {
                callback(self);
                return true;
            } catch (...) {
                self.error = std::current_exception();
                return false;
            }
        }
    };

    static bool http(void* ctx, const DbdcxRequest* input, DbdcxResponse* response) noexcept {
        return Context::invoke(ctx, [&](Context& self) {
            Request request{view(input->method), view(input->url), view(input->body), {}};
            for (size_t i = 0; i < input->header_count; ++i) {
                auto header = input->headers[i];
                request.headers.emplace_back(view(header.name), view(header.value));
            }
            auto reply = self.host.http(request);
            dbdcx_driver_response(response, reply.status, bytes(reply.body));
            for (const auto& [key, value] : reply.headers) {
                if (!dbdcx_driver_header(response, {bytes(key), bytes(value)}))
                    throw std::runtime_error("invalid UTF-8 header");
            }
        });
    }

    static bool sources(void* ctx, DbdcxBytes name, DbdcxSources* output) noexcept {
        return Context::invoke(ctx, [&](Context& self) {
            for (const auto& file : self.host.sources(view(name))) {
                if (!dbdcx_driver_source(output, bytes(file.path), file.content ? bytes(*file.content) : DbdcxBytes{},
                                         file.random_access, !file.content))
                    throw std::runtime_error("invalid UTF-8 source path");
            }
        });
    }

    static bool output(void* ctx, DbdcxBytes batch) noexcept {
        return Context::invoke(ctx, [&](Context& self) {
            if (self.host.output) self.host.output(view(batch));
            self.result.batches.emplace_back(view(batch));
        });
    }

   public:
    explicit Extension(std::string_view component, Mode mode = Mode::Normal) {
        DbdcxExtension* handle = nullptr;
        Error error(dbdcx_driver_load(bytes(component), mode == Mode::Debug, &handle), dbdcx_driver_free_error);
        if (error) throw std::runtime_error(error.get());
        extension.reset(handle);
    }

    /// Override HYPERD_PATH (executable) or HYPER_WASM_PATH (package directory) for this extension.
    Extension(std::string_view component, Backend backend, std::string_view path = {}) {
        DbdcxExtension* handle = nullptr;
        auto name = backend == Backend::Hyper ? "hyper" : backend == Backend::HyperWasm ? "hyper-wasm" : "wasmtime";
        Error error(dbdcx_driver_load_backend(bytes(component), bytes(name), bytes(path), &handle),
                    dbdcx_driver_free_error);
        if (error) throw std::runtime_error(error.get());
        extension.reset(handle);
    }

    Result run(const Call& call, const Host& host = {}) const {
        std::vector<DbdcxArgument> arguments;
        for (const auto& arg : call.arguments) arguments.push_back({arg.kind, bytes(arg.value)});
        DbdcxCall invocation{bytes(call.function), call.kind == Kind::Scalar, call.parallelism, arguments.data(),
                             arguments.size()};
        Result result;
        Context context{host, result, {}};
        std::vector<DbdcxBytes> origins;
        for (const auto& origin : host.http_allowed_origins) origins.push_back(bytes(origin));
        DbdcxHost callbacks{
            &context,       host.http ? http : nullptr, host.sources ? sources : nullptr, output, origins.data(),
            origins.size(), host.use_http_client};
        Error error(dbdcx_driver_run(extension.get(), &invocation, &callbacks), dbdcx_driver_free_error);
        if (context.error) std::rethrow_exception(context.error);
        if (error) throw std::runtime_error(error.get());
        return result;
    }
};

}  // namespace dbdcx::driver
