#include <exception>
#include <hyperapi/hyperapi.hpp>
#include <string>
#include <unordered_map>

extern "C" void dbdcx_hyper_execute(const char* directory, bool bundled, const char* logs, size_t parallelism,
                                    const char* httpHosts, const char* create, const char* copy, void* context,
                                    void (*report)(void*, const char*)) noexcept {
    try {
        const auto threads = std::to_string(parallelism);
        std::unordered_map<std::string, std::string> params = {{"log_dir", logs},
                                                               {"hard_concurrent_query_thread_limit", threads},
                                                               {"soft_concurrent_query_thread_limit", threads}};
        if (*httpHosts) params.emplace("http_location_allowlist", httpHosts);
        // Keep HAPI defaults for its own server. Newer builds have removed the skip_license option.
        if (!bundled) {
            params.emplace("no_default_parameters", "");
            params.emplace("init_user", "tableau_internal_user");
            params.emplace("no_password", "true");
        }
        hyperapi::HyperProcess process(directory, hyperapi::Telemetry::DoNotSendUsageDataToTableau, "dbdcx-driver",
                                       params);
        hyperapi::Connection connection(process.getEndpoint());
        try {
            connection.executeCommand("SET global.experimental_udf_creation = 1");
            connection.executeCommand(create);
        } catch (const hyperapi::HyperException& error) {
            auto message =
                std::string("registering a Wasm UDF: ") + error.what() + ". Set HYPERD_PATH to a Wasm-enabled hyperd";
            report(context, message.c_str());
            return;
        }
        connection.executeCommand(copy);
    } catch (const std::exception& error) {
        report(context, error.what());
    } catch (...) {
        report(context, "unknown exception from the C++ Hyper API");
    }
}
