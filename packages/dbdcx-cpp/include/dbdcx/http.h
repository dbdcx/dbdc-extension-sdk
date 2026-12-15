#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "dbdcx/buffer.h"
#include "dbdcx/error.h"
#include "dbdcx/future.h"

// HTTP through the host (runtime contract, HTTP)
namespace dbdcx::http {

struct Request {
    std::string method = "GET";
    std::string url;
    /// Names may repeat.
    std::vector<std::pair<std::string, std::string>> headers = {};
    Buffer body = {};
    /// A secret binding of the call site, or 0 for none; the host applies the secret.
    uint32_t secret = 0;
};

struct Response {
    uint16_t status = 0;
    std::vector<std::pair<std::string, std::string>> headers;
    Buffer body;
};

/// A response whose body is read piece by piece, so it need not fit into the heap. Destroying it ends the request.
class ResponseStream {
   public:
    ResponseStream(ResponseStream&& other) noexcept;
    ResponseStream& operator=(ResponseStream&& other) noexcept;
    ~ResponseStream();

    uint16_t status() const { return status_; }
    const std::vector<std::pair<std::string, std::string>>& headers() const { return headers_; }
    /// The next bytes of the body, at most 64 KiB; none at its end.
    Future<std::optional<Buffer>> next();
    /// Gives the response up, e.g. to hand it to a worker in a morsel: the id of its request, which `adopt` takes over,
    /// also on another instance. This one neither reads nor closes it anymore.
    uint32_t hand_over() &&;

   private:
    friend Future<ResponseStream> open(Request request);
    friend Future<ResponseStream> adopt(uint32_t id);
    ResponseStream(uint32_t id, Buffer body) : id_(id), body_(std::move(body)) {}
    /// Waits for the status and the headers of the response.
    static Future<ResponseStream> respond(ResponseStream stream);

    /// 0 if it was moved
    uint32_t id_;
    /// Of the request: the host may read it until the request is closed
    Buffer body_;
    uint16_t status_ = 0;
    std::vector<std::pair<std::string, std::string>> headers_;
};

/// Sends a request and reads the whole response. `HostContext::http`
Future<Response> send(Request request);
/// Sends a request and waits for the status and the headers of the response. `HostContext::http_stream`
Future<ResponseStream> open(Request request);
/// Takes over a response that another one handed over, also on another instance: `HostContext::adopt_response`
Future<ResponseStream> adopt(uint32_t id);

}  // namespace dbdcx::http
