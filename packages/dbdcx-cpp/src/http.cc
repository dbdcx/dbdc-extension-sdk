#include "dbdcx/http.h"

#include <cstring>

#include "bindings.h"
#include "lower.h"

namespace dbdcx::http {
namespace {

Result<uint32_t> start(const Request& request) {
    std::vector<bindings_tuple2_string_string_t> headers;
    for (const auto& [name, value] : request.headers)
        headers.push_back({detail::lower_text(name), detail::lower_text(value)});
    dbdcx_runtime_http_request_t lowered{
        .method = detail::lower_text(request.method),
        .url = detail::lower_text(request.url),
        .headers = {headers.data(), headers.size()},
        .body = {!request.body.empty(), detail::lend(request.body)},
        .secret = {request.secret != 0, request.secret},
    };
    uint32_t id = 0;
    dbdcx_runtime_http_start_error_t error{};
    if (dbdcx_runtime_http_start(&lowered, &id, &error)) return id;
    switch (error) {
        case DBDCX_RUNTIME_HTTP_START_ERROR_DENIED:
            return fail("the HTTP request was denied");
        case DBDCX_RUNTIME_HTTP_START_ERROR_NO_SECRET:
            return fail("no secret matches the HTTP request");
        default:
            return fail("the HTTP request failed to start");
    }
}

}  // namespace

ResponseStream::ResponseStream(ResponseStream&& other) noexcept
    : id_(std::exchange(other.id_, 0)), status_(other.status_), headers_(std::move(other.headers_)) {}

ResponseStream& ResponseStream::operator=(ResponseStream&& other) noexcept {
    std::swap(id_, other.id_);
    std::swap(status_, other.status_);
    std::swap(headers_, other.headers_);
    return *this;
}

ResponseStream::~ResponseStream() {
    if (id_) dbdcx_runtime_http_close(id_);
}

Future<std::optional<Buffer>> ResponseStream::next() {
    for (;;) {
        {
            dbdcx_runtime_http_body_state_t state;
            dbdcx_runtime_http_read_body(id_, &state);
            switch (state.tag) {
                case DBDCX_RUNTIME_HTTP_BODY_STATE_READ:
                    co_return detail::take(state.val.read);
                case DBDCX_RUNTIME_HTTP_BODY_STATE_END:
                    co_return std::nullopt;
                case DBDCX_RUNTIME_HTTP_BODY_STATE_FAILED:
                    co_return fail("reading the HTTP body failed");
                default:
                    break;
            }
        }
        co_await detail::Suspension({{detail::Wait::Http, id_}});
    }
}

Future<ResponseStream> ResponseStream::respond(ResponseStream stream) {
    for (;;) {
        {
            dbdcx_runtime_http_response_state_t state;
            dbdcx_runtime_http_get_response(stream.id_, &state);
            if (state.tag == DBDCX_RUNTIME_HTTP_RESPONSE_STATE_FAILED) co_return fail("the HTTP request failed");
            if (state.tag == DBDCX_RUNTIME_HTTP_RESPONSE_STATE_READY) {
                auto& response = state.val.ready;
                stream.status_ = response.status;
                for (size_t i = 0; i < response.headers.len; i++) {
                    auto& [name, value] = response.headers.ptr[i];
                    stream.headers_.emplace_back(std::string(reinterpret_cast<const char*>(name.ptr), name.len),
                                                 std::string(reinterpret_cast<const char*>(value.ptr), value.len));
                }
                dbdcx_runtime_http_response_state_free(&state);
                co_return std::move(stream);
            }
        }
        co_await detail::Suspension({{detail::Wait::Http, stream.id_}});
    }
}

Future<ResponseStream> open(Request request) {
    co_return co_await ResponseStream::respond(ResponseStream(co_await start(request)));
}

Future<ResponseStream> adopt(uint32_t id) { return ResponseStream::respond(ResponseStream(id)); }

uint32_t ResponseStream::hand_over() && { return std::exchange(id_, 0); }

Future<Response> send(Request request) {
    auto stream = co_await open(std::move(request));
    std::vector<uint8_t> body;
    while (auto piece = co_await stream.next()) body.insert(body.end(), piece->data(), piece->data() + piece->size());
    co_return Response{stream.status(), stream.headers(), std::move(body)};
}

}  // namespace dbdcx::http
