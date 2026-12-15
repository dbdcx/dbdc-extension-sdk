#include "dbdcx/http.h"

#include <cstring>

#include "bindings.h"
#include "lower.h"

namespace dbdcx::http {
namespace {

constexpr size_t CHUNK = 65'536;

/// Splits packed headers: `u32 name-length, u32 value-length, name, value` per header.
std::vector<std::pair<std::string, std::string>> unpack(const std::vector<uint8_t>& packed, size_t length) {
    std::vector<std::pair<std::string, std::string>> headers;
    const auto* bytes = reinterpret_cast<const char*>(packed.data());
    for (size_t offset = 0; offset + 8 <= length;) {
        uint32_t lengths[2];
        std::memcpy(lengths, bytes + offset, sizeof(lengths));
        offset += 8;
        if (lengths[0] > length - offset || lengths[1] > length - offset - lengths[0]) break;
        headers.emplace_back(std::string(bytes + offset, lengths[0]),
                             std::string(bytes + offset + lengths[0], lengths[1]));
        offset += lengths[0] + lengths[1];
    }
    return headers;
}

Result<uint32_t> start(const Request& request) {
    std::vector<bindings_tuple2_string_string_t> headers;
    for (const auto& [name, value] : request.headers)
        headers.push_back({detail::lower_text(name), detail::lower_text(value)});
    dbdcx_runtime_http_request_t lowered{
        .method = detail::lower_text(request.method),
        .url = detail::lower_text(request.url),
        .headers = {headers.data(), headers.size()},
        .body = {!request.body.empty(), detail::lower(request.body)},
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
    : id_(std::exchange(other.id_, 0)),
      body_(std::move(other.body_)),
      status_(other.status_),
      headers_(std::move(other.headers_)) {}

ResponseStream& ResponseStream::operator=(ResponseStream&& other) noexcept {
    std::swap(id_, other.id_);
    std::swap(body_, other.body_);
    std::swap(status_, other.status_);
    std::swap(headers_, other.headers_);
    return *this;
}

ResponseStream::~ResponseStream() {
    if (id_) dbdcx_runtime_http_close(id_);
}

Future<std::optional<Buffer>> ResponseStream::next() {
    for (;;) {
        // Many calls wait at the same time: they keep no buffers
        {
            std::vector<uint8_t> piece(CHUNK);
            auto into = detail::lower(piece);
            dbdcx_runtime_http_body_state_t state;
            dbdcx_runtime_http_read_body(id_, &into, &state);
            switch (state.tag) {
                case DBDCX_RUNTIME_HTTP_BODY_STATE_READ:
                    piece.resize(state.val.read);
                    co_return Buffer(std::move(piece));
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
            std::vector<uint8_t> headers(CHUNK);
            auto into = detail::lower(headers);
            dbdcx_runtime_http_response_state_t state;
            dbdcx_runtime_http_get_response(stream.id_, &into, &state);
            if (state.tag == DBDCX_RUNTIME_HTTP_RESPONSE_STATE_FAILED) co_return fail("the HTTP request failed");
            if (state.tag == DBDCX_RUNTIME_HTTP_RESPONSE_STATE_READY) {
                stream.status_ = state.val.ready.status;
                stream.headers_ = unpack(headers, state.val.ready.headers_length);
                co_return std::move(stream);
            }
        }
        co_await detail::Suspension({{detail::Wait::Http, stream.id_}});
    }
}

Future<ResponseStream> open(Request request) {
    co_return co_await ResponseStream::respond(ResponseStream(co_await start(request), request.body));
}

Future<ResponseStream> adopt(uint32_t id) { return ResponseStream::respond(ResponseStream(id, Buffer())); }

uint32_t ResponseStream::hand_over() && { return std::exchange(id_, 0); }

Future<Response> send(Request request) {
    auto stream = co_await open(std::move(request));
    std::vector<uint8_t> body;
    while (auto piece = co_await stream.next()) body.insert(body.end(), piece->data(), piece->data() + piece->size());
    co_return Response{stream.status(), stream.headers(), std::move(body)};
}

}  // namespace dbdcx::http
