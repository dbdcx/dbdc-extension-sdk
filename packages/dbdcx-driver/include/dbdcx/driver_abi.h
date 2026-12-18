#pragma once
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct DbdcxExtension DbdcxExtension;
typedef struct DbdcxResponse DbdcxResponse;
typedef struct DbdcxSources DbdcxSources;

/// All spans are borrowed until the receiving call returns.
typedef struct {
    const char* data;
    size_t size;
} DbdcxBytes;

typedef struct {
    DbdcxBytes name, value;
} DbdcxPair;

typedef enum {
    DBDCX_TEXT,
    DBDCX_INTEGER,
    DBDCX_FLOAT,
    DBDCX_BOOLEAN,
    DBDCX_INPUT,
    DBDCX_SOURCES,
    /// NULL of the type of its parameter, without a value
    DBDCX_NULL,
} DbdcxArgumentKind;

typedef struct {
    uint32_t kind;
    DbdcxBytes value;
} DbdcxArgument;

typedef struct {
    DbdcxBytes method, url, body;
    const DbdcxPair* headers;
    size_t header_count;
} DbdcxRequest;

/// Callbacks run on the calling thread. Returning false stops execution.
typedef struct {
    void* context;
    bool (*http)(void*, const DbdcxRequest*, DbdcxResponse*);
    bool (*sources)(void*, DbdcxBytes, DbdcxSources*);
    bool (*output)(void*, DbdcxBytes);
    /// Nonempty origins select scoped real HTTP. The flag selects unrestricted Wasmtime HTTP.
    const DbdcxBytes* http_allowed_origins;
    size_t http_allowed_origin_count;
    bool use_http_client;
} DbdcxHost;

typedef struct {
    DbdcxBytes function;
    bool scalar;
    size_t parallelism;
    const DbdcxArgument* arguments;
    size_t argument_count;
} DbdcxCall;

/// A non-null return value is an error owned by the caller.
char* dbdcx_driver_load(DbdcxBytes component, bool debug, DbdcxExtension** result);
char* dbdcx_driver_load_backend(DbdcxBytes component, DbdcxBytes backend, DbdcxBytes path, DbdcxExtension** result);
char* dbdcx_driver_run(const DbdcxExtension*, const DbdcxCall*, const DbdcxHost*);
void dbdcx_driver_free_error(char*);
void dbdcx_driver_destroy(DbdcxExtension*);

/// These functions copy the response or source before returning to the callback.
void dbdcx_driver_response(DbdcxResponse*, uint16_t status, DbdcxBytes body);
bool dbdcx_driver_header(DbdcxResponse*, DbdcxPair header);
bool dbdcx_driver_source(DbdcxSources*, DbdcxBytes path, DbdcxBytes body, bool random_access, bool missing);

#ifdef __cplusplus
}
#endif
