#pragma once

#include <cstdint>

#include "bindings.h"
#include "dbdcx/buffer.h"
#include "dbdcx/error.h"

// The interface `dbdcx:runtime/heap`: allocations of the host, e.g. metadata and input batches. They are in a table by
// their address, so an address that the host got wrong is an error and corrupts nothing.
namespace dbdcx::detail {

/// The bytes of an allocation, without a copy. They live until the host freed them and the last buffer is gone.
Result<Buffer> find_allocation(dbdcx_runtime_types_buffer_t buffer);
/// Takes over an allocation that the host made for the extension. It is freed with the last buffer.
Result<Buffer> take_allocation(dbdcx_runtime_types_buffer_t buffer);

}  // namespace dbdcx::detail
