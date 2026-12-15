// A probe for the runtime contract: whether the instances of an extension share its statics. Registers no functions.

#include <cstdint>

#include "dbdcx/functions.h"

namespace {

uint32_t counter = 0;

}  // namespace

/// Increments a static counter and returns it.
extern "C" [[clang::export_name("probe_increment")]] uint32_t probe_increment() { return ++counter; }
