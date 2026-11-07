/// Shim for <arrow/util/bitmap.h>: bitmap helpers already live in the
/// nanoarrow-backed <arrow/api.h> (arrow::bit_util::GetBit,
/// arrow::internal::CountSetBits).
#pragma once

#include <arrow/api.h>
