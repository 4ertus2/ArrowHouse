/// Minimal Arrow C++ API implemented on top of nanoarrow (https://github.com/apache/arrow-nanoarrow).
///
/// Provides the subset of the Arrow C++ API used by ArrowHouse, backed
/// entirely by the nanoarrow C library (ArrowArray storage, appender
/// utilities, nanoarrow allocators and bit utilities).
///
/// Supported types (id = nanoarrow storage type where possible):
///   numeric: int8/16/32/64, uint8/16/32/64, float32, float64
///   temporal: timestamp, duration (int64 storage)
///   string-like: string, binary, fixed_size_binary
///   decimal: decimal128 (16-byte little-endian int128 values) / decimal256
///   extension: extension type (DataTypeAggregateFunction / ColumnAggregateFunction)
#pragma once

#include <arrow/status.h>
#include <arrow/type.h>
#include <arrow/type_traits.h>
#include <arrow/type_dispatch.h>
#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/scalar.h>
