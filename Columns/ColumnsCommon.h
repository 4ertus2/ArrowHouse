// The code in this file is based on original ClickHouse source code
// which is licensed under Apache license v2.0
// See: https://github.com/ClickHouse/ClickHouse/

#pragma once
#include "arrow_clickhouse_types.h"

#include <Common/Arena.h>
#include <Common/SipHash.h>

#include <common/StringRef.h>

/// Common helper methods for implementation of different columns.

namespace AH
{

template <typename ArrowType>
struct ColumnFor;

template <typename ArrowType>
struct MutableColumnFor;

#define AH_COLUMN_TRAITS(ARROW_TYPE, COLUMN_TYPE, MUTABLE_TYPE) \
    template <> \
    struct ColumnFor<arrow::ARROW_TYPE> \
    { \
        using Type = COLUMN_TYPE; \
    }; \
    template <> \
    struct MutableColumnFor<arrow::ARROW_TYPE> \
    { \
        using Type = MUTABLE_TYPE; \
    };

AH_COLUMN_TRAITS(BooleanType, arrow::BooleanArray, arrow::BooleanBuilder)
AH_COLUMN_TRAITS(Int8Type, ColumnInt8, MutableColumnInt8)
AH_COLUMN_TRAITS(Int16Type, ColumnInt16, MutableColumnInt16)
AH_COLUMN_TRAITS(Int32Type, ColumnInt32, MutableColumnInt32)
AH_COLUMN_TRAITS(Int64Type, ColumnInt64, MutableColumnInt64)
AH_COLUMN_TRAITS(UInt8Type, ColumnUInt8, MutableColumnUInt8)
AH_COLUMN_TRAITS(UInt16Type, ColumnUInt16, MutableColumnUInt16)
AH_COLUMN_TRAITS(UInt32Type, ColumnUInt32, MutableColumnUInt32)
AH_COLUMN_TRAITS(UInt64Type, ColumnUInt64, MutableColumnUInt64)
AH_COLUMN_TRAITS(FloatType, ColumnFloat32, MutableColumnFloat32)
AH_COLUMN_TRAITS(DoubleType, ColumnFloat64, MutableColumnFloat64)
AH_COLUMN_TRAITS(StringType, ColumnString, MutableColumnString)
AH_COLUMN_TRAITS(BinaryType, ColumnBinary, MutableColumnBinary)
#ifndef AH_USE_NANOARROW
AH_COLUMN_TRAITS(Decimal128Type, ColumnDecimal, MutableColumnDecimal)
#endif
AH_COLUMN_TRAITS(FixedSizeBinaryType, ColumnFixedString, MutableColumnFixedString)
AH_COLUMN_TRAITS(TimestampType, ColumnTimestamp, MutableColumnTimestamp)
AH_COLUMN_TRAITS(DurationType, ColumnDuration, MutableColumnDuration)
AH_COLUMN_TRAITS(DecimalType, ColumnDecimal, MutableColumnDecimal)

#undef AH_COLUMN_TRAITS

/// Counts how many bytes of `filt` are greater than zero.
size_t countBytesInFilter(const uint8_t * filt, size_t start, size_t end);
size_t countBytesInFilterWithNull(const uint8_t * filt, const uint8_t * null_map, size_t start, size_t end);

template <typename T>
inline StringRef serializeNumberIntoArena(T value, Arena & arena, char const *& begin)
{
    auto * pos = arena.allocContinue(sizeof(T), begin);
    unalignedStore<T>(pos, value);
    return StringRef(pos, sizeof(T));
}

inline StringRef serializeStringIntoArena(const StringRef & str, Arena & arena, char const *& begin)
{
    StringRef res;
    res.size = sizeof(str.size) + str.size;
    char * pos = arena.allocContinue(res.size, begin);
    memcpy(pos, &str.size, sizeof(str.size));
    memcpy(pos + sizeof(str.size), str.data, str.size);
    res.data = pos;
    return res;
}

inline StringRef serializeFixedStringIntoArena(const StringRef & str, Arena & arena, char const *& begin)
{
    auto * pos = arena.allocContinue(str.size, begin);
    memcpy(pos, str.data, str.size);
    return StringRef(pos, str.size);
}

inline StringRef serializeDecimalIntoArena(const StringRef & str, Arena & arena, char const *& begin)
{
    auto * pos = arena.allocContinue(str.size, begin);
    memcpy(pos, str.data, str.size);
    return StringRef(pos, str.size);
}

template <typename T>
inline bool insertNumber(MutableColumn & column, T value)
{
    if constexpr (std::is_same_v<T, UInt8>)
        return assert_cast<MutableColumnUInt8 &>(column).Append(value).ok();
    else if constexpr (std::is_same_v<T, UInt16>)
        return assert_cast<MutableColumnUInt16 &>(column).Append(value).ok();
    else if constexpr (std::is_same_v<T, UInt32>)
        return assert_cast<MutableColumnUInt32 &>(column).Append(value).ok();
    else if constexpr (std::is_same_v<T, UInt64>)
        return assert_cast<MutableColumnUInt64 &>(column).Append(value).ok();
    else if constexpr (std::is_same_v<T, Int8>)
        return assert_cast<MutableColumnInt8 &>(column).Append(value).ok();
    else if constexpr (std::is_same_v<T, Int16>)
        return assert_cast<MutableColumnInt16 &>(column).Append(value).ok();
    else if constexpr (std::is_same_v<T, Int32>)
        return assert_cast<MutableColumnInt32 &>(column).Append(value).ok();
    else if constexpr (std::is_same_v<T, Int64>)
        return assert_cast<MutableColumnInt64 &>(column).Append(value).ok();
    else if constexpr (std::is_same_v<T, float>)
        return assert_cast<MutableColumnFloat32 &>(column).Append(value).ok();
    else if constexpr (std::is_same_v<T, double>)
        return assert_cast<MutableColumnFloat64 &>(column).Append(value).ok();

    throw Exception("unexpected type");
}

template <typename T>
inline bool insertSameSizeNumber(MutableColumn & column, T value)
{
    /// The hash table stores keys as unsigned bit patterns while the result
    /// column keeps its original (possibly signed) type. Dispatch on the
    /// destination type so that, for example, UInt16(0xffff) becomes Int16(-1)
    /// instead of being rejected as out of range by the signed builder.
    if (!column.type())
        throw Exception("unexpected type");

    using SameSizeTypeIds = arrow::TypeIdList<
        arrow::Type::UINT8,
        arrow::Type::UINT16,
        arrow::Type::UINT32,
        arrow::Type::UINT64,
        arrow::Type::INT8,
        arrow::Type::INT16,
        arrow::Type::INT32,
        arrow::Type::INT64,
        arrow::Type::FLOAT,
        arrow::Type::DOUBLE,
        arrow::Type::TIMESTAMP,
        arrow::Type::DURATION>;

    return arrow::dispatchTypeOr(
        column.type()->id(),
        SameSizeTypeIds{},
        []() -> bool { throw Exception("unexpected type"); },
        [](auto traits, MutableColumn & dst, T v) -> bool
        {
            using ArrowType = typename decltype(traits)::Type;
            using TargetColumn = typename MutableColumnFor<ArrowType>::Type;
            using CType = typename arrow::TypeTraits<ArrowType>::CType;
            return static_cast<TargetColumn &>(dst).Append(static_cast<CType>(v)).ok();
        },
        column,
        value);
}

inline bool insertTimestamp(MutableColumn & column, Int64 value)
{
    return assert_cast<MutableColumnTimestamp &>(column).Append(value).ok();
}

inline bool insertDuration(MutableColumn & column, Int64 value) { return assert_cast<MutableColumnDuration &>(column).Append(value).ok(); }

inline bool insertString(MutableColumn & column, const StringRef & value)
{
    return assert_cast<MutableColumnBinary &>(column).Append(std::string_view{value.data, value.size}).ok();
}

inline bool insertFixedString(MutableColumn & column, const StringRef & value)
{
    return assert_cast<MutableColumnFixedString &>(column).Append(std::string_view{value.data, value.size}).ok();
}

inline bool insertDecimal(MutableColumn & column, const StringRef & value)
{
    return assert_cast<MutableColumnDecimal &>(column).Append(std::string_view{value.data, value.size}).ok();
}

template <typename DataType>
inline const char * deserializeNumberFromArena(arrow::NumericBuilder<DataType> & column, const char * pos)
{
    using T = typename arrow::TypeTraits<DataType>::CType;

    T value = unalignedLoad<T>(pos);
    column.Append(value).ok();
    return pos + sizeof(T);
}

inline const char * deserializeStringFromArena(MutableColumnBinary & column, const char * pos)
{
    const size_t string_size = unalignedLoad<size_t>(pos);
    pos += sizeof(string_size);

    column.Append(pos, string_size).ok();
    return pos + string_size;
}

inline const char * deserializeStringFromArena(MutableColumnFixedString & column, const char * pos)
{
    column.Append(pos).ok();
    return pos + column.byte_width();
}

inline const char * deserializeDecimalFromArena(MutableColumnDecimal & column, const char * pos)
{
    column.Append(pos).ok();
    return pos + column.byte_width();
}

bool insertData(MutableColumn & column, const StringRef & value);
StringRef serializeValueIntoArena(const IColumn & column, size_t row, Arena & pool, char const *& begin);
const char * deserializeAndInsertFromArena(MutableColumn & column, const char * pos);
void updateHashWithValue(const IColumn & column, size_t row, SipHash & hash);
MutableColumnPtr createMutableColumn(const DataTypePtr & type);
uint32_t fixedContiguousSize(const DataTypePtr & type);

}
