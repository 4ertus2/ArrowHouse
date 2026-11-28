// The code in this file is based on original ClickHouse source code
// which is licensed under Apache license v2.0
// See: https://github.com/ClickHouse/ClickHouse/

#ifdef __SSE2__
    #include <emmintrin.h>
#endif

#include <Columns/ColumnsCommon.h>
#include <Common/HashTable/HashSet.h>
#include <Common/PODArray.h>


namespace AH
{

namespace
{

using ColumnValueTypeIds = arrow::TypeIdList<
    arrow::Type::UINT8,
    arrow::Type::INT8,
    arrow::Type::UINT16,
    arrow::Type::INT16,
    arrow::Type::UINT32,
    arrow::Type::INT32,
    arrow::Type::UINT64,
    arrow::Type::INT64,
    arrow::Type::FLOAT,
    arrow::Type::DOUBLE,
    arrow::Type::FIXED_SIZE_BINARY,
    arrow::Type::STRING,
    arrow::Type::BINARY,
    arrow::Type::TIMESTAMP,
    arrow::Type::DURATION,
    arrow::Type::DECIMAL>;

[[noreturn]] void throwUnexpectedType(const char * function, const DataTypePtr & type)
{
    throw Exception(std::string(function) + " unexpected type " + type->ToString());
}

} // namespace

#if defined(__SSE2__)
/// Transform 64-byte mask to 64-bit mask.
static UInt64 toBits64(const Int8 * bytes64)
{
    static const __m128i zero16 = _mm_setzero_si128();
    UInt64 res =
        static_cast<UInt64>(_mm_movemask_epi8(_mm_cmpeq_epi8(
            _mm_loadu_si128(reinterpret_cast<const __m128i *>(bytes64)), zero16)))
        | (static_cast<UInt64>(_mm_movemask_epi8(_mm_cmpeq_epi8(
            _mm_loadu_si128(reinterpret_cast<const __m128i *>(bytes64 + 16)), zero16))) << 16)
        | (static_cast<UInt64>(_mm_movemask_epi8(_mm_cmpeq_epi8(
            _mm_loadu_si128(reinterpret_cast<const __m128i *>(bytes64 + 32)), zero16))) << 32)
        | (static_cast<UInt64>(_mm_movemask_epi8(_mm_cmpeq_epi8(
            _mm_loadu_si128(reinterpret_cast<const __m128i *>(bytes64 + 48)), zero16))) << 48);

    return ~res;
}
#endif

size_t countBytesInFilter(const uint8_t * filt, size_t start, size_t end)
{
    size_t count = 0;

    /** NOTE: In theory, `filt` should only contain zeros and ones.
      * But, just in case, here the condition > 0 (to signed bytes) is used.
      * It would be better to use != 0, then this does not allow SSE2.
      */

    const Int8 * pos = reinterpret_cast<const Int8 *>(filt);
    pos += start;

    const Int8 * end_pos = pos + (end - start);

#if defined(__SSE2__)
    const Int8 * end_pos64 = pos + (end - start) / 64 * 64;

    for (; pos < end_pos64; pos += 64)
        count += std::popcount(toBits64(pos));

    /// TODO Add duff device for tail?
#endif

    for (; pos < end_pos; ++pos)
        count += *pos != 0;

    return count;
}

size_t countBytesInFilterWithNull(const uint8_t * filt, const uint8_t * null_map, size_t start, size_t end)
{
    size_t count = 0;

    /** NOTE: In theory, `filt` should only contain zeros and ones.
      * But, just in case, here the condition > 0 (to signed bytes) is used.
      * It would be better to use != 0, then this does not allow SSE2.
      */

    const Int8 * pos = reinterpret_cast<const Int8 *>(filt) + start;
    const Int8 * pos2 = reinterpret_cast<const Int8 *>(null_map) + start;
    const Int8 * end_pos = pos + (end - start);

#if defined(__SSE2__)
    const Int8 * end_pos64 = pos + (end - start) / 64 * 64;

    for (; pos < end_pos64; pos += 64, pos2 += 64)
        count += std::popcount(toBits64(pos) & ~toBits64(pos2));

        /// TODO Add duff device for tail?
#endif

    for (; pos < end_pos; ++pos, ++pos2)
        count += (*pos & ~*pos2) != 0;

    return count;
}

namespace
{
    /// Implementation details of filterArraysImpl function, used as template parameter.
    /// Allow to build or not to build offsets array.

    struct ResultOffsetsBuilder
    {
        PaddedPODArray<UInt64> & res_offsets;
        XColumn::Offset current_src_offset = 0;

        explicit ResultOffsetsBuilder(PaddedPODArray<UInt64> * res_offsets_) : res_offsets(*res_offsets_) {}

        void reserve(ssize_t result_size_hint, size_t src_size)
        {
            res_offsets.reserve(result_size_hint > 0 ? result_size_hint : src_size);
        }

        void insertOne(size_t array_size)
        {
            current_src_offset += array_size;
            res_offsets.push_back(current_src_offset);
        }

        template <size_t SIMD_BYTES>
        void insertChunk(
            const XColumn::Offset * src_offsets_pos,
            bool first,
            XColumn::Offset chunk_offset,
            size_t chunk_size)
        {
            const auto offsets_size_old = res_offsets.size();
            res_offsets.resize(offsets_size_old + SIMD_BYTES);
            memcpy(&res_offsets[offsets_size_old], src_offsets_pos, SIMD_BYTES * sizeof(XColumn::Offset));

            if (!first)
            {
                /// difference between current and actual offset
                const auto diff_offset = chunk_offset - current_src_offset;

                if (diff_offset > 0)
                {
                    auto * res_offsets_pos = &res_offsets[offsets_size_old];

                    /// adjust offsets
                    for (size_t i = 0; i < SIMD_BYTES; ++i)
                        res_offsets_pos[i] -= diff_offset;
                }
            }
            current_src_offset += chunk_size;
        }
    };

    struct NoResultOffsetsBuilder
    {
        explicit NoResultOffsetsBuilder(PaddedPODArray<UInt64> *) {}
        void reserve(ssize_t, size_t) {}
        void insertOne(size_t) {}

        template <size_t SIMD_BYTES>
        void insertChunk(
            const XColumn::Offset *,
            bool,
            XColumn::Offset,
            size_t)
        {
        }
    };


    template <typename T, typename ResultOffsetsBuilder>
    void filterArraysImplGeneric(
        const PaddedPODArray<T> & src_elems, const PaddedPODArray<UInt64> & src_offsets,
        PaddedPODArray<T> & res_elems, PaddedPODArray<UInt64> * res_offsets,
        const XColumn::Filter & filt, ssize_t result_size_hint)
    {
        const size_t size = src_offsets.size();
        if (size != filt.size())
            throw Exception("Size of filter doesn't match size of column.");

        ResultOffsetsBuilder result_offsets_builder(res_offsets);

        if (result_size_hint)
        {
            result_offsets_builder.reserve(result_size_hint, size);

            if (result_size_hint < 0)
                res_elems.reserve(src_elems.size());
            else if (result_size_hint < 1000000000 && src_elems.size() < 1000000000)    /// Avoid overflow.
                res_elems.reserve((result_size_hint * src_elems.size() + size - 1) / size);
        }

        const UInt8 * filt_pos = filt.data();
        const auto * filt_end = filt_pos + size;

        const auto * offsets_pos = src_offsets.data();
        const auto * offsets_begin = offsets_pos;

        /// copy array ending at *end_offset_ptr
        const auto copy_array = [&] (const XColumn::Offset * offset_ptr)
        {
            const auto arr_offset = offset_ptr == offsets_begin ? 0 : offset_ptr[-1];
            const auto arr_size = *offset_ptr - arr_offset;

            result_offsets_builder.insertOne(arr_size);

            const auto elems_size_old = res_elems.size();
            res_elems.resize(elems_size_old + arr_size);
            memcpy(&res_elems[elems_size_old], &src_elems[arr_offset], arr_size * sizeof(T));
        };

    #ifdef __SSE2__
        const __m128i zero_vec = _mm_setzero_si128();
        static constexpr size_t SIMD_BYTES = 16;
        const auto * filt_end_aligned = filt_pos + size / SIMD_BYTES * SIMD_BYTES;

        while (filt_pos < filt_end_aligned)
        {
            UInt16 mask = _mm_movemask_epi8(_mm_cmpeq_epi8(
                _mm_loadu_si128(reinterpret_cast<const __m128i *>(filt_pos)),
                zero_vec));
            mask = ~mask;

            if (mask == 0)
            {
                /// SIMD_BYTES consecutive rows do not pass the filter
            }
            else if (mask == 0xffff)
            {
                /// SIMD_BYTES consecutive rows pass the filter
                const auto first = offsets_pos == offsets_begin;

                const auto chunk_offset = first ? 0 : offsets_pos[-1];
                const auto chunk_size = offsets_pos[SIMD_BYTES - 1] - chunk_offset;

                result_offsets_builder.template insertChunk<SIMD_BYTES>(offsets_pos, first, chunk_offset, chunk_size);

                /// copy elements for SIMD_BYTES arrays at once
                const auto elems_size_old = res_elems.size();
                res_elems.resize(elems_size_old + chunk_size);
                memcpy(&res_elems[elems_size_old], &src_elems[chunk_offset], chunk_size * sizeof(T));
            }
            else
            {
                for (size_t i = 0; i < SIMD_BYTES; ++i)
                    if (filt_pos[i])
                        copy_array(offsets_pos + i);
            }

            filt_pos += SIMD_BYTES;
            offsets_pos += SIMD_BYTES;
        }
    #endif

        while (filt_pos < filt_end)
        {
            if (*filt_pos)
                copy_array(offsets_pos);

            ++filt_pos;
            ++offsets_pos;
        }
    }
}

bool insertData(MutableColumn & column, const StringRef & value)
{
    const char * function = __FUNCTION__;
    return arrow::dispatchTypeOr(
        column.type()->id(),
        ColumnValueTypeIds{},
        [&]() -> bool { throwUnexpectedType(function, column.type()); },
        [&](auto traits) -> bool {
            constexpr arrow::Type id = decltype(traits)::id;

            if constexpr (id == arrow::Type::FIXED_SIZE_BINARY)
                return insertFixedString(column, value);
            else if constexpr (id == arrow::Type::STRING || id == arrow::Type::BINARY)
                return insertString(column, value);
            else if constexpr (id == arrow::Type::TIMESTAMP)
                return insertTimestamp(column, unalignedLoad<Int64>(value.data));
            else if constexpr (id == arrow::Type::DURATION)
                return insertDuration(column, unalignedLoad<Int64>(value.data));
            else if constexpr (id == arrow::Type::DECIMAL)
                return insertDecimal(column, value);
            else
            {
                using ArrowType = typename decltype(traits)::Type;
                using CType = typename arrow::TypeTraits<ArrowType>::CType;
                return insertNumber(column, unalignedLoad<CType>(value.data));
            }
        });
}

StringRef serializeValueIntoArena(const IColumn& column, size_t row, Arena & pool, char const *& begin)
{
    const char * function = __FUNCTION__;
    return arrow::dispatchTypeOr(
        column.type_id(),
        ColumnValueTypeIds{},
        [&]() -> StringRef { throwUnexpectedType(function, column.type()); },
        [&](auto traits) -> StringRef {
            constexpr arrow::Type id = decltype(traits)::id;

            if constexpr (id == arrow::Type::FIXED_SIZE_BINARY)
            {
                auto str = assert_cast<const ColumnFixedString &>(column).GetView(row);
                return serializeFixedStringIntoArena(StringRef(str.data(), str.size()), pool, begin);
            }
            else if constexpr (id == arrow::Type::STRING || id == arrow::Type::BINARY)
            {
                auto str = assert_cast<const ColumnBinary &>(column).GetView(row);
                return serializeStringIntoArena(StringRef(str.data(), str.size()), pool, begin);
            }
            else if constexpr (id == arrow::Type::DECIMAL)
            {
                auto str = assert_cast<const ColumnDecimal &>(column).GetView(row);
                return serializeDecimalIntoArena(StringRef(str.data(), str.size()), pool, begin);
            }
            else
            {
                using ArrowType = typename decltype(traits)::Type;
                using ColumnType = typename ColumnFor<ArrowType>::Type;
                return serializeNumberIntoArena(assert_cast<const ColumnType &>(column).Value(row), pool, begin);
            }
        });
}

const char * deserializeAndInsertFromArena(MutableColumn& column, const char * pos)
{
    const char * function = __FUNCTION__;
    return arrow::dispatchTypeOr(
        column.type()->id(),
        ColumnValueTypeIds{},
        [&]() -> const char * { throwUnexpectedType(function, column.type()); },
        [&](auto traits) -> const char * {
            constexpr arrow::Type id = decltype(traits)::id;

            if constexpr (id == arrow::Type::FIXED_SIZE_BINARY)
                return deserializeStringFromArena(assert_cast<MutableColumnFixedString &>(column), pos);
            else if constexpr (id == arrow::Type::STRING || id == arrow::Type::BINARY)
                return deserializeStringFromArena(assert_cast<MutableColumnBinary &>(column), pos);
            else if constexpr (id == arrow::Type::DECIMAL)
                return deserializeDecimalFromArena(assert_cast<MutableColumnDecimal &>(column), pos);
            else
            {
                using ArrowType = typename decltype(traits)::Type;
                using ColumnType = typename MutableColumnFor<ArrowType>::Type;
                return deserializeNumberFromArena(assert_cast<ColumnType &>(column), pos);
            }
        });
}

void updateHashWithValue(const IColumn& column, size_t row, SipHash & hash)
{
    const char * function = __FUNCTION__;
    arrow::dispatchTypeOr(
        column.type_id(),
        ColumnValueTypeIds{},
        [&]() { throwUnexpectedType(function, column.type()); },
        [&](auto traits) {
            constexpr arrow::Type id = decltype(traits)::id;

            if constexpr (id == arrow::Type::FIXED_SIZE_BINARY)
            {
                auto str = assert_cast<const ColumnFixedString &>(column).GetView(row);
                hash.update(str.data(), str.size());
            }
            else if constexpr (id == arrow::Type::STRING || id == arrow::Type::BINARY)
            {
                auto str = assert_cast<const ColumnBinary &>(column).GetView(row);
                hash.update(str.data(), str.size());
            }
            else if constexpr (id == arrow::Type::DECIMAL)
            {
                hash.update(assert_cast<const ColumnDecimal &>(column).Value(row));
            }
            else
            {
                using ArrowType = typename decltype(traits)::Type;
                using ColumnType = typename ColumnFor<ArrowType>::Type;
                hash.update(assert_cast<const ColumnType &>(column).Value(row));
            }
        });
}

MutableColumnPtr createMutableColumn(const DataTypePtr & type)
{
    const char * function = __FUNCTION__;
    return arrow::dispatchTypeOr(
        type->id(),
        ColumnValueTypeIds{},
        [&]() -> MutableColumnPtr { throwUnexpectedType(function, type); },
        [&](auto traits) -> MutableColumnPtr {
            constexpr arrow::Type id = decltype(traits)::id;

            if constexpr (id == arrow::Type::FIXED_SIZE_BINARY)
                return std::make_shared<MutableColumnFixedString>(type);
            else if constexpr (id == arrow::Type::STRING)
                return std::make_shared<MutableColumnString>();
            else if constexpr (id == arrow::Type::BINARY)
                return std::make_shared<MutableColumnBinary>();
            else if constexpr (id == arrow::Type::TIMESTAMP)
                return std::make_shared<MutableColumnTimestamp>(type, arrow::default_memory_pool());
            else if constexpr (id == arrow::Type::DURATION)
                return std::make_shared<MutableColumnDuration>(type, arrow::default_memory_pool());
            else if constexpr (id == arrow::Type::DECIMAL)
                return std::make_shared<MutableColumnDecimal>(type, arrow::default_memory_pool());
            else
            {
                using ArrowType = typename decltype(traits)::Type;
                using ColumnType = typename MutableColumnFor<ArrowType>::Type;
                return std::make_shared<ColumnType>();
            }
        });
}

uint32_t fixedContiguousSize(const DataTypePtr & type)
{
    return arrow::dispatchTypeOr(
        type->id(),
        ColumnValueTypeIds{},
        []() -> uint32_t { return 0; },
        [&](auto traits) -> uint32_t {
            constexpr arrow::Type id = decltype(traits)::id;

            if constexpr (id == arrow::Type::FIXED_SIZE_BINARY)
                return static_cast<uint32_t>(std::static_pointer_cast<DataTypeFixedString>(type)->byte_width());
            else if constexpr (id == arrow::Type::DECIMAL)
                return static_cast<uint32_t>(std::static_pointer_cast<DataTypeDecimal>(type)->byte_width());
            else if constexpr (id == arrow::Type::STRING || id == arrow::Type::BINARY)
                return 0;
            else
                return static_cast<uint32_t>(sizeof(typename arrow::TypeTraits<typename decltype(traits)::Type>::CType));
        });
}

}
