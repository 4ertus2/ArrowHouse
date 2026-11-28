/// Shim for <arrow/type_traits.h>: compile-time type-id lookup.
#pragma once

#include <arrow/type.h>

namespace arrow
{
/// Map an Arrow type id to its concrete type class.
///
/// Real Arrow exposes the same TypeIdTraits template in <arrow/type_traits.h>.
/// The shim only specializes the types it implements; other type ids keep the
/// enum value but intentionally have no concrete class.
template <::arrow::Type Id>
struct TypeIdTraits
{
    static constexpr ::arrow::Type id = Id;
};

#define AH_TYPE_ID_TRAIT(NAME, TYPE_CLASS)                                                     \
    template <>                                                                                \
    struct TypeIdTraits<::arrow::Type::NAME>                                                   \
    {                                                                                          \
        static constexpr ::arrow::Type id = ::arrow::Type::NAME;                              \
        using Type = TYPE_CLASS;                                                               \
    };

AH_TYPE_ID_TRAIT(BOOL, BooleanType)
AH_TYPE_ID_TRAIT(UINT8, UInt8Type)
AH_TYPE_ID_TRAIT(INT8, Int8Type)
AH_TYPE_ID_TRAIT(UINT16, UInt16Type)
AH_TYPE_ID_TRAIT(INT16, Int16Type)
AH_TYPE_ID_TRAIT(UINT32, UInt32Type)
AH_TYPE_ID_TRAIT(INT32, Int32Type)
AH_TYPE_ID_TRAIT(UINT64, UInt64Type)
AH_TYPE_ID_TRAIT(INT64, Int64Type)
AH_TYPE_ID_TRAIT(FLOAT, FloatType)
AH_TYPE_ID_TRAIT(DOUBLE, DoubleType)
AH_TYPE_ID_TRAIT(STRING, StringType)
AH_TYPE_ID_TRAIT(BINARY, BinaryType)
AH_TYPE_ID_TRAIT(FIXED_SIZE_BINARY, FixedSizeBinaryType)
AH_TYPE_ID_TRAIT(TIMESTAMP, TimestampType)
AH_TYPE_ID_TRAIT(DURATION, DurationType)
AH_TYPE_ID_TRAIT(DECIMAL, DecimalType)
AH_TYPE_ID_TRAIT(EXTENSION, ExtensionType)

#undef AH_TYPE_ID_TRAIT

} // namespace arrow
