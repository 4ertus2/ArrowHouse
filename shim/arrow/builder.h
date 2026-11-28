/// Shim for <arrow/builder.h>: nanoarrow-backed ArrayBuilder subclasses.
#pragma once

#include <arrow/array.h>
#include <arrow/type_dispatch.h>

#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace arrow
{

////////////////////////////////////////////////////////////////////////////////////
/// Builders
////////////////////////////////////////////////////////////////////////////////////

/// Common builder base over the nanoarrow appender.
class ArrayBuilder
{
public:
    ArrayBuilder() { memset(&array_, 0, sizeof(array_)); }
    explicit ArrayBuilder(DataTypePtr type) : type_(std::move(type)) { memset(&array_, 0, sizeof(array_)); }
    /// Memory pool ctor: nanoarrow owns its allocations, pool parameter is accepted and ignored.
    explicit ArrayBuilder(MemoryPool * /*pool*/) { memset(&array_, 0, sizeof(array_)); }
    virtual ~ArrayBuilder()
    {
        if (array_.release)
            array_.release(&array_);
    }

    ArrayBuilder(const ArrayBuilder &) = delete;
    ArrayBuilder & operator=(const ArrayBuilder &) = delete;

    virtual DataTypePtr type() const { return type_; }
    Type type_id() const { return type_ ? type_->id() : Type(UINT8); }

    int64_t length() const { return array_.length; }

    virtual Status AppendNull() { return propagate(ArrowArrayAppendNull(&array_, 1), "AppendNull"); }
    virtual Status AppendNulls(int64_t n) { return propagate(ArrowArrayAppendNull(&array_, n), "AppendNulls"); }

    /// AppendEmpty in nanoarrow appends "valid but unspecified" values; for
    /// deterministic defaults derived builders override this.
    virtual Status AppendEmptyValue() { return propagate(ArrowArrayAppendEmpty(&array_, 1), "AppendEmptyValue"); }
    virtual Status AppendEmptyValues(int64_t n)
    {
        return propagate(ArrowArrayAppendEmpty(&array_, n), "AppendEmptyValues");
    }

    /// Finish into the raw ArrayData (default implementation uses Result Finish()).
    virtual Status FinishInternal(std::shared_ptr<arrow::ArrayData> * out)
    {
        auto array_res = Finish();
        if (!array_res.ok())
            return array_res.status();
        *out = (*array_res)->data();
        return Status::OK();
    }

    Status Reserve(int64_t size)
    {
        /// Space is grown by the nanoarrow appender on demand; this is a hint only.
        return statusFromNanarrowCode(ArrowArrayReserve(&array_, size), "Reserve");
    }

    /// Finish building and wrap the storage into a typed Array instance.
    Result<std::shared_ptr<Array>> Finish()
    {
        auto st = statusFromNanarrowCode(ArrowArrayFinishBuildingDefault(&array_, nullptr), "FinishBuilding");
        if (!st.ok())
            return Result<std::shared_ptr<Array>>(st);
        auto owner = takeArray(array_);
        return Result<std::shared_ptr<Array>>(makeArray(std::move(owner)));
    }

protected:
    /// Initialize the underlying nanoarrow appender; call from derived constructors.
    Status initAppender(enum ArrowType storage_type)
    {
        auto code = ArrowArrayInitFromType(&array_, storage_type);
        if (code != NANOARROW_OK)
            return statusFromNanarrowCode(code, "ArrowArrayInitFromType");
        code = ArrowArrayStartAppending(&array_);
        return statusFromNanarrowCode(code, "ArrowArrayStartAppending");
    }

    /// Initialize from a nanoarrow schema (needed for parameterized fixed/decimal layouts).
    Status initAppenderFromSchema(ArrowSchema * schema)
    {
        auto code = ArrowArrayInitFromSchema(&array_, schema, nullptr);
        if (code != NANOARROW_OK)
            return statusFromNanarrowCode(code, "ArrowArrayInitFromSchema");
        code = ArrowArrayStartAppending(&array_);
        return statusFromNanarrowCode(code, "ArrowArrayStartAppending");
    }

    virtual std::shared_ptr<Array> makeArray(OwnedArrayPtr owner) = 0;

    Status propagate(int code, const char * context)
    {
        auto st = statusFromNanarrowCode(code, context);
        if (!st.ok() && !error_.ok())
            error_ = st;
        return st;
    }

    Status error_;       /// first error observed
    ArrowArray array_{};
    DataTypePtr type_;
};

namespace detail
{
    /// RAII helper for initialized nanoarrow schemas used in builder setup.
    struct SchemaHolder
    {
        ArrowSchema schema{};

        SchemaHolder() { ArrowSchemaInit(&schema); }
        SchemaHolder(const SchemaHolder &) = delete;
        ~SchemaHolder()
        {
            if (schema.release)
                schema.release(&schema);
        }
    };
}

/// Fixed-width numeric builders -------------------------------------------------

template <typename TypeClass>
class TypedNumericBuilder : public ArrayBuilder
{
public:
    using value_type = typename TypeClass::CType;

    TypedNumericBuilder() : ArrayBuilder(std::make_shared<TypeClass>()) { initAppender(narrowStorageType(TypeClass::type_enum)); }
    /// Pool-only ctor (nanoarrow owns allocations; mirror of arrow's (type, pool) ctors).
    explicit TypedNumericBuilder(MemoryPool * /*pool*/) : TypedNumericBuilder() {}

    Status Append(value_type value)
    {
        int code;
        if constexpr (std::is_floating_point_v<value_type>)
            code = ArrowArrayAppendDouble(&array_, static_cast<double>(value));
        else if constexpr (std::is_signed_v<value_type>)
            code = ArrowArrayAppendInt(&array_, static_cast<int64_t>(value));
        else
            code = ArrowArrayAppendUInt(&array_, static_cast<uint64_t>(value));
        return propagate(code, "Append");
    }

    Status AppendEmptyValue() override { return Append(value_type{}); }

    std::shared_ptr<Array> makeArray(OwnedArrayPtr owner) override
    {
        return std::make_shared<NumericArray<TypeClass>>(type_, std::move(owner));
    }
};

/// ArrowHouse spells concrete builder names in many places.
using Int8Builder = TypedNumericBuilder<Int8Type>;
using Int16Builder = TypedNumericBuilder<Int16Type>;
using Int32Builder = TypedNumericBuilder<Int32Type>;
using Int64Builder = TypedNumericBuilder<Int64Type>;
using UInt8Builder = TypedNumericBuilder<UInt8Type>;
using UInt16Builder = TypedNumericBuilder<UInt16Type>;
using UInt32Builder = TypedNumericBuilder<UInt32Type>;
using UInt64Builder = TypedNumericBuilder<UInt64Type>;
using BooleanBuilder = TypedNumericBuilder<BooleanType>;
using FloatBuilder = TypedNumericBuilder<FloatType>;
using DoubleBuilder = TypedNumericBuilder<DoubleType>;

/// Temporal builders (timestamp, duration) --------------------------------------

template <typename TypeClass>
class TypedTemporalBuilder : public TypedNumericBuilder<TypeClass>
{
public:
    TypedTemporalBuilder() : TypedNumericBuilder<TypeClass>() {}
    explicit TypedTemporalBuilder(const DataTypePtr & type, MemoryPool * = nullptr)
        : TypedNumericBuilder<TypeClass>()
    {
        this->type_ = type;
    }
};

using TimestampBuilder = TypedTemporalBuilder<TimestampType>;
using DurationBuilder = TypedTemporalBuilder<DurationType>;

/// String-like builders -----------------------------------------------------------

template <typename ArrayClass, typename TypeClass>
class TypedStringLikeBuilder : public ArrayBuilder
{
public:
    using value_type = std::string;

    TypedStringLikeBuilder() : ArrayBuilder(TypeClass::defaultType()) { initAppender(narrowStorageType(TypeClass::id)); }
    explicit TypedStringLikeBuilder(const DataTypePtr & type)
        : ArrayBuilder(type ? type : TypeClass::defaultType())
    {
        initAppender(narrowStorageType(TypeClass::id));
    }

    Status Append(std::string_view value)
    {
        ArrowBufferView view;
        view.data.data = value.data();
        view.size_bytes = static_cast<int64_t>(value.size());
        return propagate(ArrowArrayAppendBytes(&array_, view), "Append");
    }

    Status Append(const char * data, int64_t size) { return Append(std::string_view(data, size)); }

    Status AppendEmptyValue() override { return Append(std::string_view()); }

    std::shared_ptr<Array> makeArray(OwnedArrayPtr owner) override
    {
        return std::make_shared<ArrayClass>(type_, std::move(owner));
    }
};

/// The storage type used by the string-like appender is reachable through the
/// type classes below (TypeClass::defaultType() for the shim DataType).
struct StringTypeInfo
{
    static constexpr Type id = Type::STRING;
    static DataTypePtr defaultType() { return std::make_shared<StringType>(); }
};
struct BinaryTypeInfo
{
    static constexpr Type id = Type::BINARY;
    static DataTypePtr defaultType() { return std::make_shared<BinaryType>(); }
};

using StringBuilder = TypedStringLikeBuilder<StringArray, StringTypeInfo>;
using LargeStringBuilder = TypedStringLikeBuilder<LargeStringArray, StringTypeInfo>;
using BinaryBuilder = TypedStringLikeBuilder<BinaryArray, BinaryTypeInfo>;
using LargeBinaryBuilder = TypedStringLikeBuilder<LargeBinaryArray, BinaryTypeInfo>;

/// Fixed-size binary builder ------------------------------------------------------

class FixedSizeBinaryTypedBuilder : public ArrayBuilder
{
public:
    explicit FixedSizeBinaryTypedBuilder(const DataTypePtr & type)
        : ArrayBuilder(type ? type : std::make_shared<FixedSizeBinaryType>(1))
    {
        detail::SchemaHolder holder;
        auto st = statusFromNanarrowCode(
            ArrowSchemaSetTypeFixedSize(&holder.schema, NANOARROW_TYPE_FIXED_SIZE_BINARY, byteWidthOf(type_)),
            "ArrowSchemaSetTypeFixedSize");
        if (!st.ok())
        {
            error_ = st;
            return;
        }
        st = initAppenderFromSchema(&holder.schema);
        if (!st.ok())
            error_ = st;
    }

    int32_t byte_width() const
    {
        auto * t = dynamic_cast<FixedSizeBinaryType *>(type_.get());
        return t ? t->byte_width() : 0;
    }

    Status Append(const char * data)
    {
        ArrowBufferView view;
        view.data.data = data;
        view.size_bytes = byte_width();
        return propagate(ArrowArrayAppendBytes(&array_, view), "Append");
    }

    Status Append(std::string_view value)
    {
        if (static_cast<int32_t>(value.size()) != byte_width())
            return Status::Invalid("FixedSizeBinary append of size " + std::to_string(value.size())
                + " but byte_width is " + std::to_string(byte_width()));
        return Append(value.data());
    }

    Status AppendEmptyValue() override
    {
        static const char zeros[64] = {0};
        if (byte_width() > static_cast<int32_t>(sizeof(zeros)))
            return Status::Invalid("FixedSizeBinary byte_width is too large for AppendEmptyValue");
        ArrowBufferView view;
        view.data.data = zeros;
        view.size_bytes = byte_width();
        return propagate(ArrowArrayAppendBytes(&array_, view), "AppendEmptyValue");
    }

private:
    static int32_t byteWidthOf(const DataTypePtr & type)
    {
        auto * t = dynamic_cast<FixedSizeBinaryType *>(type.get());
        return t ? t->byte_width() : 1;
    }

    std::shared_ptr<Array> makeArray(OwnedArrayPtr owner) override
    {
        return std::make_shared<FixedSizeBinaryArray>(type_, std::move(owner));
    }
};

/// Decimal builder ----------------------------------------------------------------

class DecimalTypedBuilder : public ArrayBuilder
{
public:
    explicit DecimalTypedBuilder(const DataTypePtr & type, MemoryPool * /*pool*/ = nullptr) { this->type_ = type; setup(); }

    int32_t decimal_byte_width() const
    {
        auto * t = dynamic_cast<DecimalType *>(type_.get());
        return t ? t->byte_width() : 16;
    }
    int32_t byte_width() const { return decimal_byte_width(); }

    Status Append(const char * data)
    {
        detail::SchemaHolder holder;
        int32_t width = decimal_byte_width();
        auto st = statusFromNanarrowCode(
            ArrowSchemaSetTypeDecimal(
                &holder.schema, width == 32 ? NANOARROW_TYPE_DECIMAL256 : NANOARROW_TYPE_DECIMAL128,
                decimalPrecision(), decimalScale()),
            "ArrowSchemaSetTypeDecimal");
        if (!st.ok())
            return st;

        struct ArrowDecimal decimal;
        int bits = width == 32 ? 256 : 128;
        ArrowDecimalInit(&decimal, bits, decimalPrecision(), decimalScale());
        memcpy(decimal.words, data, width);
        return propagate(ArrowArrayAppendDecimal(&array_, &decimal), "Append");
    }

    Status Append(std::string_view value)
    {
        if (static_cast<int32_t>(value.size()) != decimal_byte_width())
            return Status::Invalid("Decimal append of size " + std::to_string(value.size())
                + " but byte_width is " + std::to_string(decimal_byte_width()));
        return Append(value.data());
    }

    Status AppendEmptyValue() override
    {
        static const char zeros[64] = {0};
        int32_t width = decimal_byte_width();
        struct ArrowDecimal decimal;
        int bits = width == 32 ? 256 : 128;
        ArrowDecimalInit(&decimal, bits, decimalPrecision(), decimalScale());
        memcpy(decimal.words, zeros, width);
        return propagate(ArrowArrayAppendDecimal(&array_, &decimal), "AppendEmptyValue");
    }

protected:
    std::shared_ptr<Array> makeArray(OwnedArrayPtr owner) override
    {
        return std::make_shared<DecimalArray>(type_, std::move(owner));
    }

private:
    int32_t decimalPrecision() const
    {
        auto * t = dynamic_cast<DecimalType *>(type_.get());
        return t ? t->precision() : 38;
    }
    int32_t decimalScale() const
    {
        auto * t = dynamic_cast<DecimalType *>(type_.get());
        return t ? t->scale() : 6;
    }

    void setup()
    {
        detail::SchemaHolder holder;
        auto st = statusFromNanarrowCode(
            ArrowSchemaSetTypeDecimal(
                &holder.schema, decimal_byte_width() == 32 ? NANOARROW_TYPE_DECIMAL256 : NANOARROW_TYPE_DECIMAL128,
                decimalPrecision(), decimalScale()),
            "ArrowSchemaSetTypeDecimal");
        if (!st.ok())
        {
            error_ = st;
            return;
        }
        st = initAppenderFromSchema(&holder.schema);
        if (!st.ok())
            error_ = st;
    }
};

////////////////////////////////////////////////////////////////////////////////////
/// TypeTraits: DataType class -> CType / ArrayType / BuilderType
////////////////////////////////////////////////////////////////////////////////////

template <typename TypeClass>
struct TypeTraits
{
    using CType = typename TypeClass::CType;
    using ArrayType = NumericArray<TypeClass>;
    using BuilderType = TypedNumericBuilder<TypeClass>;
};

/// CTypeTraits: CType -> DataType class (reverse of TypeTraits).
template <typename CType>
struct CTypeTraits;

template <> struct CTypeTraits<uint8_t> { using ArrowType = class UInt8Type; };
template <> struct CTypeTraits<uint16_t> { using ArrowType = class UInt16Type; };
template <> struct CTypeTraits<uint32_t> { using ArrowType = class UInt32Type; };
template <> struct CTypeTraits<uint64_t> { using ArrowType = class UInt64Type; };
template <> struct CTypeTraits<int8_t> { using ArrowType = class Int8Type; };
template <> struct CTypeTraits<int16_t> { using ArrowType = class Int16Type; };
template <> struct CTypeTraits<int32_t> { using ArrowType = class Int32Type; };
template <> struct CTypeTraits<int64_t> { using ArrowType = class Int64Type; };
template <> struct CTypeTraits<float> { using ArrowType = class FloatType; };
template <> struct CTypeTraits<double> { using ArrowType = class DoubleType; };

/// arrow::NumericBuilder<T> alias used by ArrowHouse in loose-typed contexts.
template <typename TypeClass>
using NumericBuilder = TypedNumericBuilder<TypeClass>;

using FixedSizeBinaryBuilder = FixedSizeBinaryTypedBuilder;
using DecimalBuilder = DecimalTypedBuilder;

//////////////////////////////////////////////////////////////////////////////////
/// MakeArrayOfNull: an all-null array of the requested type and length
////////////////////////////////////////////////////////////////////////////////////

inline Result<ArrayPtr> MakeArrayOfNull(const DataTypePtr & type, int64_t num_rows)
{
    if (!type)
        return Result<ArrayPtr>();

    using NullArrayTypeIds = TypeIdList<
        Type::BOOL,
        Type::UINT8,
        Type::INT8,
        Type::UINT16,
        Type::INT16,
        Type::UINT32,
        Type::INT32,
        Type::UINT64,
        Type::INT64,
        Type::FLOAT,
        Type::DOUBLE,
        Type::STRING,
        Type::BINARY,
        Type::FIXED_SIZE_BINARY,
        Type::DECIMAL,
        Type::TIMESTAMP,
        Type::DURATION,
        Type::EXTENSION>;

    ArrayPtr res = dispatchTypeOr(
        type->id(),
        NullArrayTypeIds{},
        []() -> ArrayPtr { return nullptr; },
        [&](auto traits) -> ArrayPtr {
            constexpr Type id = decltype(traits)::id;

            if constexpr (id == Type::STRING || id == Type::BINARY)
            {
                if constexpr (id == Type::STRING)
                {
                    StringBuilder builder;
                    builder.AppendNulls(num_rows);
                    return *builder.Finish();
                }
                else
                {
                    BinaryBuilder builder;
                    builder.AppendNulls(num_rows);
                    return *builder.Finish();
                }
            }
            else if constexpr (id == Type::FIXED_SIZE_BINARY)
            {
                FixedSizeBinaryTypedBuilder builder(type);
                builder.AppendNulls(num_rows);
                return *builder.Finish();
            }
            else if constexpr (id == Type::DECIMAL)
            {
                DecimalTypedBuilder builder(type);
                builder.AppendNulls(num_rows);
                return *builder.Finish();
            }
            else if constexpr (id == Type::TIMESTAMP || id == Type::DURATION)
            {
                if constexpr (id == Type::TIMESTAMP)
                {
                    TimestampBuilder builder(type, arrow::default_memory_pool());
                    builder.AppendNulls(num_rows);
                    return *builder.Finish();
                }
                else
                {
                    DurationBuilder builder(type, arrow::default_memory_pool());
                    builder.AppendNulls(num_rows);
                    return *builder.Finish();
                }
            }
            else if constexpr (id == Type::EXTENSION)
            {
                /// Extension arrays store uint64 aggregate states as storage; an
                /// all-null/not-initialized storage is a valid empty representation.
                UInt64Builder storage_builder;
                storage_builder.AppendNulls(num_rows);
                auto storage = *storage_builder.Finish();
                return storage ? std::make_shared<ExtensionArray>(type, storage) : nullptr;
            }
            else
            {
                /// All fixed-width numeric types.
                class GenericNumericNullBuilder : public ArrayBuilder
                {
                public:
                    GenericNumericNullBuilder(enum ArrowType storage, const DataTypePtr & type)
                        : ArrayBuilder(type)
                    {
                        initAppender(storage);
                    }
                    Status AppendEmptyValue() override
                    {
                        return propagate(ArrowArrayAppendNull(&array_, 1), "AppendEmptyValue");
                    }

                    std::shared_ptr<Array> makeArray(OwnedArrayPtr owner) override
                    {
                        using NumericArrayTypeIds = TypeIdList<
                            Type::BOOL,
                            Type::UINT8,
                            Type::INT8,
                            Type::UINT16,
                            Type::INT16,
                            Type::UINT32,
                            Type::INT32,
                            Type::UINT64,
                            Type::INT64,
                            Type::FLOAT,
                            Type::DOUBLE>;

                        return dispatchTypeOr(
                            type_->id(),
                            NumericArrayTypeIds{},
                            []() -> ArrayPtr { return nullptr; },
                            [&](auto traits) -> ArrayPtr {
                                using ArrowType = typename decltype(traits)::Type;
                                return std::make_shared<NumericArray<ArrowType>>(type_, std::move(owner));
                            });
                    }
                };

                GenericNumericNullBuilder builder(narrowStorageType(id), type);
                builder.AppendNulls(num_rows);
                return *builder.Finish();
            }
        });

    return res;
}

} // namespace arrow
