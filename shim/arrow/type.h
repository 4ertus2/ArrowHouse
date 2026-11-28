/// Shim for <arrow/type.h>: type ids, DataType subclasses, Field and Schema.
#pragma once

#include <arrow/status.h>

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <nanoarrow/nanoarrow.h>

namespace arrow
{

////////////////////////////////////////////////////////////////////////////////////
/// Type enumeration and type objects
////////////////////////////////////////////////////////////////////////////////////

/// Arrow type ids.
///
/// The numeric values intentionally match arrow::Type::type from Arrow 23.0.1.
/// Types that the shim does not implement yet are still listed so that ids can
/// cross the shim/runtime boundary without a translation table.
enum Type
{
    NA = 0,
    BOOL = 1,
    UINT8 = 2,
    INT8 = 3,
    UINT16 = 4,
    INT16 = 5,
    UINT32 = 6,
    INT32 = 7,
    UINT64 = 8,
    INT64 = 9,
    HALF_FLOAT = 10,
    FLOAT = 11,
    DOUBLE = 12,
    STRING = 13,
    BINARY = 14,
    FIXED_SIZE_BINARY = 15,
    DATE32 = 16,
    DATE64 = 17,
    TIMESTAMP = 18,
    TIME32 = 19,
    TIME64 = 20,
    INTERVAL_MONTHS = 21,
    INTERVAL_DAY_TIME = 22,
    DECIMAL128 = 23,
    DECIMAL = DECIMAL128, // Backward-compatible alias, as in real Arrow.
    DECIMAL256 = 24,
    LIST = 25,
    STRUCT = 26,
    SPARSE_UNION = 27,
    DENSE_UNION = 28,
    DICTIONARY = 29,
    MAP = 30,
    EXTENSION = 31,
    FIXED_SIZE_LIST = 32,
    DURATION = 33,
    LARGE_STRING = 34,
    LARGE_BINARY = 35,
    LARGE_LIST = 36,
    INTERVAL_MONTH_DAY_NANO = 37,
    RUN_END_ENCODED = 38,
    STRING_VIEW = 39,
    BINARY_VIEW = 40,
    LIST_VIEW = 41,
    LARGE_LIST_VIEW = 42,
    DECIMAL32 = 43,
    DECIMAL64 = 44,
    MAX_ID = 45,
};

/// Map a shim type id to the nanoarrow storage type used for appending.
inline enum ArrowType narrowStorageType(Type id)
{
    switch (id)
    {
        case UINT8: return NANOARROW_TYPE_UINT8;
        case INT8: return NANOARROW_TYPE_INT8;
        case UINT16: return NANOARROW_TYPE_UINT16;
        case INT16: return NANOARROW_TYPE_INT16;
        case UINT32: return NANOARROW_TYPE_UINT32;
        case INT32: return NANOARROW_TYPE_INT32;
        case UINT64: return NANOARROW_TYPE_UINT64;
        case INT64: return NANOARROW_TYPE_INT64;
        case FLOAT: return NANOARROW_TYPE_FLOAT;
        case DOUBLE: return NANOARROW_TYPE_DOUBLE;
        case STRING: return NANOARROW_TYPE_STRING;
        case BINARY: return NANOARROW_TYPE_BINARY;
        case FIXED_SIZE_BINARY: return NANOARROW_TYPE_FIXED_SIZE_BINARY;
        case TIMESTAMP: return NANOARROW_TYPE_TIMESTAMP;
        case DURATION: return NANOARROW_TYPE_DURATION;
        case DECIMAL: return NANOARROW_TYPE_DECIMAL128;
        // ArrowHouse's shim stores booleans as bytes so the generic numeric
        // builders/appenders can be reused; this is enough for filters.
        case BOOL: return NANOARROW_TYPE_UINT8;
        default: return NANOARROW_TYPE_UNINITIALIZED;
    }
}

/// bit_width for fixed-width types; 0 for others.
inline int bit_width(Type id)
{
    switch (id)
    {
        case UINT8:
        case INT8:
            return 8;
        case UINT16:
        case INT16:
            return 16;
        case UINT32:
        case INT32:
        case FLOAT:
            return 32;
        case UINT64:
        case INT64:
        case DOUBLE:
        case TIMESTAMP:
        case DURATION:
            return 64;
        case BOOL:
            return 8;
        case DECIMAL:
            return 128;
        default:
            return 0;
    }
}

inline bool is_primitive(Type id)
{
    switch (id)
    {
        case UINT8:
        case INT8:
        case UINT16:
        case INT16:
        case UINT32:
        case INT32:
        case UINT64:
        case INT64:
        case FLOAT:
        case DOUBLE:
        case TIMESTAMP:
        case DURATION:
        case BOOL:
            return true;
        default:
            return false;
    }
}

/// 128/256-bit little-endian integer (as stored by decimal128/256).
struct DecimalValue
{
    uint64_t low = 0;
    uint64_t high = 0;

    friend inline bool operator<(const DecimalValue & lhs, const DecimalValue & rhs)
    {
        return lhs.high != rhs.high ? lhs.high < rhs.high : lhs.low < rhs.low;
    }
};

class DataType
{
public:
    virtual ~DataType() = default;

    virtual Type id() const = 0;
    virtual std::string ToString() const { return ArrowTypeString(narrowStorageType(id())); }
};

using DataTypePtr = std::shared_ptr<DataType>;
using DataTypes = std::vector<DataTypePtr>;
using DataTypeVector = std::vector<DataTypePtr>;

/// Base for all fixed-width value types (numeric and temporal).
template <Type TypeID, typename CType_>
class FixedWidthType : public DataType
{
public:
    static constexpr Type type_enum = TypeID;
    using CType = CType_;

    Type id() const override { return TypeID; }
    std::string ToString() const override { return ArrowTypeString(narrowStorageType(TypeID)); }
};

class Int8Type final : public FixedWidthType<Type::INT8, int8_t>
{
};
class Int16Type final : public FixedWidthType<Type::INT16, int16_t>
{
};
class Int32Type final : public FixedWidthType<Type::INT32, int32_t>
{
};
class Int64Type final : public FixedWidthType<Type::INT64, int64_t>
{
};
class UInt8Type final : public FixedWidthType<Type::UINT8, uint8_t>
{
};
class UInt16Type final : public FixedWidthType<Type::UINT16, uint16_t>
{
};
class UInt32Type final : public FixedWidthType<Type::UINT32, uint32_t>
{
};
class UInt64Type final : public FixedWidthType<Type::UINT64, uint64_t>
{
};
class FloatType final : public FixedWidthType<Type::FLOAT, float>
{
};
class DoubleType final : public FixedWidthType<Type::DOUBLE, double>
{
};
class TimestampType final : public FixedWidthType<Type::TIMESTAMP, int64_t>
{
public:
    explicit TimestampType(std::string timezone_ = "") : timezone_(std::move(timezone_)) {}
    const std::string & timezone() const { return timezone_; }

private:
    std::string timezone_;
};
class DurationType final : public FixedWidthType<Type::DURATION, int64_t>
{
};

/// Boolean values are stored as bytes by the nanoarrow shim (see
/// narrowStorageType). This keeps BooleanBuilder/BooleanArray compatible with
/// the numeric appender while matching the Arrow API names used by ArrowHouse.
class BooleanType final : public FixedWidthType<Type::BOOL, uint8_t>
{
public:
    std::string ToString() const override { return "bool"; }
};

class StringType final : public DataType
{
public:
    using CType = char;
    Type id() const override { return Type::STRING; }
    std::string ToString() const override { return "string"; }
};

class BinaryType final : public DataType
{
public:
    using CType = char;
    Type id() const override { return Type::BINARY; }
    std::string ToString() const override { return "binary"; }
};

class FixedSizeBinaryType final : public DataType
{
public:
    explicit FixedSizeBinaryType(int32_t byte_width) : byte_width_(byte_width) {}
    using CType = char;
    Type id() const override { return Type::FIXED_SIZE_BINARY; }
    int32_t byte_width() const { return byte_width_; }
    std::string ToString() const override { return "fixed_size_binary[" + std::to_string(byte_width_) + "]"; }

private:
    int32_t byte_width_;
};

class DecimalType final : public DataType
{
public:
    explicit DecimalType(int32_t precision, int32_t scale) : precision_(precision), scale_(scale) {}
    using CType = DecimalValue;
    Type id() const override { return Type::DECIMAL; }
    int32_t precision() const { return precision_; }
    int32_t scale() const { return scale_; }
    int32_t byte_width() const { return precision_ > 38 ? 32 : 16; }
    std::string ToString() const override
    {
        return "decimal128(" + std::to_string(precision_) + ", " + std::to_string(scale_) + ")";
    }

private:
    int32_t precision_;
    int32_t scale_;
};

/// Extension type base. Storage type is uint64 by default (used by ColumnAggregateFunction).
class ExtensionType : public DataType
{
public:
    explicit ExtensionType(DataTypePtr storage_type_) : storage_type_(std::move(storage_type_)) {}
    ~ExtensionType() override = default;

    Type id() const override { return Type::EXTENSION; }
    virtual std::string extension_name() const = 0;

    const DataTypePtr & storage_type() const { return storage_type_; }

    // Minimal versions of the extension type API used by ArrowHouse.
    virtual bool ExtensionEquals(const ExtensionType & other) const { return extension_name() == other.extension_name(); }
    virtual std::shared_ptr<arrow::Array> MakeArray(std::shared_ptr<arrow::ArrayData> data) const; // defined near ExtensionArray
    virtual Result<std::shared_ptr<DataType>> Deserialize(
        std::shared_ptr<DataType> /*storage_type*/, const std::string & /*serialized*/) const
    {
        return Status::NotImplemented("extension type deserialization"); // TODO
    }
    virtual std::string Serialize() const { return {}; } // TODO

private:
    DataTypePtr storage_type_;
};

inline std::shared_ptr<DataType> int8() { return std::make_shared<Int8Type>(); }
inline std::shared_ptr<DataType> int16() { return std::make_shared<Int16Type>(); }
inline std::shared_ptr<DataType> int32() { return std::make_shared<Int32Type>(); }
inline std::shared_ptr<DataType> int64() { return std::make_shared<Int64Type>(); }
inline std::shared_ptr<DataType> uint8() { return std::make_shared<UInt8Type>(); }
inline std::shared_ptr<DataType> uint16() { return std::make_shared<UInt16Type>(); }
inline std::shared_ptr<DataType> uint32() { return std::make_shared<UInt32Type>(); }
inline std::shared_ptr<DataType> uint64() { return std::make_shared<UInt64Type>(); }
inline std::shared_ptr<DataType> boolean() { return std::make_shared<BooleanType>(); }
inline std::shared_ptr<DataType> float32() { return std::make_shared<FloatType>(); }
inline std::shared_ptr<DataType> float64() { return std::make_shared<DoubleType>(); }
inline std::shared_ptr<DataType> binary() { return std::make_shared<BinaryType>(); }
inline std::shared_ptr<DataType> fixed_size_binary(int32_t byte_width)
{
    return std::make_shared<FixedSizeBinaryType>(byte_width);
}
inline std::shared_ptr<DataType> string() { return std::make_shared<StringType>(); }
inline std::shared_ptr<DataType> utf8() { return std::make_shared<StringType>(); }
inline std::shared_ptr<DataType> decimal(int32_t precision, int32_t scale)
{
    return std::make_shared<DecimalType>(precision, scale);
}
inline std::shared_ptr<DataType> decimal128(int32_t precision, int32_t scale) { return decimal(precision, scale); }
inline std::shared_ptr<DataType> timestamp(std::string timezone = "")
{
    return std::make_shared<TimestampType>(std::move(timezone));
}
inline std::shared_ptr<DataType> duration() { return std::make_shared<DurationType>(); }

////////////////////////////////////////////////////////////////////////////////////
/// Field / Schema
////////////////////////////////////////////////////////////////////////////////////

class Schema;
using SchemaPtr = std::shared_ptr<Schema>;
using FieldVector = std::vector<std::shared_ptr<Field>>;

class Field
{
public:
    Field() = default;
    Field(std::string name, DataTypePtr type) : name_(std::move(name)), type_(std::move(type)) {}

    const std::string & name() const { return name_; }
    const DataTypePtr & type() const { return type_; }
    std::string ToString() const { return name_ + ": " + (type_ ? type_->ToString() : "<no type>"); }

private:
    std::string name_;
    DataTypePtr type_;
};

class Schema
{
public:
    Schema() = default;
    explicit Schema(FieldVector fields) : fields_(std::move(fields)) {}
    explicit Schema(std::shared_ptr<Field> single_field) : fields_{std::move(single_field)} {}

    const FieldVector & fields() const { return fields_; }
    const std::shared_ptr<Field> & field(int i) const { return fields_.at(i); }
    int num_fields() const { return static_cast<int>(fields_.size()); }

    int GetFieldIndex(const std::string & name) const
    {
        for (size_t i = 0; i < fields_.size(); ++i)
            if (fields_[i]->name() == name)
                return static_cast<int>(i);
        return -1;
    }

    std::shared_ptr<Field> GetFieldByName(const std::string & name) const
    {
        int pos = GetFieldIndex(name);
        return pos >= 0 ? fields_[pos] : nullptr;
    }

    std::string ToString() const
    {
        std::string res;
        bool first = true;
        for (const auto & field : fields_)
        {
            if (!first)
                res += ", ";
            res += field->ToString();
            first = false;
        }
        return res;
    }

private:
    FieldVector fields_;
};

} // namespace arrow
