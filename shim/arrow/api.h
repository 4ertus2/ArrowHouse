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

#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <nanoarrow/nanoarrow.h>

namespace arrow
{

// Forward declarations used before full definitions appear.
class Array;
class ArrayBuilder;
class Field;
class RecordBatch;
class Scalar;
struct ArrayData;

////////////////////////////////////////////////////////////////////////////////////
/// Status / Result
////////////////////////////////////////////////////////////////////////////////////

/// Status codes (same names used by ArrowHouse via arrow::StatusCode::...).
enum class StatusCode
{
    OK = 0,
    OutOfMemory = 1,
    KeyError = 2,
    TypeError = 3,
    Invalid = 4,
    IOError = 5,
    NotImplemented = 6,
    ExecutionError = 7,
    IndexError = 8,
    CapacityError = 9,
};

class Status
{
public:
    using Code = StatusCode;

    Status() = default;
    Status(StatusCode code, std::string message) : code_(code), message_(std::move(message)) {}

    static Status OK() { return {}; }
    static Status Invalid(std::string message) { return Status(StatusCode::Invalid, std::move(message)); }
    static Status NotImplemented(std::string message) { return Status(StatusCode::NotImplemented, std::move(message)); }
    static Status IOError(std::string message) { return Status(StatusCode::IOError, std::move(message)); }
    static Status ExecutionError(std::string message) { return Status(StatusCode::ExecutionError, std::move(message)); }
    static Status IndexError(std::string message) { return Status(StatusCode::IndexError, std::move(message)); }

    bool ok() const { return code_ == StatusCode::OK; }
    bool IsIOError() const { return code_ == StatusCode::IOError; }
    bool IsOutOfMemory() const { return code_ == StatusCode::OutOfMemory; }
    StatusCode code() const { return code_; }
    const std::string & message() const { return message_; }
    std::string ToString() const
    {
        switch (code_)
        {
            case StatusCode::OK: return "OK";
            case StatusCode::Invalid: return "Invalid: " + message_;
            case StatusCode::NotImplemented: return "NotImplemented: " + message_;
            case StatusCode::IOError: return "IOError: " + message_;
            case StatusCode::ExecutionError: return "ExecutionError: " + message_;
            default: return message_;
        }
    }

private:
    StatusCode code_ = StatusCode::OK;
    std::string message_;
};

template <typename T>
class Result
{
public:
    Result() = default;
    Result(T value) : value_(std::move(value)) {}
    Result(Status status) : status_(std::move(status)) {}

    Status status() const { return status_; }
    bool ok() const { return status_.ok(); }
    operator bool() const { return ok(); }

    T & operator*() { return value_; }
    const T & operator*() const { return value_; }
    T * operator->() { return &value_; }
    const T * operator->() const { return &value_; }

private:
    Status status_;
    T value_;
};

/// Memory pool placeholder (nanoarrow owns its allocations).
struct MemoryPool
{
};
inline MemoryPool * default_memory_pool() { return nullptr; }

/// Scalars are only passed around, never evaluated here.
/// The full Scalar class lives near the end of this file.
class Scalar;
using ScalarVector = std::vector<std::shared_ptr<Scalar>>;

inline Status statusFromNanarrowCode(int code, const char * context = nullptr)
{
    if (code == NANOARROW_OK)
        return Status::OK();
    std::string message = "nanoarrow error (code " + std::to_string(code) + ")";
    if (context)
        message = std::string(context) + ": " + message;
    return Status::ExecutionError(std::move(message));
}

////////////////////////////////////////////////////////////////////////////////////
/// Type enumeration and type objects
////////////////////////////////////////////////////////////////////////////////////

/// Arrow type ids, same enumerator names as arrow::Type (values are local).
enum Type
{
    UINT8 = 1,
    INT8 = 2,
    UINT16 = 3,
    INT16 = 4,
    UINT32 = 5,
    INT32 = 6,
    UINT64 = 7,
    INT64 = 8,
    FLOAT = 9,
    DOUBLE = 10,
    STRING = 11,
    BINARY = 12,
    FIXED_SIZE_BINARY = 13,
    TIMESTAMP = 14,
    DURATION = 15,
    DECIMAL = 16,
    EXTENSION = 17,
    BOOL = 18,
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

////////////////////////////////////////////////////////////////////////////////////
/// Bitmap helpers (arrow/bit_util, arrow/internal)
////////////////////////////////////////////////////////////////////////////////////

namespace bit_util
{

/// Get i-th bit of a packed bitmap.
inline bool GetBit(const uint8_t * bits, int64_t i) { return (bits[i / 8] >> (i % 8)) & 1; }

} // namespace bit_util

namespace internal
{

/// Count set bits in [start, start + num_values) of a packed bitmap.
inline int64_t CountSetBits(const uint8_t * bits, int64_t start, int64_t num_values)
{
    if (!bits)
        return 0;
    int64_t count = 0;
    for (int64_t i = 0; i < num_values; ++i)
        count += bit_util::GetBit(bits, start + i) ? 1 : 0;
    return count;
}

} // namespace internal

////////////////////////////////////////////////////////////////////////////////////
/// Arrays
////////////////////////////////////////////////////////////////////////////////////

/// Owns a built nanoarrow ArrowArray; the release callback frees all buffers.
struct OwnedArray
{
    ArrowArray array{};

    OwnedArray() { memset(&array, 0, sizeof(array)); }
    explicit OwnedArray(ArrowArray && src)
    {
        memset(&array, 0, sizeof(array));
        array = src;
        memset(&src, 0, sizeof(src));
    }

    ~OwnedArray()
    {
        if (array.release)
            array.release(&array);
    }
};
using OwnedArrayPtr = std::shared_ptr<OwnedArray>;

/// Move a finished (holder-owned) ArrowArray into a shared owner.
inline OwnedArrayPtr takeArray(ArrowArray & src)
{
    ArrowArray moved = src;
    memset(&src, 0, sizeof(src));
    return std::make_shared<OwnedArray>(std::move(moved));
}

/// Minimal stand-in for arrow::ArrayData: type + shared storage owner + length.
struct ArrayData
{
    DataTypePtr type;
    OwnedArrayPtr owner;
    int64_t length = 0;

    ArrayData() = default;
    ArrayData(DataTypePtr type_, OwnedArrayPtr owner_) : type(std::move(type_)), owner(std::move(owner_))
    {
        length = owner ? owner->array.length : 0;
    }

    std::shared_ptr<ArrayData> Copy() const { return std::make_shared<ArrayData>(*this); }
};

using ArrayPtr = std::shared_ptr<Array>;
using ArrayVector = std::vector<ArrayPtr>;

/// Minimal scalar datum stand-ins (arrow::Datum holds exactly one of these).
struct Datum;
class Scalar;

class Array
{
public:
    Array() = default;
    Array(const DataTypePtr & type, OwnedArrayPtr owner) : type_(type), owner_(std::move(owner)) {}
    explicit Array(const std::shared_ptr<ArrayData> & data)
        : type_(data ? data->type : nullptr), owner_(data ? data->owner : nullptr)
    {
    }
    virtual ~Array() = default;

    std::shared_ptr<ArrayData> data() const { return std::make_shared<ArrayData>(type_, owner_); }

    const DataTypePtr & type() const { return type_; }
    Type type_id() const { return type_ ? type_->id() : Type(UINT8); }
    std::string ToString() const { return type_ ? type_->ToString() : "<empty array>"; }

    int64_t length() const { return owner_ ? owner_->array.length : 0; }
    int64_t offset() const { return 0; }
    int64_t num_rows() const { return length(); }

    /// Value at row i as a scalar datum (like real arrow::Array::GetScalar).
    Result<Datum> GetScalar(int64_t i) const;

    /// Packed validity bitmap (nullptr if the array has no validity buffer).
    const uint8_t * null_bitmap_data() const
    {
        if (!owner_ || owner_->array.n_buffers < 1)
            return nullptr;
        return reinterpret_cast<const uint8_t *>(owner_->array.buffers[0]);
    }

    bool IsValid(int64_t i) const
    {
        auto * bitmap = null_bitmap_data();
        if (!bitmap)
            return true;
        return (bitmap[i / 8] >> (i % 8)) & 1;
    }

    bool IsNull(int64_t i) const { return !IsValid(i); }

    bool MayHaveNulls() const { return null_count() != 0; }

    int64_t null_count() const
    {
        if (!owner_)
            return 0;
        auto count = owner_->array.null_count;
        if (count != -1)
            return count;
        /// Compute on demand (nanoarrow may leave -1 when it was not computed).
        count = 0;
        auto * bitmap = null_bitmap_data();
        if (!bitmap)
            return 0;
        for (int64_t i = 0; i < length(); ++i)
            if (!((bitmap[i / 8] >> (i % 8)) & 1))
                ++count;
        return count;
    }

protected:
    const ArrowArray & arrowArray() const { return owner_->array; }

    DataTypePtr type_;
    OwnedArrayPtr owner_;
};

/// Base of string-like arrays with int32 offsets (string, binary).
class BinaryArrayLikeBase : public Array
{
public:
    BinaryArrayLikeBase() = default;
    BinaryArrayLikeBase(const DataTypePtr & type, OwnedArrayPtr owner) : Array(type, std::move(owner))
    {
        if (owner_)
        {
            if (owner_->array.n_buffers >= 2)
                offsets_ = reinterpret_cast<const int32_t *>(owner_->array.buffers[1]);
            if (owner_->array.n_buffers >= 3)
                chars_ = reinterpret_cast<const char *>(owner_->array.buffers[2]);
        }
    }

    std::string_view GetView(int64_t i) const
    {
        return std::string_view(chars_ + offsets_[i], offsets_[i + 1] - offsets_[i]);
    }

    std::string Value(int64_t i) const { return std::string(GetView(i)); }

    const int32_t * raw_value_offsets() const { return offsets_; }
    const uint8_t * raw_data() const { return reinterpret_cast<const uint8_t *>(chars_); }
    int64_t total_data_size() const
    {
        return length() ? static_cast<int64_t>(offsets_[length()]) : 0;
    }

private:
    const int32_t * offsets_ = nullptr;
    const char * chars_ = nullptr;
};

class StringArray final : public BinaryArrayLikeBase
{
public:
    using value_type = std::string;
    StringArray() = default;
    StringArray(const DataTypePtr & type, OwnedArrayPtr owner) : BinaryArrayLikeBase(type, std::move(owner)) {}
};
class LargeStringArray final : public BinaryArrayLikeBase
{
public:
    using value_type = std::string;
    LargeStringArray() = default;
    LargeStringArray(const DataTypePtr & type, OwnedArrayPtr owner) : BinaryArrayLikeBase(type, std::move(owner)) {}
};
class BinaryArray final : public BinaryArrayLikeBase
{
public:
    using value_type = std::string;
    BinaryArray() = default;
    BinaryArray(const DataTypePtr & type, OwnedArrayPtr owner) : BinaryArrayLikeBase(type, std::move(owner)) {}
};
class LargeBinaryArray final : public BinaryArrayLikeBase
{
public:
    using value_type = std::string;
    LargeBinaryArray() = default;
    LargeBinaryArray(const DataTypePtr & type, OwnedArrayPtr owner) : BinaryArrayLikeBase(type, std::move(owner)) {}
};

/// Fixed-size binary array: flat width-by-width byte values.
class FixedSizeBinaryArray : public Array
{
public:
    using value_type = std::string_view;
    FixedSizeBinaryArray() = default;
    FixedSizeBinaryArray(const DataTypePtr & type, OwnedArrayPtr owner) : Array(type, std::move(owner))
    {
        if (owner_ && owner_->array.n_buffers >= 2)
            values_ = reinterpret_cast<const char *>(owner_->array.buffers[1]);
        if (auto * fixed_type = dynamic_cast<FixedSizeBinaryType *>(type_.get()))
            byte_width_ = fixed_type->byte_width();
    }

    int32_t byte_width() const { return byte_width_; }

    std::string_view GetView(int64_t i) const
    {
        return std::string_view(values_ + i * byte_width(), byte_width());
    }
    std::string_view Value(int64_t i) const { return GetView(i); }
    const uint8_t * raw_values() const { return reinterpret_cast<const uint8_t *>(values_); }

private:
    int32_t byte_width_ = 0;
    const char * values_ = nullptr;
};

/// Fixed-width numeric arrays (also used over timestamp/duration int64 storage).
template <typename TypeClass>
class NumericArray : public Array
{
public:
    using value_type = typename TypeClass::CType;
    using CType = value_type;

    NumericArray() = default;
    NumericArray(const DataTypePtr & type, OwnedArrayPtr owner) : Array(type, std::move(owner))
    {
        if (owner_ && owner_->array.n_buffers >= 2)
            values_ = reinterpret_cast<const value_type *>(owner_->array.buffers[1]);
    }

    value_type Value(int64_t i) const { return values_[i]; }
    const value_type * raw_values() const { return values_; }

private:
    const value_type * values_ = nullptr;
};

using BooleanArray = NumericArray<BooleanType>;

class TimestampArray final : public NumericArray<TimestampType>
{
public:
    TimestampArray() = default;
    TimestampArray(const DataTypePtr & type, OwnedArrayPtr owner) : NumericArray(type, std::move(owner)) {}
};
class DurationArray final : public NumericArray<DurationType>
{
public:
    DurationArray() = default;
    DurationArray(const DataTypePtr & type, OwnedArrayPtr owner) : NumericArray(type, std::move(owner)) {}
};

/// Decimal arrays: fixed-width little-endian integer storage (16 or 32 bytes each).
class DecimalArray : public Array
{
public:
    using value_type = DecimalValue;

    DecimalArray() = default;
    DecimalArray(const DataTypePtr & type, OwnedArrayPtr owner) : Array(type, std::move(owner))
    {
        if (type && type->id() == Type::DECIMAL)
            if (auto * decimal_type = dynamic_cast<DecimalType *>(type.get()))
                byte_width_ = decimal_type->byte_width();
        if (owner_ && owner_->array.n_buffers >= 2)
            values_ = reinterpret_cast<const char *>(owner_->array.buffers[1]);
    }

    int32_t byte_width() const { return byte_width_; }

    value_type Value(int64_t i) const
    {
        value_type res;
        memcpy(&res, values_ + i * byte_width_, sizeof(res));
        return res;
    }

    std::string_view GetView(int64_t i) const
    {
        return std::string_view(values_ + i * byte_width_, byte_width_);
    }

    const char * raw_values() const { return values_; }

private:
    int32_t byte_width_ = 16;
    const char * values_ = nullptr;
};

////////////////////////////////////////////////////////////////////////////////////
/// RecordBatch (Block)
////////////////////////////////////////////////////////////////////////////////////

/// A single value datum: array datum (via ArrayData), scalar, or record batch.
struct Datum
{
    enum class Kind : int8_t
    {
        NONE = 0,
        ARRAY = 1,
        SCALAR = 2,
        RECORD_BATCH = 3,
    };

    Datum() = default;
    Datum(std::shared_ptr<Array> array) : kind_(Kind::ARRAY), data_(array ? array->data() : nullptr) {}
    Datum(std::shared_ptr<RecordBatch> batch) : kind_(Kind::RECORD_BATCH), batch_(std::move(batch)) {}
    Datum(std::shared_ptr<Scalar> scalar) : kind_(Kind::SCALAR), scalar_(std::move(scalar)) {}

    Kind kind() const
    {
        if (kind_ == Kind::ARRAY && !data_)
            return Kind::NONE;
        if (kind_ == Kind::SCALAR && !scalar_)
            return Kind::NONE;
        return kind_;
    }

    bool is_array() const { return kind() == Kind::ARRAY; }
    bool is_scalar() const { return kind() == Kind::SCALAR; }

    /// Like arrow::Datum::mutable_array: raw ArrayData of an array datum.
    ArrayData * mutable_array() const { return data_.get(); }
    const std::shared_ptr<ArrayData> & array_data() const { return data_; }

    std::shared_ptr<Array> make_array() const;        // defined after MakeTypedArray
    const std::shared_ptr<Scalar> & scalar() const { return scalar_; }
    const std::shared_ptr<RecordBatch> & record_batch() const { return batch_; }

private:
    Kind kind_ = Kind::NONE;
    std::shared_ptr<ArrayData> data_;
    std::shared_ptr<Scalar> scalar_;
    std::shared_ptr<RecordBatch> batch_;
};

/// Build a properly-typed Array instance around (type, owner). Dispatches on type id.
ArrayPtr MakeTypedArray(const DataTypePtr & type, OwnedArrayPtr owner);

/// Extension array: keeps the extension DataType while the wrapped storage array is regular.
class ExtensionArray : public Array
{
public:
    ExtensionArray() = default;
    explicit ExtensionArray(const std::shared_ptr<ArrayData> & data) : Array(data) {}
    ExtensionArray(const DataTypePtr & type, const std::shared_ptr<arrow::Array> & storage)
        : Array(type, (storage && storage->data() ? storage->data()->owner : nullptr))
    {
    }

    /// The underlying storage array (typed according to the extension storage type).
    std::shared_ptr<Array> storage() const { return MakeTypedArray(storageType(), owner_); }

private:
    DataTypePtr storageType() const
    {
        static const DataTypePtr empty;
        auto * extension = dynamic_cast<const ExtensionType *>(type_.get());
        return extension ? extension->storage_type() : empty;
    }
};

class RecordBatch
{
public:
    static std::shared_ptr<RecordBatch> Make(const SchemaPtr & schema, int64_t num_rows, ArrayVector columns)
    {
        auto batch = std::make_shared<RecordBatch>();
        batch->schema_ = schema;
        batch->num_rows_ = num_rows;
        batch->columns_ = std::move(columns);
        return batch;
    }

    const SchemaPtr & schema() const { return schema_; }
    int64_t num_rows() const { return num_rows_; }
    int64_t num_columns() const { return static_cast<int64_t>(columns_.size()); }

    const ArrayPtr & column(int i) const { return columns_.at(i); }
    const ArrayVector & columns() const { return columns_; }
    ArrayPtr GetColumnByName(const std::string & name) const
    {
        int pos = schema_ ? schema_->GetFieldIndex(name) : -1;
        return pos >= 0 ? columns_.at(pos) : nullptr;
    }

    Status Validate() const
    {
        if (schema_ && columns_.size() != schema_->fields().size())
            return Status::Invalid("Number of columns does not match schema");
        for (const auto & col : columns_)
        {
            if (!col)
                return Status::Invalid("Null column in RecordBatch");
            if (col->length() != num_rows_)
                return Status::Invalid("Column length does not match batch num_rows");
        }
        return Status::OK();
    }

public:
    RecordBatch() = default;

    SchemaPtr schema_;
    int64_t num_rows_ = 0;
    ArrayVector columns_;
};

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

///// Typed array name aliases (arrow spells concrete array names in call sites).

using Int8Array = NumericArray<Int8Type>;
using Int16Array = NumericArray<Int16Type>;
using Int32Array = NumericArray<Int32Type>;
using Int64Array = NumericArray<Int64Type>;
using UInt8Array = NumericArray<UInt8Type>;
using UInt16Array = NumericArray<UInt16Type>;
using UInt32Array = NumericArray<UInt32Type>;
using UInt64Array = NumericArray<UInt64Type>;
using FloatArray = NumericArray<FloatType>;
using DoubleArray = NumericArray<DoubleType>;

////////////////////////////////////////////////////////////////////////////////////
/// Scalars (minimal) and Datum helpers
//////////////////////////////////////////////////////////////////////////////////

inline Result<ArrayPtr> MakeArrayOfNull(const DataTypePtr & type, int64_t num_rows); /// defined below

class Scalar
{
public:
    virtual ~Scalar() = default;
    virtual const DataTypePtr & type() const = 0;
    virtual bool is_valid() const { return true; }
};

class NullScalar final : public Scalar
{
public:
    explicit NullScalar(DataTypePtr type = nullptr) : type_(std::move(type)) {}
    const DataTypePtr & type() const override { return type_; }
    bool is_valid() const override { return false; }

private:
    DataTypePtr type_;
};

using ScalarVector = std::vector<std::shared_ptr<Scalar>>;

template <typename TypeClass>
class NumericScalar final : public Scalar
{
public:
    using value_type = typename TypeClass::CType;

    explicit NumericScalar(value_type value_) : value(value_), type_(std::make_shared<TypeClass>()) {}
    const DataTypePtr & type() const override { return type_; }
    value_type value{};

private:
    DataTypePtr type_;
};

/// Scalar for string/binary/fixed-size-binary/decimal payloads (raw bytes).
class StringLikeScalar : public Scalar
{
public:
    StringLikeScalar(std::string value_bytes, DataTypePtr scalar_type)
        : value(std::move(value_bytes)), type_(std::move(scalar_type))
    {
    }
    const DataTypePtr & type() const override { return type_; }
    std::string value;

private:
    DataTypePtr type_;
};

class StringScalar final : public StringLikeScalar
{
public:
    explicit StringScalar(std::string value) : StringLikeScalar(std::move(value), arrow::utf8()) {}
};

using BooleanScalar = NumericScalar<BooleanType>;
using Int8Scalar = NumericScalar<Int8Type>;
using Int16Scalar = NumericScalar<Int16Type>;
using Int32Scalar = NumericScalar<Int32Type>;
using Int64Scalar = NumericScalar<Int64Type>;
using UInt8Scalar = NumericScalar<UInt8Type>;
using UInt16Scalar = NumericScalar<UInt16Type>;
using UInt32Scalar = NumericScalar<UInt32Type>;
using UInt64Scalar = NumericScalar<UInt64Type>;
using FloatScalar = NumericScalar<FloatType>;
using DoubleScalar = NumericScalar<DoubleType>;

inline Result<Datum> Array::GetScalar(int64_t i) const
{
    if (!owner_)
        return Status::IndexError("GetScalar on an empty array");
    if (i < 0 || i >= owner_->array.length)
        return Status::IndexError("GetScalar index " + std::to_string(i) + " out of bounds");

    if (!IsValid(i))
        return Datum(std::shared_ptr<Scalar>(std::make_shared<NullScalar>(type_)));

    auto numeric_case = [&]<typename TypeClass>(TypeClass *) -> Result<Datum>
    {
        NumericArray<TypeClass> tmp(type_, owner_);
        return Datum(std::shared_ptr<Scalar>(std::make_shared<NumericScalar<TypeClass>>(tmp.Value(i))));
    };

    switch (type_->id())
    {
        case Type::BOOL: return numeric_case(static_cast<BooleanType *>(nullptr));
        case Type::INT8: return numeric_case(static_cast<Int8Type *>(nullptr));
        case Type::INT16: return numeric_case(static_cast<Int16Type *>(nullptr));
        case Type::INT32: return numeric_case(static_cast<Int32Type *>(nullptr));
        case Type::INT64: return numeric_case(static_cast<Int64Type *>(nullptr));
        case Type::UINT8: return numeric_case(static_cast<UInt8Type *>(nullptr));
        case Type::UINT16: return numeric_case(static_cast<UInt16Type *>(nullptr));
        case Type::UINT32: return numeric_case(static_cast<UInt32Type *>(nullptr));
        case Type::UINT64: return numeric_case(static_cast<UInt64Type *>(nullptr));
        case Type::FLOAT: return numeric_case(static_cast<FloatType *>(nullptr));
        case Type::DOUBLE: return numeric_case(static_cast<DoubleType *>(nullptr));
        case Type::TIMESTAMP: return numeric_case(static_cast<TimestampType *>(nullptr));
        case Type::DURATION: return numeric_case(static_cast<DurationType *>(nullptr));

        case Type::STRING:
        case Type::BINARY:
        {
            BinaryArrayLikeBase tmp(type_, owner_);
            return Datum(std::shared_ptr<Scalar>(std::make_shared<StringLikeScalar>(std::string(tmp.GetView(i)), type_)));
        }
        case Type::FIXED_SIZE_BINARY:
        {
            FixedSizeBinaryArray tmp(type_, owner_);
            return Datum(std::shared_ptr<Scalar>(std::make_shared<StringLikeScalar>(std::string(tmp.GetView(i)), type_)));
        }
        case Type::DECIMAL:
        {
            DecimalArray tmp(type_, owner_);
            return Datum(std::shared_ptr<Scalar>(std::make_shared<StringLikeScalar>(std::string(tmp.GetView(i)), type_)));
        }
        default:
            return Status::NotImplemented("GetScalar for type " + type_->ToString());
    }
}

inline Result<ArrayPtr> MakeArrayFromScalar(const Scalar & scalar, int64_t num_rows)
{
    const auto & type = scalar.type();
    if (!type)
        return Status::Invalid("MakeArrayFromScalar: scalar without type");

    if (!scalar.is_valid())
        return MakeArrayOfNull(type, num_rows);

    auto numeric_case = [&]<typename TypeClass>(TypeClass *) -> Result<ArrayPtr>
    {
        auto * typed = dynamic_cast<const NumericScalar<TypeClass> *>(&scalar);
        if (!typed)
            return Status::Invalid("MakeArrayFromScalar: scalar type mismatch for " + type->ToString());
        TypedNumericBuilder<TypeClass> builder;
        for (int64_t i = 0; i < num_rows; ++i)
            builder.Append(typed->value).ok();
        return builder.Finish();
    };

    switch (type->id())
    {
        case Type::BOOL: return numeric_case(static_cast<BooleanType *>(nullptr));
        case Type::INT8: return numeric_case(static_cast<Int8Type *>(nullptr));
        case Type::INT16: return numeric_case(static_cast<Int16Type *>(nullptr));
        case Type::INT32: return numeric_case(static_cast<Int32Type *>(nullptr));
        case Type::INT64: return numeric_case(static_cast<Int64Type *>(nullptr));
        case Type::UINT8: return numeric_case(static_cast<UInt8Type *>(nullptr));
        case Type::UINT16: return numeric_case(static_cast<UInt16Type *>(nullptr));
        case Type::UINT32: return numeric_case(static_cast<UInt32Type *>(nullptr));
        case Type::UINT64: return numeric_case(static_cast<UInt64Type *>(nullptr));
        case Type::FLOAT: return numeric_case(static_cast<FloatType *>(nullptr));
        case Type::DOUBLE: return numeric_case(static_cast<DoubleType *>(nullptr));
        case Type::TIMESTAMP: return numeric_case(static_cast<TimestampType *>(nullptr));
        case Type::DURATION: return numeric_case(static_cast<DurationType *>(nullptr));

        case Type::STRING:
        case Type::BINARY:
        {
            auto * typed = dynamic_cast<const StringLikeScalar *>(&scalar);
            if (!typed)
                return Status::Invalid("MakeArrayFromScalar: scalar type mismatch for " + type->ToString());
            ArrayPtr res;
            if (type->id() == Type::STRING)
            {
                StringBuilder builder;
                for (int64_t i = 0; i < num_rows; ++i)
                    builder.Append(typed->value).ok();
                res = *builder.Finish();
            }
            else
            {
                BinaryBuilder builder;
                for (int64_t i = 0; i < num_rows; ++i)
                    builder.Append(typed->value).ok();
                res = *builder.Finish();
            }
            return res;
        }
        case Type::FIXED_SIZE_BINARY:
        {
            auto * typed = dynamic_cast<const StringLikeScalar *>(&scalar);
            if (!typed)
                return Status::Invalid("MakeArrayFromScalar: scalar type mismatch for " + type->ToString());
            FixedSizeBinaryTypedBuilder builder(type);
            for (int64_t i = 0; i < num_rows; ++i)
                builder.Append(std::string_view(typed->value)).ok();
            return builder.Finish();
        }
        case Type::DECIMAL:
        {
            auto * typed = dynamic_cast<const StringLikeScalar *>(&scalar);
            if (!typed)
                return Status::Invalid("MakeArrayFromScalar: scalar type mismatch for " + type->ToString());
            DecimalTypedBuilder builder(type);
            for (int64_t i = 0; i < num_rows; ++i)
                builder.Append(std::string_view(typed->value)).ok();
            return builder.Finish();
        }
        default:
            return Status::NotImplemented("MakeArrayFromScalar for type " + type->ToString());
    }
}

//////////////////////////////////////////////////////////////////////////////////
/// MakeArrayOfNull: an all-null array of the requested type and length
////////////////////////////////////////////////////////////////////////////////////

inline Result<ArrayPtr> MakeArrayOfNull(const DataTypePtr & type, int64_t num_rows)
{
    if (!type)
        return Result<ArrayPtr>();

    ArrayPtr res;
    switch (type->id())
    {
        case Type::STRING:
        {
            StringBuilder builder;
            builder.AppendNulls(num_rows);
            res = *builder.Finish();
            break;
        }
        case Type::BINARY:
        {
            BinaryBuilder builder;
            builder.AppendNulls(num_rows);
            res = *builder.Finish();
            break;
        }
        case Type::FIXED_SIZE_BINARY:
        {
            FixedSizeBinaryTypedBuilder builder(type);
            builder.AppendNulls(num_rows);
            res = *builder.Finish();
            break;
        }
        case Type::DECIMAL:
        {
            DecimalTypedBuilder builder(type);
            builder.AppendNulls(num_rows);
            res = *builder.Finish();
            break;
        }
        case Type::TIMESTAMP:
        {
            TimestampBuilder builder(type, arrow::default_memory_pool());
            builder.AppendNulls(num_rows);
            res = *builder.Finish();
            break;
        }
        case Type::DURATION:
        {
            DurationBuilder builder(type, arrow::default_memory_pool());
            builder.AppendNulls(num_rows);
            res = *builder.Finish();
            break;
        }
        case Type::EXTENSION:
        {
            /// Extension arrays store uint64 aggregate states as storage; an
            /// all-null/not-initialized storage is a valid empty representation.
            UInt64Builder storage_builder;
            storage_builder.AppendNulls(num_rows);
            auto storage = *storage_builder.Finish();
            if (storage)
                res = std::make_shared<ExtensionArray>(type, storage);
            break;
        }
        default:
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
                Status AppendEmptyValue() override { return propagate(ArrowArrayAppendNull(&array_, 1), "AppendEmptyValue"); }

                std::shared_ptr<Array> makeArray(OwnedArrayPtr owner) override
                {
                    switch (type_->id())
                    {
                        case Type::BOOL:
                            return std::make_shared<NumericArray<BooleanType>>(type_, std::move(owner));
                        case Type::INT8:
                            return std::make_shared<NumericArray<Int8Type>>(type_, std::move(owner));
                        case Type::INT16:
                            return std::make_shared<NumericArray<Int16Type>>(type_, std::move(owner));
                        case Type::INT32:
                            return std::make_shared<NumericArray<Int32Type>>(type_, std::move(owner));
                        case Type::INT64:
                            return std::make_shared<NumericArray<Int64Type>>(type_, std::move(owner));
                        case Type::UINT8:
                            return std::make_shared<NumericArray<UInt8Type>>(type_, std::move(owner));
                        case Type::UINT16:
                            return std::make_shared<NumericArray<UInt16Type>>(type_, std::move(owner));
                        case Type::UINT32:
                            return std::make_shared<NumericArray<UInt32Type>>(type_, std::move(owner));
                        case Type::UINT64:
                            return std::make_shared<NumericArray<UInt64Type>>(type_, std::move(owner));
                        case Type::FLOAT:
                            return std::make_shared<NumericArray<FloatType>>(type_, std::move(owner));
                        case Type::DOUBLE:
                            return std::make_shared<NumericArray<DoubleType>>(type_, std::move(owner));
                        default:
                            return nullptr;
                    }
                }
            };

            GenericNumericNullBuilder builder(narrowStorageType(type->id()), type);
            builder.AppendNulls(num_rows);
            res = *builder.Finish();
            break;
        }
    }

    return res;
}

//////////////////////////////////////////////////////////////////////////////////
/// MakeTypedArray / Datum / extension dispatch (after all concrete types)
//////////////////////////////////////////////////////////////////////////////////

inline ArrayPtr MakeTypedArray(const DataTypePtr & type, OwnedArrayPtr owner)
{
    if (!type || !owner)
        return nullptr;

    switch (type->id())
    {
        case Type::BOOL: return std::make_shared<BooleanArray>(type, std::move(owner));
        case Type::INT8: return std::make_shared<Int8Array>(type, std::move(owner));
        case Type::INT16: return std::make_shared<Int16Array>(type, std::move(owner));
        case Type::INT32: return std::make_shared<Int32Array>(type, std::move(owner));
        case Type::INT64: return std::make_shared<Int64Array>(type, std::move(owner));
        case Type::UINT8: return std::make_shared<UInt8Array>(type, std::move(owner));
        case Type::UINT16: return std::make_shared<UInt16Array>(type, std::move(owner));
        case Type::UINT32: return std::make_shared<UInt32Array>(type, std::move(owner));
        case Type::UINT64: return std::make_shared<UInt64Array>(type, std::move(owner));
        case Type::FLOAT: return std::make_shared<FloatArray>(type, std::move(owner));
        case Type::DOUBLE: return std::make_shared<DoubleArray>(type, std::move(owner));
        case Type::TIMESTAMP: return std::make_shared<TimestampArray>(type, std::move(owner));
        case Type::DURATION: return std::make_shared<DurationArray>(type, std::move(owner));
        case Type::STRING: return std::make_shared<StringArray>(type, std::move(owner));
        case Type::BINARY: return std::make_shared<BinaryArray>(type, std::move(owner));
        case Type::FIXED_SIZE_BINARY: return std::make_shared<FixedSizeBinaryArray>(type, std::move(owner));
        case Type::DECIMAL: return std::make_shared<DecimalArray>(type, std::move(owner));
        case Type::EXTENSION: return std::make_shared<ExtensionArray>(std::make_shared<ArrayData>(type, std::move(owner)));
        default: return nullptr;
    }
}

inline std::shared_ptr<Array> Datum::make_array() const
{
    /// Arrays in this shim are read-only views over a shared owner, so the
    /// same OwnedArray reference can back several typed Array instances.
    if (kind() != Kind::ARRAY || !data_)
        return nullptr;
    return MakeTypedArray(data_->type, data_->owner);
}

inline std::shared_ptr<arrow::Array> ExtensionType::MakeArray(std::shared_ptr<arrow::ArrayData> data) const
{
    return std::make_shared<ExtensionArray>(std::move(data));
}

} // namespace arrow
