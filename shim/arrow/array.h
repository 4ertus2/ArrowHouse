/// Shim for <arrow/array.h>: Array subclasses, Datum and RecordBatch.
#pragma once

#include <arrow/type.h>

#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace arrow
{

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
