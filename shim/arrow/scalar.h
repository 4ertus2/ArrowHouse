/// Shim for <arrow/scalar.h>: Scalar subclasses and scalar-to-array helpers.
#pragma once

#include <arrow/builder.h>

#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace arrow
{

////////////////////////////////////////////////////////////////////////////////////
/// Scalars (minimal) and Datum helpers
//////////////////////////////////////////////////////////////////////////////////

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

} // namespace arrow
