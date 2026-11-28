// The code in this file is based on original YDB source code
// which is licensed under Apache license v2.0
// See: https://github.com/ydb-platform/ydb

#pragma once

#include <compare>
#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>
#include <vector>

#include <arrow/api.h>
#include <arrow_clickhouse_types.h>
#include <Common/projection.h>

namespace AH
{

/// Comparator for a row spread over several Arrow columns.
///
/// The owning form owns the key columns; the raw form only borrows them, which
/// is useful while sorting/heap-comparing a large batch without copying rows.
template <typename ColumnsPtr>
class TCompositeKey
{
public:
    static constexpr bool is_owning = std::is_same_v<ColumnsPtr, std::shared_ptr<Columns>>;

    TCompositeKey(ColumnsPtr columns_, uint64_t position_) : columns(std::move(columns_)), position(position_)
    {
    }

    template <typename T = ColumnsPtr>
    requires is_owning
    TCompositeKey(Columns && columns_, uint64_t position_)
        : columns(std::make_shared<Columns>(std::move(columns_))), position(position_)
    {
    }

    template <typename T>
    bool operator==(const TCompositeKey<T> & key) const
    {
        for (int i = 0; i < Size(); ++i)
        {
            bool haveNulls = ColumnHasNulls(i) || key.ColumnHasNulls(i);
            auto cmp = haveNulls ? CompareColumnValue(i, key, i) : CompareColumnValueNotNull(i, key, i);
            if (std::is_neq(cmp))
                return false;
        }
        return true;
    }

    template <typename T>
    std::partial_ordering operator<=>(const TCompositeKey<T> & key) const
    {
        for (int i = 0; i < Size(); ++i)
        {
            bool haveNulls = ColumnHasNulls(i) || key.ColumnHasNulls(i);
            auto cmp = haveNulls ? CompareColumnValue(i, key, i) : CompareColumnValueNotNull(i, key, i);
            if (std::is_neq(cmp))
                return cmp;
        }
        return std::partial_ordering::equivalent;
    }

    template <typename T>
    std::partial_ordering CompareNotNull(const TCompositeKey<T> & key) const
    {
        return ComparePartNotNull(key, Size());
    }

    template <typename T>
    std::partial_ordering ComparePartNotNull(const TCompositeKey<T> & key, int size) const
    {
        for (int i = 0; i < size; ++i)
        {
            auto cmp = CompareColumnValueNotNull(i, key, i);
            if (std::is_neq(cmp))
                return cmp;
        }
        return std::partial_ordering::equivalent;
    }

    template <typename T>
    std::partial_ordering CompareColumnValueNotNull(int column, const TCompositeKey<T> & key, int keyColumn) const
    {
        return TypedCompare<true>(Column(column), position, key.Column(keyColumn), key.position);
    }

    template <typename T>
    std::partial_ordering CompareColumnValue(int column, const TCompositeKey<T> & key, int keyColumn) const
    {
        return TypedCompare<false>(Column(column), position, key.Column(keyColumn), key.position);
    }

    int Size() const { return columns ? static_cast<int>(columns->size()) : 0; }
    int GetPosition() const { return static_cast<int>(position); }

    const IColumn & Column(int i) const { return *(*columns)[static_cast<size_t>(i)]; }
    ColumnPtr GetColumnPtr(int i) const { return (*columns)[static_cast<size_t>(i)]; }
    bool ColumnHasNulls(int i) const { return GetColumnPtr(i)->MayHaveNulls(); }

    TCompositeKey<const Columns *> ToRaw() const
    {
        if constexpr (is_owning)
            return TCompositeKey<const Columns *>(columns.get(), position);
        else
            return *this;
    }

    template <typename T = ColumnsPtr>
    requires is_owning
    static TCompositeKey<ColumnsPtr> FromBatch(const Block & batch, const Header & key, int row)
    {
        auto keyBatch = AH::projection(batch, key, true);
        return TCompositeKey<ColumnsPtr>(Columns(keyBatch->columns()), static_cast<uint64_t>(row));
    }

    template <typename T = ColumnsPtr>
    requires is_owning
    static TCompositeKey<ColumnsPtr> FromBatch(const Block & batch, const SortDescription & sort_descr, int row)
    {
        auto keyBatch = AH::projection(batch, sort_descr, true);
        return TCompositeKey<ColumnsPtr>(Columns(keyBatch->columns()), static_cast<uint64_t>(row));
    }

    template <typename T = ColumnsPtr>
    requires is_owning
    static TCompositeKey<ColumnsPtr> FromBatch(const Block & batch, int row)
    {
        return TCompositeKey<ColumnsPtr>(Columns(batch->columns()), static_cast<uint64_t>(row));
    }

    template <typename T = ColumnsPtr>
    requires is_owning
    static TCompositeKey<ColumnsPtr> FromScalar(const std::shared_ptr<arrow::Scalar> & scalar)
    {
        auto result = arrow::MakeArrayFromScalar(*scalar, 1);
        return TCompositeKey<ColumnsPtr>(Columns(1, *result), 0);
    }

    static std::shared_ptr<arrow::Scalar> ToScalar(const TCompositeKey<ColumnsPtr> & key, int colNumber = 0)
    {
        auto scalar = key.Column(colNumber).GetScalar(key.GetPosition());
        if (!scalar.ok())
            return nullptr;
        return scalar->scalar();
    }

private:
    ColumnsPtr columns = nullptr;
    uint64_t position = 0;

    template <bool notNull>
    static std::partial_ordering TypedCompare(const IColumn & lhs, int lpos, const IColumn & rhs, int rpos)
    {
        if (!lhs.type() || !rhs.type() || lhs.type()->id() != rhs.type()->id())
            throw std::runtime_error("CompositeKey: incompatible column types");

        switch (lhs.type()->id())
        {
            case arrow::Type::BOOL:
                return CompareView<arrow::BooleanArray, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::INT8:
                return CompareView<arrow::Int8Array, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::UINT8:
                return CompareView<arrow::UInt8Array, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::INT16:
                return CompareView<arrow::Int16Array, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::UINT16:
                return CompareView<arrow::UInt16Array, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::INT32:
                return CompareView<arrow::Int32Array, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::UINT32:
                return CompareView<arrow::UInt32Array, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::INT64:
                return CompareView<arrow::Int64Array, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::UINT64:
                return CompareView<arrow::UInt64Array, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::FLOAT:
                return CompareView<arrow::FloatArray, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::DOUBLE:
                return CompareView<arrow::DoubleArray, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::STRING:
                return CompareView<arrow::StringArray, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::BINARY:
                return CompareView<arrow::BinaryArray, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::FIXED_SIZE_BINARY:
                return CompareView<arrow::FixedSizeBinaryArray, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::TIMESTAMP:
                return CompareView<arrow::TimestampArray, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::DURATION:
                return CompareView<arrow::DurationArray, notNull>(lhs, lpos, rhs, rpos);
            case arrow::Type::DECIMAL:
                return CompareView<arrow::DecimalArray, notNull>(lhs, lpos, rhs, rpos);
            default:
                throw std::runtime_error("CompositeKey: unsupported column type " + lhs.type()->ToString());
        }
    }

    template <typename ArrayType>
    static auto GetValue(const ArrayType & array, int64_t pos)
    {
        if constexpr (std::is_same_v<ArrayType, arrow::DecimalArray>)
            return array.Value(pos);
        else if constexpr (requires { array.GetView(pos); })
            return array.GetView(pos);
        else
            return array.Value(pos);
    }

    template <typename ArrayType, bool notNull>
    static std::partial_ordering CompareView(const IColumn & lhs, int lpos, const IColumn & rhs, int rpos)
    {
        const auto & left = static_cast<const ArrayType &>(lhs);
        const auto & right = static_cast<const ArrayType &>(rhs);
        if constexpr (notNull)
            return CompareValueNotNull(GetValue(left, lpos), GetValue(right, rpos));
        else
            return CompareValue(GetValue(left, lpos), GetValue(right, rpos), left.IsNull(lpos), right.IsNull(rpos));
    }

    template <typename T>
    static std::partial_ordering CompareValue(const T & x, const T & y, bool xIsNull, bool yIsNull)
    {
        if (xIsNull)
            return yIsNull ? std::partial_ordering::equivalent : std::partial_ordering::less;
        if (yIsNull)
            return std::partial_ordering::greater;
        return CompareValueNotNull(x, y);
    }

    template <typename T>
    static std::partial_ordering CompareValueNotNull(const T & x, const T & y)
    {
        if constexpr (std::is_floating_point_v<T>)
        {
            if (x != x || y != y)
                return std::partial_ordering::unordered;
        }
        if (x < y)
            return std::partial_ordering::less;
        if (y < x)
            return std::partial_ordering::greater;
        return std::partial_ordering::equivalent;
    }
};

using CompositeKey = TCompositeKey<std::shared_ptr<Columns>>;
using RawCompositeKey = TCompositeKey<const Columns *>;

}
