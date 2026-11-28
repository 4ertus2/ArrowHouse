// The code in this file is based on original ClickHouse source code
// which is licensed under Apache license v2.0
// See: https://github.com/ClickHouse/ClickHouse/

#pragma once
#include "arrow_clickhouse_types.h"

#include <AggregateFunctions/AggregateFunctionWrapper.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnsCommon.h>

#include <cstdint>
#include <string>
#include <unordered_set>

namespace AH
{

/// COUNT(DISTINCT x). Values are kept in a set; ClickBench data is small
/// enough that exact counting is preferable to a probabilistic sketch.
struct AggregateFunctionCountDistinctData
{
    std::unordered_set<UInt64> numbers;
    std::unordered_set<Int64> signed_numbers;
    std::unordered_set<std::string> strings;
};

class AggregateFunctionCountDistinct final
    : public IAggregateFunctionDataHelper<AggregateFunctionCountDistinctData, AggregateFunctionCountDistinct>
{
public:
    explicit AggregateFunctionCountDistinct(const DataTypes & argument_types_)
        : IAggregateFunctionDataHelper(argument_types_, {})
    {
    }

    DataTypePtr getReturnType() const override { return std::make_shared<DataTypeUInt64>(); }

    bool allocatesMemoryInArena() const override { return false; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        const IColumn & column = *columns[0];
        if (column.IsNull(static_cast<int64_t>(row_num)))
            return;

        auto scalar = column.GetScalar(static_cast<int64_t>(row_num));
        if (!scalar.ok())
            return;

        auto value = scalar->scalar();
        if (!value || !value->type())
            return;

        switch (value->type()->id())
        {
#define AH_COUNT_DISTINCT_NUMBER(TYPE_ID, SCALAR_TYPE, SET, VALUE_TYPE)                                                  \
    case arrow::Type::TYPE_ID:                                                                                           \
    {                                                                                                                    \
        auto typed = std::static_pointer_cast<arrow::SCALAR_TYPE>(value);                                                \
        if (typed)                                                                                                       \
            data(place).SET.insert(static_cast<VALUE_TYPE>(typed->value));                                               \
        break;                                                                                                           \
    }

            AH_COUNT_DISTINCT_NUMBER(BOOL, BooleanScalar, numbers, UInt64)
            AH_COUNT_DISTINCT_NUMBER(UINT8, UInt8Scalar, numbers, UInt64)
            AH_COUNT_DISTINCT_NUMBER(UINT16, UInt16Scalar, numbers, UInt64)
            AH_COUNT_DISTINCT_NUMBER(UINT32, UInt32Scalar, numbers, UInt64)
            AH_COUNT_DISTINCT_NUMBER(UINT64, UInt64Scalar, numbers, UInt64)
            AH_COUNT_DISTINCT_NUMBER(INT8, Int8Scalar, signed_numbers, Int64)
            AH_COUNT_DISTINCT_NUMBER(INT16, Int16Scalar, signed_numbers, Int64)
            AH_COUNT_DISTINCT_NUMBER(INT32, Int32Scalar, signed_numbers, Int64)
            AH_COUNT_DISTINCT_NUMBER(INT64, Int64Scalar, signed_numbers, Int64)

#undef AH_COUNT_DISTINCT_NUMBER

            case arrow::Type::STRING:
            case arrow::Type::BINARY:
            case arrow::Type::FIXED_SIZE_BINARY:
            {
                auto typed = std::static_pointer_cast<arrow::StringLikeScalar>(value);
                if (typed)
                    data(place).strings.insert(typed->value);
                break;
            }
            default:
                break;
        }
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena) const override
    {
        for (size_t row = row_begin; row < row_end; ++row)
            add(place, columns, row, arena);
    }

    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        auto & dst = data(place);
        const auto & src = data(rhs);
        dst.numbers.insert(src.numbers.begin(), src.numbers.end());
        dst.signed_numbers.insert(src.signed_numbers.begin(), src.signed_numbers.end());
        dst.strings.insert(src.strings.begin(), src.strings.end());
    }

    void insertResultInto(AggregateDataPtr __restrict place, MutableColumn & to, Arena *) const override
    {
        const auto & state = data(place);
        assert_cast<MutableColumnUInt64 &>(to)
            .Append(state.numbers.size() + state.signed_numbers.size() + state.strings.size())
            .ok();
    }
};

class WrappedCountDistinct final : public ArrowAggregateFunctionWrapper
{
public:
    explicit WrappedCountDistinct(std::string name) : ArrowAggregateFunctionWrapper(std::move(name)) {}

    AggregateFunctionPtr getHouseFunction(const DataTypes & argument_types) const override
    {
        if (argument_types.size() != 1)
            return {};

        switch (argument_types[0]->id())
        {
            case arrow::Type::BOOL:
            case arrow::Type::UINT8:
            case arrow::Type::INT8:
            case arrow::Type::UINT16:
            case arrow::Type::INT16:
            case arrow::Type::UINT32:
            case arrow::Type::INT32:
            case arrow::Type::UINT64:
            case arrow::Type::INT64:
            case arrow::Type::STRING:
            case arrow::Type::BINARY:
            case arrow::Type::FIXED_SIZE_BINARY:
                return std::make_shared<AggregateFunctionCountDistinct>(argument_types);
            default:
                return {};
        }
    }
};

} // namespace AH
