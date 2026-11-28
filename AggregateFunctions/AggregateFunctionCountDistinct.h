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
#include <type_traits>
#include <unordered_set>

namespace AH
{

using CountDistinctTypeIds = arrow::TypeIdList<
    arrow::Type::BOOL,
    arrow::Type::UINT8,
    arrow::Type::INT8,
    arrow::Type::UINT16,
    arrow::Type::INT16,
    arrow::Type::UINT32,
    arrow::Type::INT32,
    arrow::Type::UINT64,
    arrow::Type::INT64,
    arrow::Type::STRING,
    arrow::Type::BINARY,
    arrow::Type::FIXED_SIZE_BINARY>;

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

        auto value = scalarFromGetScalar(scalar);
        if (!value)
            return;
#ifdef AH_USE_NANOARROW
        if (!value->type())
            return;
        auto value_type_id = value->type()->id();
#else
        if (!value->type)
            return;
        auto value_type_id = value->type->id();
#endif

        arrow::dispatchTypeOr(
            value_type_id,
            CountDistinctTypeIds{},
            [] {},
            [&](auto traits) {
                using Traits = decltype(traits);
                if constexpr (
                    Traits::id == arrow::Type::STRING || Traits::id == arrow::Type::BINARY
                    || Traits::id == arrow::Type::FIXED_SIZE_BINARY)
                {
#ifdef AH_USE_NANOARROW
                    auto typed = std::dynamic_pointer_cast<arrow::StringLikeScalar>(value);
                    if (typed)
                        data(place).strings.insert(typed->value);
#else
                    if (auto typed = std::dynamic_pointer_cast<arrow::StringScalar>(value))
                        data(place).strings.insert(typed->value->ToString());
                    else if (auto typed = std::dynamic_pointer_cast<arrow::BinaryScalar>(value))
                        data(place).strings.insert(typed->value->ToString());
#endif
                }
                else
                {
                    using ArrowType = typename Traits::Type;
                    using CType = typename arrow::TypeTraits<ArrowType>::CType;
#ifdef AH_USE_NANOARROW
                    using ScalarType = arrow::NumericScalar<ArrowType>;
#else
                    using ScalarType = typename arrow::TypeTraits<ArrowType>::ScalarType;
#endif
                    auto typed = std::dynamic_pointer_cast<ScalarType>(value);
                    if (!typed)
                        return;

                    if constexpr (std::is_signed_v<CType>)
                        data(place).signed_numbers.insert(static_cast<Int64>(typed->value));
                    else
                        data(place).numbers.insert(static_cast<UInt64>(typed->value));
                }
            });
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

        return arrow::dispatchTypeOr(
            argument_types[0]->id(),
            CountDistinctTypeIds{},
            []() -> AggregateFunctionPtr { return {}; },
            [&](auto) -> AggregateFunctionPtr {
                return std::make_shared<AggregateFunctionCountDistinct>(argument_types);
            });
    }
};

} // namespace AH
