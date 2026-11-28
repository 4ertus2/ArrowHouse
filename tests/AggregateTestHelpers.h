#pragma once

#include <memory>
#include <string>
#include <vector>

#include <AggregateFunctions/AggregateFunctionAvg.h>
#include <AggregateFunctions/AggregateFunctionCount.h>
#include <AggregateFunctions/AggregateFunctionCountDistinct.h>
#include <AggregateFunctions/AggregateFunctionMinMaxAny.h>
#include <AggregateFunctions/AggregateFunctionSum.h>
#include <Aggregator.h>
#include <DataStreams/AggregatingBlockInputStream.h>
#include <DataStreams/IBlockInputStream.h>
#include <DataStreams/MergingAggregatedBlockInputStream.h>

#include <arrow/api.h>
#include <arrow/compute/api.h>

namespace AH
{

inline void RegisterAggregates()
{
    static bool registered = false;
    if (registered)
        return;
    registered = true;

    auto * registry = arrow::compute::GetFunctionRegistry();
    registry->AddFunction(std::make_shared<AH::WrappedCount>("ch.count")).ok();
    registry->AddFunction(std::make_shared<AH::WrappedMin>("ch.min")).ok();
    registry->AddFunction(std::make_shared<AH::WrappedMax>("ch.max")).ok();
    registry->AddFunction(std::make_shared<AH::WrappedAny>("ch.any")).ok();
    registry->AddFunction(std::make_shared<AH::WrappedSum>("ch.sum")).ok();
    registry->AddFunction(std::make_shared<AH::WrappedAvg>("ch.avg")).ok();
    registry->AddFunction(std::make_shared<AH::WrappedCountDistinct>("ch.count_distinct")).ok();
}

inline AggregateDescription MakeCountDescription(const std::string & column_name = "cnt")
{
    auto func = arrow::compute::GetFunctionRegistry()->GetFunction("ch.count");
    auto wrapped = std::static_pointer_cast<ArrowAggregateFunctionWrapper>(*func);

    DataTypes empty_list_of_types;
    return AggregateDescription{.function = wrapped->getHouseFunction(empty_list_of_types), .column_name = column_name};
}

inline AggregateDescription MakeMinMaxAnyDescription(
    const std::string & agg_name,
    DataTypePtr data_type,
    uint32_t column_id,
    const std::string & column_name = {})
{
    auto func = arrow::compute::GetFunctionRegistry()->GetFunction(agg_name);
    auto wrapped = std::static_pointer_cast<ArrowAggregateFunctionWrapper>(*func);

    DataTypes list_of_types = {data_type};
    return AggregateDescription{
        .function = wrapped->getHouseFunction(list_of_types),
        .arguments = {column_id},
        .column_name = column_name.empty() ? "res_" + agg_name : column_name};
}

inline AggregateDescription MakeSumDescription(
    DataTypePtr data_type,
    uint32_t column_id,
    const std::string & column_name = "res_sum")
{
    auto func = arrow::compute::GetFunctionRegistry()->GetFunction("ch.sum");
    auto wrapped = std::static_pointer_cast<ArrowAggregateFunctionWrapper>(*func);

    DataTypes list_of_types = {data_type};
    return AggregateDescription{
        .function = wrapped->getHouseFunction(list_of_types), .arguments = {column_id}, .column_name = column_name};
}

inline AggregateDescription MakeAvgDescription(
    DataTypePtr data_type,
    uint32_t column_id,
    const std::string & column_name = "res_avg")
{
    auto func = arrow::compute::GetFunctionRegistry()->GetFunction("ch.avg");
    auto wrapped = std::static_pointer_cast<ArrowAggregateFunctionWrapper>(*func);

    DataTypes list_of_types = {data_type};
    return AggregateDescription{
        .function = wrapped->getHouseFunction(list_of_types), .arguments = {column_id}, .column_name = column_name};
}

inline AggregateDescription MakeCountDistinctDescription(DataTypePtr data_type, uint32_t column_id, const std::string & column_name)
{
    auto func = arrow::compute::GetFunctionRegistry()->GetFunction("ch.count_distinct");
    auto wrapped = std::static_pointer_cast<ArrowAggregateFunctionWrapper>(*func);

    DataTypes list_of_types = {std::move(data_type)};
    return AggregateDescription{
        .function = wrapped->getHouseFunction(list_of_types), .arguments = {column_id}, .column_name = column_name};
}

inline InputStreamPtr
MakeAggregatingStream(const InputStreamPtr & stream, const ColumnNumbers & agg_keys, const AggregateDescriptions & aggregate_descriptions)
{
    Header src_header = IBlockInputStream::getHeader(stream);
    Aggregator::Params agg_params(false, src_header, agg_keys, aggregate_descriptions, false);
    InputStreamPtr agg_stream = std::make_shared<AggregatingBlockInputStream>(stream, agg_params, false);

    ColumnNumbers merge_keys;
    {
        Header agg_header = IBlockInputStream::getHeader(agg_stream);
        for (const auto & key : agg_keys)
            merge_keys.push_back(agg_header->GetFieldIndex(src_header->field(key)->name()));
    }

    Aggregator::Params merge_params(true, IBlockInputStream::getHeader(agg_stream), merge_keys, aggregate_descriptions, false);
    return std::make_shared<MergingAggregatedBlockInputStream>(agg_stream, merge_params, true);
}

} // namespace AH
