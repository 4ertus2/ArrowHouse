#include <cstdint>
#include <initializer_list>
#include <memory>
#include <optional>
#include <vector>

#include <gtest/gtest.h>

#include <AggregateFunctions/AggregateFunctionCount.h>
#include <AggregateFunctions/AggregateFunctionMinMaxAny.h>
#include <AggregateFunctions/AggregateFunctionSum.h>
#include <AggregateFunctions/AggregateFunctionWrapper.h>
#include <SsaProgram.h>

namespace AH
{

void RegisterSsaFunctions()
{
    static bool registered = false;
    if (registered)
        return;
    registered = true;

    auto * registry = arrow::compute::GetFunctionRegistry();
    registry->AddFunction(std::make_shared<WrappedAny>(getHouseFunctionName(EAggregate::Some))).ok();
    registry->AddFunction(std::make_shared<WrappedCount>(getHouseFunctionName(EAggregate::Count))).ok();
    registry->AddFunction(std::make_shared<WrappedMin>(getHouseFunctionName(EAggregate::Min))).ok();
    registry->AddFunction(std::make_shared<WrappedMax>(getHouseFunctionName(EAggregate::Max))).ok();
    registry->AddFunction(std::make_shared<WrappedSum>(getHouseFunctionName(EAggregate::Sum))).ok();
    registry->AddFunction(std::make_shared<ArrowGroupBy>(getHouseGroupByName())).ok();
}

}

namespace
{

using namespace AH;

arrow::ArrayPtr MakeInt16(std::initializer_list<int16_t> values)
{
    arrow::Int16Builder builder;
    for (auto value : values)
        EXPECT_TRUE(builder.Append(value).ok());
    return *builder.Finish();
}

arrow::ArrayPtr MakeNullableInt16(std::initializer_list<std::optional<int16_t>> values)
{
    arrow::Int16Builder builder;
    for (const auto & value : values)
    {
        if (value)
            EXPECT_TRUE(builder.Append(*value).ok());
        else
            EXPECT_TRUE(builder.AppendNull().ok());
    }
    return *builder.Finish();
}

arrow::ArrayPtr MakeUInt32(std::initializer_list<uint32_t> values)
{
    arrow::UInt32Builder builder;
    for (auto value : values)
        EXPECT_TRUE(builder.Append(value).ok());
    return *builder.Finish();
}

arrow::ArrayPtr MakeBoolean(std::initializer_list<bool> values)
{
    arrow::BooleanBuilder builder;
    for (bool value : values)
        EXPECT_TRUE(builder.Append(value ? 1 : 0).ok());
    return *builder.Finish();
}

Block MakeBlock(arrow::FieldVector fields, arrow::ArrayVector columns)
{
    const auto rows = columns.front()->length();
    return arrow::RecordBatch::Make(std::make_shared<arrow::Schema>(std::move(fields)), rows, std::move(columns));
}

Program MakeProgram(std::shared_ptr<ProgramStep> step)
{
    return Program(std::vector<std::shared_ptr<ProgramStep>>{std::move(step)});
}

}

TEST(SsaProgram, AssignConstantAndProject)
{
    RegisterSsaFunctions();

    auto batch = MakeBlock(
        {std::make_shared<arrow::Field>("x", arrow::int16())},
        {MakeInt16({1, 2, 3, 4})});

    auto step = std::make_shared<ProgramStep>();
    step->assignes = {Assign("k", int64_t(7))};
    step->projection = {"x", "k"};

    auto status = applyProgram(batch, MakeProgram(step));
    ASSERT_TRUE(status.ok()) << status.ToString();
    ASSERT_EQ(batch->num_rows(), 4);
    ASSERT_EQ(batch->num_columns(), 2);

    auto & k = static_cast<const arrow::Int64Array &>(*batch->column(1));
    for (int64_t i = 0; i < k.length(); ++i)
        EXPECT_EQ(k.Value(i), 7);
}

TEST(SsaProgram, AggregatesWithoutKeys)
{
    RegisterSsaFunctions();

    auto batch = MakeBlock(
        {
            std::make_shared<arrow::Field>("x", arrow::int16()),
            std::make_shared<arrow::Field>("y", arrow::uint32()),
        },
        {MakeInt16({1, -2, 3}), MakeUInt32({2, 3, 4})});

    auto step = std::make_shared<ProgramStep>();
    step->groupBy = {
        AggregateAssign("sum_x", EAggregate::Sum, {"x"}),
        AggregateAssign("min_x", EAggregate::Min, {"x"}),
        AggregateAssign("max_y", EAggregate::Max, {"y"}),
        AggregateAssign("cnt", EAggregate::Count, {"x"}),
    };

    auto status = applyProgram(batch, MakeProgram(step));
    ASSERT_TRUE(status.ok()) << status.ToString();
    ASSERT_EQ(batch->num_rows(), 1);
    ASSERT_EQ(batch->num_columns(), 4);

    EXPECT_EQ(static_cast<const arrow::Int64Array &>(*batch->column(0)).Value(0), 2);
    EXPECT_EQ(static_cast<const arrow::Int16Array &>(*batch->column(1)).Value(0), -2);
    EXPECT_EQ(static_cast<const arrow::UInt32Array &>(*batch->column(2)).Value(0), 4);
    EXPECT_EQ(static_cast<const arrow::UInt64Array &>(*batch->column(3)).Value(0), 3);
}

TEST(SsaProgram, GroupByOneKey)
{
    RegisterSsaFunctions();

    auto batch = MakeBlock(
        {
            std::make_shared<arrow::Field>("x", arrow::int16()),
            std::make_shared<arrow::Field>("y", arrow::uint32()),
        },
        {MakeInt16({-1, 0, -1, 0}), MakeUInt32({1, 2, 3, 4})});

    auto step = std::make_shared<ProgramStep>();
    step->groupBy = {
        AggregateAssign("sum_x", EAggregate::Sum, {"x"}),
        AggregateAssign("sum_y", EAggregate::Sum, {"y"}),
    };
    step->groupByKeys = {"x"};

    auto status = applyProgram(batch, MakeProgram(step));
    ASSERT_TRUE(status.ok()) << status.ToString();
    ASSERT_EQ(batch->num_rows(), 2);
    ASSERT_EQ(batch->num_columns(), 3);

    auto & key = static_cast<const arrow::Int16Array &>(*batch->column(2));
    auto & sumX = static_cast<const arrow::Int64Array &>(*batch->column(0));
    auto & sumY = static_cast<const arrow::UInt64Array &>(*batch->column(1));
    for (int64_t row = 0; row < batch->num_rows(); ++row)
    {
        if (key.Value(row) == -1)
        {
            EXPECT_EQ(sumX.Value(row), -2);
            EXPECT_EQ(sumY.Value(row), 4);
        }
        else
        {
            EXPECT_EQ(key.Value(row), 0);
            EXPECT_EQ(sumX.Value(row), 0);
            EXPECT_EQ(sumY.Value(row), 6);
        }
    }
}

TEST(SsaProgram, GroupByTwoKeys)
{
    RegisterSsaFunctions();

    auto batch = MakeBlock(
        {
            std::make_shared<arrow::Field>("x", arrow::int16()),
            std::make_shared<arrow::Field>("y", arrow::uint32()),
        },
        {MakeInt16({1, 1, 2}), MakeUInt32({10, 20, 30})});

    auto step = std::make_shared<ProgramStep>();
    step->groupBy = {AggregateAssign("sum_y", EAggregate::Sum, {"y"})};
    step->groupByKeys = {"x", "y"};
    step->projection = {"x", "y", "sum_y"};

    auto status = applyProgram(batch, MakeProgram(step));
    ASSERT_TRUE(status.ok()) << status.ToString();
    ASSERT_EQ(batch->num_rows(), 3);
    ASSERT_EQ(batch->num_columns(), 3);

    auto & x = static_cast<const arrow::Int16Array &>(*batch->column(0));
    auto & y = static_cast<const arrow::UInt32Array &>(*batch->column(1));
    auto & sumY = static_cast<const arrow::UInt64Array &>(*batch->column(2));
    /// GROUP BY does not promise input order; each (x, y) pair is its own group.
    for (int64_t row = 0; row < batch->num_rows(); ++row)
    {
        EXPECT_TRUE(x.Value(row) == 1 || x.Value(row) == 2);
        EXPECT_EQ(sumY.Value(row), y.Value(row));
    }
}

TEST(SsaProgram, GroupByNullableKey)
{
    RegisterSsaFunctions();

    auto batch = MakeBlock(
        {
            std::make_shared<arrow::Field>("x", arrow::int16()),
            std::make_shared<arrow::Field>("y", arrow::uint32()),
        },
        {MakeNullableInt16({1, std::nullopt, 1}), MakeUInt32({5, 6, 7})});

    auto step = std::make_shared<ProgramStep>();
    step->groupBy = {AggregateAssign("sum_y", EAggregate::Sum, {"y"})};
    step->groupByKeys = {"x"};

    auto status = applyProgram(batch, MakeProgram(step));
    ASSERT_TRUE(status.ok()) << status.ToString();
    ASSERT_EQ(batch->num_rows(), 2);
    ASSERT_EQ(batch->num_columns(), 2);

    auto & key = static_cast<const arrow::Int16Array &>(*batch->column(1));
    auto & sumY = static_cast<const arrow::UInt64Array &>(*batch->column(0));
    for (int64_t row = 0; row < batch->num_rows(); ++row)
    {
        if (key.IsNull(row))
            EXPECT_EQ(sumY.Value(row), 6);
        else
        {
            EXPECT_EQ(key.Value(row), 1);
            EXPECT_EQ(sumY.Value(row), 12);
        }
    }
}

TEST(SsaProgram, FiltersBooleanColumn)
{
    RegisterSsaFunctions();

    auto batch = MakeBlock(
        {
            std::make_shared<arrow::Field>("x", arrow::int16()),
            std::make_shared<arrow::Field>("keep", arrow::boolean()),
        },
        {MakeInt16({1, 2, 3, 4}), MakeBoolean({true, false, false, true})});

    auto step = std::make_shared<ProgramStep>();
    step->filters = {"keep"};
    step->projection = {"x"};

    auto status = applyProgram(batch, MakeProgram(step));
    ASSERT_TRUE(status.ok()) << status.ToString();
    ASSERT_EQ(batch->num_rows(), 2);
    ASSERT_EQ(batch->num_columns(), 1);

    auto & x = static_cast<const arrow::Int16Array &>(*batch->column(0));
    EXPECT_EQ(x.Value(0), 1);
    EXPECT_EQ(x.Value(1), 4);
}

int main(int argc, char ** argv)
{
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
