#pragma once

#include <cstdint>
#include <exception>
#include <memory>
#include <string>
#include <vector>

#include <arrow/api.h>
#include <arrow/compute/api.h>
#include <arrow_clickhouse_types.h>

namespace AH
{

enum class EOperation
{
    Unspecified = 0,
    Constant,
    //
    CastBoolean,
    CastInt8,
    CastInt16,
    CastInt32,
    CastInt64,
    CastUInt8,
    CastUInt16,
    CastUInt32,
    CastUInt64,
    CastFloat,
    CastDouble,
    CastBinary,
    CastFixedSizeBinary,
    CastString,
    CastTimestamp,
    //
    IsValid,
    IsNull,
    //
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
    //
    Invert,
    And,
    Or,
    Xor,
    //
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    Abs,
    Negate,
    AddNotNull,
    SubtractNotNull,
    MultiplyNotNull,
    DivideNotNull,
    //
    BinaryLength,
    MatchSubstring,
    MatchLike,
    StartsWith,
    EndsWith,
    //
    Floor,
    Ceil,
    Trunc,
    Round,
};

enum class EAggregate
{
    Unspecified = 0,
    Some = 1,
    Count = 2,
    Min = 3,
    Max = 4,
    Sum = 5,
};

const char * getFunctionName(EOperation op);
const char * getFunctionName(EAggregate op);
const char * getHouseFunctionName(EAggregate op);

inline const char * getHouseGroupByName()
{
    return "ch.group_by";
}

EOperation validateOperation(EOperation op, uint32_t argsSize);

class Assign
{
public:
    Assign(const std::string & name_, EOperation op, std::vector<std::string> && args)
        : name(name_), operation(validateOperation(op, static_cast<uint32_t>(args.size()))), arguments(std::move(args))
    {
    }

    Assign(
        const std::string & name_,
        EOperation op,
        std::vector<std::string> && args,
        std::shared_ptr<arrow::compute::FunctionOptions> funcOpts)
        : name(name_)
        , operation(validateOperation(op, static_cast<uint32_t>(args.size())))
        , arguments(std::move(args))
        , funcOpts(std::move(funcOpts))
    {
    }

    explicit Assign(const std::string & name_, bool value)
        : name(name_), operation(EOperation::Constant), constant(std::make_shared<arrow::BooleanScalar>(value))
    {
    }
    explicit Assign(const std::string & name_, int32_t value)
        : name(name_), operation(EOperation::Constant), constant(std::make_shared<arrow::Int32Scalar>(value))
    {
    }
    explicit Assign(const std::string & name_, uint32_t value)
        : name(name_), operation(EOperation::Constant), constant(std::make_shared<arrow::UInt32Scalar>(value))
    {
    }
    explicit Assign(const std::string & name_, int64_t value)
        : name(name_), operation(EOperation::Constant), constant(std::make_shared<arrow::Int64Scalar>(value))
    {
    }
    explicit Assign(const std::string & name_, uint64_t value)
        : name(name_), operation(EOperation::Constant), constant(std::make_shared<arrow::UInt64Scalar>(value))
    {
    }
    explicit Assign(const std::string & name_, float value)
        : name(name_), operation(EOperation::Constant), constant(std::make_shared<arrow::FloatScalar>(value))
    {
    }
    explicit Assign(const std::string & name_, double value)
        : name(name_), operation(EOperation::Constant), constant(std::make_shared<arrow::DoubleScalar>(value))
    {
    }
    explicit Assign(const std::string & name_, const std::string & value)
        : name(name_), operation(EOperation::Constant), constant(std::make_shared<arrow::StringScalar>(value))
    {
    }
    Assign(const std::string & name_, const std::shared_ptr<arrow::Scalar> & value)
        : name(name_), operation(EOperation::Constant), constant(value)
    {
    }

    bool IsConstant() const { return operation == EOperation::Constant; }
    bool IsOk() const { return operation != EOperation::Unspecified; }
    EOperation GetOperation() const { return operation; }
    const std::vector<std::string> & GetArguments() const { return arguments; }
    std::shared_ptr<arrow::Scalar> GetConstant() const { return constant; }
    const std::string & GetName() const { return name; }
    const arrow::compute::FunctionOptions * GetFunctionOptions() const { return funcOpts.get(); }

private:
    std::string name;
    EOperation operation{EOperation::Unspecified};
    std::vector<std::string> arguments;
    std::shared_ptr<arrow::Scalar> constant;
    std::shared_ptr<arrow::compute::FunctionOptions> funcOpts;
};

class AggregateAssign
{
public:
    AggregateAssign(const std::string & name_, EAggregate op = EAggregate::Unspecified) : name(name_), operation(op)
    {
    }

    AggregateAssign(const std::string & name_, EAggregate op, std::string && arg)
        : name(name_), operation(op), arguments({std::move(arg)})
    {
    }

    bool IsOk() const { return operation != EAggregate::Unspecified; }
    EAggregate GetOperation() const { return operation; }
    const std::vector<std::string> & GetArguments() const { return arguments; }
    std::vector<std::string> & MutableArguments() { return arguments; }
    const std::string & GetName() const { return name; }
    const arrow::compute::ScalarAggregateOptions & GetAggregateOptions() const { return scalarOpts; }

private:
    std::string name;
    EAggregate operation{EAggregate::Unspecified};
    std::vector<std::string> arguments;
    arrow::compute::ScalarAggregateOptions scalarOpts;
};

/// Group of commands that finishes with projection. Steps add locality for
/// columns: a column is either an input of the step or defined earlier in the
/// same step. Filters from one step are combined into a single pass.
struct ProgramStep
{
    std::vector<Assign> assignes;
    std::vector<std::string> filters;
    std::vector<AggregateAssign> groupBy;
    std::vector<std::string> groupByKeys;
    std::vector<std::string> projection;

    struct DatumBatch
    {
        Header Schema;
        std::vector<arrow::Datum> Datums;
        int64_t Rows = 0;

        arrow::Status AddColumn(const std::string & name, arrow::Datum && column);
        arrow::Result<arrow::Datum> GetColumnByName(const std::string & name) const;
        Block ToRecordBatch() const;
        static std::shared_ptr<DatumBatch> FromRecordBatch(const Block & batch);
    };

    bool empty() const
    {
        return assignes.empty() && filters.empty() && projection.empty() && groupBy.empty() && groupByKeys.empty();
    }

    arrow::Status apply(Block & batch, arrow::compute::ExecContext * ctx = nullptr) const;

    arrow::Status applyAssignes(DatumBatch & batch, arrow::compute::ExecContext * ctx) const;
    arrow::Status applyAggregates(DatumBatch & batch, arrow::compute::ExecContext * ctx) const;
    arrow::Status applyFilters(DatumBatch & batch) const;
    arrow::Status applyProjection(Block & batch) const;
    arrow::Status applyProjection(DatumBatch & batch) const;
};

struct Program
{
    std::vector<std::shared_ptr<ProgramStep>> steps;

    Program() = default;
    explicit Program(std::vector<std::shared_ptr<ProgramStep>> && steps_) : steps(std::move(steps_)) {}

    arrow::Status applyTo(Block & batch, arrow::compute::ExecContext * ctx = nullptr) const
    {
        try
        {
            for (const auto & step : steps)
            {
                auto status = step->apply(batch, ctx);
                if (!status.ok())
                    return status;
            }
        }
        catch (const std::exception & ex)
        {
            return arrow::Status::Invalid(ex.what());
        }
        return arrow::Status::OK();
    }
};

inline arrow::Status applyProgram(Block & batch, const Program & program, arrow::compute::ExecContext * ctx = nullptr)
{
    return program.applyTo(batch, ctx);
}

}
