#include <algorithm>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include <Common/projection.h>
#include <SsaProgram.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include <arrow/api.h>
#include <arrow/compute/api.h>

namespace
{

arrow::DataTypePtr DatumType(const arrow::Datum & datum)
{
    if (datum.is_scalar())
        return datum.scalar() ? datum.scalar()->type() : nullptr;
    if (datum.is_array())
    {
        auto array = datum.make_array();
        return array ? array->type() : nullptr;
    }
    return nullptr;
}

int64_t DatumLength(const arrow::Datum & datum)
{
    if (datum.is_scalar())
        return 1;
    if (datum.is_array() && datum.mutable_array())
        return datum.mutable_array()->length;
    return -1;
}

std::vector<bool> CombineFilters(std::vector<bool> && lhs, std::vector<bool> && rhs)
{
    if (lhs.empty())
        return rhs;
    if (rhs.empty())
        return lhs;
    if (lhs.size() != rhs.size())
        return {};

    for (size_t i = 0; i < lhs.size(); ++i)
        lhs[i] = lhs[i] && rhs[i];
    return lhs;
}

template <typename Builder, typename Getter>
arrow::Result<arrow::ArrayPtr> FilterWithBuilder(
    const arrow::ArrayPtr & column,
    const std::vector<bool> & bits,
    Getter && getValue)
{
    Builder builder;
    for (size_t i = 0; i < bits.size(); ++i)
    {
        if (!bits[i])
            continue;
        if (column->IsNull(static_cast<int64_t>(i)))
        {
            auto status = builder.AppendNull();
            if (!status.ok())
                return status;
        }
        else
        {
            auto status = builder.Append(getValue(static_cast<int64_t>(i)));
            if (!status.ok())
                return status;
        }
    }
    return builder.Finish();
}

template <typename Builder, typename Getter>
arrow::Result<arrow::ArrayPtr> FilterWithTypedBuilder(
    const arrow::DataTypePtr & type,
    const arrow::ArrayPtr & column,
    const std::vector<bool> & bits,
    Getter && getValue)
{
    Builder builder(type);
    for (size_t i = 0; i < bits.size(); ++i)
    {
        if (!bits[i])
            continue;
        if (column->IsNull(static_cast<int64_t>(i)))
        {
            auto status = builder.AppendNull();
            if (!status.ok())
                return status;
        }
        else
        {
            auto status = builder.Append(getValue(static_cast<int64_t>(i)));
            if (!status.ok())
                return status;
        }
    }
    return builder.Finish();
}

/// Small in-tree replacement for arrow::compute::Filter: the nanoarrow shim
/// deliberately does not ship compute kernels, but SSA steps still need to
/// filter boolean columns.
arrow::Result<arrow::ArrayPtr> FilterArray(const arrow::ArrayPtr & column, const std::vector<bool> & bits)
{
    if (!column)
        return arrow::Status::Invalid("FilterArray: null column");
    if (static_cast<size_t>(column->length()) != bits.size())
        return arrow::Status::Invalid("FilterArray: filter length does not match column");

#define AH_FILTER_NUMERIC(TYPE, ARRAY_TYPE, BUILDER_TYPE)                                                      \
    case arrow::Type::TYPE:                                                                                    \
    {                                                                                                          \
        const auto & typed = static_cast<const arrow::ARRAY_TYPE &>(*column);                                  \
        return FilterWithBuilder<arrow::BUILDER_TYPE>(column, bits, [&](int64_t i) { return typed.Value(i); }); \
    }

    switch (column->type()->id())
    {
        AH_FILTER_NUMERIC(BOOL, BooleanArray, BooleanBuilder)
        AH_FILTER_NUMERIC(INT8, Int8Array, Int8Builder)
        AH_FILTER_NUMERIC(UINT8, UInt8Array, UInt8Builder)
        AH_FILTER_NUMERIC(INT16, Int16Array, Int16Builder)
        AH_FILTER_NUMERIC(UINT16, UInt16Array, UInt16Builder)
        AH_FILTER_NUMERIC(INT32, Int32Array, Int32Builder)
        AH_FILTER_NUMERIC(UINT32, UInt32Array, UInt32Builder)
        AH_FILTER_NUMERIC(INT64, Int64Array, Int64Builder)
        AH_FILTER_NUMERIC(UINT64, UInt64Array, UInt64Builder)
        AH_FILTER_NUMERIC(FLOAT, FloatArray, FloatBuilder)
        AH_FILTER_NUMERIC(DOUBLE, DoubleArray, DoubleBuilder)

        case arrow::Type::TIMESTAMP:
        {
            const auto & typed = static_cast<const arrow::TimestampArray &>(*column);
            return FilterWithTypedBuilder<arrow::TimestampBuilder>(
                column->type(), column, bits, [&](int64_t i) { return typed.Value(i); });
        }
        case arrow::Type::DURATION:
        {
            const auto & typed = static_cast<const arrow::DurationArray &>(*column);
            return FilterWithTypedBuilder<arrow::DurationBuilder>(
                column->type(), column, bits, [&](int64_t i) { return typed.Value(i); });
        }
        case arrow::Type::STRING:
        {
            const auto & typed = static_cast<const arrow::StringArray &>(*column);
            return FilterWithBuilder<arrow::StringBuilder>(
                column, bits, [&](int64_t i) { return typed.GetView(i); });
        }
        case arrow::Type::BINARY:
        {
            const auto & typed = static_cast<const arrow::BinaryArray &>(*column);
            return FilterWithBuilder<arrow::BinaryBuilder>(
                column, bits, [&](int64_t i) { return typed.GetView(i); });
        }
        case arrow::Type::FIXED_SIZE_BINARY:
        {
            const auto & typed = static_cast<const arrow::FixedSizeBinaryArray &>(*column);
            return FilterWithTypedBuilder<arrow::FixedSizeBinaryTypedBuilder>(
                column->type(), column, bits, [&](int64_t i) { return typed.GetView(i); });
        }
        case arrow::Type::DECIMAL:
        {
            const auto & typed = static_cast<const arrow::DecimalArray &>(*column);
            return FilterWithTypedBuilder<arrow::DecimalTypedBuilder>(
                column->type(), column, bits, [&](int64_t i) { return typed.GetView(i); });
        }
        default:
            return arrow::Status::NotImplemented("FilterArray for type " + column->type()->ToString());
    }

#undef AH_FILTER_NUMERIC
}

}

namespace AH
{

const char * getFunctionName(EOperation op)
{
    switch (op)
    {
        case EOperation::CastBoolean:
        case EOperation::CastInt8:
        case EOperation::CastInt16:
        case EOperation::CastInt32:
        case EOperation::CastInt64:
        case EOperation::CastUInt8:
        case EOperation::CastUInt16:
        case EOperation::CastUInt32:
        case EOperation::CastUInt64:
        case EOperation::CastFloat:
        case EOperation::CastDouble:
        case EOperation::CastBinary:
        case EOperation::CastFixedSizeBinary:
        case EOperation::CastString:
        case EOperation::CastTimestamp:
            return "cast";

        case EOperation::IsValid:
            return "is_valid";
        case EOperation::IsNull:
            return "is_null";

        case EOperation::Equal:
            return "equal";
        case EOperation::NotEqual:
            return "not_equal";
        case EOperation::Less:
            return "less";
        case EOperation::LessEqual:
            return "less_equal";
        case EOperation::Greater:
            return "greater";
        case EOperation::GreaterEqual:
            return "greater_equal";

        case EOperation::Invert:
            return "invert";
        case EOperation::And:
            return "and";
        case EOperation::Or:
            return "or";
        case EOperation::Xor:
            return "xor";

        case EOperation::Add:
            return "add";
        case EOperation::Subtract:
            return "subtract";
        case EOperation::Multiply:
            return "multiply";
        case EOperation::Divide:
            return "divide";
        case EOperation::Modulo:
            return "modulo";
        case EOperation::Abs:
            return "abs";
        case EOperation::Negate:
            return "negate";
        case EOperation::AddNotNull:
            return "add_checked";
        case EOperation::SubtractNotNull:
            return "subtract_checked";
        case EOperation::MultiplyNotNull:
            return "multiply_checked";
        case EOperation::DivideNotNull:
            return "divide_checked";

        case EOperation::BinaryLength:
            return "binary_length";
        case EOperation::MatchSubstring:
            return "match_substring";
        case EOperation::MatchLike:
            return "match_like";
        case EOperation::StartsWith:
            return "starts_with";
        case EOperation::EndsWith:
            return "ends_with";

        case EOperation::Floor:
            return "floor";
        case EOperation::Ceil:
            return "ceil";
        case EOperation::Trunc:
            return "trunc";
        case EOperation::Round:
            return "round";

        default:
            break;
    }
    return "";
}

EOperation validateOperation(EOperation op, uint32_t argsSize)
{
    switch (op)
    {
        case EOperation::Equal:
        case EOperation::NotEqual:
        case EOperation::Less:
        case EOperation::LessEqual:
        case EOperation::Greater:
        case EOperation::GreaterEqual:
        case EOperation::And:
        case EOperation::Or:
        case EOperation::Xor:
        case EOperation::Add:
        case EOperation::Subtract:
        case EOperation::Multiply:
        case EOperation::Divide:
        case EOperation::Modulo:
        case EOperation::AddNotNull:
        case EOperation::SubtractNotNull:
        case EOperation::MultiplyNotNull:
        case EOperation::DivideNotNull:
            return argsSize == 2 ? op : EOperation::Unspecified;

        case EOperation::CastBoolean:
        case EOperation::CastInt8:
        case EOperation::CastInt16:
        case EOperation::CastInt32:
        case EOperation::CastInt64:
        case EOperation::CastUInt8:
        case EOperation::CastUInt16:
        case EOperation::CastUInt32:
        case EOperation::CastUInt64:
        case EOperation::CastFloat:
        case EOperation::CastDouble:
        case EOperation::CastBinary:
        case EOperation::CastFixedSizeBinary:
        case EOperation::CastString:
        case EOperation::CastTimestamp:
        case EOperation::IsValid:
        case EOperation::IsNull:
        case EOperation::BinaryLength:
        case EOperation::Invert:
        case EOperation::Abs:
        case EOperation::Negate:
        case EOperation::StartsWith:
        case EOperation::EndsWith:
        case EOperation::MatchSubstring:
        case EOperation::MatchLike:
            return argsSize == 1 ? op : EOperation::Unspecified;

        case EOperation::Floor:
        case EOperation::Ceil:
        case EOperation::Trunc:
        case EOperation::Round:
            return op;

        default:
            return EOperation::Unspecified;
    }
}

const char * getFunctionName(EAggregate op)
{
    switch (op)
    {
        case EAggregate::Count:
            return "count";
        case EAggregate::Min:
        case EAggregate::Max:
            return "min_max";
        case EAggregate::Sum:
            return "sum";
        default:
            break;
    }
    return "";
}

const char * getHouseFunctionName(EAggregate op)
{
    switch (op)
    {
        case EAggregate::Some:
            return "ch.any";
        case EAggregate::Count:
            return "ch.count";
        case EAggregate::Min:
            return "ch.min";
        case EAggregate::Max:
            return "ch.max";
        case EAggregate::Sum:
            return "ch.sum";
        default:
            break;
    }
    return "";
}

namespace
{

AggFunctionId GetHouseFunction(EAggregate op)
{
    switch (op)
    {
        case EAggregate::Some:
            return AggFunctionId::AGG_ANY;
        case EAggregate::Count:
            return AggFunctionId::AGG_COUNT;
        case EAggregate::Min:
            return AggFunctionId::AGG_MIN;
        case EAggregate::Max:
            return AggFunctionId::AGG_MAX;
        case EAggregate::Sum:
            return AggFunctionId::AGG_SUM;
        default:
            break;
    }
    return AggFunctionId::AGG_UNSPECIFIED;
}

template <bool houseFunction, typename TOpId, typename TOptions>
arrow::Result<arrow::Datum> CallFunctionById(
    TOpId funcId,
    const std::vector<std::string> & args,
    const TOptions * funcOpts,
    const ProgramStep::DatumBatch & batch,
    arrow::compute::ExecContext * ctx)
{
    std::vector<arrow::Datum> arguments;
    arguments.reserve(args.size());
    for (const auto & columnName : args)
    {
        auto column = batch.GetColumnByName(columnName);
        if (!column.ok())
            return column.status();
        arguments.push_back(*column);
    }

    const char * name = nullptr;
    if constexpr (houseFunction)
        name = getHouseFunctionName(funcId);
    else
        name = getFunctionName(funcId);
    return arrow::compute::CallFunction(name, arguments, funcOpts, ctx);
}

arrow::Result<arrow::Datum> CallFunctionByAssign(
    const Assign & assign,
    const ProgramStep::DatumBatch & batch,
    arrow::compute::ExecContext * ctx)
{
    return CallFunctionById<false>(assign.GetOperation(), assign.GetArguments(), assign.GetFunctionOptions(), batch, ctx);
}

arrow::Result<arrow::Datum> CallFunctionByAssign(
    const AggregateAssign & assign,
    const ProgramStep::DatumBatch & batch,
    arrow::compute::ExecContext * ctx)
{
    return CallFunctionById<false>(assign.GetOperation(), assign.GetArguments(), &assign.GetAggregateOptions(), batch, ctx);
}

arrow::Result<arrow::Datum> CallHouseFunctionByAssign(
    const AggregateAssign & assign,
    const ProgramStep::DatumBatch & batch,
    arrow::compute::ExecContext * ctx)
{
    return CallFunctionById<true>(assign.GetOperation(), assign.GetArguments(), &assign.GetAggregateOptions(), batch, ctx);
}

GroupByOptions::Assign GetGroupByAssign(const AggregateAssign & assign)
{
    GroupByOptions::Assign descr;
    descr.function = GetHouseFunction(assign.GetOperation());
    descr.result_column = assign.GetName();
    descr.arguments = assign.GetArguments();
    return descr;
}

}

arrow::Status ProgramStep::DatumBatch::AddColumn(const std::string & name, arrow::Datum && column)
{
    if (!Schema || Schema->GetFieldIndex(name) != -1)
        return arrow::Status::Invalid("Trying to add duplicate column '" + name + "'");

    auto type = DatumType(column);
    if (!type)
        return arrow::Status::Invalid("Column '" + name + "' has no type");
    if (!column.is_scalar() && DatumLength(column) != Rows)
        return arrow::Status::Invalid("Wrong column length for '" + name + "'");

    auto fields = Schema->fields();
    fields.emplace_back(std::make_shared<arrow::Field>(name, type));
    Schema = std::make_shared<arrow::Schema>(std::move(fields));
    Datums.emplace_back(std::move(column));
    return arrow::Status::OK();
}

arrow::Result<arrow::Datum> ProgramStep::DatumBatch::GetColumnByName(const std::string & name) const
{
    if (!Schema)
        return arrow::Status::Invalid("DatumBatch has no schema");
    int pos = Schema->GetFieldIndex(name);
    if (pos < 0)
        return arrow::Status::Invalid("Not found column '" + name + "'");
    return Datums[static_cast<size_t>(pos)];
}

Block ProgramStep::DatumBatch::ToRecordBatch() const
{
    arrow::ArrayVector columns;
    columns.reserve(Datums.size());
    for (const auto & datum : Datums)
    {
        if (datum.is_scalar())
        {
            auto array = arrow::MakeArrayFromScalar(*datum.scalar(), Rows);
            if (!array.ok())
                return {};
            columns.push_back(*array);
        }
        else if (datum.is_array())
        {
            auto array = datum.make_array();
            if (!array || array->length() != Rows)
                return {};
            columns.push_back(std::move(array));
        }
        else
        {
            return {};
        }
    }
    return arrow::RecordBatch::Make(Schema, Rows, std::move(columns));
}

std::shared_ptr<ProgramStep::DatumBatch> ProgramStep::DatumBatch::FromRecordBatch(const Block & batch)
{
    if (!batch || !batch->schema())
        return nullptr;

    std::vector<arrow::Datum> datums;
    datums.reserve(static_cast<size_t>(batch->num_columns()));
    for (int64_t i = 0; i < batch->num_columns(); ++i)
        datums.emplace_back(batch->column(i));

    return std::make_shared<ProgramStep::DatumBatch>(ProgramStep::DatumBatch{
        .Schema = std::make_shared<arrow::Schema>(*batch->schema()),
        .Datums = std::move(datums),
        .Rows = batch->num_rows(),
    });
}

arrow::Status ProgramStep::applyAssignes(DatumBatch & batch, arrow::compute::ExecContext * ctx) const
{
    if (assignes.empty())
        return arrow::Status::OK();

    for (const auto & assign : assignes)
    {
        if (batch.GetColumnByName(assign.GetName()).ok())
            return arrow::Status::Invalid("Assign to existing column '" + assign.GetName() + "'.");

        arrow::Datum column;
        if (assign.IsConstant())
        {
            column = assign.GetConstant();
        }
        else
        {
            auto funcResult = CallFunctionByAssign(assign, batch, ctx);
            if (!funcResult.ok())
                return funcResult.status();
            column = *funcResult;
        }

        auto status = batch.AddColumn(assign.GetName(), std::move(column));
        if (!status.ok())
            return status;
    }
    return arrow::Status::OK();
}

arrow::Status ProgramStep::applyAggregates(DatumBatch & batch, arrow::compute::ExecContext * ctx) const
{
    if (groupBy.empty())
        return arrow::Status::OK();

    const uint32_t numResultColumns = static_cast<uint32_t>(groupBy.size() + groupByKeys.size());
    DatumBatch res;
    res.Datums.reserve(numResultColumns);

    arrow::FieldVector fields;
    fields.reserve(numResultColumns);

    if (groupByKeys.empty())
    {
        for (const auto & assign : groupBy)
        {
            auto funcResult = CallFunctionByAssign(assign, batch, ctx);
            if (!funcResult.ok())
            {
                auto houseResult = CallHouseFunctionByAssign(assign, batch, ctx);
                if (!houseResult.ok())
                    return funcResult.status();
                funcResult = houseResult;
            }

            if (!funcResult->is_scalar())
                return arrow::Status::Invalid("Aggregate result is not a scalar.");

            auto type = DatumType(*funcResult);
            if (!type)
                return arrow::Status::Invalid("Aggregate result has no type.");

            res.Datums.push_back(*funcResult);
            fields.emplace_back(std::make_shared<arrow::Field>(assign.GetName(), type));
        }
        res.Rows = 1;
    }
    else
    {
        GroupByOptions funcOpts;
        funcOpts.schema = batch.Schema;
        funcOpts.assigns.reserve(numResultColumns);
        funcOpts.has_nullable_key = false;

        for (const auto & assign : groupBy)
            funcOpts.assigns.push_back(GetGroupByAssign(assign));

        for (const auto & key : groupByKeys)
        {
            funcOpts.assigns.push_back(GroupByOptions::Assign{
                .function = AggFunctionId::AGG_UNSPECIFIED,
                .result_column = key,
                .arguments = {},
            });

            if (!funcOpts.has_nullable_key)
            {
                auto column = batch.GetColumnByName(key);
                if (!column.ok() || !column->is_array())
                    return arrow::Status::Invalid("No suitable key for GROUP BY: '" + key + "'");
                auto array = column->make_array();
                funcOpts.has_nullable_key = array && array->MayHaveNulls();
            }
        }

        auto gbRes = arrow::compute::CallFunction(getHouseGroupByName(), batch.Datums, &funcOpts, ctx);
        if (!gbRes.ok())
            return gbRes.status();
        auto gbBatch = gbRes->record_batch();
        if (!gbBatch)
            return arrow::Status::Invalid("GROUP BY returned no record batch");

        for (const auto & assign : funcOpts.assigns)
        {
            auto column = gbBatch->GetColumnByName(assign.result_column);
            if (!column)
                return arrow::Status::Invalid("No expected column in GROUP BY result: '" + assign.result_column + "'");
            fields.emplace_back(std::make_shared<arrow::Field>(assign.result_column, column->type()));
            res.Datums.push_back(column);
        }
        res.Rows = gbBatch->num_rows();
    }

    res.Schema = std::make_shared<arrow::Schema>(std::move(fields));
    batch = std::move(res);
    return arrow::Status::OK();
}

arrow::Status ProgramStep::applyFilters(DatumBatch & batch) const
{
    if (filters.empty())
        return arrow::Status::OK();

    std::vector<bool> bits;
    for (const auto & columnName : filters)
    {
        auto column = batch.GetColumnByName(columnName);
        if (!column.ok())
            return column.status();
        auto type = DatumType(*column);
        if (!column->is_array() || !type || type->id() != arrow::Type::BOOL)
            return arrow::Status::Invalid("Column '" + columnName + "' is not a boolean array.");

        auto boolColumn = std::static_pointer_cast<arrow::BooleanArray>(column->make_array());
        std::vector<bool> next(static_cast<size_t>(boolColumn->length()));
        for (size_t i = 0; i < next.size(); ++i)
            next[i] = boolColumn->Value(static_cast<int64_t>(i)) != 0;
        if (!bits.empty() && bits.size() != next.size())
            return arrow::Status::Invalid("Inconsistent filter lengths");
        bits = CombineFilters(std::move(bits), std::move(next));
    }

    std::unordered_set<std::string> neededColumns;
    bool allColumns = projection.empty() && groupBy.empty() && groupByKeys.empty();
    if (!allColumns)
    {
        for (const auto & aggregate : groupBy)
            for (const auto & arg : aggregate.GetArguments())
                neededColumns.insert(arg);
        for (const auto & key : groupByKeys)
            neededColumns.insert(key);
        for (const auto & column : projection)
            neededColumns.insert(column);
    }

    for (int64_t i = 0; i < batch.Schema->num_fields(); ++i)
    {
        bool needed = allColumns || neededColumns.contains(batch.Schema->field(i)->name());
        if (!needed || !batch.Datums[static_cast<size_t>(i)].is_array())
            continue;

        auto filtered = FilterArray(batch.Datums[static_cast<size_t>(i)].make_array(), bits);
        if (!filtered.ok())
            return filtered.status();
        batch.Datums[static_cast<size_t>(i)] = *filtered;
    }

    batch.Rows = static_cast<int64_t>(std::count(bits.begin(), bits.end(), true));
    return arrow::Status::OK();
}

arrow::Status ProgramStep::applyProjection(DatumBatch & batch) const
{
    if (projection.empty())
        return arrow::Status::OK();

    arrow::FieldVector fields;
    std::vector<arrow::Datum> datums;
    fields.reserve(projection.size());
    datums.reserve(projection.size());
    for (const auto & columnName : projection)
    {
        int pos = batch.Schema->GetFieldIndex(columnName);
        if (pos < 0)
            return arrow::Status::Invalid("Could not find column " + columnName + " in record batch schema.");
        fields.push_back(batch.Schema->field(pos));
        datums.push_back(batch.Datums[static_cast<size_t>(pos)]);
    }
    batch.Schema = std::make_shared<arrow::Schema>(std::move(fields));
    batch.Datums = std::move(datums);
    return arrow::Status::OK();
}

arrow::Status ProgramStep::applyProjection(Block & batch) const
{
    if (projection.empty())
        return arrow::Status::OK();

    arrow::FieldVector fields;
    for (const auto & columnName : projection)
    {
        auto field = batch->schema()->GetFieldByName(columnName);
        if (!field)
            return arrow::Status::Invalid("Wrong projection column '" + columnName + "'.");
        fields.push_back(std::move(field));
    }
    batch = AH::projection(batch, std::make_shared<arrow::Schema>(std::move(fields)), false);
    return arrow::Status::OK();
}

arrow::Status ProgramStep::apply(Block & batch, arrow::compute::ExecContext * ctx) const
{
    if (!batch)
        return arrow::Status::Invalid("ProgramStep::apply: null block");

    auto datumBatch = DatumBatch::FromRecordBatch(batch);
    if (!datumBatch)
        return arrow::Status::Invalid("ProgramStep::apply: cannot convert block");

    auto status = applyAssignes(*datumBatch, ctx);
    if (!status.ok())
        return status;

    status = applyFilters(*datumBatch);
    if (!status.ok())
        return status;

    status = applyAggregates(*datumBatch, ctx);
    if (!status.ok())
        return status;

    status = applyProjection(*datumBatch);
    if (!status.ok())
        return status;

    batch = datumBatch->ToRecordBatch();
    if (!batch)
        return arrow::Status::Invalid("Failed to create program result.");
    return arrow::Status::OK();
}

}
