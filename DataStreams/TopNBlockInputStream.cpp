// The code in this file is based on original YDB source code
// which is licensed under Apache license v2.0
// See: https://github.com/ydb-platform/ydb

#include <DataStreams/TopNBlockInputStream.h>

#include <arrow/api.h>

#include <algorithm>
#include <limits>
#include <queue>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace AH
{

namespace
{

struct RowRef
{
    size_t block = 0;
    int64_t row = 0;
    Block block_data;
    Block key_block;
    RawCompositeKey key;

    RowRef(size_t block_, int64_t row_, Block block_data_, Block key_block_)
        : block(block_)
        , row(row_)
        , block_data(std::move(block_data_))
        , key_block(std::move(key_block_))
        , key(key_block ? &key_block->columns() : nullptr, static_cast<uint64_t>(row_))
    {
    }
};

bool rowLess(const RowRef & lhs, const RowRef & rhs, const SortDescription & description)
{
    for (size_t i = 0; i < description.size(); ++i)
    {
        std::partial_ordering cmp = std::partial_ordering::equivalent;
        if (description[i].direction < 0)
            cmp = rhs.key.CompareColumnValue(static_cast<int>(i), lhs.key, static_cast<int>(i));
        else
            cmp = lhs.key.CompareColumnValue(static_cast<int>(i), rhs.key, static_cast<int>(i));

        if (cmp == std::partial_ordering::less)
            return true;
        if (cmp == std::partial_ordering::greater)
            return false;
    }
    return std::tie(lhs.block, lhs.row) < std::tie(rhs.block, rhs.row);
}

/// priority_queue keeps its worst element on top: Compare(a, b) says that a is
/// better than b, so better rows have lower priority and the worst is on top.
struct WorseFirst
{
    const SortDescription * description = nullptr;

    bool operator()(const RowRef & lhs, const RowRef & rhs) const
    {
        return rowLess(lhs, rhs, *description);
    }
};

template <typename Builder, typename ArrayType, typename Getter>
arrow::ArrayPtr gatherFixed(const std::vector<RowRef> & rows, size_t column, Getter && getValue)
{
    Builder builder;
    for (const auto & selected : rows)
    {
        const auto & array = static_cast<const ArrayType &>(*selected.block_data->column(column));
        if (array.IsNull(selected.row))
        {
            if (!builder.AppendNull().ok())
                throw std::runtime_error("TopN: cannot append null value");
        }
        else if (!builder.Append(getValue(array, selected.row)).ok())
            throw std::runtime_error("TopN: cannot append value");
    }
    auto result = builder.Finish();
    if (!result.ok())
        throw std::runtime_error("TopN: cannot finish column: " + result.status().ToString());
    return *result;
}

template <typename Builder, typename ArrayType>
arrow::ArrayPtr gatherTyped(const DataTypePtr & type, const std::vector<RowRef> & rows, size_t column)
{
    Builder builder(type);
    for (const auto & selected : rows)
    {
        const auto & array = static_cast<const ArrayType &>(*selected.block_data->column(column));
        if (array.IsNull(selected.row))
        {
            if (!builder.AppendNull().ok())
                throw std::runtime_error("TopN: cannot append null value");
        }
        else if (!builder.Append(array.GetView(selected.row)).ok())
            throw std::runtime_error("TopN: cannot append value");
    }
    auto result = builder.Finish();
    if (!result.ok())
        throw std::runtime_error("TopN: cannot finish column: " + result.status().ToString());
    return *result;
}

arrow::ArrayPtr gatherColumn(const std::vector<RowRef> & rows, size_t column)
{
    if (rows.empty())
        throw std::runtime_error("TopN: no rows to gather");

    const DataTypePtr type = rows.front().block_data->schema()->field(static_cast<int>(column))->type();
#define AH_GATHER_NUMERIC(TYPE_ID, BUILDER_TYPE, ARRAY_TYPE)                                                            \
    case arrow::Type::TYPE_ID:                                                                                          \
        return gatherFixed<BUILDER_TYPE, ARRAY_TYPE>(rows, column, [](const auto & array, int64_t row) {                 \
            return array.Value(row);                                                                                    \
        })

    switch (type->id())
    {
        AH_GATHER_NUMERIC(BOOL, arrow::BooleanBuilder, arrow::BooleanArray);
        AH_GATHER_NUMERIC(INT8, arrow::Int8Builder, arrow::Int8Array);
        AH_GATHER_NUMERIC(UINT8, arrow::UInt8Builder, arrow::UInt8Array);
        AH_GATHER_NUMERIC(INT16, arrow::Int16Builder, arrow::Int16Array);
        AH_GATHER_NUMERIC(UINT16, arrow::UInt16Builder, arrow::UInt16Array);
        AH_GATHER_NUMERIC(INT32, arrow::Int32Builder, arrow::Int32Array);
        AH_GATHER_NUMERIC(UINT32, arrow::UInt32Builder, arrow::UInt32Array);
        AH_GATHER_NUMERIC(INT64, arrow::Int64Builder, arrow::Int64Array);
        AH_GATHER_NUMERIC(UINT64, arrow::UInt64Builder, arrow::UInt64Array);
        AH_GATHER_NUMERIC(FLOAT, arrow::FloatBuilder, arrow::FloatArray);
        AH_GATHER_NUMERIC(DOUBLE, arrow::DoubleBuilder, arrow::DoubleArray);

        case arrow::Type::TIMESTAMP:
            return gatherFixed<arrow::TimestampBuilder, arrow::TimestampArray>(rows, column, [](const auto & array, int64_t row) {
                return array.Value(row);
            });
        case arrow::Type::DURATION:
            return gatherFixed<arrow::DurationBuilder, arrow::DurationArray>(rows, column, [](const auto & array, int64_t row) {
                return array.Value(row);
            });
        case arrow::Type::STRING:
            return gatherFixed<arrow::StringBuilder, arrow::StringArray>(rows, column, [](const auto & array, int64_t row) {
                return array.GetView(row);
            });
        case arrow::Type::BINARY:
            return gatherFixed<arrow::BinaryBuilder, arrow::BinaryArray>(rows, column, [](const auto & array, int64_t row) {
                return array.GetView(row);
            });
        case arrow::Type::FIXED_SIZE_BINARY:
            return gatherTyped<arrow::FixedSizeBinaryTypedBuilder, arrow::FixedSizeBinaryArray>(type, rows, column);
        default:
            throw std::runtime_error("TopN: unsupported column type " + type->ToString());
    }
#undef AH_GATHER_NUMERIC
}

} // namespace

TopNBlockInputStream::TopNBlockInputStream(
    InputStreamPtr input,
    SortDescription sort_description_,
    size_t offset_,
    size_t limit_,
    Header output_header_)
    : sort_description(std::move(sort_description_))
    , offset(offset_)
    , limit(limit_)
    , output_header(std::move(output_header_))
{
    children.push_back(std::move(input));
    if (!output_header)
        output_header = IBlockInputStream::getHeader(children.back());
}

Block TopNBlockInputStream::readImpl()
{
    if (executed)
        return {};
    executed = true;

    /// Keep only the rows that can still reach the requested window. This
    /// bounds memory to O(offset + limit) instead of O(input rows).
    const bool bounded = limit != std::numeric_limits<size_t>::max();
    const size_t capacity = bounded ? offset + limit : std::numeric_limits<size_t>::max();
    std::priority_queue<RowRef, std::vector<RowRef>, WorseFirst> best(WorseFirst{&sort_description});

    size_t block_index = 0;
    while (Block block = children.back()->read())
    {
        if (!block || block->num_rows() == 0)
            continue;

        Block key_block;
        if (!sort_description.empty())
        {
            key_block = AH::projection(block, sort_description, true);
            if (key_block->num_rows() != block->num_rows())
                throw std::runtime_error("TopN: invalid sort key block");
        }

        for (int64_t row = 0; row < block->num_rows(); ++row)
        {
            RowRef candidate(block_index, row, block, key_block);
            if (!bounded || best.size() < capacity)
                best.push(std::move(candidate));
            else if (rowLess(candidate, best.top(), sort_description))
            {
                best.pop();
                best.push(std::move(candidate));
            }
        }
        ++block_index;
    }

    if (best.empty())
    {
        arrow::ArrayVector empty_columns;
        empty_columns.reserve(static_cast<size_t>(output_header->num_fields()));
        for (const auto & field : output_header->fields())
        {
            auto array = arrow::MakeArrayOfNull(field->type(), 0);
            if (!array.ok())
                throw std::runtime_error("TopN: cannot create empty column: " + array.status().ToString());
            empty_columns.push_back(*array);
        }
        return arrow::RecordBatch::Make(output_header, 0, std::move(empty_columns));
    }

    std::vector<RowRef> rows;
    rows.reserve(best.size());
    while (!best.empty())
    {
        rows.push_back(best.top());
        best.pop();
    }
    std::stable_sort(rows.begin(), rows.end(), [&](const RowRef & lhs, const RowRef & rhs) {
        return rowLess(lhs, rhs, sort_description);
    });

    if (offset >= rows.size())
        rows.clear();
    else
    {
        const size_t available = rows.size() - offset;
        const size_t count = bounded ? std::min(limit, available) : available;
        rows.erase(rows.begin() + static_cast<std::ptrdiff_t>(offset + count), rows.end());
        rows.erase(rows.begin(), rows.begin() + static_cast<std::ptrdiff_t>(offset));
    }

    if (rows.empty())
    {
        arrow::ArrayVector empty_columns;
        empty_columns.reserve(static_cast<size_t>(output_header->num_fields()));
        for (const auto & field : output_header->fields())
        {
            auto array = arrow::MakeArrayOfNull(field->type(), 0);
            if (!array.ok())
                throw std::runtime_error("TopN: cannot create empty column: " + array.status().ToString());
            empty_columns.push_back(*array);
        }
        return arrow::RecordBatch::Make(output_header, 0, std::move(empty_columns));
    }

    arrow::ArrayVector columns;
    columns.reserve(static_cast<size_t>(rows.front().block_data->num_columns()));
    for (int column = 0; column < rows.front().block_data->num_columns(); ++column)
        columns.push_back(gatherColumn(rows, static_cast<size_t>(column)));

    Block gathered = arrow::RecordBatch::Make(rows.front().block_data->schema(), static_cast<int64_t>(rows.size()), std::move(columns));
    return AH::projection(gathered, output_header, true);
}

} // namespace AH
