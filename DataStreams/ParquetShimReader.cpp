#include <DataStreams/ParquetShimReader.h>

#include <arrow/api.h>

#include <cstring>
#include <stdexcept>
#include <string_view>

namespace AH
{

namespace
{

#ifdef AH_USE_NANOARROW
using FixedSizeBinaryBuilder = arrow::FixedSizeBinaryTypedBuilder;
#else
using FixedSizeBinaryBuilder = arrow::FixedSizeBinaryBuilder;
#endif

DataTypePtr shimType(const ParquetRaw::Field & field)
{
    switch (field.type)
    {
        case ParquetRaw::Type::Bool: return arrow::boolean();
        case ParquetRaw::Type::Int8: return arrow::int8();
        case ParquetRaw::Type::Int16: return arrow::int16();
        case ParquetRaw::Type::Int32: return arrow::int32();
        case ParquetRaw::Type::Int64: return arrow::int64();
        case ParquetRaw::Type::UInt8: return arrow::uint8();
        case ParquetRaw::Type::UInt16: return arrow::uint16();
        case ParquetRaw::Type::UInt32: return arrow::uint32();
        case ParquetRaw::Type::UInt64: return arrow::uint64();
        case ParquetRaw::Type::Float: return arrow::float32();
        case ParquetRaw::Type::Double: return arrow::float64();
        case ParquetRaw::Type::String: return arrow::utf8();
        case ParquetRaw::Type::Binary: return arrow::binary();
        case ParquetRaw::Type::FixedSizeBinary: return arrow::fixed_size_binary(field.length);
    }
    throw std::runtime_error("unsupported ParquetRaw type");
}

template <typename T>
T physicalValue(const std::vector<uint8_t> & values, size_t pos)
{
    T value{};
    std::memcpy(&value, values.data() + pos * sizeof(T), sizeof(T));
    return value;
}

template <typename Builder, typename Physical, typename Target = Physical>
ColumnPtr buildNumeric(const ParquetRaw::Column & column)
{
    Builder builder;
    size_t pos = 0;

    for (size_t row = 0; row < column.validity.size(); ++row)
    {
        if (column.validity[row] == 0)
        {
            if (!builder.AppendNull().ok())
                throw std::runtime_error("failed to append null while reading Parquet");
            continue;
        }

        const Physical physical = physicalValue<Physical>(column.values, pos++);
        if (!builder.Append(static_cast<Target>(physical)).ok())
            throw std::runtime_error("failed to append value while reading Parquet");
    }

    auto result = builder.Finish();
    if (!result.ok())
        throw std::runtime_error(result.status().ToString());
    return *result;
}

template <typename Builder>
ColumnPtr buildStringLike(const ParquetRaw::Column & column)
{
    Builder builder;

    for (size_t row = 0; row < column.validity.size(); ++row)
    {
        if (column.validity[row] == 0)
        {
            if (!builder.AppendNull().ok())
                throw std::runtime_error("failed to append null while reading Parquet");
            continue;
        }

        const int32_t begin = column.offsets[row];
        const int32_t end = column.offsets[row + 1];
        const auto * ptr = reinterpret_cast<const char *>(column.values.data() + begin);
        auto status = builder.Append(std::string_view(ptr, static_cast<size_t>(end - begin)));
        if (!status.ok())
            throw std::runtime_error(status.ToString());
    }

    auto result = builder.Finish();
    if (!result.ok())
        throw std::runtime_error(result.status().ToString());
    return *result;
}

ColumnPtr buildFixedBinary(const ParquetRaw::Column & column)
{
    FixedSizeBinaryBuilder builder(arrow::fixed_size_binary(column.field.length));
    const size_t width = static_cast<size_t>(column.field.length);
    size_t pos = 0;

    for (size_t row = 0; row < column.validity.size(); ++row)
    {
        if (column.validity[row] == 0)
        {
            if (!builder.AppendNull().ok())
                throw std::runtime_error("failed to append null while reading Parquet");
            continue;
        }

        const auto * ptr = reinterpret_cast<const char *>(column.values.data() + pos * width);
        if (!builder.Append(std::string_view(ptr, width)).ok())
            throw std::runtime_error("failed to append value while reading Parquet");
        ++pos;
    }

    auto result = builder.Finish();
    if (!result.ok())
        throw std::runtime_error(result.status().ToString());
    return *result;
}

ColumnPtr buildArray(const ParquetRaw::Column & column)
{
    switch (column.field.type)
    {
        case ParquetRaw::Type::Bool: return buildNumeric<arrow::BooleanBuilder, uint8_t>(column);
        case ParquetRaw::Type::Int8: return buildNumeric<arrow::Int8Builder, int32_t, int8_t>(column);
        case ParquetRaw::Type::Int16: return buildNumeric<arrow::Int16Builder, int32_t, int16_t>(column);
        case ParquetRaw::Type::Int32: return buildNumeric<arrow::Int32Builder, int32_t>(column);
        case ParquetRaw::Type::UInt8: return buildNumeric<arrow::UInt8Builder, int32_t, uint8_t>(column);
        case ParquetRaw::Type::UInt16: return buildNumeric<arrow::UInt16Builder, int32_t, uint16_t>(column);
        case ParquetRaw::Type::UInt32: return buildNumeric<arrow::UInt32Builder, int32_t, uint32_t>(column);
        case ParquetRaw::Type::Int64: return buildNumeric<arrow::Int64Builder, int64_t>(column);
        case ParquetRaw::Type::UInt64: return buildNumeric<arrow::UInt64Builder, int64_t, uint64_t>(column);
        case ParquetRaw::Type::Float: return buildNumeric<arrow::FloatBuilder, float>(column);
        case ParquetRaw::Type::Double: return buildNumeric<arrow::DoubleBuilder, double>(column);
        case ParquetRaw::Type::String: return buildStringLike<arrow::StringBuilder>(column);
        case ParquetRaw::Type::Binary: return buildStringLike<arrow::BinaryBuilder>(column);
        case ParquetRaw::Type::FixedSizeBinary: return buildFixedBinary(column);
    }
    throw std::runtime_error("unsupported ParquetRaw type");
}

} // namespace

ParquetShimReader::ParquetShimReader(
    std::string path,
    const std::vector<int> & row_group_indices,
    const std::vector<int> & column_indices)
    : reader_(std::move(path))
{
    columns_ = column_indices;
    if (columns_.empty())
    {
        const auto & fields = reader_.fields();
        columns_.reserve(fields.size());
        for (size_t i = 0; i < fields.size(); ++i)
            columns_.push_back(static_cast<int>(i));
    }

    arrow::FieldVector fields;
    fields.reserve(columns_.size());
    for (int index : columns_)
    {
        if (index < 0 || index >= static_cast<int>(reader_.fields().size()))
            throw std::runtime_error("Parquet column index out of range");
        const auto & raw = reader_.fields()[static_cast<size_t>(index)];
        fields.push_back(std::make_shared<arrow::Field>(raw.name, shimType(raw)));
    }
    schema_ = std::make_shared<arrow::Schema>(std::move(fields));

    row_groups_ = row_group_indices;
    if (row_groups_.empty())
        row_groups_ = reader_.row_groups();
    for (int group : row_groups_)
        if (group < 0 || group >= static_cast<int>(reader_.row_groups().size()))
            throw std::runtime_error("Parquet row group index out of range");
}

Block ParquetShimReader::readNext()
{
    if (next_row_group_ >= row_groups_.size())
        return {};

    const int group = row_groups_[next_row_group_++];
    ParquetRaw::Batch batch;
    std::string error;
    if (!reader_.readRowGroup(group, columns_, batch, error))
        throw std::runtime_error("failed to read Parquet row group: " + error);
    if (batch.columns.size() != columns_.size())
        throw std::runtime_error("unexpected Parquet column count");

    arrow::ArrayVector columns;
    columns.reserve(batch.columns.size());
    for (const auto & column : batch.columns)
        columns.push_back(buildArray(column));

    auto result = arrow::RecordBatch::Make(schema_, batch.num_rows, std::move(columns));
    const auto status = result->Validate();
    if (!status.ok())
        throw std::runtime_error(status.ToString());
    return result;
}

} // namespace AH
