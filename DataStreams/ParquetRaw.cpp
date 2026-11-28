#include "DataStreams/ParquetRaw.h"

#include <arrow/io/file.h>
#include <parquet/column_reader.h>
#include <parquet/column_writer.h>
#include <parquet/file_reader.h>
#include <parquet/file_writer.h>
#include <parquet/metadata.h>
#include <parquet/properties.h>
#include <parquet/schema.h>
#include <parquet/types.h>

#include <algorithm>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <utility>

namespace AH::ParquetRaw
{

namespace
{

std::string statusMessage(const arrow::Status & status)
{
    return status.ToString();
}

parquet::Compression::type parquetCompression(Compression compression)
{
    switch (compression)
    {
        case Compression::Uncompressed: return parquet::Compression::UNCOMPRESSED;
        case Compression::Snappy: return parquet::Compression::SNAPPY;
        case Compression::Gzip: return parquet::Compression::GZIP;
        case Compression::Brotli: return parquet::Compression::BROTLI;
        case Compression::Zstd: return parquet::Compression::ZSTD;
        case Compression::Lz4Raw: return parquet::Compression::LZ4;
        case Compression::Lz4Hadoop: return parquet::Compression::LZ4_HADOOP;
    }
    throw std::runtime_error("unsupported ParquetRaw compression");
}

parquet::Type::type physicalType(Type type)
{
    switch (type)
    {
        case Type::Bool: return parquet::Type::BOOLEAN;
        case Type::Int8:
        case Type::Int16:
        case Type::Int32:
        case Type::UInt8:
        case Type::UInt16:
        case Type::UInt32: return parquet::Type::INT32;
        case Type::Int64:
        case Type::UInt64: return parquet::Type::INT64;
        case Type::Float: return parquet::Type::FLOAT;
        case Type::Double: return parquet::Type::DOUBLE;
        case Type::String:
        case Type::Binary: return parquet::Type::BYTE_ARRAY;
        case Type::FixedSizeBinary: return parquet::Type::FIXED_LEN_BYTE_ARRAY;
    }
    throw std::runtime_error("unsupported ParquetRaw type");
}

parquet::ConvertedType::type convertedType(Type type)
{
    switch (type)
    {
        case Type::Int8: return parquet::ConvertedType::INT_8;
        case Type::Int16: return parquet::ConvertedType::INT_16;
        case Type::UInt8: return parquet::ConvertedType::UINT_8;
        case Type::UInt16: return parquet::ConvertedType::UINT_16;
        case Type::UInt32: return parquet::ConvertedType::UINT_32;
        case Type::UInt64: return parquet::ConvertedType::UINT_64;
        case Type::String: return parquet::ConvertedType::UTF8;
        default: return parquet::ConvertedType::NONE;
    }
}

int32_t typeLength(const Field & field)
{
    return field.type == Type::FixedSizeBinary ? field.length : -1;
}

std::shared_ptr<parquet::schema::Node> makeNode(const Field & field)
{
    const auto repetition = field.nullable ? parquet::Repetition::OPTIONAL : parquet::Repetition::REQUIRED;
    return parquet::schema::PrimitiveNode::Make(
        field.name, repetition, physicalType(field.type), convertedType(field.type),
        typeLength(field), -1, -1);
}

Type shimType(const parquet::ColumnDescriptor * descriptor)
{
    if (!descriptor)
        throw std::runtime_error("null Parquet column descriptor");

    switch (descriptor->physical_type())
    {
        case parquet::Type::BOOLEAN: return Type::Bool;
        case parquet::Type::INT32:
            switch (descriptor->converted_type())
            {
                case parquet::ConvertedType::INT_8: return Type::Int8;
                case parquet::ConvertedType::INT_16: return Type::Int16;
                case parquet::ConvertedType::UINT_8: return Type::UInt8;
                case parquet::ConvertedType::UINT_16: return Type::UInt16;
                case parquet::ConvertedType::UINT_32: return Type::UInt32;
                default: return Type::Int32;
            }
        case parquet::Type::INT64:
            return descriptor->converted_type() == parquet::ConvertedType::UINT_64 ? Type::UInt64 : Type::Int64;
        case parquet::Type::FLOAT: return Type::Float;
        case parquet::Type::DOUBLE: return Type::Double;
        case parquet::Type::BYTE_ARRAY:
            return descriptor->converted_type() == parquet::ConvertedType::UTF8 ? Type::String : Type::Binary;
        case parquet::Type::FIXED_LEN_BYTE_ARRAY: return Type::FixedSizeBinary;
        default: throw std::runtime_error("unsupported Parquet physical type");
    }
}

template <typename T>
T valueAt(const std::vector<uint8_t> & bytes, size_t pos)
{
    T value{};
    std::memcpy(&value, bytes.data() + pos * sizeof(T), sizeof(T));
    return value;
}

struct DefinitionLevels
{
    std::vector<int16_t> values;
    const int16_t * data() const { return values.empty() ? nullptr : values.data(); }
};

DefinitionLevels makeDefs(bool nullable, int64_t rows)
{
    DefinitionLevels defs;
    if (nullable)
        defs.values.assign(static_cast<size_t>(rows), 0);
    return defs;
}

void setDef(DefinitionLevels & defs, bool nullable, int64_t row, bool valid)
{
    if (nullable)
        defs.values[static_cast<size_t>(row)] = valid ? 1 : 0;
}

template <typename T>
void writePrimitive(
    parquet::ColumnWriter * column, int64_t rows, const Field & field, const Column & input,
    const DefinitionLevels & defs)
{
    auto * typed = dynamic_cast<parquet::TypedColumnWriter<T> *>(column);
    if (!typed)
        throw std::runtime_error("unexpected Parquet column writer type");

    std::vector<typename T::c_type> values;
    values.reserve(static_cast<size_t>(rows));

    size_t pos = 0;
    for (int64_t row = 0; row < rows; ++row)
    {
        const bool valid = field.nullable ? (input.validity[static_cast<size_t>(row)] != 0) : true;
        if (valid)
            values.push_back(valueAt<typename T::c_type>(input.values, pos++));
    }

    typed->WriteBatch(rows, defs.data(), nullptr, values.data());
}

void writeByteArray(
    parquet::ColumnWriter * column, int64_t rows, const Field & field, const Column & input,
    const DefinitionLevels & defs)
{
    auto * typed = dynamic_cast<parquet::ByteArrayWriter *>(column);
    if (!typed)
        throw std::runtime_error("unexpected Parquet byte array writer type");

    std::vector<parquet::ByteArray> values;
    values.reserve(static_cast<size_t>(rows));

    for (int64_t row = 0; row < rows; ++row)
    {
        const bool valid = field.nullable ? (input.validity[static_cast<size_t>(row)] != 0) : true;
        if (!valid)
            continue;
        const int32_t begin = input.offsets[static_cast<size_t>(row)];
        const int32_t end = input.offsets[static_cast<size_t>(row) + 1];
        values.emplace_back(static_cast<uint32_t>(end - begin), input.values.data() + begin);
    }

    typed->WriteBatch(rows, defs.data(), nullptr, values.data());
}

void writeFixedBinary(
    parquet::ColumnWriter * column, int64_t rows, const Field & field, const Column & input,
    const DefinitionLevels & defs)
{
    auto * typed = dynamic_cast<parquet::FixedLenByteArrayWriter *>(column);
    if (!typed)
        throw std::runtime_error("unexpected Parquet fixed binary writer type");

    std::vector<parquet::FixedLenByteArray> values;
    values.reserve(static_cast<size_t>(rows));

    const size_t width = static_cast<size_t>(field.length);
    size_t pos = 0;
    for (int64_t row = 0; row < rows; ++row)
    {
        const bool valid = field.nullable ? (input.validity[static_cast<size_t>(row)] != 0) : true;
        if (!valid)
            continue;
        values.emplace_back(input.values.data() + pos);
        pos += width;
    }

    typed->WriteBatch(rows, defs.data(), nullptr, values.data());
}

void writeBool(
    parquet::ColumnWriter * column, int64_t rows, const Field & field, const Column & input,
    const DefinitionLevels & defs)
{
    auto * typed = dynamic_cast<parquet::BoolWriter *>(column);
    if (!typed)
        throw std::runtime_error("unexpected Parquet bool writer type");

    std::unique_ptr<bool[]> values = std::make_unique<bool[]>(static_cast<size_t>(rows));
    size_t pos = 0;
    for (int64_t row = 0; row < rows; ++row)
    {
        const bool valid = field.nullable ? (input.validity[static_cast<size_t>(row)] != 0) : true;
        // Like the other typed writers, WriteBatch expects compacted values;
        // null slots are described only by definition levels.
        if (valid)
        {
            values[pos] = input.values[pos] != 0;
            ++pos;
        }
    }
    typed->WriteBatch(rows, defs.data(), nullptr, values.get());
}

template <typename ColumnType, typename NativeType>
void readPrimitive(
    parquet::ColumnReader * column, int64_t rows, int16_t max_def, Column & output, std::string & error)
{
    auto * typed = dynamic_cast<parquet::TypedColumnReader<ColumnType> *>(column);
    if (!typed)
    {
        error = "unexpected Parquet column reader type";
        return;
    }

    std::vector<int16_t> defs(max_def ? static_cast<size_t>(rows) : 0);
    std::vector<NativeType> raw(static_cast<size_t>(rows));
    int64_t levels_read = 0;
    int64_t total_values = 0;
    while (levels_read < rows)
    {
        int64_t values_read = 0;
        const int64_t batch = max_def
            ? typed->ReadBatch(
                  rows - levels_read, defs.data() + levels_read, nullptr, raw.data() + total_values, &values_read)
            : typed->ReadBatch(rows - levels_read, nullptr, nullptr, raw.data() + total_values, &values_read);
        if (batch <= 0)
            break;
        levels_read += batch;
        total_values += values_read;
    }

    if (levels_read != rows)
    {
        error = "short Parquet column read";
        return;
    }

    output.validity.assign(static_cast<size_t>(rows), 0);
    output.values.clear();
    output.values.reserve(static_cast<size_t>(total_values) * sizeof(NativeType));

    size_t value_pos = 0;
    for (int64_t row = 0; row < rows; ++row)
    {
        if (!max_def || defs[static_cast<size_t>(row)] == max_def)
        {
            output.validity[static_cast<size_t>(row)] = 1;
            const auto * ptr = reinterpret_cast<const uint8_t *>(&raw[value_pos++]);
            output.values.insert(output.values.end(), ptr, ptr + sizeof(NativeType));
        }
    }
}

void readBool(
    parquet::ColumnReader * column, int64_t rows, int16_t max_def, Column & output, std::string & error)
{
    auto * typed = dynamic_cast<parquet::BoolReader *>(column);
    if (!typed)
    {
        error = "unexpected Parquet bool reader type";
        return;
    }

    std::vector<int16_t> defs(max_def ? static_cast<size_t>(rows) : 0);
    std::unique_ptr<bool[]> raw = std::make_unique<bool[]>(static_cast<size_t>(rows));
    int64_t levels_read = 0;
    int64_t total_values = 0;
    while (levels_read < rows)
    {
        int64_t values_read = 0;
        const int64_t batch = max_def
            ? typed->ReadBatch(
                  rows - levels_read, defs.data() + levels_read, nullptr, raw.get() + total_values, &values_read)
            : typed->ReadBatch(rows - levels_read, nullptr, nullptr, raw.get() + total_values, &values_read);
        if (batch <= 0)
            break;
        levels_read += batch;
        total_values += values_read;
    }

    if (levels_read != rows)
    {
        error = "short Parquet bool read";
        return;
    }

    output.validity.assign(static_cast<size_t>(rows), 0);
    output.values.clear();
    output.values.reserve(static_cast<size_t>(total_values));

    size_t value_pos = 0;
    for (int64_t row = 0; row < rows; ++row)
    {
        if (!max_def || defs[static_cast<size_t>(row)] == max_def)
        {
            output.validity[static_cast<size_t>(row)] = 1;
            output.values.push_back(raw[value_pos++] ? 1 : 0);
        }
    }
}

void readBinary(
    parquet::ColumnReader * column, int64_t rows, int16_t max_def, Column & output, std::string & error)
{
    auto * typed = dynamic_cast<parquet::ByteArrayReader *>(column);
    if (!typed)
    {
        error = "unexpected Parquet byte array reader type";
        return;
    }

    /// parquet::ByteArray::ptr points into the reader's page buffer, which is
    /// reused by the next ReadBatch call. Copy the bytes before reading more.
    constexpr int64_t batch_size = 8192;
    std::vector<int16_t> defs(max_def ? static_cast<size_t>(rows) : 0);
    std::vector<parquet::ByteArray> values(static_cast<size_t>(batch_size));

    output.validity.assign(static_cast<size_t>(rows), 0);
    output.values.clear();
    output.offsets.assign(static_cast<size_t>(rows) + 1, 0);

    int64_t levels_read = 0;
    while (levels_read < rows)
    {
        const int64_t batch = std::min(batch_size, rows - levels_read);
        int64_t values_read = 0;
        const int64_t read = max_def
            ? typed->ReadBatch(batch, defs.data() + levels_read, nullptr, values.data(), &values_read)
            : typed->ReadBatch(batch, nullptr, nullptr, values.data(), &values_read);
        if (read <= 0)
            break;

        size_t value_pos = 0;
        for (int64_t i = 0; i < read; ++i)
        {
            const int64_t row = levels_read + i;
            if (!max_def || defs[static_cast<size_t>(row)] == max_def)
            {
                if (value_pos >= static_cast<size_t>(values_read))
                {
                    error = "inconsistent Parquet byte array read";
                    return;
                }
                const auto & value = values[value_pos++];
                output.values.insert(output.values.end(), value.ptr, value.ptr + value.len);
                output.validity[static_cast<size_t>(row)] = 1;
            }
            output.offsets[static_cast<size_t>(row) + 1] = static_cast<int32_t>(output.values.size());
        }
        levels_read += read;
    }

    if (levels_read != rows)
    {
        error = "short Parquet byte array read";
        return;
    }
}

void readFixedBinary(
    parquet::ColumnReader * column, int64_t rows, int16_t max_def, int32_t width,
    Column & output, std::string & error)
{
    auto * typed = dynamic_cast<parquet::FixedLenByteArrayReader *>(column);
    if (!typed)
    {
        error = "unexpected Parquet fixed binary reader type";
        return;
    }

    constexpr int64_t batch_size = 8192;
    std::vector<int16_t> defs(max_def ? static_cast<size_t>(rows) : 0);
    std::vector<parquet::FixedLenByteArray> values(static_cast<size_t>(batch_size));

    output.validity.assign(static_cast<size_t>(rows), 0);
    output.values.clear();
    output.values.reserve(static_cast<size_t>(rows) * static_cast<size_t>(width));

    /// FixedLenByteArray::ptr is owned by the reader and invalidated by the
    /// next ReadBatch call, so copy the bytes before reading the next chunk.
    int64_t levels_read = 0;
    while (levels_read < rows)
    {
        const int64_t batch = std::min(batch_size, rows - levels_read);
        int64_t values_read = 0;
        const int64_t read = max_def
            ? typed->ReadBatch(batch, defs.data() + levels_read, nullptr, values.data(), &values_read)
            : typed->ReadBatch(batch, nullptr, nullptr, values.data(), &values_read);
        if (read <= 0)
            break;

        size_t value_pos = 0;
        for (int64_t i = 0; i < read; ++i)
        {
            const int64_t row = levels_read + i;
            if (!max_def || defs[static_cast<size_t>(row)] == max_def)
            {
                if (value_pos >= static_cast<size_t>(values_read))
                {
                    error = "inconsistent Parquet fixed byte array read";
                    return;
                }
                const uint8_t * ptr = values[value_pos++].ptr;
                output.values.insert(output.values.end(), ptr, ptr + width);
                output.validity[static_cast<size_t>(row)] = 1;
            }
        }
        levels_read += read;
    }

    if (levels_read != rows)
        error = "short Parquet fixed byte array read";
}

} // namespace

struct Reader::Impl
{
    std::unique_ptr<parquet::ParquetFileReader> reader;
};

Reader::Reader(std::string path) : path_(std::move(path)), impl_(std::make_unique<Impl>())
{
    impl_->reader = parquet::ParquetFileReader::OpenFile(path_);
    const auto * schema = impl_->reader->metadata()->schema();
    for (int i = 0; i < schema->num_columns(); ++i)
    {
        const auto * column = schema->Column(i);
        Field field;
        field.name = column->name();
        field.type = shimType(column);
        field.nullable = column->max_definition_level() > 0;
        field.length = column->type_length();
        fields_.push_back(std::move(field));
    }
}

Reader::~Reader() = default;

std::vector<int> Reader::row_groups() const
{
    std::vector<int> result;
    const int count = impl_->reader->metadata()->num_row_groups();
    for (int i = 0; i < count; ++i)
        result.push_back(i);
    return result;
}

bool Reader::readRowGroup(int row_group, const std::vector<int> & columns, Batch & out, std::string & error) const
{
    try
    {
        const auto metadata = impl_->reader->metadata();
        if (row_group < 0 || row_group >= metadata->num_row_groups())
        {
            error = "row group index out of range";
            return false;
        }

        std::vector<int> selected = columns;
        if (selected.empty())
        {
            selected.reserve(fields_.size());
            for (size_t i = 0; i < fields_.size(); ++i)
                selected.push_back(static_cast<int>(i));
        }

        const int64_t rows = metadata->RowGroup(row_group)->num_rows();
        auto group = impl_->reader->RowGroup(row_group);

        out = Batch{};
        out.num_rows = rows;
        out.columns.reserve(selected.size());

        for (int index : selected)
        {
            if (index < 0 || index >= static_cast<int>(fields_.size()))
            {
                error = "column index out of range";
                return false;
            }

            const auto & field = fields_[static_cast<size_t>(index)];
            Column output;
            output.field = field;
            const auto * descriptor = metadata->schema()->Column(index);
            const int16_t max_def = descriptor->max_definition_level();
            auto column = group->Column(index);

            switch (field.type)
            {
                case Type::Bool: readBool(column.get(), rows, max_def, output, error); break;
                case Type::Int8:
                case Type::Int16:
                case Type::UInt8:
                case Type::UInt16:
                case Type::UInt32:
                case Type::Int32:
                    readPrimitive<parquet::Int32Type, int32_t>(column.get(), rows, max_def, output, error);
                    break;
                case Type::Int64:
                case Type::UInt64:
                    readPrimitive<parquet::Int64Type, int64_t>(column.get(), rows, max_def, output, error);
                    break;
                case Type::Float: readPrimitive<parquet::FloatType, float>(column.get(), rows, max_def, output, error); break;
                case Type::Double: readPrimitive<parquet::DoubleType, double>(column.get(), rows, max_def, output, error); break;
                case Type::String:
                case Type::Binary: readBinary(column.get(), rows, max_def, output, error); break;
                case Type::FixedSizeBinary:
                    readFixedBinary(column.get(), rows, max_def, field.length, output, error);
                    break;
            }
            if (!error.empty())
            {
                error = "column '" + field.name + "' in row group " + std::to_string(row_group) + ": " + error;
                return false;
            }

            out.columns.push_back(std::move(output));
        }
        return true;
    }
    catch (const std::exception & ex)
    {
        error = ex.what();
        return false;
    }
}

std::string writeFile(
    const std::string & path,
    const std::vector<Field> & fields,
    const std::vector<Batch> & batches,
    Compression compression)
{
    try
    {
        parquet::schema::NodeVector nodes;
        nodes.reserve(fields.size());
        for (const auto & field : fields)
            nodes.push_back(makeNode(field));
        auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
            parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, nodes));

        parquet::WriterProperties::Builder builder;
        builder.disable_dictionary();
        builder.compression(parquetCompression(compression));
        auto properties = builder.build();

        auto output_result = arrow::io::FileOutputStream::Open(path);
        if (!output_result.ok())
            return statusMessage(output_result.status());
        auto output = *output_result;

        auto writer = parquet::ParquetFileWriter::Open(output, schema, properties);
        for (const auto & batch : batches)
        {
            const int64_t rows = batch.num_rows;
            auto * group = writer->AppendRowGroup();
            for (size_t i = 0; i < fields.size(); ++i)
            {
                auto * column = group->NextColumn();
                const auto & field = fields[i];
                const auto & input = batch.columns[i];
                auto defs = makeDefs(field.nullable, rows);

                if (input.validity.size() < static_cast<size_t>(rows) && field.nullable)
                    throw std::runtime_error("missing ParquetRaw validity bytes");
                for (int64_t row = 0; row < rows; ++row)
                {
                    const bool valid = field.nullable ? (input.validity[static_cast<size_t>(row)] != 0) : true;
                    setDef(defs, field.nullable, row, valid);
                }

                switch (field.type)
                {
                    case Type::Bool: writeBool(column, rows, field, input, defs); break;
                    case Type::Int8:
                    case Type::Int16:
                    case Type::UInt8:
                    case Type::UInt16:
                    case Type::UInt32:
                    case Type::Int32:
                        writePrimitive<parquet::Int32Type>(column, rows, field, input, defs);
                        break;
                    case Type::Int64:
                    case Type::UInt64:
                        writePrimitive<parquet::Int64Type>(column, rows, field, input, defs);
                        break;
                    case Type::Float: writePrimitive<parquet::FloatType>(column, rows, field, input, defs); break;
                    case Type::Double: writePrimitive<parquet::DoubleType>(column, rows, field, input, defs); break;
                    case Type::String:
                    case Type::Binary: writeByteArray(column, rows, field, input, defs); break;
                    case Type::FixedSizeBinary: writeFixedBinary(column, rows, field, input, defs); break;
                }
            }
            group->Close();
        }
        writer->Close();
        auto status = output->Close();
        if (!status.ok())
            return statusMessage(status);
        return {};
    }
    catch (const std::exception & ex)
    {
        return ex.what();
    }
}

} // namespace AH::ParquetRaw
