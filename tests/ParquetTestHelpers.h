#pragma once

#include <DataStreams/IBlockOutputStream.h>
#include <DataStreams/ParquetRaw.h>

#include <arrow/api.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <string>
#include <utility>
#include <vector>

namespace AH::Test
{

class TempParquetFile
{
public:
    explicit TempParquetFile(std::string name)
    {
        static std::atomic<uint64_t> counter{0};
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        path_ = (std::filesystem::path(".") /
                 (name + "_" + std::to_string(stamp) + "_" + std::to_string(counter++) + ".parquet"))
                    .string();
    }

    TempParquetFile(const TempParquetFile &) = delete;
    TempParquetFile & operator=(const TempParquetFile &) = delete;
    TempParquetFile(TempParquetFile && other) noexcept : path_(std::move(other.path_)) { other.path_.clear(); }
    TempParquetFile & operator=(TempParquetFile && other) noexcept
    {
        if (this != &other)
        {
            remove();
            path_ = std::move(other.path_);
            other.path_.clear();
        }
        return *this;
    }

    ~TempParquetFile()
    {
        remove();
    }

    const std::string & path() const { return path_; }

private:
    void remove()
    {
        if (path_.empty())
            return;
        std::error_code error;
        std::filesystem::remove(path_, error);
    }

    std::string path_;
};

class CollectingBlockOutputStream final : public IBlockOutputStream
{
public:
    Header getHeader() const override
    {
        return header_ ? header_ : std::make_shared<arrow::Schema>(arrow::FieldVector{});
    }

    void write(const Block & block) override
    {
        if (!header_ && block)
            header_ = block->schema();
        blocks_.push_back(block);
    }

    const std::vector<Block> & blocks() const { return blocks_; }

private:
    Header header_;
    std::vector<Block> blocks_;
};

template <typename T>
void appendPod(std::vector<uint8_t> & bytes, T value)
{
    const auto * ptr = reinterpret_cast<const uint8_t *>(&value);
    bytes.insert(bytes.end(), ptr, ptr + sizeof(T));
}

inline ParquetRaw::Column makeNumericColumn(
    ParquetRaw::Type type,
    const std::vector<uint8_t> & validity,
    std::vector<uint8_t> values)
{
    ParquetRaw::Column column;
    column.field.name = "column";
    column.field.type = type;
    column.field.nullable = true;
    column.validity = validity;
    column.values = std::move(values);
    return column;
}

inline ParquetRaw::Column makeStringColumn(
    ParquetRaw::Type type,
    const std::vector<uint8_t> & validity,
    const std::vector<std::string> & values)
{
    ParquetRaw::Column column;
    column.field.name = "column";
    column.field.type = type;
    column.field.nullable = true;
    column.validity = validity;
    column.offsets.push_back(0);
    for (size_t i = 0; i < values.size(); ++i)
    {
        if (validity[i] != 0)
            column.values.insert(column.values.end(), values[i].begin(), values[i].end());
        column.offsets.push_back(static_cast<int32_t>(column.values.size()));
    }
    return column;
}

inline ParquetRaw::Column makeFixedBinaryColumn(
    const std::vector<uint8_t> & validity,
    int32_t width,
    const std::vector<std::string> & values)
{
    ParquetRaw::Column column;
    column.field.name = "column";
    column.field.type = ParquetRaw::Type::FixedSizeBinary;
    column.field.nullable = true;
    column.field.length = width;
    column.validity = validity;
    for (size_t i = 0; i < values.size(); ++i)
        if (validity[i] != 0)
            column.values.insert(column.values.end(), values[i].begin(), values[i].end());
    return column;
}

} // namespace AH::Test
