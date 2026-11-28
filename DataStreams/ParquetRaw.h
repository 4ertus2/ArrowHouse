#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#if defined(__GNUC__) || defined(__clang__)
#define AH_PARQUET_RAW_API __attribute__((visibility("default")))
#else
#define AH_PARQUET_RAW_API
#endif

namespace AH::ParquetRaw
{

enum class Type
{
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float,
    Double,
    String,
    Binary,
    FixedSizeBinary,
};

struct Field
{
    std::string name;
    Type type = Type::Int32;
    bool nullable = true;
    int32_t length = 0;
};

/// Column values are passed as raw bytes. Fixed-width types use their native
/// little-endian representation; string/binary use offsets into `values`.
struct Column
{
    Field field;
    std::vector<uint8_t> validity;  // one byte per row: 0 = null, 1 = valid
    std::vector<uint8_t> values;
    std::vector<int32_t> offsets;   // string/binary only, size = rows + 1
};

struct Batch
{
    int64_t num_rows = 0;
    std::vector<Column> columns;
};

/// Parquet page compression used by writeFile. Lz4Raw maps to the modern
/// LZ4_RAW Parquet codec; Lz4Hadoop maps to the deprecated Hadoop-framed LZ4
/// codec. Both are readable with ARROW_WITH_LZ4 enabled.
enum class Compression
{
    Uncompressed,
    Snappy,
    Gzip,
    Brotli,
    Zstd,
    Lz4Raw,
    Lz4Hadoop,
};

class AH_PARQUET_RAW_API Reader
{
public:
    explicit Reader(std::string path);
    ~Reader();

    Reader(const Reader &) = delete;
    Reader & operator=(const Reader &) = delete;

    const std::string & path() const { return path_; }
    const std::vector<Field> & fields() const { return fields_; }
    std::vector<int> row_groups() const;

    /// Reads one row group into a neutral batch. `columns` is a list of field
    /// indexes; empty means all columns.
    bool readRowGroup(int row_group, const std::vector<int> & columns, Batch & out, std::string & error) const;

private:
    std::string path_;
    std::vector<Field> fields_;
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

/// Writes generated Parquet files for tests. No Arrow data-model types cross
/// this boundary.
AH_PARQUET_RAW_API std::string writeFile(
    const std::string & path,
    const std::vector<Field> & fields,
    const std::vector<Batch> & row_groups,
    Compression compression = Compression::Uncompressed);

} // namespace AH::ParquetRaw

#undef AH_PARQUET_RAW_API
