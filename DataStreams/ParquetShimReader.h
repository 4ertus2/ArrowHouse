#pragma once

#include <arrow_clickhouse_types.h>
#include <DataStreams/ParquetRaw.h>

#include <memory>
#include <string>
#include <vector>

namespace AH
{

/// Minimal synchronous Parquet reader that builds ArrowHouse shim arrays
/// directly. Arrow is used only below ParquetRaw to decode file metadata and
/// page values; no Arrow Array/Table/C Data object crosses that boundary.
class ParquetShimReader
{
public:
    explicit ParquetShimReader(
        std::string path,
        const std::vector<int> & row_group_indices = {},
        const std::vector<int> & column_indices = {});

    const Header & schema() const { return schema_; }

    /// Returns one shim RecordBatch per row group, then nullptr at EOF.
    Block readNext();

private:
    ParquetRaw::Reader reader_;
    Header schema_;
    std::vector<int> row_groups_;
    std::vector<int> columns_;
    size_t next_row_group_ = 0;
};

} // namespace AH
