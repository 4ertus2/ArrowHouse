#pragma once

#include <DataStreams/IBlockInputStream.h>
#include <DataStreams/ParquetShimReader.h>

#include <string>
#include <vector>

namespace AH
{

/// Reads Parquet row groups into ArrowHouse shim RecordBatches.
class ParquetBlockInputStream : public IBlockInputStream
{
public:
    explicit ParquetBlockInputStream(
        std::string path,
        const std::vector<int> & row_group_indices = {},
        const std::vector<int> & column_indices = {});

    Header getHeader() const override { return reader_.schema(); }

protected:
    Block readImpl() override;

private:
    ParquetShimReader reader_;
};

} // namespace AH
