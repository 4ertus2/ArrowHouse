#include <DataStreams/ParquetBlockInputStream.h>

namespace AH
{

ParquetBlockInputStream::ParquetBlockInputStream(
    std::string path,
    const std::vector<int> & row_group_indices,
    const std::vector<int> & column_indices)
    : reader_(std::move(path), row_group_indices, column_indices)
{
}

Block ParquetBlockInputStream::readImpl()
{
    return reader_.readNext();
}

} // namespace AH
