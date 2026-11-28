// The code in this file is based on original ClickHouse source code
// which is licensed under Apache license v2.0
// See: https://github.com/ClickHouse/ClickHouse/

#pragma once

#include <DataStreams/IBlockInputStream.h>
#include <DataStreams/IBlockOutputStream.h>

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace AH
{

/// Reads Parquet row groups in parallel and exposes them as a normal block
/// input stream. The producer uses ParallelInputsSink but writes into a bounded
/// queue, so downstream filters/aggregations/top-N can start before all row
/// groups have been decoded and memory does not grow with the whole file.
class ParallelParquetBlockInputStream final : public IBlockInputStream
{
public:
    ParallelParquetBlockInputStream(
        std::string path,
        const std::vector<int> & row_group_indices,
        const std::vector<int> & column_indices,
        uint32_t max_threads,
        size_t queue_capacity = 0);

    ~ParallelParquetBlockInputStream() override;

    Header getHeader() const override { return header; }

    void cancel(bool kill = false) override;

protected:
    Block readImpl() override;
    void readPrefixImpl() override;
    void readSuffixImpl() override;

private:
    class QueueOutput final : public IBlockOutputStream
    {
    public:
        explicit QueueOutput(ParallelParquetBlockInputStream & owner_)
            : owner(owner_)
        {
        }
        Header getHeader() const override { return owner.header; }
        void write(const Block & block) override;

    private:
        ParallelParquetBlockInputStream & owner;
    };

    void produce();
    void finish();

    std::string path;
    std::vector<int> row_groups;
    std::vector<int> columns;
    InputStreams inputs;
    uint32_t max_threads = 1;
    size_t queue_capacity = 1;

    Header header;
    std::deque<Block> queue;
    mutable std::mutex mutex;
    std::condition_variable has_blocks;
    std::condition_variable has_space;
    std::thread producer;
    std::exception_ptr exception;
    bool producer_started = false;
    bool producer_joined = false;
    bool finished = false;
    bool cancelled = false;
};

} // namespace AH
