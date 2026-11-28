// The code in this file is based on original ClickHouse source code
// which is licensed under Apache license v2.0
// See: https://github.com/ClickHouse/ClickHouse/

#include <DataStreams/ParallelParquetBlockInputStream.h>

#include <DataStreams/ParallelInputsSink.h>
#include <DataStreams/ParquetBlockInputStream.h>
#include <DataStreams/ParquetRaw.h>

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace AH
{

ParallelParquetBlockInputStream::ParallelParquetBlockInputStream(
    std::string path_,
    const std::vector<int> & row_group_indices,
    const std::vector<int> & column_indices,
    uint32_t max_threads_,
    size_t queue_capacity_)
    : path(std::move(path_))
    , row_groups(row_group_indices)
    , columns(column_indices)
{
    if (row_groups.empty())
        throw std::runtime_error("ParallelParquetBlockInputStream: no row groups");
    if (columns.empty())
        throw std::runtime_error("ParallelParquetBlockInputStream: no columns");

    inputs.reserve(row_groups.size());
    for (int row_group : row_groups)
        inputs.emplace_back(std::make_shared<ParquetBlockInputStream>(path, std::vector<int>{row_group}, columns));

    header = IBlockInputStream::getHeader(inputs.front());

    max_threads = std::max<uint32_t>(1, std::min<uint32_t>(max_threads_, static_cast<uint32_t>(inputs.size())));
    queue_capacity = queue_capacity_ ? queue_capacity_ : static_cast<size_t>(max_threads) * 2;
}

ParallelParquetBlockInputStream::~ParallelParquetBlockInputStream()
{
    finish();
}

void ParallelParquetBlockInputStream::cancel(bool kill)
{
    IBlockInputStream::cancel(kill);
    {
        std::lock_guard lock(mutex);
        cancelled = true;
    }
    has_blocks.notify_all();
    has_space.notify_all();
}

void ParallelParquetBlockInputStream::readPrefixImpl()
{
    {
        std::lock_guard lock(mutex);
        if (producer_started)
            return;
        producer_started = true;
    }
    producer = std::thread([this] { produce(); });
}

Block ParallelParquetBlockInputStream::readImpl()
{
    /// IInputStream::read() does not call readPrefix() automatically; start the
    /// producer lazily so direct readers work too.
    readPrefixImpl();

    Block block;
    {
        std::unique_lock lock(mutex);
        has_blocks.wait(lock, [&] { return !queue.empty() || finished || isCancelled(); });
        if (!queue.empty())
        {
            block = std::move(queue.front());
            queue.pop_front();
        }
    }
    has_space.notify_one();

    if (block)
        return block;

    finish();
    if (exception)
        std::rethrow_exception(exception);
    return {};
}

void ParallelParquetBlockInputStream::readSuffixImpl()
{
    finish();
}

void ParallelParquetBlockInputStream::produce()
{
    try
    {
        auto output = std::make_shared<QueueOutput>(*this);
        ParallelInputsSink::copyNToOne(inputs, output, max_threads, max_threads);
    }
    catch (...)
    {
        std::lock_guard lock(mutex);
        if (!exception)
            exception = std::current_exception();
    }

    {
        std::lock_guard lock(mutex);
        finished = true;
    }
    has_blocks.notify_all();
    has_space.notify_all();
}

void ParallelParquetBlockInputStream::finish()
{
    std::thread to_join;
    {
        std::lock_guard lock(mutex);
        if (!producer_joined && producer.joinable())
        {
            cancelled = true;
            to_join = std::move(producer);
            producer_joined = true;
        }
    }
    has_blocks.notify_all();
    has_space.notify_all();

    if (to_join.joinable())
        to_join.join();
}

void ParallelParquetBlockInputStream::QueueOutput::write(const Block & block)
{
    std::unique_lock lock(owner.mutex);
    owner.has_space.wait(lock, [&] { return owner.queue.size() < owner.queue_capacity || owner.cancelled; });
    if (owner.cancelled)
        return;
    owner.queue.push_back(block);
    lock.unlock();
    owner.has_blocks.notify_one();
}

} // namespace AH
