// The code in this file is based on original YDB source code
// which is licensed under Apache license v2.0
// See: https://github.com/ydb-platform/ydb

#pragma once

#include <Common/CompositeKey.h>
#include <Common/SortDescription.h>
#include <DataStreams/IBlockInputStream.h>

#include <cstddef>
#include <memory>

namespace AH
{

/// Final sorting stage with LIMIT/OFFSET.
///
/// The stream accepts any number of input blocks. It keeps only the best
/// (offset + limit) row references in a bounded heap, orders them according to
/// the sort description, and gathers the requested window. Memory use is
/// independent of the input size for the bounded ClickBench queries.
class TopNBlockInputStream final : public IBlockInputStream
{
public:
    TopNBlockInputStream(
        InputStreamPtr input,
        SortDescription sort_description_,
        size_t offset_,
        size_t limit_,
        Header output_header_ = nullptr);

    Header getHeader() const override { return output_header; }

protected:
    Block readImpl() override;

private:
    SortDescription sort_description;
    size_t offset;
    size_t limit;
    Header output_header;
    bool executed = false;
};

} // namespace AH
