#pragma once

#include <SsaProgram.h>
#include <DataStreams/IBlockInputStream.h>

namespace AH
{

/// Applies an SSA program (assignments and filters) independently to every
/// input block. Aggregations belong to the separate aggregated stream because
/// they must see all blocks before producing a result.
class ProgramBlockInputStream final : public IBlockInputStream
{
public:
    ProgramBlockInputStream(InputStreamPtr input, Program program);

    Header getHeader() const override { return header_; }
    const Program & program() const { return program_; }

protected:
    Block readImpl() override;

private:
    Program program_;
    Header header_;
};

} // namespace AH
