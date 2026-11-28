/// Variant-neutral options passed from the compute façade to its backend.
///
/// This deliberately uses only arrow::Datum/Array plus plain values so it can
/// be included by both the nanoarrow shim and real Arrow C++ implementations
/// without pulling either compute API into the shared façade.
#pragma once

#include <arrow/api.h>

#include <memory>
#include <string>
#include <vector>

namespace api::detail
{

enum class ComputeOptionsKind
{
    None = 0,
    MatchSubstring,
    SetLookup,
    RoundTemporal,
};

struct ComputeOptions
{
    ComputeOptionsKind kind = ComputeOptionsKind::None;

    std::string pattern;
    bool ignore_case = false;

    std::shared_ptr<arrow::Array> value_set;
    bool invert = false;

    int multiple = 1;
    std::string unit;
};

arrow::Result<arrow::Datum> executeScalar(
    const std::string & name,
    const std::vector<arrow::Datum> & args,
    const ComputeOptions & options);

} // namespace api::detail
