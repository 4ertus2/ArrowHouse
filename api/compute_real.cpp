/// Real Arrow compute backend.
///
/// This variant uses real Arrow Datum and kernels directly. It is compiled
/// only when AH_USE_NANOARROW=OFF, so it never shares a translation unit with
/// the nanoarrow shim and no neutral bridge ABI is needed here.
#include <api/compute_options.h>

#include <arrow/compute/api.h>

#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace api::detail
{

namespace
{

std::once_flag init_once;

void initializeCompute()
{
    std::call_once(init_once, [] {
        auto status = arrow::compute::Initialize();
        if (!status.ok())
            throw std::runtime_error(status.ToString());
    });
}

/// Real compute kernels expect array and scalar arguments to have a common
/// type. ClickBench plans use small integer literals against larger columns,
/// so coerce scalar literals to the first array's type when possible.
arrow::Result<std::vector<arrow::Datum>> normalizeArguments(std::vector<arrow::Datum> args)
{
    std::shared_ptr<arrow::DataType> common_type;
    for (const auto & arg : args)
    {
        if (arg.is_array() && arg.array() && arg.array()->type)
        {
            common_type = arg.array()->type;
            break;
        }
    }
    if (!common_type)
        return args;

    for (auto & arg : args)
    {
        if (!arg.is_scalar() || !arg.scalar() || !arg.scalar()->type)
            continue;
        if (arg.scalar()->type->Equals(*common_type))
            continue;
        auto casted = arrow::compute::Cast(arg, common_type);
        if (casted.ok())
            arg = *casted;
    }
    return args;
}

/// EventTime is stored as Int64 seconds, so temporal kernels must see
/// timestamp[s] rather than a bare integer.
arrow::Datum toTimestampSeconds(const arrow::Datum & datum)
{
    if (datum.is_array() && datum.array() && datum.array()->type
        && datum.array()->type->id() == arrow::Type::INT64)
    {
        auto casted = arrow::compute::Cast(datum, arrow::timestamp(arrow::TimeUnit::SECOND));
        if (casted.ok())
            return *casted;
    }
    return datum;
}

arrow::compute::CalendarUnit calendarUnit(const std::string & unit)
{
    if (unit == "second") return arrow::compute::CalendarUnit::SECOND;
    if (unit == "hour") return arrow::compute::CalendarUnit::HOUR;
    if (unit == "day") return arrow::compute::CalendarUnit::DAY;
    if (unit == "month") return arrow::compute::CalendarUnit::MONTH;
    if (unit == "year") return arrow::compute::CalendarUnit::YEAR;
    return arrow::compute::CalendarUnit::MINUTE;
}

std::shared_ptr<arrow::compute::FunctionOptions> makeOptions(const ComputeOptions & options)
{
    switch (options.kind)
    {
        case ComputeOptionsKind::MatchSubstring:
            return std::make_shared<arrow::compute::MatchSubstringOptions>(
                options.pattern, options.ignore_case);
        case ComputeOptionsKind::SetLookup:
            if (!options.value_set)
                return nullptr;
            return std::make_shared<arrow::compute::SetLookupOptions>(
                arrow::Datum(options.value_set));
        case ComputeOptionsKind::RoundTemporal:
            return std::make_shared<arrow::compute::RoundTemporalOptions>(
                options.multiple, calendarUnit(options.unit));
        default:
            return nullptr;
    }
}

} // namespace

arrow::Result<arrow::Datum> executeScalar(
    const std::string & name,
    const std::vector<arrow::Datum> & args,
    const ComputeOptions & options)
{
    initializeCompute();

    std::vector<arrow::Datum> prepared = args;
    if (name == "minute" || name == "floor_temporal")
        for (auto & arg : prepared)
            arg = toTimestampSeconds(arg);

    auto normalized = normalizeArguments(std::move(prepared));
    if (!normalized.ok())
        return normalized.status();

    auto real_options = makeOptions(options);
    arrow::compute::FunctionOptions * options_ptr = real_options.get();
    auto computed = arrow::compute::CallFunction(name, *normalized, options_ptr);
    if (!computed.ok())
        return computed.status();

    arrow::Datum output = *computed;
    if (name == "floor_temporal" && output.is_array())
    {
        auto casted = arrow::compute::Cast(output, arrow::int64());
        if (casted.ok())
            output = *casted;
    }
    return output;
}

} // namespace api::detail
