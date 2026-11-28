#include <api/compute_api.h>
#include <api/compute_options.h>

#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace api::compute
{

namespace
{

api::detail::ComputeOptions toComputeOptions(const FunctionOptions * options)
{
    api::detail::ComputeOptions out;
    if (!options)
        return out;

    if (const auto * match = dynamic_cast<const MatchSubstringOptions *>(options))
    {
        out.kind = api::detail::ComputeOptionsKind::MatchSubstring;
        out.pattern = match->pattern;
        out.ignore_case = match->ignore_case;
    }
    else if (const auto * lookup = dynamic_cast<const SetLookupOptions *>(options))
    {
        out.kind = api::detail::ComputeOptionsKind::SetLookup;
        out.value_set = lookup->value_set;
        out.invert = lookup->invert;
    }
    else if (const auto * round = dynamic_cast<const RoundTemporalOptions *>(options))
    {
        out.kind = api::detail::ComputeOptionsKind::RoundTemporal;
        out.multiple = round->multiple;
        out.unit = round->unit;
    }
    return out;
}

void addFunctions(FunctionRegistry * registry, std::vector<std::pair<std::string, Arity>> functions)
{
    for (auto & [name, arity] : functions)
        registry->AddFunction(std::make_shared<ScalarFunction>(std::move(name), arity)).ok();
}

} // namespace

arrow::Result<arrow::Datum> ScalarFunction::Execute(
    const std::vector<arrow::Datum> & args, const FunctionOptions * options, ExecContext * /*ctx*/) const
{
    return api::detail::executeScalar(name(), args, toComputeOptions(options));
}

namespace detail
{

void registerComputeFunctions(FunctionRegistry * registry)
{
    addFunctions(
        registry,
        {
            {"cast", Arity::Unary()},
            {"is_valid", Arity::Unary()},
            {"is_null", Arity::Unary()},
            {"equal", Arity::Binary()},
            {"not_equal", Arity::Binary()},
            {"less", Arity::Binary()},
            {"less_equal", Arity::Binary()},
            {"greater", Arity::Binary()},
            {"greater_equal", Arity::Binary()},
            {"invert", Arity::Unary()},
            {"and", Arity::Binary()},
            {"or", Arity::Binary()},
            {"xor", Arity::Binary()},
            {"add", Arity::Binary()},
            {"subtract", Arity::Binary()},
            {"multiply", Arity::Binary()},
            {"divide", Arity::Binary()},
            {"modulo", Arity::Binary()},
            {"abs", Arity::Unary()},
            {"negate", Arity::Unary()},
            {"binary_length", Arity::Unary()},
            {"match_substring", Arity::Unary()},
            {"match_like", Arity::Unary()},
            {"starts_with", Arity::Unary()},
            {"ends_with", Arity::Unary()},
            {"is_in", Arity::Unary()},
            {"if_else", Arity::Ternary()},
            {"minute", Arity::Unary()},
            {"floor_temporal", Arity::Unary()},
            {"floor", Arity::Unary()},
            {"ceil", Arity::Unary()},
            {"trunc", Arity::Unary()},
            {"round", Arity::Unary()},
        });
}

} // namespace detail

} // namespace arrow::compute
