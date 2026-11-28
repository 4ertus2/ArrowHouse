/// Minimal arrow::compute API implemented on top of the nanoarrow-backed shim.
///
/// ArrowHouse only uses a tiny fraction of the compute layer:
///   - ArrowAggregateFunctionWrapper / ArrowGroupBy derive from
///     ScalarAggregateFunction and implement Execute().
///   - GroupByOptions derives ScalarAggregateOptions.
///   - The tests register wrapped functions in a FunctionRegistry and look
///     them up again by name.
/// Kernels (Take/Filter/Sort) are NOT provided; the streams that rely on them
/// were dropped from the build.
#pragma once

#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <arrow/api.h>

namespace arrow
{
namespace compute
{

/// Placeholder execution context (kernels are not executed through it).
struct ExecContext
{
    ExecContext() = default;
    virtual ~ExecContext() = default;
};

struct Arity
{
    int num_args = 0;

    static Arity Unary() { return Arity{1}; }
    static Arity Binary() { return Arity{2}; }
    static Arity Ternary() { return Arity{3}; }
    static Arity VarArgs(int min_count) { return Arity{min_count}; }
    static Arity VarArgsFree(int min_count) { return Arity{min_count}; }
    static Arity Any(int min_args = 0)
    {
        Arity arity;
        arity.num_args = min_args;
        return arity;
    }
};

struct FunctionOptions
{
    virtual ~FunctionOptions() = default;
    virtual std::string ToString() const { return "<options>"; }
};

/// Only used as a base class of AH::GroupByOptions; the fields below mirror
/// the subset of arrow::compute::ScalarAggregateOptions ArrowHouse relies on.
struct ScalarAggregateOptions : public FunctionOptions
{
    bool null_handling = false;
    int64_t min_count = 1;
    bool skip_nulls = true;
};

/// Options for the substring kernels used by ClickBench LIKE predicates.
struct MatchSubstringOptions : public FunctionOptions
{
    MatchSubstringOptions() = default;
    explicit MatchSubstringOptions(std::string pattern_, bool ignore_case_ = false)
        : pattern(std::move(pattern_)), ignore_case(ignore_case_)
    {
    }

    std::string pattern;
    bool ignore_case = false;
};

/// Options for `is_in`. The value set is a shim array; the bridge copies it.
struct SetLookupOptions : public FunctionOptions
{
    explicit SetLookupOptions(std::shared_ptr<Array> value_set_) : value_set(std::move(value_set_)) {}

    std::shared_ptr<Array> value_set;
    bool invert = false;
};

/// Options for temporal truncation. ClickBench only needs minute truncation.
struct RoundTemporalOptions : public FunctionOptions
{
    RoundTemporalOptions() = default;
    explicit RoundTemporalOptions(int multiple_, std::string unit_) : multiple(multiple_), unit(std::move(unit_)) {}

    int multiple = 1;
    std::string unit = "minute";
};

/// A function callable through the runtime registry.
class Function
{
public:
    Function(std::string name, Arity arity) : name_(std::move(name)), arity_(arity) {}
    virtual ~Function() = default;

    const std::string & name() const { return name_; }
    const Arity & arity() const { return arity_; }
    virtual std::string kind() const { return "aggregate"; }

    /// Execute the function over the given arguments (only the subset of
    /// datums produced by ArrowHouse's own call sites is supported).
    virtual Result<Datum> Execute(
        const std::vector<Datum> & args, const FunctionOptions * options, ExecContext * ctx) const
    {
        return Status::NotImplemented(std::string("Function::Execute not implemented for '") + name_ + "'");
    }

private:
    friend class FunctionRegistry;

    /// Called by the registry to reject duplicate registrations.
    std::string name_;
    Arity arity_;
};

/// Scalar/vector kernel implemented by the hidden Arrow Compute bridge.
class ScalarFunction : public Function
{
public:
    ScalarFunction(std::string name, Arity arity) : Function(std::move(name), arity) {}

    std::string kind() const override { return "scalar"; }

    Result<Datum> Execute(
        const std::vector<Datum> & args, const FunctionOptions * options, ExecContext * ctx) const override;
};

/// Aggregate function whose Execute() runs the full AH aggregation machinery.
class ScalarAggregateFunction : public Function
{
public:
    ScalarAggregateFunction(
        std::string name, Arity arity, std::vector<std::shared_ptr<arrow::Field>> param_data_type = {},
        const FunctionOptions * default_options = nullptr)
        : Function(std::move(name), arity)
        , param_data_type_(std::move(param_data_type))
        , default_options_(default_options)
    {
    }

    const std::vector<std::shared_ptr<arrow::Field>> & param_data_type() const { return param_data_type_; }
    const FunctionOptions * default_options() const { return default_options_; }

private:
    std::vector<std::shared_ptr<arrow::Field>> param_data_type_;
    const FunctionOptions * default_options_;
};

using FunctionPtr = std::shared_ptr<Function>;

/// Global function registry (namespaced by name).
class FunctionRegistry
{
public:
    Status AddFunction(FunctionPtr function)
    {
        if (!function)
            return Status::Invalid("AddFunction: null function");
        std::lock_guard<std::mutex> lock(mutex_);
        auto [it, inserted] = table_.emplace(function->name(), std::move(function));
        if (!inserted)
            return Status::Invalid("AddFunction: function '" + it->first + "' is already registered");
        return Status::OK();
    }

    Result<FunctionPtr> GetFunction(const std::string & name) const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = table_.find(name);
        if (it == table_.end())
            return Status::Invalid("Function '" + name + "' is not registered");
        return it->second;
    }

    FunctionPtr GetFunctionOrNull(const std::string & name) const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = table_.find(name);
        return it != table_.end() ? it->second : nullptr;
    }

private:
    mutable std::mutex mutex_;
    std::map<std::string, FunctionPtr> table_;
};

namespace detail
{
void registerComputeFunctions(FunctionRegistry * registry);
}

inline FunctionRegistry * GetFunctionRegistry()
{
    static FunctionRegistry registry;
    static const bool registered = (detail::registerComputeFunctions(&registry), true);
    (void)registered;
    return &registry;
}

/// Minimal equivalent of arrow::compute::CallFunction: resolve the function by
/// name in the global registry and invoke its Execute() implementation. The
/// execution context is accepted for API compatibility; ArrowHouse's shim
/// functions do not need a per-context allocator or registry.
inline Result<Datum> CallFunction(
    const std::string & name,
    const std::vector<Datum> & args,
    const FunctionOptions * options = nullptr,
    ExecContext * ctx = nullptr)
{
    auto function = GetFunctionRegistry()->GetFunction(name);
    if (!function.ok())
        return function.status();
    return (*function)->Execute(args, options, ctx);
}

} // namespace compute
} // namespace arrow
