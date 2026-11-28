/// Project-facing compute API.
///
/// The project-facing compute façade mirrors the small subset of Arrow compute
/// ArrowHouse uses: function registration, scalar functions, scalar aggregate
/// functions and a handful of options structs. It lives in api::compute so it
/// cannot collide with
/// real Arrow's arrow::compute symbols. Its implementation is selected by
/// CMake: compute_arrow.cpp calls source-built Arrow directly, while
/// compute_nanoarrow.cpp uses the nanoarrow shim plus the NanoToArrowCompute
/// bridge for the kernels the shim does not provide.
#pragma once

#include <arrow/api.h>

#ifndef AH_USE_NANOARROW
// Real Arrow has no tagged type list, so project code uses this shared
// dispatch helper. The nanoarrow shim provides its own arrow/type_dispatch.h.
#include <api/type_dispatch.h>
#endif

#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace api::compute
{

using arrow::Array;
using arrow::Datum;
using arrow::Field;
using arrow::Result;
using arrow::Status;

/// Placeholder execution context; AH functions do not carry per-context state.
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

struct ScalarAggregateOptions : public FunctionOptions
{
    bool null_handling = false;
    int64_t min_count = 1;
    bool skip_nulls = true;
};

struct MatchSubstringOptions : public FunctionOptions
{
    MatchSubstringOptions() = default;
    explicit MatchSubstringOptions(std::string pattern_, bool ignore_case_ = false)
        : pattern(std::move(pattern_))
        , ignore_case(ignore_case_)
    {
    }

    std::string pattern;
    bool ignore_case = false;
};

struct SetLookupOptions : public FunctionOptions
{
    explicit SetLookupOptions(std::shared_ptr<Array> value_set_)
        : value_set(std::move(value_set_))
    {
    }

    std::shared_ptr<Array> value_set;
    bool invert = false;
};

struct RoundTemporalOptions : public FunctionOptions
{
    RoundTemporalOptions() = default;
    explicit RoundTemporalOptions(int multiple_, std::string unit_)
        : multiple(multiple_)
        , unit(std::move(unit_))
    {
    }

    int multiple = 1;
    std::string unit = "minute";
};

class Function
{
public:
    Function(std::string name, Arity arity)
        : name_(std::move(name))
        , arity_(arity)
    {
    }
    virtual ~Function() = default;

    const std::string & name() const { return name_; }
    const Arity & arity() const { return arity_; }
    virtual std::string kind() const { return "aggregate"; }

    virtual Result<Datum> Execute(const std::vector<Datum> & args, const FunctionOptions * options, ExecContext * ctx) const
    {
        return Status::NotImplemented(std::string("Function::Execute not implemented for '") + name_ + "'");
    }

private:
    friend class FunctionRegistry;

    std::string name_;
    Arity arity_;
};

class ScalarFunction : public Function
{
public:
    ScalarFunction(std::string name, Arity arity)
        : Function(std::move(name), arity)
    {
    }

    std::string kind() const override { return "scalar"; }

    Result<Datum> Execute(const std::vector<Datum> & args, const FunctionOptions * options, ExecContext * ctx) const override;
};

class ScalarAggregateFunction : public Function
{
public:
    ScalarAggregateFunction(
        std::string name,
        Arity arity,
        std::vector<std::shared_ptr<Field>> param_data_type = {},
        const FunctionOptions * default_options = nullptr)
        : Function(std::move(name), arity)
        , param_data_type_(std::move(param_data_type))
        , default_options_(default_options)
    {
    }

    const std::vector<std::shared_ptr<Field>> & param_data_type() const { return param_data_type_; }
    const FunctionOptions * default_options() const { return default_options_; }

private:
    std::vector<std::shared_ptr<Field>> param_data_type_;
    const FunctionOptions * default_options_;
};

using FunctionPtr = std::shared_ptr<Function>;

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
            return Status::Invalid("Function '" + it->first + "' is already registered");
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

inline Result<Datum> CallFunction(
    const std::string & name, const std::vector<Datum> & args, const FunctionOptions * options = nullptr, ExecContext * ctx = nullptr)
{
    auto function = GetFunctionRegistry()->GetFunction(name);
    if (!function.ok())
        return function.status();
    return (*function)->Execute(args, options, ctx);
}

} // namespace api::compute
