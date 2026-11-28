#include <arrow/compute/api.h>

#include <ah/compute_raw.h>

#include <cstring>
#include <memory>
#include <string>
#include <vector>

namespace arrow::compute
{

namespace
{

using AH::ComputeRaw::DatumKind;
using AH::ComputeRaw::OptionsKind;
using AH::ComputeRaw::RawDatum;
using AH::ComputeRaw::RawOptions;
using AH::ComputeRaw::RawResult;
using AH::ComputeRaw::RawScalar;

DataTypePtr shimType(int type_id)
{
    using ComputeTypeIds = arrow::TypeIdList<
        Type::BOOL,
        Type::UINT8,
        Type::INT8,
        Type::UINT16,
        Type::INT16,
        Type::UINT32,
        Type::INT32,
        Type::UINT64,
        Type::INT64,
        Type::FLOAT,
        Type::DOUBLE,
        Type::STRING,
        Type::BINARY,
        Type::TIMESTAMP,
        Type::DURATION>;

    return arrow::dispatchTypeOr(
        static_cast<Type>(type_id),
        ComputeTypeIds{},
        []() -> DataTypePtr { return nullptr; },
        [](auto traits) -> DataTypePtr {
            constexpr Type id = decltype(traits)::id;
            if constexpr (id == Type::BOOL) return boolean();
            else if constexpr (id == Type::UINT8) return uint8();
            else if constexpr (id == Type::INT8) return int8();
            else if constexpr (id == Type::UINT16) return uint16();
            else if constexpr (id == Type::INT16) return int16();
            else if constexpr (id == Type::UINT32) return uint32();
            else if constexpr (id == Type::INT32) return int32();
            else if constexpr (id == Type::UINT64) return uint64();
            else if constexpr (id == Type::INT64) return int64();
            else if constexpr (id == Type::FLOAT) return float32();
            else if constexpr (id == Type::DOUBLE) return float64();
            else if constexpr (id == Type::STRING) return utf8();
            else if constexpr (id == Type::BINARY) return binary();
            else if constexpr (id == Type::TIMESTAMP) return timestamp();
            else if constexpr (id == Type::DURATION) return duration();
            else return nullptr;
        });
}

template <typename ScalarType, typename ValueType>
std::shared_ptr<Scalar> makeScalar(const std::string & bytes)
{
    ValueType value{};
    if (bytes.size() < sizeof(value))
        return nullptr;
    std::memcpy(&value, bytes.data(), sizeof(value));
    return std::make_shared<ScalarType>(value);
}

std::shared_ptr<Scalar> shimScalar(const RawScalar & raw)
{
    auto type = shimType(raw.type_id);
    if (!type)
        return nullptr;
    if (!raw.is_valid)
        return std::make_shared<NullScalar>(std::move(type));

    using RawScalarTypeIds = arrow::TypeIdList<
        Type::BOOL,
        Type::UINT8,
        Type::INT8,
        Type::UINT16,
        Type::INT16,
        Type::UINT32,
        Type::INT32,
        Type::UINT64,
        Type::INT64,
        Type::FLOAT,
        Type::DOUBLE,
        Type::STRING,
        Type::BINARY>;

    return arrow::dispatchTypeOr(
        static_cast<Type>(raw.type_id),
        RawScalarTypeIds{},
        []() -> std::shared_ptr<Scalar> { return nullptr; },
        [&](auto traits) -> std::shared_ptr<Scalar> {
            constexpr Type id = decltype(traits)::id;
            if constexpr (id == Type::STRING)
                return std::make_shared<StringScalar>(raw.bytes);
            else if constexpr (id == Type::BINARY)
                return std::make_shared<StringLikeScalar>(raw.bytes, std::move(type));
            else
            {
                using ArrowType = typename decltype(traits)::Type;
                using ScalarType = NumericScalar<ArrowType>;
                using ValueType = typename arrow::TypeTraits<ArrowType>::CType;
                return makeScalar<ScalarType, ValueType>(raw.bytes);
            }
        });
}

template <typename ScalarType>
bool encodeScalar(const std::shared_ptr<Scalar> & scalar, RawScalar * out)
{
    auto typed = std::dynamic_pointer_cast<ScalarType>(scalar);
    if (!typed)
        return false;
    out->bytes.assign(reinterpret_cast<const char *>(&typed->value), sizeof(typed->value));
    return true;
}

Status scalarToRaw(const std::shared_ptr<Scalar> & scalar, RawScalar * out)
{
    if (!scalar || !scalar->type())
        return Status::Invalid("Compute scalar has no type");
    out->type_id = static_cast<int>(scalar->type()->id());
    out->is_valid = scalar->is_valid();
    if (!scalar->is_valid())
        return Status::OK();

    if (encodeScalar<BooleanScalar>(scalar, out) || encodeScalar<UInt8Scalar>(scalar, out)
        || encodeScalar<Int8Scalar>(scalar, out) || encodeScalar<UInt16Scalar>(scalar, out)
        || encodeScalar<Int16Scalar>(scalar, out) || encodeScalar<UInt32Scalar>(scalar, out)
        || encodeScalar<Int32Scalar>(scalar, out) || encodeScalar<UInt64Scalar>(scalar, out)
        || encodeScalar<Int64Scalar>(scalar, out) || encodeScalar<FloatScalar>(scalar, out)
        || encodeScalar<DoubleScalar>(scalar, out))
        return Status::OK();

    if (auto string = std::dynamic_pointer_cast<StringLikeScalar>(scalar))
    {
        out->bytes = string->value;
        return Status::OK();
    }
    return Status::NotImplemented("Compute scalar type " + scalar->type()->ToString());
}

Status datumToRaw(const Datum & datum, RawDatum * out)
{
    if (datum.is_array())
    {
        auto data = datum.array_data();
        if (!data || !data->owner)
            return Status::Invalid("Compute array has no storage");
        out->kind = DatumKind::Array;
        out->type_id = static_cast<int>(data->type->id());
        out->array = &data->owner->array;
        return Status::OK();
    }
    if (datum.is_scalar())
    {
        out->kind = DatumKind::Scalar;
        return scalarToRaw(datum.scalar(), &out->scalar);
    }
    return Status::Invalid("Unsupported compute datum");
}

Status optionsToRaw(const FunctionOptions * options, RawOptions * out)
{
    if (!options)
        return Status::OK();

    if (auto * match = dynamic_cast<const MatchSubstringOptions *>(options))
    {
        out->kind = OptionsKind::MatchSubstring;
        out->pattern = match->pattern;
        out->ignore_case = match->ignore_case;
    }
    else if (auto * lookup = dynamic_cast<const SetLookupOptions *>(options))
    {
        out->kind = OptionsKind::SetLookup;
        out->invert = lookup->invert;
        if (!lookup->value_set)
            return Status::Invalid("SetLookupOptions has no value set");
        return datumToRaw(Datum(lookup->value_set), &out->value_set);
    }
    else if (auto * round = dynamic_cast<const RoundTemporalOptions *>(options))
    {
        out->kind = OptionsKind::RoundTemporal;
        out->multiple = round->multiple;
        out->unit = round->unit;
    }
    return Status::OK();
}

Result<Datum> resultFromRaw(RawResult & raw)
{
    std::unique_ptr<OwnedArray> owner;
    if (raw.kind == DatumKind::Array)
    {
        if (!raw.array)
        {
            AH::ComputeRaw::freeResult(&raw);
            return Status::Invalid("Compute bridge returned an empty array");
        }
        auto * array = reinterpret_cast<ArrowArray *>(raw.array);
        owner = std::make_unique<OwnedArray>(std::move(*array));
    }

    auto type = shimType(raw.type_id);
    if (!type)
    {
        AH::ComputeRaw::freeResult(&raw);
        return Status::NotImplemented("Unsupported compute result type id " + std::to_string(raw.type_id));
    }

    if (raw.kind == DatumKind::Scalar)
    {
        auto scalar = shimScalar(raw.scalar);
        AH::ComputeRaw::freeResult(&raw);
        if (!scalar)
            return Status::Invalid("Could not decode compute scalar result");
        return Datum(scalar);
    }

    if (!owner)
    {
        AH::ComputeRaw::freeResult(&raw);
        return Status::Invalid("Unsupported compute result kind");
    }
    AH::ComputeRaw::freeResult(&raw);
    return Datum(MakeTypedArray(type, std::shared_ptr<OwnedArray>(std::move(owner))));
}

void addFunctions(FunctionRegistry * registry, std::vector<std::pair<std::string, Arity>> functions)
{
    for (auto & [name, arity] : functions)
        registry->AddFunction(std::make_shared<ScalarFunction>(std::move(name), arity)).ok();
}

} // namespace

Result<Datum> ScalarFunction::Execute(
    const std::vector<Datum> & args, const FunctionOptions * options, ExecContext * /*ctx*/) const
{
    std::vector<RawDatum> raw_args;
    raw_args.reserve(args.size());
    for (const auto & arg : args)
    {
        RawDatum raw;
        auto status = datumToRaw(arg, &raw);
        if (!status.ok())
            return status;
        raw_args.push_back(raw);
    }

    RawOptions raw_options;
    auto status = optionsToRaw(options, &raw_options);
    if (!status.ok())
        return status;

    RawResult raw_result;
    if (AH::ComputeRaw::call(name().c_str(), raw_args.data(), raw_args.size(), &raw_options, &raw_result) != 0)
    {
        std::string message = raw_result.error ? raw_result.error : "Compute bridge failed";
        AH::ComputeRaw::freeResult(&raw_result);
        return Status::ExecutionError(std::move(message));
    }
    return resultFromRaw(raw_result);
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
