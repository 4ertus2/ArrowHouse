#include <ah/compute_api.h>

#include <ah/compute_raw.h>

#include <cstring>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#ifdef AH_USE_NANOARROW

#include <arrow/type_dispatch.h>

#else

#include <arrow/c/bridge.h>
#include <arrow/type_traits.h>

#endif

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

#ifdef AH_USE_NANOARROW
using DataTypePtr = arrow::DataTypePtr;
using TypeId = arrow::Type;
#else
using DataTypePtr = std::shared_ptr<arrow::DataType>;
using TypeId = arrow::Type::type;
#endif

#ifdef AH_USE_NANOARROW

struct RawKeepAlive
{
};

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
        static_cast<TypeId>(type_id),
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
        static_cast<TypeId>(raw.type_id),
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

Status scalarToRaw(const std::shared_ptr<Scalar> & scalar, RawScalar * out, RawKeepAlive &)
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

Status datumToRaw(const Datum & datum, RawDatum * out, RawKeepAlive & keepalive)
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
        return scalarToRaw(datum.scalar(), &out->scalar, keepalive);
    }
    return Status::Invalid("Unsupported compute datum");
}

Status optionsToRaw(const FunctionOptions * options, RawOptions * out, RawKeepAlive & keepalive)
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
        return datumToRaw(Datum(lookup->value_set), &out->value_set, keepalive);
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

#else

using RawKeepAlive = std::vector<std::unique_ptr<ArrowArray>>;

DataTypePtr realType(int type_id)
{
    const auto id = static_cast<TypeId>(type_id);
    if (id == Type::TIMESTAMP)
        return timestamp(TimeUnit::SECOND);
    if (id == Type::DURATION)
        return duration(TimeUnit::SECOND);

    using RealTypeIds = arrow::TypeIdList<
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
        id,
        RealTypeIds{},
        []() -> DataTypePtr { return nullptr; },
        [](auto traits) -> DataTypePtr {
            using ArrowType = typename decltype(traits)::Type;
            return TypeTraits<ArrowType>::type_singleton();
        });
}

std::string bufferBytes(const std::shared_ptr<Buffer> & buffer)
{
    return buffer ? buffer->ToString() : std::string();
}

template <typename ScalarType, typename ValueType>
std::shared_ptr<Scalar> decodeRealScalar(const RawScalar & raw)
{
    ValueType value{};
    if (raw.bytes.size() < sizeof(value))
        return nullptr;
    std::memcpy(&value, raw.bytes.data(), sizeof(value));
    return std::make_shared<ScalarType>(value);
}

std::shared_ptr<Scalar> realScalar(const RawScalar & raw)
{
    auto type = realType(raw.type_id);
    if (!type)
        return nullptr;
    if (!raw.is_valid)
        return std::make_shared<NullScalar>();

    switch (static_cast<TypeId>(raw.type_id))
    {
        case Type::BOOL: return decodeRealScalar<BooleanScalar, bool>(raw);
        case Type::UINT8: return decodeRealScalar<UInt8Scalar, uint8_t>(raw);
        case Type::INT8: return decodeRealScalar<Int8Scalar, int8_t>(raw);
        case Type::UINT16: return decodeRealScalar<UInt16Scalar, uint16_t>(raw);
        case Type::INT16: return decodeRealScalar<Int16Scalar, int16_t>(raw);
        case Type::UINT32: return decodeRealScalar<UInt32Scalar, uint32_t>(raw);
        case Type::INT32: return decodeRealScalar<Int32Scalar, int32_t>(raw);
        case Type::UINT64: return decodeRealScalar<UInt64Scalar, uint64_t>(raw);
        case Type::INT64: return decodeRealScalar<Int64Scalar, int64_t>(raw);
        case Type::FLOAT: return decodeRealScalar<FloatScalar, float>(raw);
        case Type::DOUBLE: return decodeRealScalar<DoubleScalar, double>(raw);
        case Type::STRING: return std::make_shared<StringScalar>(raw.bytes);
        case Type::BINARY: return std::make_shared<BinaryScalar>(raw.bytes, std::move(type));
        default: return nullptr;
    }
}

template <typename ScalarType>
bool encodeRealScalar(const std::shared_ptr<Scalar> & scalar, RawScalar * out)
{
    auto typed = std::dynamic_pointer_cast<ScalarType>(scalar);
    if (!typed)
        return false;
    out->bytes.assign(reinterpret_cast<const char *>(&typed->value), sizeof(typed->value));
    return true;
}

Status scalarToRaw(const std::shared_ptr<Scalar> & scalar, RawScalar * out, RawKeepAlive &)
{
    if (!scalar || !scalar->type)
        return Status::Invalid("Compute scalar has no type");
    out->type_id = static_cast<int>(scalar->type->id());
    out->is_valid = scalar->is_valid;
    if (!scalar->is_valid)
        return Status::OK();

    if (encodeRealScalar<BooleanScalar>(scalar, out) || encodeRealScalar<UInt8Scalar>(scalar, out)
        || encodeRealScalar<Int8Scalar>(scalar, out) || encodeRealScalar<UInt16Scalar>(scalar, out)
        || encodeRealScalar<Int16Scalar>(scalar, out) || encodeRealScalar<UInt32Scalar>(scalar, out)
        || encodeRealScalar<Int32Scalar>(scalar, out) || encodeRealScalar<UInt64Scalar>(scalar, out)
        || encodeRealScalar<Int64Scalar>(scalar, out) || encodeRealScalar<FloatScalar>(scalar, out)
        || encodeRealScalar<DoubleScalar>(scalar, out))
        return Status::OK();

    if (auto string = std::dynamic_pointer_cast<StringScalar>(scalar))
    {
        out->bytes = bufferBytes(string->value);
        return Status::OK();
    }
    if (auto binary = std::dynamic_pointer_cast<BinaryScalar>(scalar))
    {
        out->bytes = bufferBytes(binary->value);
        return Status::OK();
    }
    if (auto timestamp_scalar = std::dynamic_pointer_cast<TimestampScalar>(scalar))
    {
        out->bytes.assign(
            reinterpret_cast<const char *>(&timestamp_scalar->value), sizeof(timestamp_scalar->value));
        return Status::OK();
    }
    if (auto duration_scalar = std::dynamic_pointer_cast<DurationScalar>(scalar))
    {
        out->bytes.assign(
            reinterpret_cast<const char *>(&duration_scalar->value), sizeof(duration_scalar->value));
        return Status::OK();
    }
    return Status::NotImplemented("Compute scalar type " + scalar->type->ToString());
}

/// ComputeRaw expects byte-packed BOOL and int64-backed temporal arrays, while
/// real Arrow stores BOOL bit-packed and carries a unit for temporal types.
/// Build storage with the expected layout but report the original type id to
/// the bridge.
Status exportBridgeArray(
    const std::shared_ptr<Array> & array, TypeId type_id, RawDatum * out, RawKeepAlive & keepalive)
{
    std::shared_ptr<Array> bridge_array = array;

    if (type_id == Type::BOOL)
    {
        UInt8Builder builder;
        ARROW_RETURN_NOT_OK(builder.Reserve(array->length()));
        const auto & typed = static_cast<const BooleanArray &>(*array);
        for (int64_t i = 0; i < array->length(); ++i)
        {
            if (array->IsNull(i))
                ARROW_RETURN_NOT_OK(builder.AppendNull());
            else
                ARROW_RETURN_NOT_OK(builder.Append(typed.Value(i) ? 1 : 0));
        }
        ARROW_ASSIGN_OR_RAISE(bridge_array, builder.Finish());
    }
    else if (type_id == Type::TIMESTAMP || type_id == Type::DURATION)
    {
        Int64Builder builder;
        ARROW_RETURN_NOT_OK(builder.Reserve(array->length()));
        for (int64_t i = 0; i < array->length(); ++i)
        {
            if (array->IsNull(i))
            {
                ARROW_RETURN_NOT_OK(builder.AppendNull());
                continue;
            }
            if (type_id == Type::TIMESTAMP)
                ARROW_RETURN_NOT_OK(
                    builder.Append(static_cast<const TimestampArray &>(*array).Value(i)));
            else
                ARROW_RETURN_NOT_OK(builder.Append(static_cast<const DurationArray &>(*array).Value(i)));
        }
        ARROW_ASSIGN_OR_RAISE(bridge_array, builder.Finish());
    }

    auto exported = std::make_unique<ArrowArray>();
    ARROW_RETURN_NOT_OK(ExportArray(*bridge_array, exported.get()));
    out->kind = DatumKind::Array;
    out->type_id = static_cast<int>(type_id);
    out->array = exported.get();
    keepalive.push_back(std::move(exported));
    return Status::OK();
}

Status datumToRaw(const Datum & datum, RawDatum * out, RawKeepAlive & keepalive)
{
    if (datum.is_array())
    {
        auto array = datum.make_array();
        if (!array)
            return Status::Invalid("Compute array has no storage");
        return exportBridgeArray(array, static_cast<TypeId>(array->type_id()), out, keepalive);
    }
    if (datum.is_scalar())
    {
        out->kind = DatumKind::Scalar;
        return scalarToRaw(datum.scalar(), &out->scalar, keepalive);
    }
    return Status::Invalid("Unsupported compute datum");
}

Status optionsToRaw(const FunctionOptions * options, RawOptions * out, RawKeepAlive & keepalive)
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
        return datumToRaw(Datum(lookup->value_set), &out->value_set, keepalive);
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
    if (raw.kind == DatumKind::Array)
    {
        if (!raw.array || !raw.schema)
        {
            AH::ComputeRaw::freeResult(&raw);
            return Status::Invalid("Compute bridge returned an incomplete array result");
        }

        const TypeId logical_id = static_cast<TypeId>(raw.type_id);
        auto type = ImportType(reinterpret_cast<ArrowSchema *>(raw.schema));
        if (!type.ok())
        {
            AH::ComputeRaw::freeResult(&raw);
            return type.status();
        }
        auto imported = ImportArray(reinterpret_cast<ArrowArray *>(raw.array), *type);
        AH::ComputeRaw::freeResult(&raw);
        if (!imported.ok())
            return imported.status();

        /// The bridge exports shim BOOL arrays as uint8 storage but reports the
        /// logical BOOL id. Rebuild real bit-packed booleans from those bytes.
        if (logical_id == Type::BOOL && (*imported)->type_id() == Type::UINT8)
        {
            const auto & bytes = static_cast<const UInt8Array &>(**imported);
            BooleanBuilder builder;
            ARROW_RETURN_NOT_OK(builder.Reserve(bytes.length()));
            for (int64_t i = 0; i < bytes.length(); ++i)
            {
                if (bytes.IsNull(i))
                    ARROW_RETURN_NOT_OK(builder.AppendNull());
                else
                    ARROW_RETURN_NOT_OK(builder.Append(bytes.Value(i) != 0));
            }
            ARROW_ASSIGN_OR_RAISE(auto booleans, builder.Finish());
            return Datum(std::move(booleans));
        }
        return Datum(*imported);
    }

    if (raw.kind == DatumKind::Scalar)
    {
        auto scalar = realScalar(raw.scalar);
        AH::ComputeRaw::freeResult(&raw);
        if (!scalar)
            return Status::Invalid("Could not decode compute scalar result");
        return Datum(scalar);
    }

    AH::ComputeRaw::freeResult(&raw);
    return Status::Invalid("Unsupported compute result kind");
}

#endif

void addFunctions(FunctionRegistry * registry, std::vector<std::pair<std::string, Arity>> functions)
{
    for (auto & [name, arity] : functions)
        registry->AddFunction(std::make_shared<ScalarFunction>(std::move(name), arity)).ok();
}

} // namespace

Result<Datum> ScalarFunction::Execute(
    const std::vector<Datum> & args, const FunctionOptions * options, ExecContext * /*ctx*/) const
{
    RawKeepAlive keepalive;
    std::vector<RawDatum> raw_args;
    raw_args.reserve(args.size());
    for (const auto & arg : args)
    {
        RawDatum raw;
        auto status = datumToRaw(arg, &raw, keepalive);
        if (!status.ok())
            return status;
        raw_args.push_back(raw);
    }

    RawOptions raw_options;
    auto status = optionsToRaw(options, &raw_options, keepalive);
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
