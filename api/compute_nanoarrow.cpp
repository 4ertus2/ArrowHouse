/// nanoarrow-backed compute backend.
///
/// The shim does not implement scalar kernels, so only this variant goes
/// through the NanoToArrowCompute bridge to borrow source-built Arrow kernels.
/// RawResult ownership is handled by RawResultGuard below.
#include <api/compute_options.h>

#include <shim/arrow/compute/bridge.h>

#include <arrow/type_dispatch.h>

#include <cstring>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace api::detail
{

namespace
{

using NanoToArrowCompute::DatumKind;
using NanoToArrowCompute::OptionsKind;
using NanoToArrowCompute::RawDatum;
using NanoToArrowCompute::RawOptions;
using NanoToArrowCompute::RawResult;
using NanoToArrowCompute::RawScalar;

using namespace arrow;

using DataTypePtr = arrow::DataTypePtr;
using TypeId = arrow::Type;

class RawResultGuard
{
public:
    RawResultGuard() = default;
    ~RawResultGuard() { NanoToArrowCompute::FreeResult(&raw_); }

    RawResultGuard(const RawResultGuard &) = delete;
    RawResultGuard & operator=(const RawResultGuard &) = delete;

    RawResult * get() { return &raw_; }
    RawResult & value() { return raw_; }

private:
    RawResult raw_{};
};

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
        [](auto traits) -> DataTypePtr
        {
            constexpr Type id = decltype(traits)::id;
            if constexpr (id == Type::BOOL)
                return boolean();
            else if constexpr (id == Type::UINT8)
                return uint8();
            else if constexpr (id == Type::INT8)
                return int8();
            else if constexpr (id == Type::UINT16)
                return uint16();
            else if constexpr (id == Type::INT16)
                return int16();
            else if constexpr (id == Type::UINT32)
                return uint32();
            else if constexpr (id == Type::INT32)
                return int32();
            else if constexpr (id == Type::UINT64)
                return uint64();
            else if constexpr (id == Type::INT64)
                return int64();
            else if constexpr (id == Type::FLOAT)
                return float32();
            else if constexpr (id == Type::DOUBLE)
                return float64();
            else if constexpr (id == Type::STRING)
                return utf8();
            else if constexpr (id == Type::BINARY)
                return binary();
            else if constexpr (id == Type::TIMESTAMP)
                return timestamp();
            else if constexpr (id == Type::DURATION)
                return duration();
            else
                return nullptr;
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
        [&](auto traits) -> std::shared_ptr<Scalar>
        {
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

arrow::Status scalarToRaw(const std::shared_ptr<Scalar> & scalar, RawScalar * out, RawKeepAlive &)
{
    if (!scalar || !scalar->type())
        return Status::Invalid("Compute scalar has no type");
    out->type_id = static_cast<int>(scalar->type()->id());
    out->is_valid = scalar->is_valid();
    if (!scalar->is_valid())
        return Status::OK();

    if (encodeScalar<BooleanScalar>(scalar, out) || encodeScalar<UInt8Scalar>(scalar, out) || encodeScalar<Int8Scalar>(scalar, out)
        || encodeScalar<UInt16Scalar>(scalar, out) || encodeScalar<Int16Scalar>(scalar, out) || encodeScalar<UInt32Scalar>(scalar, out)
        || encodeScalar<Int32Scalar>(scalar, out) || encodeScalar<UInt64Scalar>(scalar, out) || encodeScalar<Int64Scalar>(scalar, out)
        || encodeScalar<FloatScalar>(scalar, out) || encodeScalar<DoubleScalar>(scalar, out))
        return Status::OK();

    if (auto string = std::dynamic_pointer_cast<StringLikeScalar>(scalar))
    {
        out->bytes = string->value;
        return Status::OK();
    }
    return Status::NotImplemented("Compute scalar type " + scalar->type()->ToString());
}

arrow::Status datumToRaw(const arrow::Datum & datum, RawDatum * out, RawKeepAlive & keepalive)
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

arrow::Status optionsToRaw(const ComputeOptions & options, RawOptions * out, RawKeepAlive & keepalive)
{
    switch (options.kind)
    {
        case ComputeOptionsKind::MatchSubstring:
            out->kind = OptionsKind::MatchSubstring;
            out->pattern = options.pattern;
            out->ignore_case = options.ignore_case;
            break;
        case ComputeOptionsKind::SetLookup:
            out->kind = OptionsKind::SetLookup;
            out->invert = options.invert;
            if (!options.value_set)
                return Status::Invalid("SetLookupOptions has no value set");
            return datumToRaw(Datum(options.value_set), &out->value_set, keepalive);
        case ComputeOptionsKind::RoundTemporal:
            out->kind = OptionsKind::RoundTemporal;
            out->multiple = options.multiple;
            out->unit = options.unit;
            break;
        default: break;
    }
    return Status::OK();
}

arrow::Result<arrow::Datum> resultFromRaw(RawResult & raw)
{
    std::unique_ptr<OwnedArray> owner;
    if (raw.kind == DatumKind::Array)
    {
        if (!raw.array)
            return Status::Invalid("Compute bridge returned an empty array");
        auto * array = reinterpret_cast<ArrowArray *>(raw.array);
        owner = std::make_unique<OwnedArray>(std::move(*array));
    }

    auto type = shimType(raw.type_id);
    if (!type)
        return Status::NotImplemented("Unsupported compute result type id " + std::to_string(raw.type_id));

    if (raw.kind == DatumKind::Scalar)
    {
        auto scalar = shimScalar(raw.scalar);
        if (!scalar)
            return Status::Invalid("Could not decode compute scalar result");
        return Datum(scalar);
    }

    if (!owner)
        return Status::Invalid("Unsupported compute result kind");
    return Datum(MakeTypedArray(type, std::shared_ptr<OwnedArray>(std::move(owner))));
}

} // namespace

arrow::Result<arrow::Datum> executeScalar(const std::string & name, const std::vector<arrow::Datum> & args, const ComputeOptions & options)
{
    RawKeepAlive keepalive;
    std::vector<RawDatum> raw_args;
    raw_args.reserve(args.size());
    for (const auto & arg : args)
    {
        RawDatum raw{};
        auto status = datumToRaw(arg, &raw, keepalive);
        if (!status.ok())
            return status;
        raw_args.push_back(raw);
    }

    RawOptions raw_options{};
    auto status = optionsToRaw(options, &raw_options, keepalive);
    if (!status.ok())
        return status;

    RawResultGuard guard;
    if (NanoToArrowCompute::CallFunction(name.c_str(), raw_args.data(), raw_args.size(), &raw_options, guard.get()) != 0)
    {
        const std::string message = guard.value().error ? guard.value().error : "Compute bridge failed";
        return Status::ExecutionError(message);
    }
    return resultFromRaw(guard.value());
}

} // namespace api::detail
