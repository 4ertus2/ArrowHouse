#include <shim/arrow/compute/bridge.h>

// This translation unit is compiled with the real Arrow include directories
// placed before the project paths, so these headers resolve to the source-built
// Arrow runtime rather than the nanoarrow shim. This is the nano variant's
// real-Arrow compute kernel backend.
#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <arrow/compute/api.h>
#include <arrow/compute/api_scalar.h>
#include <arrow/compute/cast.h>
#include <arrow/compute/initialize.h>

#include <cstdlib>
#include <cstring>
#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace
{

using NanoToArrowCompute::DatumKind;
using NanoToArrowCompute::OptionsKind;
using NanoToArrowCompute::RawDatum;
using NanoToArrowCompute::RawOptions;
using NanoToArrowCompute::RawResult;
using NanoToArrowCompute::RawScalar;

std::once_flag init_once;

void initializeCompute()
{
    std::call_once(init_once, [] {
        auto status = arrow::compute::Initialize();
        if (!status.ok())
            throw std::runtime_error(status.ToString());
    });
}

char * copyError(const std::string & message)
{
    auto * buffer = static_cast<char *>(std::malloc(message.size() + 1));
    if (!buffer)
        return nullptr;
    std::memcpy(buffer, message.c_str(), message.size() + 1);
    return buffer;
}

int fail(RawResult * result, const std::string & message)
{
    if (result && !result->error)
        result->error = copyError(message);
    return -1;
}

std::shared_ptr<arrow::DataType> arrowType(int type_id)
{
    switch (type_id)
    {
        case arrow::Type::NA: return arrow::null();
        case arrow::Type::BOOL: return arrow::boolean();
        case arrow::Type::UINT8: return arrow::uint8();
        case arrow::Type::INT8: return arrow::int8();
        case arrow::Type::UINT16: return arrow::uint16();
        case arrow::Type::INT16: return arrow::int16();
        case arrow::Type::UINT32: return arrow::uint32();
        case arrow::Type::INT32: return arrow::int32();
        case arrow::Type::UINT64: return arrow::uint64();
        case arrow::Type::INT64: return arrow::int64();
        case arrow::Type::HALF_FLOAT: return arrow::float16();
        case arrow::Type::FLOAT: return arrow::float32();
        case arrow::Type::DOUBLE: return arrow::float64();
        case arrow::Type::STRING: return arrow::utf8();
        case arrow::Type::BINARY: return arrow::binary();
        case arrow::Type::TIMESTAMP: return arrow::timestamp(arrow::TimeUnit::MILLI);
        case arrow::Type::DURATION: return arrow::duration(arrow::TimeUnit::MILLI);
        default: return nullptr;
    }
}

template <typename ScalarType, typename ValueType>
std::shared_ptr<arrow::Scalar> numericScalar(const std::string & bytes)
{
    ValueType value{};
    if (bytes.size() < sizeof(value))
        return nullptr;
    std::memcpy(&value, bytes.data(), sizeof(value));
    return std::make_shared<ScalarType>(value);
}

arrow::Result<std::shared_ptr<arrow::Scalar>> importScalar(const RawScalar & scalar)
{
    if (!scalar.is_valid)
    {
        auto type = arrowType(scalar.type_id);
        if (!type)
            return arrow::Status::NotImplemented("Unsupported NanoToArrowCompute null scalar type ", scalar.type_id);
        return arrow::MakeNullScalar(type);
    }

    switch (scalar.type_id)
    {
        case arrow::Type::BOOL: return numericScalar<arrow::BooleanScalar, uint8_t>(scalar.bytes);
        case arrow::Type::UINT8: return numericScalar<arrow::UInt8Scalar, uint8_t>(scalar.bytes);
        case arrow::Type::INT8: return numericScalar<arrow::Int8Scalar, int8_t>(scalar.bytes);
        case arrow::Type::UINT16: return numericScalar<arrow::UInt16Scalar, uint16_t>(scalar.bytes);
        case arrow::Type::INT16: return numericScalar<arrow::Int16Scalar, int16_t>(scalar.bytes);
        case arrow::Type::UINT32: return numericScalar<arrow::UInt32Scalar, uint32_t>(scalar.bytes);
        case arrow::Type::INT32: return numericScalar<arrow::Int32Scalar, int32_t>(scalar.bytes);
        case arrow::Type::UINT64: return numericScalar<arrow::UInt64Scalar, uint64_t>(scalar.bytes);
        case arrow::Type::INT64: return numericScalar<arrow::Int64Scalar, int64_t>(scalar.bytes);
        case arrow::Type::FLOAT: return numericScalar<arrow::FloatScalar, float>(scalar.bytes);
        case arrow::Type::DOUBLE: return numericScalar<arrow::DoubleScalar, double>(scalar.bytes);
        case arrow::Type::STRING: return std::make_shared<arrow::StringScalar>(scalar.bytes);
        case arrow::Type::BINARY: return std::make_shared<arrow::BinaryScalar>(scalar.bytes);
        default: return arrow::Status::NotImplemented("Unsupported NanoToArrowCompute scalar type ", scalar.type_id);
    }
}

/// Copy a shim ArrowArray into a real Arrow array.
///
/// ImportArray() consumes the C data struct; shim arrays are shared with the
/// caller and must stay intact, so the bridge builds fresh real arrays from
/// the raw buffers instead. This also handles the shim's byte-packed BOOL and
/// int64-backed TIMESTAMP/DURATION storage.
arrow::Result<std::shared_ptr<arrow::Array>> copyArray(const RawDatum & datum)
{
    auto * array = reinterpret_cast<const ArrowArray *>(datum.array);
    if (!array)
        return arrow::Status::Invalid("NanoToArrowCompute: null array");

    const int64_t length = array->length;
    const int64_t offset = array->offset;
    const uint8_t * validity = array->n_buffers > 0 ? reinterpret_cast<const uint8_t *>(array->buffers[0]) : nullptr;
    auto is_valid = [&](int64_t i) -> bool {
        if (!validity)
            return true;
        const int64_t pos = i + offset;
        return ((validity[pos / 8] >> (pos % 8)) & 1) != 0;
    };

#define AH_COPY_FIXED(TYPE_ID, BUILDER_TYPE, VALUE_TYPE)                                                  \
    case arrow::Type::TYPE_ID:                                                                             \
    {                                                                                                      \
        arrow::BUILDER_TYPE builder;                                                                       \
        ARROW_RETURN_NOT_OK(builder.Reserve(length));                                                      \
        if (array->n_buffers < 2)                                                                          \
            return arrow::Status::Invalid("NanoToArrowCompute: missing values buffer");                           \
        auto * values = reinterpret_cast<const VALUE_TYPE *>(array->buffers[1]);                           \
        for (int64_t i = 0; i < length; ++i)                                                               \
        {                                                                                                  \
            if (!is_valid(i))                                                                              \
                ARROW_RETURN_NOT_OK(builder.AppendNull());                                                 \
            else                                                                                           \
                ARROW_RETURN_NOT_OK(builder.Append(values[i + offset]));                                   \
        }                                                                                                  \
        return builder.Finish();                                                                           \
    }

    switch (datum.type_id)
    {
        AH_COPY_FIXED(BOOL, BooleanBuilder, uint8_t)
        AH_COPY_FIXED(UINT8, UInt8Builder, uint8_t)
        AH_COPY_FIXED(INT8, Int8Builder, int8_t)
        AH_COPY_FIXED(UINT16, UInt16Builder, uint16_t)
        AH_COPY_FIXED(INT16, Int16Builder, int16_t)
        AH_COPY_FIXED(UINT32, UInt32Builder, uint32_t)
        AH_COPY_FIXED(INT32, Int32Builder, int32_t)
        AH_COPY_FIXED(UINT64, UInt64Builder, uint64_t)
        AH_COPY_FIXED(INT64, Int64Builder, int64_t)
        AH_COPY_FIXED(FLOAT, FloatBuilder, float)
        AH_COPY_FIXED(DOUBLE, DoubleBuilder, double)
        // Shim temporal arrays use int64 storage without an attached unit.
        case arrow::Type::TIMESTAMP:
        case arrow::Type::DURATION:
        {
            arrow::Int64Builder builder;
            ARROW_RETURN_NOT_OK(builder.Reserve(length));
            if (array->n_buffers < 2)
                return arrow::Status::Invalid("NanoToArrowCompute: missing values buffer");
            auto * values = reinterpret_cast<const int64_t *>(array->buffers[1]);
            for (int64_t i = 0; i < length; ++i)
            {
                if (!is_valid(i))
                    ARROW_RETURN_NOT_OK(builder.AppendNull());
                else
                    ARROW_RETURN_NOT_OK(builder.Append(values[i + offset]));
            }
            return builder.Finish();
        }
        case arrow::Type::STRING:
        case arrow::Type::BINARY:
        {
            if (array->n_buffers < 3)
                return arrow::Status::Invalid("NanoToArrowCompute: missing string buffers");
            auto * offsets_buffer = reinterpret_cast<const int32_t *>(array->buffers[1]);
            auto * data = reinterpret_cast<const uint8_t *>(array->buffers[2]);
            if (datum.type_id == arrow::Type::STRING)
            {
                arrow::StringBuilder builder;
                ARROW_RETURN_NOT_OK(builder.Reserve(length));
                for (int64_t i = 0; i < length; ++i)
                {
                    if (!is_valid(i))
                        ARROW_RETURN_NOT_OK(builder.AppendNull());
                    else
                    {
                        const int64_t start = offsets_buffer[i + offset];
                        const int64_t size = offsets_buffer[i + offset + 1] - start;
                        ARROW_RETURN_NOT_OK(builder.Append(reinterpret_cast<const char *>(data + start), size));
                    }
                }
                return builder.Finish();
            }
            arrow::BinaryBuilder builder;
            ARROW_RETURN_NOT_OK(builder.Reserve(length));
            for (int64_t i = 0; i < length; ++i)
            {
                if (!is_valid(i))
                    ARROW_RETURN_NOT_OK(builder.AppendNull());
                else
                {
                    const int64_t start = offsets_buffer[i + offset];
                    const int64_t size = offsets_buffer[i + offset + 1] - start;
                    ARROW_RETURN_NOT_OK(builder.Append(data + start, size));
                }
            }
            return builder.Finish();
        }
        default: return arrow::Status::NotImplemented("NanoToArrowCompute: unsupported array type ", datum.type_id);
    }

#undef AH_COPY_FIXED
}

arrow::Result<arrow::Datum> importDatum(const RawDatum & datum)
{
    switch (datum.kind)
    {
        case DatumKind::Array:
        {
            auto array = copyArray(datum);
            if (!array.ok())
                return array.status();
            return arrow::Datum(*array);
        }
        case DatumKind::Scalar:
        {
            auto scalar = importScalar(datum.scalar);
            if (!scalar.ok())
                return scalar.status();
            return arrow::Datum(*scalar);
        }
        default: return arrow::Status::Invalid("Invalid NanoToArrowCompute datum kind");
    }
}

template <typename ScalarType>
bool encodeNumeric(const std::shared_ptr<arrow::Scalar> & scalar, RawScalar * out)
{
    auto typed = std::dynamic_pointer_cast<ScalarType>(scalar);
    if (!typed)
        return false;
    out->bytes.assign(reinterpret_cast<const char *>(&typed->value), sizeof(typed->value));
    return true;
}

arrow::Result<RawScalar> exportScalar(const std::shared_ptr<arrow::Scalar> & scalar)
{
    RawScalar result;
    if (!scalar || !scalar->type)
        return arrow::Status::Invalid("NanoToArrowCompute: null result scalar");

    result.type_id = static_cast<int>(scalar->type->id());
    result.is_valid = scalar->is_valid;
    if (!scalar->is_valid)
        return result;

    if (encodeNumeric<arrow::BooleanScalar>(scalar, &result) || encodeNumeric<arrow::UInt8Scalar>(scalar, &result)
        || encodeNumeric<arrow::Int8Scalar>(scalar, &result) || encodeNumeric<arrow::UInt16Scalar>(scalar, &result)
        || encodeNumeric<arrow::Int16Scalar>(scalar, &result) || encodeNumeric<arrow::UInt32Scalar>(scalar, &result)
        || encodeNumeric<arrow::Int32Scalar>(scalar, &result) || encodeNumeric<arrow::UInt64Scalar>(scalar, &result)
        || encodeNumeric<arrow::Int64Scalar>(scalar, &result) || encodeNumeric<arrow::FloatScalar>(scalar, &result)
        || encodeNumeric<arrow::DoubleScalar>(scalar, &result))
        return result;

    if (auto string = std::dynamic_pointer_cast<arrow::StringScalar>(scalar))
    {
        result.bytes = string->value->ToString();
        return result;
    }
    if (auto binary = std::dynamic_pointer_cast<arrow::BinaryScalar>(scalar))
    {
        result.bytes = binary->value ? binary->value->ToString() : std::string();
        return result;
    }
    return arrow::Status::NotImplemented("NanoToArrowCompute: unsupported result scalar type ", scalar->type->ToString());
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

/// ClickBench's EventTime column is stored as Int64 seconds in the shim, so
/// temporal kernels must see timestamp[s] rather than timestamp[ms].
arrow::Datum toTimestampSeconds(const arrow::Datum & datum)
{
    if (datum.is_array() && datum.array() && datum.array()->type && datum.array()->type->id() == arrow::Type::INT64)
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

int exportResult(const arrow::Datum & datum, bool bool_as_uint8, RawResult * result)
{
    if (datum.is_scalar())
    {
        auto scalar = exportScalar(datum.scalar());
        if (!scalar.ok())
            return fail(result, scalar.status().ToString());
        result->kind = DatumKind::Scalar;
        result->scalar = *scalar;
        result->type_id = result->scalar.type_id;
        return 0;
    }

    if (!datum.is_array())
        return fail(result, "NanoToArrowCompute: result is neither array nor scalar");

    auto output = datum.make_array();
    if (!output)
        return fail(result, "NanoToArrowCompute: could not materialize result array");
    bool exported_as_shim_bool = false;
    if (bool_as_uint8 && output->type_id() == arrow::Type::BOOL)
    {
        auto casted = arrow::compute::Cast(datum, arrow::uint8());
        if (!casted.ok())
            return fail(result, casted.status().ToString());
        output = casted->make_array();
        exported_as_shim_bool = true;
    }
    if (!output)
        return fail(result, "NanoToArrowCompute: could not cast result array");

    auto * array_struct = new ArrowArray{};
    auto * schema_struct = new ArrowSchema{};
    auto status = arrow::ExportArray(*output, array_struct, schema_struct);
    if (!status.ok())
    {
        if (array_struct->release)
            array_struct->release(array_struct);
        if (schema_struct->release)
            schema_struct->release(schema_struct);
        delete array_struct;
        delete schema_struct;
        return fail(result, status.ToString());
    }

    result->kind = DatumKind::Array;
    /// The shim stores BOOL in one byte per value. The C data buffer exported
    /// after the cast has UInt8 storage, but its logical shim type stays BOOL.
    result->type_id = exported_as_shim_bool ? static_cast<int>(arrow::Type::BOOL)
                                             : static_cast<int>(output->type_id());
    result->array = array_struct;
    result->schema = schema_struct;
    return 0;
}

} // namespace

namespace NanoToArrowCompute
{

int CallFunction(
    const char * function_name,
    const RawDatum * raw_args,
    size_t args_size,
    const RawOptions * raw_options,
    RawResult * result)
{
    if (!result)
        return -1;
    *result = RawResult{};

    try
    {
        initializeCompute();

        std::vector<arrow::Datum> args;
        args.reserve(args_size);
        for (size_t i = 0; i < args_size; ++i)
        {
            auto imported = importDatum(raw_args[i]);
            if (!imported.ok())
                return fail(result, imported.status().ToString());
            args.push_back(*imported);
        }

        const std::string name = function_name ? function_name : "";
        if (name == "minute" || name == "floor_temporal")
            for (auto & arg : args)
                arg = toTimestampSeconds(arg);

        auto normalized = normalizeArguments(std::move(args));
        if (!normalized.ok())
            return fail(result, normalized.status().ToString());
        args = std::move(*normalized);

        // FunctionOptions is not polymorphic in Arrow, but shared_ptr keeps the
        // concrete deleter alive while the base pointer is passed to kernels.
        std::shared_ptr<arrow::compute::FunctionOptions> options;
        if (raw_options && raw_options->kind == OptionsKind::MatchSubstring)
            options = std::make_shared<arrow::compute::MatchSubstringOptions>(raw_options->pattern, raw_options->ignore_case);
        else if (raw_options && raw_options->kind == OptionsKind::SetLookup)
        {
            auto value_set = importDatum(raw_options->value_set);
            if (!value_set.ok())
                return fail(result, value_set.status().ToString());
            options = std::make_shared<arrow::compute::SetLookupOptions>(*value_set);
        }
        else if (raw_options && raw_options->kind == OptionsKind::RoundTemporal)
            options = std::make_shared<arrow::compute::RoundTemporalOptions>(
                raw_options->multiple, calendarUnit(raw_options->unit));

        auto computed = arrow::compute::CallFunction(name, args, options.get());
        if (!computed.ok())
            return fail(result, computed.status().ToString());

        arrow::Datum output = *computed;
        if (name == "floor_temporal" && output.is_array())
        {
            auto casted = arrow::compute::Cast(output, arrow::int64());
            if (casted.ok())
                output = *casted;
        }

        return exportResult(output, /*bool_as_uint8=*/true, result);
    }
    catch (const std::exception & ex)
    {
        return fail(result, ex.what());
    }
    catch (...)
    {
        return fail(result, "Unknown exception in NanoToArrowCompute::CallFunction");
    }
}

void FreeResult(RawResult * result)
{
    if (!result)
        return;

    if (result->array)
    {
        auto * array = reinterpret_cast<ArrowArray *>(result->array);
        if (array->release)
            array->release(array);
        delete array;
    }
    if (result->schema)
    {
        auto * schema = reinterpret_cast<ArrowSchema *>(result->schema);
        if (schema->release)
            schema->release(schema);
        delete schema;
    }
    std::free(result->error);
    *result = RawResult{};
}

} // namespace NanoToArrowCompute
