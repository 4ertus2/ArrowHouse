#pragma once

#include <cstddef>
#include <string>

#if defined(__GNUC__) || defined(__clang__)
#define NANO_TO_ARROW_COMPUTE_API __attribute__((visibility("default")))
#else
#define NANO_TO_ARROW_COMPUTE_API
#endif

/// Hidden real-Arrow compute backend for the nanoarrow shim.
///
/// This is the only contract between shim objects and the source-built real
/// Arrow compute kernels. No real arrow::* type or Datum crosses this boundary.
/// ArrowArray/ArrowSchema are opaque pointers with their Arrow 23 type id, so
/// the two Arrow models can keep incompatible C++ layouts.
namespace NanoToArrowCompute
{

enum class DatumKind : int
{
    None = 0,
    Array = 1,
    Scalar = 2,
};

struct RawScalar
{
    int type_id = 0;
    bool is_valid = true;
    /// Native-endian fixed-width bytes, or the raw bytes of a string scalar.
    std::string bytes;
};

struct RawDatum
{
    DatumKind kind = DatumKind::None;
    int type_id = 0;
    /// ArrowArray* / ArrowSchema* from the Arrow C data interface.
    void * array = nullptr;
    void * schema = nullptr;
    RawScalar scalar;
};

enum class OptionsKind : int
{
    None = 0,
    MatchSubstring,
    SetLookup,
    RoundTemporal,
};

struct RawOptions
{
    OptionsKind kind = OptionsKind::None;

    // MatchSubstringOptions
    std::string pattern;
    bool ignore_case = false;

    // SetLookupOptions
    bool invert = false;
    RawDatum value_set;

    // RoundTemporalOptions
    int multiple = 1;
    std::string unit;
};

struct RawResult
{
    DatumKind kind = DatumKind::None;
    int type_id = 0;
    /// Filled by the bridge; ownership is transferred to the caller.
    void * array = nullptr;
    void * schema = nullptr;
    RawScalar scalar;
    char * error = nullptr;
};

/// Returns 0 on success and a negative status code on failure. On failure,
/// result->error holds a message that must be released with FreeResult().
NANO_TO_ARROW_COMPUTE_API int CallFunction(
    const char * function_name,
    const RawDatum * args,
    size_t args_size,
    const RawOptions * options,
    RawResult * result);

NANO_TO_ARROW_COMPUTE_API void FreeResult(RawResult * result);

} // namespace NanoToArrowCompute
