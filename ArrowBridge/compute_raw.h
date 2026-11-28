#pragma once

#include <cstddef>
#include <string>

#if defined(__GNUC__) || defined(__clang__)
#define AH_COMPUTE_RAW_API __attribute__((visibility("default")))
#else
#define AH_COMPUTE_RAW_API
#endif

/// Neutral boundary used by the Arrow Compute bridge.
///
/// This header is the only contract between ArrowHouse and the
/// hidden-visibility DSO that is compiled against real Arrow headers. No real
/// arrow::* type or Datum crosses this boundary. ArrowArray/ArrowSchema are
/// passed as opaque pointers with their Arrow 23 type id, so the in-process
/// Arrow model and the runtime can keep incompatible C++ layouts.
namespace AH::ComputeRaw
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
/// result->error holds a message that must be released with freeResult().
AH_COMPUTE_RAW_API int call(
    const char * function_name,
    const RawDatum * args,
    size_t args_size,
    const RawOptions * options,
    RawResult * result);

AH_COMPUTE_RAW_API void freeResult(RawResult * result);

} // namespace AH::ComputeRaw
