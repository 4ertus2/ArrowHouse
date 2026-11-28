/// Shim for <arrow/status.h> and <arrow/result.h>.
#pragma once

#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <nanoarrow/nanoarrow.h>

namespace arrow
{

// Forward declarations used before full definitions appear.
class Array;
class ArrayBuilder;
class Field;
class RecordBatch;
class Scalar;
struct ArrayData;

/// Status codes (same names used by ArrowHouse via arrow::StatusCode::...).
enum class StatusCode
{
    OK = 0,
    OutOfMemory = 1,
    KeyError = 2,
    TypeError = 3,
    Invalid = 4,
    IOError = 5,
    NotImplemented = 6,
    ExecutionError = 7,
    IndexError = 8,
    CapacityError = 9,
};

class Status
{
public:
    using Code = StatusCode;

    Status() = default;
    Status(StatusCode code, std::string message) : code_(code), message_(std::move(message)) {}

    static Status OK() { return {}; }
    static Status Invalid(std::string message) { return Status(StatusCode::Invalid, std::move(message)); }
    static Status NotImplemented(std::string message) { return Status(StatusCode::NotImplemented, std::move(message)); }
    static Status IOError(std::string message) { return Status(StatusCode::IOError, std::move(message)); }
    static Status ExecutionError(std::string message) { return Status(StatusCode::ExecutionError, std::move(message)); }
    static Status IndexError(std::string message) { return Status(StatusCode::IndexError, std::move(message)); }

    bool ok() const { return code_ == StatusCode::OK; }
    bool IsIOError() const { return code_ == StatusCode::IOError; }
    bool IsOutOfMemory() const { return code_ == StatusCode::OutOfMemory; }
    StatusCode code() const { return code_; }
    const std::string & message() const { return message_; }
    std::string ToString() const
    {
        switch (code_)
        {
            case StatusCode::OK: return "OK";
            case StatusCode::Invalid: return "Invalid: " + message_;
            case StatusCode::NotImplemented: return "NotImplemented: " + message_;
            case StatusCode::IOError: return "IOError: " + message_;
            case StatusCode::ExecutionError: return "ExecutionError: " + message_;
            default: return message_;
        }
    }

private:
    StatusCode code_ = StatusCode::OK;
    std::string message_;
};

template <typename T>
class Result
{
public:
    Result() = default;
    Result(T value) : value_(std::move(value)) {}
    Result(Status status) : status_(std::move(status)) {}

    Status status() const { return status_; }
    bool ok() const { return status_.ok(); }
    operator bool() const { return ok(); }

    T & operator*() { return value_; }
    const T & operator*() const { return value_; }
    T * operator->() { return &value_; }
    const T * operator->() const { return &value_; }

private:
    Status status_;
    T value_;
};

/// Memory pool placeholder (nanoarrow owns its allocations).
struct MemoryPool
{
};
inline MemoryPool * default_memory_pool() { return nullptr; }

inline Status statusFromNanarrowCode(int code, const char * context = nullptr)
{
    if (code == NANOARROW_OK)
        return Status::OK();
    std::string message = "nanoarrow error (code " + std::to_string(code) + ")";
    if (context)
        message = std::string(context) + ": " + message;
    return Status::ExecutionError(std::move(message));
}

} // namespace arrow
