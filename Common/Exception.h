#pragma once

#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>

namespace AH
{

namespace ErrorCodes
{
inline constexpr int LOGICAL_ERROR = 1;
inline constexpr int CANNOT_ALLOCATE_MEMORY = 2;
inline constexpr int NO_AVAILABLE_DATA = 3;
inline constexpr int TOO_LARGE_ARRAY_SIZE = 4;
inline constexpr int CANNOT_MPROTECT = 5;
}

namespace ExceptionDetails
{

inline void appendArgument(std::ostringstream & out, std::string & format, auto && value)
{
    const auto pos = format.find("{}");
    if (pos == std::string::npos)
    {
        out << ' ' << value;
        return;
    }

    out << format.substr(0, pos) << value;
    format.erase(0, pos + 2);
}

inline std::string formatMessage(const char * format) { return format; }

template <typename... Args>
std::string formatMessage(const char * format, Args &&... args)
{
    std::ostringstream out;
    std::string rest(format);
    (appendArgument(out, rest, std::forward<Args>(args)), ...);
    out << rest;
    return out.str();
}

}

/// ArrowHouse keeps a small std::exception-based replacement for DB::Exception.
class Exception : public std::runtime_error
{
public:
    explicit Exception(const std::string & message)
        : std::runtime_error(message)
    {
    }

    template <typename... Args>
    Exception(int, const char * format, Args &&... args)
        : std::runtime_error(ExceptionDetails::formatMessage(format, std::forward<Args>(args)...))
    {
    }
};

}
