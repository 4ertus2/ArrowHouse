/// Runtime Arrow type-id dispatch with compile-time type-class tags.
#pragma once

#include <arrow/type.h>
#include <arrow/type_traits.h>

#include <functional>
#include <utility>

namespace arrow
{
template <typename... Tags>
struct TypeList
{
};

/// Real Arrow's TypeIdTraits exposes the concrete type class but no runtime id
/// member. Wrap each trait in a tag that carries the id so the same dispatcher
/// works with both real Arrow and the nanoarrow shim.
template <Type Id>
struct TypeTag : TypeIdTraits<Id>
{
    static constexpr Type id = Id;
};

template <Type... Ids>
using TypeIdList = TypeList<TypeTag<Ids>...>;

using IntegerTypeIds = TypeIdList<
    Type::UINT8,
    Type::INT8,
    Type::UINT16,
    Type::INT16,
    Type::UINT32,
    Type::INT32,
    Type::UINT64,
    Type::INT64>;

using FloatingTypeIds = TypeIdList<Type::FLOAT, Type::DOUBLE>;

using NumericTypeIds = TypeIdList<
    Type::UINT8,
    Type::INT8,
    Type::UINT16,
    Type::INT16,
    Type::UINT32,
    Type::INT32,
    Type::UINT64,
    Type::INT64,
    Type::FLOAT,
    Type::DOUBLE>;

using TemporalTypeIds = TypeIdList<Type::TIMESTAMP, Type::DURATION>;

using FixedWidthTypeIds = TypeIdList<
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
    Type::TIMESTAMP,
    Type::DURATION>;

using StringLikeTypeIds = TypeIdList<
    Type::STRING,
    Type::BINARY,
    Type::FIXED_SIZE_BINARY,
    Type::DECIMAL>;

using ScalarTypeIds = TypeIdList<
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
    Type::TIMESTAMP,
    Type::DURATION,
    Type::STRING,
    Type::BINARY,
    Type::FIXED_SIZE_BINARY,
    Type::DECIMAL>;

using ArrayTypeIds = TypeIdList<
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
    Type::TIMESTAMP,
    Type::DURATION,
    Type::STRING,
    Type::BINARY,
    Type::FIXED_SIZE_BINARY,
    Type::DECIMAL,
    Type::EXTENSION>;

struct UnmatchedTypeId
{
    Type id;
};

namespace detail
{

template <typename F, typename Fallback, typename... Args>
decltype(auto) dispatchTypeImpl(Type, TypeList<>, F&&, Fallback&& fallback, Args&&...)
{
    return std::invoke(std::forward<Fallback>(fallback));
}

template <typename Tag, typename... Rest, typename F, typename Fallback>
decltype(auto) dispatchTypeImpl(Type id, TypeList<Tag, Rest...>, F&& callback, Fallback&& fallback)
{
    if (id == Tag::id)
        return std::invoke(std::forward<F>(callback), Tag{});
    return dispatchTypeImpl(id, TypeList<Rest...>{}, std::forward<F>(callback), std::forward<Fallback>(fallback));
}

template <typename Tag, typename... Rest, typename F, typename Fallback, typename Arg, typename... Args>
decltype(auto) dispatchTypeImpl(
    Type id, TypeList<Tag, Rest...>, F&& callback, Fallback&& fallback, Arg&& arg, Args&&... args)
{
    if (id == Tag::id)
        return std::invoke(
            std::forward<F>(callback), Tag{}, std::forward<Arg>(arg), std::forward<Args>(args)...);
    return dispatchTypeImpl(
        id, TypeList<Rest...>{}, std::forward<F>(callback), std::forward<Fallback>(fallback),
        std::forward<Arg>(arg), std::forward<Args>(args)...);
}

} // namespace detail

/// Invoke fallback() if the id is not in the list. Otherwise invoke callback
/// with TypeTag<matched_id>{} and forwarded arguments.
template <typename... Tags, typename Fallback, typename F, typename... Args>
decltype(auto) dispatchTypeOr(
    Type id, TypeList<Tags...> tags, Fallback&& fallback, F&& callback, Args&&... args)
{
    return detail::dispatchTypeImpl(
        id, tags, std::forward<F>(callback), std::forward<Fallback>(fallback),
        std::forward<Args>(args)...);
}

/// Like dispatchTypeOr, but passes UnmatchedTypeId{id} to callback instead of
/// using a separate fallback. Useful for callbacks that build a Status or throw.
template <typename... Tags, typename F, typename... Args>
decltype(auto) dispatchType(Type id, TypeList<Tags...> tags, F&& callback, Args&&... args)
{
    auto fallback = [&]() -> decltype(auto) {
        return std::invoke(
            std::forward<F>(callback), UnmatchedTypeId{id}, std::forward<Args>(args)...);
    };
    return dispatchTypeOr(
        id, tags, std::move(fallback), std::forward<F>(callback), std::forward<Args>(args)...);
}

} // namespace arrow
