/// Runtime Arrow type-id dispatch that works with both the nanoarrow shim and
/// real Arrow C++.
#pragma once

#include <arrow/type.h>
#include <arrow/type_traits.h>

#include <cstddef>
#include <functional>
#include <tuple>
#include <type_traits>
#include <utility>

namespace arrow
{
#ifdef AH_USE_NANOARROW
using TypeId = Type;
#else
using TypeId = Type::type;
#endif

template <typename... Tags>
struct TypeList
{
};

/// Real Arrow's TypeIdTraits exposes the concrete type class but no id. The
/// local tag carries it so callbacks can use decltype(traits)::id with either
/// Arrow implementation.
template <TypeId Id>
struct TypeTag : TypeIdTraits<Id>
{
    static constexpr TypeId id = Id;
};

template <TypeId... Ids>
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

using BinaryTypeIds = TypeIdList<Type::STRING, Type::BINARY, Type::FIXED_SIZE_BINARY>;

namespace detail
{

template <typename Tag, typename Callback, typename Tuple, std::size_t... Indices>
decltype(auto) invokeWithTag(Callback && callback, Tuple && args, std::index_sequence<Indices...>)
{
    return std::invoke(
        std::forward<Callback>(callback), Tag{}, std::get<Indices>(std::forward<Tuple>(args))...);
}

template <typename Fallback, typename Callback, typename Tuple>
decltype(auto) dispatchImpl(TypeId, TypeList<>, Fallback && fallback, Callback &&, Tuple &&)
{
    return std::invoke(std::forward<Fallback>(fallback));
}

template <typename Tag, typename... Rest, typename Fallback, typename Callback, typename Tuple>
decltype(auto) dispatchImpl(TypeId id, TypeList<Tag, Rest...>, Fallback && fallback, Callback && callback, Tuple && args)
{
    if (id == Tag::id)
        return invokeWithTag<Tag>(
            std::forward<Callback>(callback), std::forward<Tuple>(args),
            std::make_index_sequence<std::tuple_size_v<std::decay_t<Tuple>>>{});

    return dispatchImpl(
        id, TypeList<Rest...>{}, std::forward<Fallback>(fallback), std::forward<Callback>(callback),
        std::forward<Tuple>(args));
}

} // namespace detail

/// Invoke fallback() if id is not in the list. Otherwise invoke callback with
/// TypeTag<matched_id>{} and forwarded arguments.
template <typename... Tags, typename Fallback, typename Callback, typename... Args>
decltype(auto) dispatchTypeOr(TypeId id, TypeList<Tags...> list, Fallback && fallback, Callback && callback, Args &&... args)
{
    return detail::dispatchImpl(
        id, list, std::forward<Fallback>(fallback), std::forward<Callback>(callback),
        std::forward_as_tuple(std::forward<Args>(args)...));
}

} // namespace arrow
