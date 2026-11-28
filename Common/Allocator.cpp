#include <Common/Allocator.h>
#include <Common/Exception.h>

#include <base/getPageSize.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <sys/mman.h>

namespace AH
{

namespace
{

void prefaultPages([[maybe_unused]] void * buf, [[maybe_unused]] size_t len)
{
#if defined(MADV_POPULATE_WRITE)
    if (len < POPULATE_THRESHOLD)
        return;

    const auto address = reinterpret_cast<uintptr_t>(buf);
    const auto page_size = static_cast<size_t>(::getPageSize());
    const auto next_page = ((address + page_size - 1) / page_size) * page_size;
    if (next_page >= address + len)
        return;

    ::madvise(reinterpret_cast<void *>(next_page), len - (next_page - address), MADV_POPULATE_WRITE);
#endif
}

void checkSize(size_t size)
{
    if (size >= MAX_ALLOCATION_SIZE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Too large size ({}) passed to allocator", size);
}

}

extern const size_t POPULATE_THRESHOLD = std::max<size_t>(16 * 1024 * 1024, static_cast<size_t>(::getPageSize()));

template <bool clear_memory_, bool populate>
void * Allocator<clear_memory_, populate>::alloc(size_t size, size_t alignment)
{
    checkSize(size);

    void * buf = nullptr;
    if (alignment <= MALLOC_MIN_ALIGNMENT)
    {
        if constexpr (clear_memory_)
            buf = ::calloc(size, 1);
        else
            buf = ::malloc(size);

        if (buf == nullptr)
            throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Allocator: Cannot malloc {}", size);
    }
    else
    {
        int res = ::posix_memalign(&buf, alignment, size);
        if (res != 0)
            throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot allocate memory (posix_memalign) {}", size);

        if constexpr (clear_memory_)
            ::memset(buf, 0, size);
    }

    if constexpr (populate)
        prefaultPages(buf, size);

    return buf;
}

template <bool clear_memory_, bool populate>
void Allocator<clear_memory_, populate>::free(void * buf, size_t size, size_t)
{
    checkSize(size);
    ::free(buf);
}

template <bool clear_memory_, bool populate>
void * Allocator<clear_memory_, populate>::realloc(void * buf, size_t old_size, size_t new_size, size_t alignment)
{
    checkSize(new_size);

    if (old_size == new_size)
        return buf;

    if (alignment <= MALLOC_MIN_ALIGNMENT)
    {
        void * new_buf = ::realloc(buf, new_size);
        if (new_buf == nullptr)
            throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Allocator: Cannot realloc from {} to {}", old_size, new_size);

        buf = new_buf;

        if constexpr (clear_memory_)
            if (new_size > old_size)
                ::memset(static_cast<char *>(buf) + old_size, 0, new_size - old_size);
    }
    else
    {
        void * new_buf = alloc(new_size, alignment);
        ::memcpy(new_buf, buf, std::min(old_size, new_size));
        free(buf, old_size);
        buf = new_buf;
    }

    if constexpr (populate)
        prefaultPages(buf, new_size);

    return buf;
}

template class Allocator<false, false>;
template class Allocator<true, false>;
template class Allocator<false, true>;
template class Allocator<true, true>;

}
