#include <Common/Exception.h>
#include <Common/PODArray.h>

#include <sys/mman.h>

namespace AH
{

namespace PODArrayDetails
{

#ifndef NDEBUG
void protectMemoryRegion(void * addr, size_t len, int prot)
{
    if (0 != mprotect(addr, len, prot))
        throw Exception(ErrorCodes::CANNOT_MPROTECT, "Cannot mprotect memory region");
}
#else
void protectMemoryRegion(void *, size_t, int) {}
#endif

[[noreturn]] void throw_alloc_error()
{
    throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Amount of memory requested to allocate is more than allowed");
}

}

alignas(std::max_align_t) const char empty_pod_array[empty_pod_array_size]{};

template class PODArray<UInt8, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
template class PODArray<UInt16, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
template class PODArray<UInt32, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
template class PODArray<UInt64, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;

template class PODArray<Int8, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
template class PODArray<Int16, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
template class PODArray<Int32, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
template class PODArray<Int64, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;

}
