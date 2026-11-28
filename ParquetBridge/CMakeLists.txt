# Build the small Arrow C++ runtime that ArrowHouse actually uses.
#
# Arrow is not vendored here. It is fetched into the ClickHouse-compatible
# contrib/arrow path by cmake/Dependencies.cmake and compiled into the build
# tree. Parquet plus the scalar compute kernels are enabled with all Parquet
# codecs and SIMD optimizations. The in-process data model is selected by
# AH_USE_NANOARROW; Parquet is reached through the neutral AH::ParquetRaw
# boundary. The nano-only compute boundary lives in shim/arrow/compute.

include(ExternalProject)

if (NOT EXISTS "${AH_ARROW_SOURCE_DIR}/src/parquet/column_reader.h")
    message(FATAL_ERROR "contrib/arrow is missing; re-run CMake to fetch it")
endif ()

set(AH_ARROW_SHARED_LIB "${AH_ARROW_OUTPUT_DIR}/libarrow.so.2300.1.0")
set(AH_ARROW_COMPUTE_SHARED_LIB "${AH_ARROW_OUTPUT_DIR}/libarrow_compute.so.2300.1.0")
set(AH_PARQUET_SHARED_LIB "${AH_ARROW_OUTPUT_DIR}/libparquet.so.2300.1.0")

# Extra CMake arguments for the nested Arrow build. Managed contrib sources are
# passed automatically; this is only for unusual toolchain overrides.
set(AH_ARROW_EXTRA_CMAKE_ARGS "" CACHE STRING "Extra CMake arguments for the Arrow source build")

if (CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$")
    set(AH_ARROW_SIMD_DEFAULT "AVX2")
else ()
    set(AH_ARROW_SIMD_DEFAULT "DEFAULT")
endif ()
set(AH_ARROW_SIMD_LEVEL "${AH_ARROW_SIMD_DEFAULT}" CACHE STRING "Compile-time SIMD level for the Arrow source build")
set_property(CACHE AH_ARROW_SIMD_LEVEL PROPERTY STRINGS NONE SSE4_2 AVX2 AVX512 NEON SVE DEFAULT)
set(AH_ARROW_RUNTIME_SIMD_LEVEL "MAX" CACHE STRING "Maximum runtime SIMD level for the Arrow source build")
set_property(CACHE AH_ARROW_RUNTIME_SIMD_LEVEL PROPERTY STRINGS NONE SSE4_2 AVX2 AVX512 MAX)

# Snappy 1.2.2 uses AVX2 intrinsics without including their header. Arrow passes
# -march=haswell -mavx2 to that external project when runtime SIMD is enabled.
set(AH_ARROW_CXX_FLAGS "")
if (CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$")
    string(APPEND AH_ARROW_CXX_FLAGS " -include immintrin.h")
endif ()

ExternalProject_Add(ah_arrow_source
    SOURCE_DIR "${AH_ARROW_SOURCE_DIR}"
    BINARY_DIR "${AH_ARROW_BINARY_DIR}"
    DOWNLOAD_COMMAND ""
    UPDATE_COMMAND ""
    PATCH_COMMAND ""
    INSTALL_COMMAND ""
    DEPENDS ${AH_ARROW_DEP_TARGETS}
    CMAKE_ARGS
        -DCMAKE_C_COMPILER=${CMAKE_C_COMPILER}
        -DCMAKE_CXX_COMPILER=${CMAKE_CXX_COMPILER}
        -DCMAKE_CXX_FLAGS=${AH_ARROW_CXX_FLAGS}
        -DCMAKE_BUILD_TYPE=Release
        -DCMAKE_PROJECT_INCLUDE=${AH_ARROW_THIRDPARTY_ENV_SCRIPT}
        -DFETCHCONTENT_SOURCE_DIR_BOOST=${ArrowHouse_SOURCE_DIR}/contrib/boost
        -DFETCHCONTENT_SOURCE_DIR_LZ4=${ArrowHouse_SOURCE_DIR}/contrib/lz4
        -DFETCHCONTENT_SOURCE_DIR_RE2=${ArrowHouse_SOURCE_DIR}/contrib/re2
        -DFETCHCONTENT_SOURCE_DIR_THRIFT=${ArrowHouse_SOURCE_DIR}/contrib/thrift
        -DARROW_BUILD_SHARED=ON
        -DARROW_BUILD_STATIC=OFF
        -DARROW_BUILD_TESTS=OFF
        -DARROW_BUILD_BENCHMARKS=OFF
        -DARROW_BUILD_EXAMPLES=OFF
        -DARROW_BUILD_UTILITIES=OFF
        -DARROW_BUILD_INTEGRATION=OFF
        -DARROW_DEPENDENCY_SOURCE=BUNDLED
        -DARROW_COMPUTE=ON
        -DARROW_PARQUET=ON
        -DARROW_IPC=OFF
        -DARROW_ACERO=OFF
        -DARROW_DATASET=OFF
        -DARROW_FILESYSTEM=OFF
        -DARROW_CSV=OFF
        -DARROW_JSON=OFF
        -DARROW_FLIGHT=OFF
        -DARROW_GANDIVA=OFF
        -DARROW_JEMALLOC=OFF
        -DARROW_MIMALLOC=OFF
        -DARROW_SIMD_LEVEL=${AH_ARROW_SIMD_LEVEL}
        -DARROW_RUNTIME_SIMD_LEVEL=${AH_ARROW_RUNTIME_SIMD_LEVEL}
        # ArrowHouse reads general Parquet files, not just ClickBench's Snappy
        # files. Build every codec Arrow supports for Parquet pages.
        -DARROW_WITH_SNAPPY=ON
        -DARROW_WITH_LZ4=ON
        -DARROW_WITH_ZLIB=ON
        -DARROW_WITH_ZSTD=ON
        -DARROW_WITH_BROTLI=ON
        -DARROW_WITH_BZ2=ON
        # RE2 and utf8proc unlock the general Arrow string kernels.
        -DARROW_WITH_RE2=ON
        -DARROW_WITH_UTF8PROC=ON
        ${AH_ARROW_EXTRA_CMAKE_ARGS}
    BUILD_BYPRODUCTS
        "${AH_ARROW_SHARED_LIB}"
        "${AH_ARROW_COMPUTE_SHARED_LIB}"
        "${AH_PARQUET_SHARED_LIB}"
)

add_library(ch_contrib::arrow SHARED IMPORTED GLOBAL)
set_target_properties(ch_contrib::arrow PROPERTIES
    IMPORTED_LOCATION "${AH_ARROW_SHARED_LIB}")

add_library(ch_contrib::arrow_compute SHARED IMPORTED GLOBAL)
set_target_properties(ch_contrib::arrow_compute PROPERTIES
    IMPORTED_LOCATION "${AH_ARROW_COMPUTE_SHARED_LIB}"
    INTERFACE_LINK_LIBRARIES ch_contrib::arrow)

add_library(ch_contrib::parquet SHARED IMPORTED GLOBAL)
set_target_properties(ch_contrib::parquet PROPERTIES
    IMPORTED_LOCATION "${AH_PARQUET_SHARED_LIB}"
    INTERFACE_LINK_LIBRARIES ch_contrib::arrow)

# This bridge DSO compiles against the source-built real Arrow headers in both
# variants. SYSTEM BEFORE include directories make <arrow/...> resolve to that
# runtime instead of the nanoarrow shim. The ABI stays neutral: no arrow::Datum
# or Arrow C++ type crosses it, and hidden visibility keeps the real arrow::*
# symbols from interposing.
add_library(parquet_raw SHARED "${ArrowHouse_SOURCE_DIR}/DataStreams/ParquetRaw.cpp")
add_dependencies(parquet_raw ah_arrow_source)
target_include_directories(parquet_raw SYSTEM BEFORE PRIVATE
    "${AH_ARROW_SOURCE_DIR}/src"
    "${AH_ARROW_GENERATED_INCLUDE_DIR}"
    "${ArrowHouse_SOURCE_DIR}")
target_link_libraries(parquet_raw PRIVATE ch_contrib::parquet)

# Real Arrow headers mark many symbols with default visibility even when the
# bridge is built hidden. Keep the exported ABI limited to AH::* so the shim
# and the source-built Arrow runtime cannot interpose.
target_link_options(parquet_raw PRIVATE
    "LINKER:--version-script=${CMAKE_CURRENT_SOURCE_DIR}/exports.map")
set_property(TARGET parquet_raw APPEND PROPERTY LINK_DEPENDS
    "${CMAKE_CURRENT_SOURCE_DIR}/exports.map")
