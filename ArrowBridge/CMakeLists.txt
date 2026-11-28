# Build the small Arrow C++ runtime that ArrowHouse actually uses.
#
# Arrow is not vendored here. It is compiled from the contrib/arrow submodule
# into the build tree, and only Parquet plus the scalar compute kernels are
# enabled. The nanoarrow shim remains the in-process data model; these real
# Arrow libraries are reached only through the neutral AH::ParquetRaw and
# AH::ComputeRaw C/C++ boundaries.

include(ExternalProject)

set(AH_ARROW_SOURCE_DIR "${ArrowHouse_SOURCE_DIR}/contrib/arrow/cpp")
if (NOT EXISTS "${AH_ARROW_SOURCE_DIR}/src/parquet/column_reader.h")
    message(FATAL_ERROR "contrib/arrow is missing; run git submodule update --init")
endif ()

set(AH_ARROW_BINARY_DIR "${CMAKE_BINARY_DIR}/arrow-source-build")
set(AH_ARROW_OUTPUT_DIR "${AH_ARROW_BINARY_DIR}/release")
set(AH_ARROW_GENERATED_INCLUDE_DIR "${AH_ARROW_BINARY_DIR}/src")

set(AH_ARROW_SHARED_LIB "${AH_ARROW_OUTPUT_DIR}/libarrow.so.2300.1.0")
set(AH_ARROW_COMPUTE_SHARED_LIB "${AH_ARROW_OUTPUT_DIR}/libarrow_compute.so.2300.1.0")
set(AH_PARQUET_SHARED_LIB "${AH_ARROW_OUTPUT_DIR}/libparquet.so.2300.1.0")

# Extra CMake arguments for the nested Arrow build, e.g. to reuse an already
# downloaded dependency source tree:
#   -DAH_ARROW_EXTRA_CMAKE_ARGS=-DFETCHCONTENT_SOURCE_DIR_BOOST=/path/to/boost
set(AH_ARROW_EXTRA_CMAKE_ARGS "" CACHE STRING "Extra CMake arguments for the Arrow source build")

# Arrow's bundled Thrift URL points at the Apache download mirror, which is
# often unavailable from CI. Fetch the same 0.22.0 tag from GitHub and give
# Arrow the extracted source tree instead.
set(AH_THRIFT_SOURCE_DIR "${CMAKE_BINARY_DIR}/arrow-thirdparty/thrift-src")
ExternalProject_Add(ah_thrift_source
    URL https://github.com/apache/thrift/archive/refs/tags/v0.22.0.tar.gz
    URL_HASH SHA256=c4649c5879dd56c88f1e7a1c03e0fbfcc3b2a2872fb81616bffba5aa8a225a37
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE
    SOURCE_DIR "${AH_THRIFT_SOURCE_DIR}"
    CONFIGURE_COMMAND ""
    BUILD_COMMAND ""
    INSTALL_COMMAND ""
)

ExternalProject_Add(ah_arrow_source
    SOURCE_DIR "${AH_ARROW_SOURCE_DIR}"
    BINARY_DIR "${AH_ARROW_BINARY_DIR}"
    DOWNLOAD_COMMAND ""
    UPDATE_COMMAND ""
    PATCH_COMMAND ""
    INSTALL_COMMAND ""
    DEPENDS ah_thrift_source
    CMAKE_ARGS
        -DCMAKE_C_COMPILER=${CMAKE_C_COMPILER}
        -DCMAKE_CXX_COMPILER=${CMAKE_CXX_COMPILER}
        -DCMAKE_BUILD_TYPE=Release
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
        -DARROW_SIMD_LEVEL=NONE
        -DARROW_RUNTIME_SIMD_LEVEL=NONE
        # ClickBench's hits Parquet files are Snappy-compressed; do not build the
        # other codecs just to carry unused third-party sources into the build.
        -DARROW_WITH_SNAPPY=ON
        -DARROW_WITH_LZ4=OFF
        -DARROW_WITH_ZLIB=OFF
        -DARROW_WITH_ZSTD=OFF
        -DARROW_WITH_BROTLI=OFF
        -DARROW_WITH_BZIP2=OFF
        -DARROW_WITH_RE2=OFF
        -DARROW_WITH_UTF8PROC=OFF
        -DFETCHCONTENT_SOURCE_DIR_THRIFT=${AH_THRIFT_SOURCE_DIR}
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

# The two bridge DSOs are the only project targets that see real Arrow headers.
# Their SYSTEM BEFORE include directories make <arrow/...> resolve to the
# source-built runtime instead of the global nanoarrow shim. Both ABI
# boundaries stay neutral: no arrow::Datum or Arrow C++ type crosses them, and
# hidden visibility keeps the real arrow::* symbols from interposing.
set(CMAKE_BUILD_RPATH "${CMAKE_BUILD_RPATH};${AH_ARROW_OUTPUT_DIR}")

add_library(parquet_raw SHARED "${ArrowHouse_SOURCE_DIR}/DataStreams/ParquetRaw.cpp")
add_dependencies(parquet_raw ah_arrow_source)
target_include_directories(parquet_raw SYSTEM BEFORE PRIVATE
    "${AH_ARROW_SOURCE_DIR}/src"
    "${AH_ARROW_GENERATED_INCLUDE_DIR}"
    "${ArrowHouse_SOURCE_DIR}")
target_link_libraries(parquet_raw PRIVATE ch_contrib::parquet)

add_library(compute_raw SHARED "${CMAKE_CURRENT_SOURCE_DIR}/src/ComputeRaw.cpp")
add_dependencies(compute_raw ah_arrow_source)
target_include_directories(compute_raw SYSTEM BEFORE PRIVATE
    "${AH_ARROW_SOURCE_DIR}/src"
    "${AH_ARROW_GENERATED_INCLUDE_DIR}"
    "${CMAKE_CURRENT_SOURCE_DIR}/include"
    "${ArrowHouse_SOURCE_DIR}")
target_link_libraries(compute_raw PRIVATE ch_contrib::arrow_compute)

# Real Arrow headers mark many symbols with default visibility even when both
# bridge DSOs are built with hidden visibility. Keep the exported ABI limited
# to AH::* so the shim and the source-built Arrow runtime cannot interpose.
foreach(bridge_target parquet_raw compute_raw)
    target_link_options(${bridge_target} PRIVATE
        "LINKER:--version-script=${CMAKE_CURRENT_SOURCE_DIR}/exports.map")
    set_property(TARGET ${bridge_target} APPEND PROPERTY LINK_DEPENDS
        "${CMAKE_CURRENT_SOURCE_DIR}/exports.map")
endforeach()
