cmake_minimum_required(VERSION 3.20)
project(ArrowHouse)
enable_testing()

set(ArrowHouse_SOURCE_DIR ${CMAKE_CURRENT_SOURCE_DIR})

if("${CMAKE_BUILD_TYPE}" STREQUAL "")
  set(CMAKE_BUILD_TYPE "RelWithDebInfo")
endif()

set(CMAKE_CXX_STANDARD 23)

# Two supported in-process data models:
#   OFF (default): real Arrow C++ types from the minimal source build.
#   ON: the nanoarrow-backed Arrow API shim.
# The Parquet bridge is built in both cases; the nano-only compute bridge is
# added only when the shim is selected.
option(AH_USE_NANOARROW "Use the nanoarrow shim as the in-process Arrow API" OFF)
if (AH_USE_NANOARROW)
  add_compile_definitions(AH_USE_NANOARROW=1)
endif ()

# Populate the ClickHouse-compatible contrib/<dep> source tree before any
# target or include path refers to it.
include(cmake/Dependencies.cmake)

# Paths shared by the top-level build, ParquetBridge and the nano compute
# bridge. The real Arrow variant sees only source-built real Arrow headers;
# the shim variant sees only the nanoarrow-backed shim.
set(AH_ARROW_SOURCE_DIR "${ArrowHouse_SOURCE_DIR}/contrib/arrow/cpp")
set(AH_ARROW_BINARY_DIR "${CMAKE_BINARY_DIR}/arrow-source-build")
set(AH_ARROW_OUTPUT_DIR "${AH_ARROW_BINARY_DIR}/release")
set(AH_ARROW_GENERATED_INCLUDE_DIR "${AH_ARROW_BINARY_DIR}/src")
set(CMAKE_BUILD_RPATH "${CMAKE_BUILD_RPATH};${AH_ARROW_OUTPUT_DIR}")

if (AH_USE_NANOARROW)
  set(AH_INPROCESS_INCLUDE_DIRS
    ${ArrowHouse_SOURCE_DIR}/shim
    ${ArrowHouse_SOURCE_DIR}/contrib/nanoarrow/src
    ${CMAKE_BINARY_DIR}/contrib/nanoarrow/src)
  set(AH_INPROCESS_LIBS ch_contrib::nanoarrow)
else ()
  set(AH_INPROCESS_INCLUDE_DIRS
    ${AH_ARROW_SOURCE_DIR}/src
    ${AH_ARROW_GENERATED_INCLUDE_DIR})
  set(AH_INPROCESS_LIBS ch_contrib::arrow ch_contrib::arrow_compute)
endif ()

# gcc -Wno-error=stringop-overflow
set(PEDANTIC "-Werror -Wall -Wextra -Wunreachable-code -Wpointer-arith")
set(IGNORES "-Wno-unused-parameter")
set(MUTED_ERRORS "-Wno-error=redundant-move -Wno-error=deprecated-declarations -Wno-error=array-bounds \
  -Wno-error=missing-field-initializers -Wno-error=ignored-attributes -Wno-deprecated-declarations")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -pipe -fno-omit-frame-pointer ${PEDANTIC} ${IGNORES}")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -pipe -fno-omit-frame-pointer ${PEDANTIC} ${MUTED_ERRORS} ${IGNORES}")

# nanoarrow is a required managed source in the shim build; never depend on a
# host-installed copy.
if (AH_USE_NANOARROW)
  set(NANOARROW_DEBUG_EXTRA_WARNINGS OFF CACHE BOOL "" FORCE)
endif ()

if (NOT GTest_FOUND)
  set(GTEST_INCLUDE_DIRS ${ArrowHouse_SOURCE_DIR}/contrib/googletest/googletest/include)
endif()

# The project shim and the source-built low-level Arrow runtime both define
# arrow::* symbols with incompatible layouts. Keep those definitions local to
# each binary so the two ABIs cannot interpose on each other.
set(CMAKE_CXX_VISIBILITY_PRESET hidden)
set(CMAKE_VISIBILITY_INLINES_HIDDEN YES)

# Keep project headers as system includes so the isolated Arrow runtime targets
# can put the real Arrow headers ahead of the shim in the same system group.
include_directories(SYSTEM
  ${AH_INPROCESS_INCLUDE_DIRS}
  ${GTEST_INCLUDE_DIRS}
  ${ArrowHouse_SOURCE_DIR}
  ${ArrowHouse_SOURCE_DIR}/base
  ${ArrowHouse_SOURCE_DIR}/contrib/cityhash102/include
)

add_subdirectory(contrib)
add_subdirectory(ParquetBridge)
if (AH_USE_NANOARROW)
  add_subdirectory(shim/arrow/compute)
endif ()
add_subdirectory(Common)
add_subdirectory(Columns)
add_subdirectory(DataStreams)

add_library(
  Agg STATIC
  AggregateFunctions/IAggregateFunction.cpp
  Aggregator.cpp
  SsaProgram.cpp
  api/compute_api.cpp

  # used in Common/Allocator and base/base/wide_integer_impl.h
  base/base/mremap.cpp
  base/base/throwError.cpp
)

if (AH_USE_NANOARROW)
  target_sources(Agg PRIVATE api/compute_nanoarrow.cpp)
else ()
  target_sources(Agg PRIVATE api/compute_arrow.cpp)
endif ()

# Only the nanoarrow backend borrows real Arrow kernels through the hidden
# NanoToArrowCompute DSO. The real backend calls source-built Arrow directly.
if (AH_USE_NANOARROW)
  target_link_libraries(Agg PRIVATE nano_to_arrow_compute)
endif ()
target_link_libraries(Agg PRIVATE ${AH_INPROCESS_LIBS})

if (NOT AH_USE_NANOARROW)
  # Project targets compile against the generated Arrow headers in this variant.
  foreach(ah_target Common Columns DataStreams Agg)
    add_dependencies(${ah_target} ah_arrow_source)
  endforeach()
endif ()

add_library(arrowhouse INTERFACE)
target_link_libraries(arrowhouse INTERFACE
  Agg Columns DataStreams Common
  ch_contrib::cityhash
  ${AH_INPROCESS_LIBS}
)
target_include_directories(arrowhouse SYSTEM INTERFACE
  ${AH_INPROCESS_INCLUDE_DIRS}
  ${ArrowHouse_SOURCE_DIR}
  ${ArrowHouse_SOURCE_DIR}/base
)

add_executable(ut_aggregator tests/ut_aggregator.cpp)
target_link_libraries(ut_aggregator arrowhouse ch_contrib::gtest)
add_test(NAME aggregator COMMAND ut_aggregator)

add_executable(ut_composite_key tests/ut_composite_key.cpp)
target_link_libraries(ut_composite_key arrowhouse ch_contrib::gtest)
add_test(NAME composite_key COMMAND ut_composite_key)

add_executable(ut_ssa_program tests/ut_ssa_program.cpp)
target_link_libraries(ut_ssa_program arrowhouse ch_contrib::gtest)
add_test(NAME ssa_program COMMAND ut_ssa_program)

add_executable(ut_parquet_shim tests/ut_parquet_shim.cpp)
target_link_libraries(ut_parquet_shim arrowhouse ch_contrib::gtest)
add_test(NAME parquet_shim COMMAND ut_parquet_shim)

add_executable(ut_parquet_parallel tests/ut_parquet_parallel.cpp)
target_link_libraries(ut_parquet_parallel arrowhouse ch_contrib::gtest)
add_test(NAME parquet_parallel COMMAND ut_parquet_parallel)

add_executable(ut_clickbench_parquet tests/ut_clickbench_parquet.cpp)
target_compile_definitions(ut_clickbench_parquet PRIVATE ARROWHOUSE_SOURCE_DIR="${ArrowHouse_SOURCE_DIR}")
target_link_libraries(ut_clickbench_parquet arrowhouse ch_contrib::gtest)
add_test(NAME clickbench_parquet COMMAND ut_clickbench_parquet)

add_executable(ut_parquet_codecs tests/ut_parquet_codecs.cpp)
target_link_libraries(ut_parquet_codecs arrowhouse ch_contrib::gtest)
add_test(NAME parquet_codecs COMMAND ut_parquet_codecs)
