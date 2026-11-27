cmake_minimum_required(VERSION 3.20)
project(ArrowHouse)
enable_testing()

set(ArrowHouse_SOURCE_DIR ${CMAKE_CURRENT_SOURCE_DIR})

if("${CMAKE_BUILD_TYPE}" STREQUAL "")
  set(CMAKE_BUILD_TYPE "RelWithDebInfo")
endif()

set(CMAKE_CXX_STANDARD 23)

# gcc -Wno-error=stringop-overflow
set(PEDANTIC "-Werror -Wall -Wextra -Wunreachable-code -Wpointer-arith")
set(IGNORES "-Wno-unused-parameter")
set(MUTED_ERRORS "-Wno-error=redundant-move -Wno-error=deprecated-declarations -Wno-error=array-bounds \
  -Wno-error=missing-field-initializers -Wno-error=ignored-attributes -Wno-deprecated-declarations")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -pipe -fno-omit-frame-pointer ${PEDANTIC} ${IGNORES}")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -pipe -fno-omit-frame-pointer ${PEDANTIC} ${MUTED_ERRORS} ${IGNORES}")

# nanoarrow replaces Arrow C++ in this build. It is a required submodule, so
# do not depend on a host-installed copy.
set(NANOARROW_DEBUG_EXTRA_WARNINGS OFF CACHE BOOL "" FORCE)

if (NOT GTest_FOUND)
  set(GTEST_INCLUDE_DIRS ${ArrowHouse_SOURCE_DIR}/contrib/googletest/googletest/include)
endif()

set(CMAKE_BUILD_RPATH "${CMAKE_BUILD_RPATH};${ArrowHouse_SOURCE_DIR}/contrib/arrow-runtime/lib")

# The project shim and the vendored low-level Arrow runtime both define
# arrow::* symbols with incompatible layouts. Keep those definitions local to
# each binary so the two ABIs cannot interpose on each other.
set(CMAKE_CXX_VISIBILITY_PRESET hidden)
set(CMAKE_VISIBILITY_INLINES_HIDDEN YES)

include_directories(
  ${ArrowHouse_SOURCE_DIR}/shim   # before everything else: <arrow/api.h> resolves to the nanoarrow shim
  ${ArrowHouse_SOURCE_DIR}/contrib/nanoarrow/src
  ${CMAKE_BINARY_DIR}/contrib/nanoarrow/src  # generated nanoarrow/nanoarrow_config.h
  ${GTEST_INCLUDE_DIRS}
  ${ArrowHouse_SOURCE_DIR}
  ${ArrowHouse_SOURCE_DIR}/base
  ${ArrowHouse_SOURCE_DIR}/contrib/cityhash102/include
)

add_subdirectory(contrib)
add_subdirectory(Common)
add_subdirectory(Columns)
add_subdirectory(DataStreams)

add_library(
  Agg STATIC
  AggregateFunctions/IAggregateFunction.cpp
  Aggregator.cpp
  SsaProgram.cpp

  # used in Common/Allocator
  base/common/mremap.cpp
)

add_library(arrowhouse INTERFACE)
target_link_libraries(arrowhouse INTERFACE
  Agg Columns DataStreams Common
  ch_contrib::cityhash
  ch_contrib::nanoarrow
)
target_include_directories(arrowhouse SYSTEM INTERFACE
  ${ArrowHouse_SOURCE_DIR}/shim
  ${ArrowHouse_SOURCE_DIR}/contrib/nanoarrow/src
  ${CMAKE_BINARY_DIR}/contrib/nanoarrow/src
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
