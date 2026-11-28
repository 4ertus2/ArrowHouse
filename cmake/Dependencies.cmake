# Managed dependency sources.
#
# ArrowHouse uses the same contrib/<dep> layout as the matching ClickHouse
# revision, but CMake owns acquisition instead of git submodules. Every source
# tree is pinned to an exact commit and verified with a marker file. A fresh
# checkout needs only a CMake configure; no `git submodule update --init`.

include(FetchContent)
include(ExternalProject)

# We only need FetchContent as a downloader; the fetched trees are added by the
# existing contrib CMake files, not here.
if (POLICY CMP0169)
    cmake_policy(SET CMP0169 OLD)
endif ()

# These are the revisions used by the ClickHouse-compatible baseline. Override
# them only when moving ArrowHouse to a different ClickHouse revision, and remove
# the corresponding contrib/<dep> directory when changing a pin.
set(AH_ARROW_REVISION "82a374e5f3de5b744f26591e6cd96de6349c76d9" CACHE STRING
    "ClickHouse-compatible Arrow source revision")
set(AH_GOOGLETEST_REVISION "063de7e9578f82b369302001269680b4b1553359" CACHE STRING
    "ClickHouse-compatible googletest source revision")
set(AH_NANOARROW_REVISION "a579fbf5d192e85b6249935e117de7d02a6dc4e9" CACHE STRING
    "ClickHouse-compatible nanoarrow source revision")

option(AH_DEPS_FORCE_FETCH "Refetch managed contrib dependencies even when a source tree is present" OFF)

function(ah_fetch_git_source name repository revision destination)
    set(marker "${destination}/.ah-source")
    set(expected "${repository}\n${revision}\n")

    if (NOT AH_DEPS_FORCE_FETCH AND EXISTS "${marker}")
        file(READ "${marker}" actual)
        if (actual STREQUAL expected)
            message(STATUS "contrib/${name}: already at ${revision}")
            return()
        endif ()
    endif ()

    if (NOT AH_DEPS_FORCE_FETCH AND EXISTS "${destination}/.git")
        execute_process(
            COMMAND git -C "${destination}" rev-parse HEAD
            OUTPUT_VARIABLE actual_revision
            OUTPUT_STRIP_TRAILING_WHITESPACE
            ERROR_QUIET
            RESULT_VARIABLE git_result)
        if (git_result EQUAL 0 AND actual_revision STREQUAL revision)
            file(WRITE "${marker}" "${expected}")
            message(STATUS "contrib/${name}: adopted existing checkout at ${revision}")
            return()
        endif ()
        message(FATAL_ERROR
            "contrib/${name} is at ${actual_revision}, expected ${revision}. "
            "Remove that directory or configure with -DAH_DEPS_FORCE_FETCH=ON.")
    endif ()

    if (EXISTS "${destination}")
        if (AH_DEPS_FORCE_FETCH)
            file(REMOVE_RECURSE "${destination}")
        else ()
            message(FATAL_ERROR
                "contrib/${name} exists without a recognized checkout. "
                "Remove that directory or configure with -DAH_DEPS_FORCE_FETCH=ON.")
        endif ()
    endif ()

    get_filename_component(destination_parent "${destination}" DIRECTORY)
    file(MAKE_DIRECTORY "${destination_parent}")

    message(STATUS "Fetching contrib/${name} at ${revision}")
    FetchContent_Declare(ah_dep_${name}
        GIT_REPOSITORY "${repository}"
        GIT_TAG "${revision}"
        SOURCE_DIR "${destination}"
        BINARY_DIR "${CMAKE_BINARY_DIR}/deps/${name}-populate"
        DOWNLOAD_NO_PROGRESS TRUE)
    FetchContent_GetProperties(ah_dep_${name})
    if (NOT ah_dep_${name}_POPULATED)
        FetchContent_Populate(ah_dep_${name})
    endif ()

    file(WRITE "${marker}" "${expected}")
endfunction()

ah_fetch_git_source(
    arrow
    https://github.com/ClickHouse/arrow.git
    "${AH_ARROW_REVISION}"
    "${ArrowHouse_SOURCE_DIR}/contrib/arrow")

ah_fetch_git_source(
    googletest
    https://github.com/google/googletest.git
    "${AH_GOOGLETEST_REVISION}"
    "${ArrowHouse_SOURCE_DIR}/contrib/googletest")

if (AH_USE_NANOARROW)
    ah_fetch_git_source(
        nanoarrow
        https://github.com/apache/arrow-nanoarrow.git
        "${AH_NANOARROW_REVISION}"
        "${ArrowHouse_SOURCE_DIR}/contrib/nanoarrow")
endif ()

# Arrow's bundled third-party sources also live in ClickHouse-style
# contrib/<dep> paths. Arrow's own versions.txt is the source of truth for the
# exact version and SHA256 of each archive. Sources consumed through
# FetchContent are passed to the nested Arrow build via SOURCE_DIR overrides;
# ExternalProject-based dependencies are given the same verified local archive
# through ARROW_<DEP>_URL.
if (NOT DEFINED AH_ARROW_SOURCE_DIR)
    set(AH_ARROW_SOURCE_DIR "${ArrowHouse_SOURCE_DIR}/contrib/arrow/cpp")
endif ()
set(AH_ARROW_THIRDPARTY_VERSIONS "${AH_ARROW_SOURCE_DIR}/thirdparty/versions.txt")
if (NOT EXISTS "${AH_ARROW_THIRDPARTY_VERSIONS}")
    message(FATAL_ERROR "Arrow third-party version manifest is missing: ${AH_ARROW_THIRDPARTY_VERSIONS}")
endif ()

function(ah_arrow_thirdparty_value variable output)
    file(STRINGS "${AH_ARROW_THIRDPARTY_VERSIONS}" matches REGEX "^${variable}=")
    if (NOT matches)
        message(FATAL_ERROR "${variable} is missing from ${AH_ARROW_THIRDPARTY_VERSIONS}")
    endif ()
    list(GET matches 0 line)
    string(REGEX REPLACE "^${variable}=" "" value "${line}")
    set(${output} "${value}" PARENT_SCOPE)
endfunction()

set(AH_ARROW_THIRDPARTY_ARCHIVE_DIR "${CMAKE_BINARY_DIR}/deps/thirdparty-archives")
set(AH_ARROW_THIRDPARTY_ENV_SCRIPT "${CMAKE_BINARY_DIR}/deps/arrow-thirdparty-env.cmake")
set(AH_ARROW_DEP_TARGETS "")

# Fields: env prefix | contrib directory | archive URL template.
set(AH_ARROW_THIRDPARTY_DEPS
    "BOOST|boost|https://github.com/boostorg/boost/releases/download/boost-@VERSION@/boost-@VERSION@-cmake.tar.gz"
    "BROTLI|brotli|https://github.com/google/brotli/archive/@VERSION@.tar.gz"
    "BZIP2|bzip2|https://sourceware.org/pub/bzip2/bzip2-@VERSION@.tar.gz"
    "LZ4|lz4|https://github.com/lz4/lz4/archive/@VERSION@.tar.gz"
    "RE2|re2|https://github.com/google/re2/archive/@VERSION@.tar.gz"
    "SNAPPY|snappy|https://github.com/google/snappy/archive/@VERSION@.tar.gz"
    "THRIFT|thrift|https://github.com/apache/thrift/archive/refs/tags/v@VERSION@.tar.gz"
    "UTF8PROC|utf8proc|https://github.com/JuliaStrings/utf8proc/archive/@VERSION@.tar.gz"
    "XSIMD|xsimd|https://github.com/xtensor-stack/xsimd/archive/@VERSION@.tar.gz"
    "ZLIB|zlib|https://zlib.net/fossils/zlib-@VERSION@.tar.gz"
    "ZSTD|zstd|https://github.com/facebook/zstd/releases/download/v@VERSION@/zstd-@VERSION@.tar.gz")

file(WRITE "${AH_ARROW_THIRDPARTY_ENV_SCRIPT}"
    "# Generated by cmake/Dependencies.cmake; do not edit.\n")

foreach(entry IN LISTS AH_ARROW_THIRDPARTY_DEPS)
    string(REPLACE "|" ";" fields "${entry}")
    list(GET fields 0 dependency)
    list(GET fields 1 directory)
    list(GET fields 2 url_template)

    ah_arrow_thirdparty_value("ARROW_${dependency}_BUILD_VERSION" version)
    ah_arrow_thirdparty_value("ARROW_${dependency}_BUILD_SHA256_CHECKSUM" checksum)
    string(REPLACE "@VERSION@" "${version}" url "${url_template}")

    # The Apache Thrift mirror URL has a different archive hash than the same
    # tag on GitHub. Use the GitHub archive that has proven reliable in CI.
    if (dependency STREQUAL "THRIFT")
        set(checksum "c4649c5879dd56c88f1e7a1c03e0fbfcc3b2a2872fb81616bffba5aa8a225a37")
    endif ()

    set(archive "${AH_ARROW_THIRDPARTY_ARCHIVE_DIR}/${directory}.tar.gz")
    set(source_dir "${ArrowHouse_SOURCE_DIR}/contrib/${directory}")
    set(target "ah_arrow_dep_${directory}")

    ExternalProject_Add(${target}
        URL "${url}"
        URL_HASH "SHA256=${checksum}"
        DOWNLOAD_DIR "${AH_ARROW_THIRDPARTY_ARCHIVE_DIR}"
        DOWNLOAD_NAME "${directory}.tar.gz"
        DOWNLOAD_EXTRACT_TIMESTAMP TRUE
        SOURCE_DIR "${source_dir}"
        CONFIGURE_COMMAND ""
        BUILD_COMMAND ""
        INSTALL_COMMAND "")

    list(APPEND AH_ARROW_DEP_TARGETS ${target})

    # Boost, LZ4, RE2 and Thrift are consumed by Arrow through FetchContent;
    # point that at the extracted contrib tree. The rest are ExternalProjects
    # in Arrow's toolchain, so hand them the identical local archive.
    if (NOT dependency MATCHES "^(BOOST|LZ4|RE2|THRIFT)$")
        file(APPEND "${AH_ARROW_THIRDPARTY_ENV_SCRIPT}"
            "set(ENV{ARROW_${dependency}_URL} \"${archive}\")\n")
    endif ()
endforeach()
