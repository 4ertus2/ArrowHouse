#"${folder}/CMakeLists.txt" Third-party libraries may have substandard code.

set_property(DIRECTORY PROPERTY EXCLUDE_FROM_ALL 1)

# add_contrib cmake_folder[ base_folder1[, ...base_folderN]]
function(add_contrib cmake_folder)
    if (ARGN)
        set(base_folders ${ARGN})
    else()
        set(base_folders ${cmake_folder})
    endif()

    foreach (base_folder ${base_folders})
        # some typos in the code
        if (NOT IS_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/${base_folder}")
            message(FATAL_ERROR "No such base folder '${base_folder}' (for '${cmake_folder}' cmake folder). Typo in the base folder name?")
        endif()

        file(GLOB contrib_files "${base_folder}/*")
        if (NOT contrib_files)
            message(FATAL_ERROR "managed dependency ${base_folder} is missing or empty; re-run CMake to fetch it")
        endif()
    endforeach()

    message(STATUS "Adding contrib module ${base_folders} (configuring with ${cmake_folder})")
    add_subdirectory (${cmake_folder})
endfunction()

add_contrib (cityhash102)
add_contrib (googletest-cmake googletest)

# nanoarrow is required only by the shim variant: build just its static common
# library from the managed source tree, without IPC/device/testing extras.
if (AH_USE_NANOARROW)
    if (NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/nanoarrow/CMakeLists.txt")
        message(FATAL_ERROR "contrib/nanoarrow is missing; re-run CMake to fetch it")
    endif ()
    add_subdirectory(nanoarrow EXCLUDE_FROM_ALL)
    add_library(ch_contrib::nanoarrow ALIAS nanoarrow_static)
endif ()

# Arrow sources live in the ClickHouse-compatible contrib/arrow path. The
# ParquetBridge compiles the small runtime needed by ParquetRaw into the build
# tree; the nano compute bridge lives in shim/arrow/compute.
if (NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/arrow/cpp/src/parquet/column_reader.h")
    message(FATAL_ERROR "contrib/arrow is missing; re-run CMake to fetch it")
endif ()
