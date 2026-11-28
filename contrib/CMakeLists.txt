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
            # Checking out *all* submodules takes > 5 min. Therefore, the smoke build ("FastTest") in CI initializes only the set of
            # submodules minimally needed for a build and we cannot assume here that all submodules are populated.
            message(STATUS "submodule ${base_folder} is missing or empty. to fix try run:")
            message(STATUS "    git submodule update --init")
            return()
        endif()
    endforeach()

    message(STATUS "Adding contrib module ${base_folders} (configuring with ${cmake_folder})")
    add_subdirectory (${cmake_folder})
endfunction()

add_contrib (cityhash102)
add_contrib (googletest-cmake googletest)

# nanoarrow is required only by the shim variant: build just its static common
# library from the submodule, without IPC/device/testing extras.
if (AH_USE_NANOARROW)
    if (NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/nanoarrow/CMakeLists.txt")
        message(FATAL_ERROR "contrib/nanoarrow is missing; run git submodule update --init")
    endif ()
    add_subdirectory(nanoarrow EXCLUDE_FROM_ALL)
    add_library(ch_contrib::nanoarrow ALIAS nanoarrow_static)
endif ()

# Arrow sources come from the contrib/arrow submodule. ArrowBridge compiles the
# small runtime needed by ParquetRaw and ComputeRaw into the build tree.
if (NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/arrow/cpp/src/parquet/column_reader.h")
    message(FATAL_ERROR "contrib/arrow is missing; run git submodule update --init")
endif ()
