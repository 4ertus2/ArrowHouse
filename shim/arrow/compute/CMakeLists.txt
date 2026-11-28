# Hidden real-Arrow compute backend for the nanoarrow shim.
#
# Unlike the shim headers, this target compiles against source-built real
# Arrow. The version script exports only NanoToArrowCompute* so real arrow::*
# symbols cannot interpose with the shim's arrow::* definitions.
add_library(nano_to_arrow_compute SHARED "${CMAKE_CURRENT_SOURCE_DIR}/bridge.cpp")
add_dependencies(nano_to_arrow_compute ah_arrow_source)
target_include_directories(nano_to_arrow_compute SYSTEM BEFORE PRIVATE
    "${AH_ARROW_SOURCE_DIR}/src"
    "${AH_ARROW_GENERATED_INCLUDE_DIR}"
    "${ArrowHouse_SOURCE_DIR}")
target_link_libraries(nano_to_arrow_compute PRIVATE ch_contrib::arrow_compute)

target_link_options(nano_to_arrow_compute PRIVATE
    "LINKER:--version-script=${CMAKE_CURRENT_SOURCE_DIR}/exports.map")
set_property(TARGET nano_to_arrow_compute APPEND PROPERTY LINK_DEPENDS
    "${CMAKE_CURRENT_SOURCE_DIR}/exports.map")
