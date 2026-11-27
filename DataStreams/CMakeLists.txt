# DataStreams trimmed for the nanoarrow build: only the streams needed by the
# aggregate core and the shim-native Parquet reader are built here.

add_library(
    DataStreams STATIC
    AggregatingBlockInputStream.cpp
    IBlockInputStream.cpp
    MergingAggregatedBlockInputStream.cpp
    ParquetBlockInputStream.cpp
    ParquetShimReader.cpp
)

target_link_libraries(DataStreams PUBLIC parquet_raw)
