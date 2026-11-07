# DataStreams trimmed for the nanoarrow build: only the streams needed by the
# aggregate core. Kernel-dependent streams (Parquet input, take/filter columns,
# merge sorting) and the reverse stream were dropped together with their
# arrow::compute kernels, which the nanoarrow shim does not implement.

add_library(
    DataStreams STATIC
    AggregatingBlockInputStream.cpp
    IBlockInputStream.cpp
    MergingAggregatedBlockInputStream.cpp
)
