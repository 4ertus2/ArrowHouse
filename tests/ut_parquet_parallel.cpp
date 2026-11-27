#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include <DataStreams/ParallelInputsSink.h>
#include <DataStreams/ParquetBlockInputStream.h>
#include <DataStreams/ParquetRaw.h>

#include "ParquetTestHelpers.h"

namespace
{

using AH::Test::appendPod;
using AH::Test::CollectingBlockOutputStream;
using AH::Test::makeNumericColumn;
using AH::Test::makeStringColumn;
using AH::Test::TempParquetFile;

std::vector<TempParquetFile> writeHitsLikeFiles(size_t file_count)
{
    std::vector<TempParquetFile> files;
    files.reserve(file_count);

    for (size_t f = 0; f < file_count; ++f)
    {
        files.emplace_back("ut_parquet_parallel_" + std::to_string(f));
        std::vector<AH::ParquetRaw::Field> fields;
        fields.push_back({"WatchID", AH::ParquetRaw::Type::Int64, false, 0});
        fields.push_back({"EventDate", AH::ParquetRaw::Type::UInt16, false, 0});
        fields.push_back({"CounterID", AH::ParquetRaw::Type::Int32, false, 0});
        fields.push_back({"GoodEvent", AH::ParquetRaw::Type::Int16, false, 0});
        fields.push_back({"Title", AH::ParquetRaw::Type::String, true, 0});

        std::vector<AH::ParquetRaw::Batch> batches;
        for (int group = 0; group < 2; ++group)
        {
            const int64_t rows = 3;
            const std::vector<uint8_t> validity(static_cast<size_t>(rows), 1);
            std::vector<uint8_t> watch;
            std::vector<uint8_t> event_date;
            std::vector<uint8_t> counter;
            std::vector<uint8_t> good_event;
            std::vector<std::string> titles;

            for (int64_t row = 0; row < rows; ++row)
            {
                appendPod<int64_t>(watch, static_cast<int64_t>(f) * 1000 + group * 10 + row);
                appendPod<int32_t>(event_date, 100 + group);
                appendPod<int32_t>(counter, static_cast<int32_t>(f) * 10 + group);
                appendPod<int32_t>(good_event, static_cast<int32_t>(f) + group);
                titles.push_back(
                    "file-" + std::to_string(f) + "-group-" + std::to_string(group) + "-row-" + std::to_string(row));
            }

            AH::ParquetRaw::Column title_column = makeStringColumn(AH::ParquetRaw::Type::String, validity, titles);
            if (group == 1)
            {
                title_column.validity[2] = 0;
                title_column.offsets[3] = title_column.offsets[2];
            }

            AH::ParquetRaw::Batch batch;
            batch.num_rows = rows;
            batch.columns = {
                makeNumericColumn(AH::ParquetRaw::Type::Int64, validity, std::move(watch)),
                makeNumericColumn(AH::ParquetRaw::Type::UInt16, validity, std::move(event_date)),
                makeNumericColumn(AH::ParquetRaw::Type::Int32, validity, std::move(counter)),
                makeNumericColumn(AH::ParquetRaw::Type::Int16, validity, std::move(good_event)),
                std::move(title_column),
            };
            batches.push_back(std::move(batch));
        }

        const auto error = AH::ParquetRaw::writeFile(files.back().path(), fields, batches);
        EXPECT_TRUE(error.empty()) << error;
    }

    return files;
}

}

TEST(ParquetParallel, ReadsGeneratedFilesThroughParallelInputsSink)
{
    constexpr size_t file_count = 4;
    constexpr size_t groups_per_file = 2;
    constexpr int64_t rows_per_group = 3;

    auto files = writeHitsLikeFiles(file_count);

    AH::InputStreams inputs;
    inputs.reserve(files.size());
    for (const auto & file : files)
        inputs.emplace_back(std::make_shared<AH::ParquetBlockInputStream>(file.path()));

    auto output = std::make_shared<CollectingBlockOutputStream>();
    AH::ParallelInputsSink::copyNToOne(inputs, output, 4, 4);

    ASSERT_EQ(output->blocks().size(), file_count * groups_per_file);
    ASSERT_TRUE(output->getHeader());
    ASSERT_EQ(output->getHeader()->num_fields(), 5);
    EXPECT_EQ(output->getHeader()->field(0)->name(), "WatchID");

    std::set<int64_t> seen;
    for (const auto & block : output->blocks())
    {
        ASSERT_TRUE(block);
        ASSERT_TRUE(block->Validate().ok());
        EXPECT_EQ(block->num_rows(), rows_per_group);

        auto watch = std::dynamic_pointer_cast<arrow::Int64Array>(block->column(0));
        auto event_date = std::dynamic_pointer_cast<arrow::UInt16Array>(block->column(1));
        auto counter = std::dynamic_pointer_cast<arrow::Int32Array>(block->column(2));
        auto good_event = std::dynamic_pointer_cast<arrow::Int16Array>(block->column(3));
        auto title = std::dynamic_pointer_cast<arrow::StringArray>(block->column(4));
        ASSERT_TRUE(watch && event_date && counter && good_event && title);

        for (int64_t row = 0; row < block->num_rows(); ++row)
        {
            const int64_t id = watch->Value(row);
            EXPECT_TRUE(seen.insert(id).second) << "duplicate WatchID " << id;

            const int64_t f = id / 1000;
            const int64_t group = (id % 1000) / 10;
            const int64_t r = id % 10;
            ASSERT_GE(f, 0);
            ASSERT_LT(static_cast<size_t>(f), file_count);
            ASSERT_GE(group, 0);
            ASSERT_LT(group, static_cast<int64_t>(groups_per_file));

            EXPECT_EQ(event_date->Value(row), 100 + group);
            EXPECT_EQ(counter->Value(row), static_cast<int32_t>(f) * 10 + group);
            EXPECT_EQ(good_event->Value(row), static_cast<int16_t>(f) + group);

            if (group == 1 && r == 2)
                EXPECT_TRUE(title->IsNull(row));
            else
                EXPECT_EQ(
                    title->GetView(row),
                    "file-" + std::to_string(f) + "-group-" + std::to_string(group) + "-row-" + std::to_string(r));
        }
    }

    EXPECT_EQ(seen.size(), file_count * groups_per_file * static_cast<size_t>(rows_per_group));
}

int main(int argc, char ** argv)
{
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
