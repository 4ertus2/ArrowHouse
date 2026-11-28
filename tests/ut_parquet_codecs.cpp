#include <arrow/api.h>
#include <gtest/gtest.h>

#include <DataStreams/ParquetBlockInputStream.h>
#include <DataStreams/ParquetRaw.h>

#include "ParquetTestHelpers.h"

namespace
{

using AH::Test::appendPod;
using AH::Test::makeNumericColumn;
using AH::Test::makeStringColumn;
using AH::Test::TempParquetFile;

AH::ParquetRaw::Field field(const std::string & name, AH::ParquetRaw::Type type)
{
    AH::ParquetRaw::Field result;
    result.name = name;
    result.type = type;
    result.nullable = true;
    return result;
}

std::vector<AH::ParquetRaw::Field> fields()
{
    return {field("id", AH::ParquetRaw::Type::Int64), field("payload", AH::ParquetRaw::Type::String)};
}

AH::ParquetRaw::Batch batch()
{
    const std::vector<uint8_t> validity = {1, 0, 1, 1, 1, 0, 1, 1};

    const std::vector<int64_t> id_values = {0, 42, 1LL << 40, -7, 123456789, 7};
    std::vector<uint8_t> ids;
    for (int64_t value : id_values)
        appendPod(ids, value);

    return AH::ParquetRaw::Batch{
        8,
        {
            makeNumericColumn(AH::ParquetRaw::Type::Int64, validity, std::move(ids)),
            makeStringColumn(
                AH::ParquetRaw::Type::String,
                validity,
                {"snappy", "skipped", "gzip", "brotli", "", "skipped", "zstd", "compression-codecs"}),
        }};
}

struct CompressionCase
{
    const char * name;
    AH::ParquetRaw::Compression compression;
};

} // namespace

TEST(ParquetCodecs, ReadsAllArrowSupportedParquetCodecs)
{
    const std::vector<CompressionCase> cases = {
        {"uncompressed", AH::ParquetRaw::Compression::Uncompressed},
        {"snappy", AH::ParquetRaw::Compression::Snappy},
        {"gzip", AH::ParquetRaw::Compression::Gzip},
        {"brotli", AH::ParquetRaw::Compression::Brotli},
        {"zstd", AH::ParquetRaw::Compression::Zstd},
        {"lz4_raw", AH::ParquetRaw::Compression::Lz4Raw},
        {"lz4_hadoop", AH::ParquetRaw::Compression::Lz4Hadoop},
    };

    const auto schema = fields();
    const auto data = batch();

    for (const auto & test_case : cases)
    {
        SCOPED_TRACE(test_case.name);

        TempParquetFile file(std::string("ut_parquet_codecs_") + test_case.name);
        const auto error = AH::ParquetRaw::writeFile(file.path(), schema, {data}, test_case.compression);
        ASSERT_TRUE(error.empty()) << error;

        AH::ParquetBlockInputStream stream(file.path());
        auto block = stream.read();
        ASSERT_TRUE(block);
        EXPECT_TRUE(block->Validate().ok());
        ASSERT_EQ(block->num_rows(), 8);

        auto ids = std::dynamic_pointer_cast<arrow::Int64Array>(block->GetColumnByName("id"));
        ASSERT_TRUE(ids);
        EXPECT_EQ(ids->Value(0), 0);
        EXPECT_TRUE(ids->IsNull(1));
        EXPECT_EQ(ids->Value(2), 42);
        EXPECT_EQ(ids->Value(3), 1LL << 40);
        EXPECT_EQ(ids->Value(4), -7);
        EXPECT_TRUE(ids->IsNull(5));
        EXPECT_EQ(ids->Value(6), 123456789);

        auto payload = std::dynamic_pointer_cast<arrow::StringArray>(block->GetColumnByName("payload"));
        ASSERT_TRUE(payload);
        EXPECT_EQ(payload->GetView(0), "snappy");
        EXPECT_TRUE(payload->IsNull(1));
        EXPECT_EQ(payload->GetView(2), "gzip");
        EXPECT_EQ(payload->GetView(3), "brotli");
        EXPECT_EQ(payload->GetView(4), "");
        EXPECT_TRUE(payload->IsNull(5));
        EXPECT_EQ(payload->GetView(6), "zstd");
        EXPECT_EQ(payload->GetView(7), "compression-codecs");

        EXPECT_FALSE(stream.read());
    }
}

int main(int argc, char ** argv)
{
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
