#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include <DataStreams/ParquetBlockInputStream.h>
#include <DataStreams/ParquetRaw.h>

#include "ParquetTestHelpers.h"

namespace
{

using AH::Test::appendPod;
using AH::Test::makeFixedBinaryColumn;
using AH::Test::makeNumericColumn;
using AH::Test::makeStringColumn;
using AH::Test::TempParquetFile;

AH::ParquetRaw::Field field(const std::string & name, AH::ParquetRaw::Type type, int32_t length = 0)
{
    AH::ParquetRaw::Field result;
    result.name = name;
    result.type = type;
    result.nullable = true;
    result.length = length;
    return result;
}

struct Fixture
{
    TempParquetFile file{"ut_parquet_shim"};
    std::vector<AH::ParquetRaw::Field> fields;
    AH::ParquetRaw::Batch batch;
};

Fixture writeFixture()
{
    Fixture fixture;
    const std::vector<uint8_t> validity = {1, 0, 1, 1, 0};

    fixture.fields = {
        field("bool", AH::ParquetRaw::Type::Bool),
        field("i8", AH::ParquetRaw::Type::Int8),
        field("i16", AH::ParquetRaw::Type::Int16),
        field("i32", AH::ParquetRaw::Type::Int32),
        field("i64", AH::ParquetRaw::Type::Int64),
        field("u8", AH::ParquetRaw::Type::UInt8),
        field("u16", AH::ParquetRaw::Type::UInt16),
        field("u32", AH::ParquetRaw::Type::UInt32),
        field("u64", AH::ParquetRaw::Type::UInt64),
        field("f32", AH::ParquetRaw::Type::Float),
        field("f64", AH::ParquetRaw::Type::Double),
        field("s", AH::ParquetRaw::Type::String),
        field("b", AH::ParquetRaw::Type::Binary),
        field("fixed", AH::ParquetRaw::Type::FixedSizeBinary, 3),
    };

    std::vector<uint8_t> bools;
    for (uint8_t value : {0, 1, 0})
        bools.push_back(value);

    std::vector<uint8_t> i8;
    for (int32_t value : {-1, 2, 127})
        appendPod<int32_t>(i8, value);
    std::vector<uint8_t> i16;
    for (int32_t value : {-300, 300, 32767})
        appendPod<int32_t>(i16, value);
    std::vector<uint8_t> i32;
    for (int32_t value : {-70000, 0, 70000})
        appendPod<int32_t>(i32, value);
    std::vector<uint8_t> i64;
    for (int64_t value : std::vector<int64_t>{-5000000000LL, 0, 5000000000LL})
        appendPod<int64_t>(i64, value);
    std::vector<uint8_t> u8;
    for (int32_t value : {0, 200, 255})
        appendPod<int32_t>(u8, value);
    std::vector<uint8_t> u16;
    for (int32_t value : {0, 60000, 65535})
        appendPod<int32_t>(u16, value);
    std::vector<uint8_t> u32;
    for (int32_t value : {0, 1000000000, -1})
        appendPod<int32_t>(u32, value);
    std::vector<uint8_t> u64;
    for (int64_t value : std::vector<int64_t>{0, 1000000000000LL, -1})
        appendPod<int64_t>(u64, value);
    std::vector<uint8_t> f32;
    for (float value : {-1.5f, 0.5f, 2.25f})
        appendPod<float>(f32, value);
    std::vector<uint8_t> f64;
    for (double value : {-1.25, 0.0, 3.5})
        appendPod<double>(f64, value);

    fixture.batch.num_rows = static_cast<int64_t>(validity.size());
    fixture.batch.columns = {
        makeNumericColumn(AH::ParquetRaw::Type::Bool, validity, std::move(bools)),
        makeNumericColumn(AH::ParquetRaw::Type::Int8, validity, std::move(i8)),
        makeNumericColumn(AH::ParquetRaw::Type::Int16, validity, std::move(i16)),
        makeNumericColumn(AH::ParquetRaw::Type::Int32, validity, std::move(i32)),
        makeNumericColumn(AH::ParquetRaw::Type::Int64, validity, std::move(i64)),
        makeNumericColumn(AH::ParquetRaw::Type::UInt8, validity, std::move(u8)),
        makeNumericColumn(AH::ParquetRaw::Type::UInt16, validity, std::move(u16)),
        makeNumericColumn(AH::ParquetRaw::Type::UInt32, validity, std::move(u32)),
        makeNumericColumn(AH::ParquetRaw::Type::UInt64, validity, std::move(u64)),
        makeNumericColumn(AH::ParquetRaw::Type::Float, validity, std::move(f32)),
        makeNumericColumn(AH::ParquetRaw::Type::Double, validity, std::move(f64)),
        makeStringColumn(AH::ParquetRaw::Type::String, validity, {"alpha", "skip", "", "gamma", "skip"}),
        makeStringColumn(
            AH::ParquetRaw::Type::Binary, validity,
            {std::string("\x00\x01", 2), "skip", std::string("\xff", 1), "abc", "skip"}),
        makeFixedBinaryColumn(validity, 3, {"one", "skip", "two", "thr", "skip"}),
    };

    const auto error = AH::ParquetRaw::writeFile(
        fixture.file.path(), fixture.fields, {fixture.batch});
    EXPECT_TRUE(error.empty()) << error;
    return fixture;
}

}

TEST(ParquetShim, ReadsShimArraysWithNullsAndSchema)
{
    auto fixture = writeFixture();
    AH::ParquetBlockInputStream stream(fixture.file.path());

    auto header = stream.getHeader();
    ASSERT_TRUE(header);
    ASSERT_EQ(header->num_fields(), static_cast<int>(fixture.fields.size()));
    EXPECT_EQ(header->field(0)->name(), "bool");
    EXPECT_EQ(header->field(0)->type()->id(), arrow::Type::BOOL);
    EXPECT_EQ(header->field(1)->type()->id(), arrow::Type::INT8);
    EXPECT_EQ(header->field(4)->type()->id(), arrow::Type::INT64);
    EXPECT_EQ(header->field(11)->type()->id(), arrow::Type::STRING);
    EXPECT_EQ(header->field(13)->type()->id(), arrow::Type::FIXED_SIZE_BINARY);

    auto batch = stream.read();
    ASSERT_TRUE(batch);
    ASSERT_TRUE(batch->Validate().ok());
    EXPECT_EQ(batch->num_rows(), 5);
    EXPECT_EQ(batch->num_columns(), static_cast<int64_t>(fixture.fields.size()));

    auto boolean = std::dynamic_pointer_cast<arrow::BooleanArray>(batch->GetColumnByName("bool"));
    ASSERT_TRUE(boolean);
    EXPECT_EQ(boolean->Value(0), 0u);
    EXPECT_TRUE(boolean->IsNull(1));
    EXPECT_EQ(boolean->Value(2), 1u);
    EXPECT_EQ(boolean->Value(3), 0u);
    EXPECT_TRUE(boolean->IsNull(4));

    auto i8 = std::dynamic_pointer_cast<arrow::Int8Array>(batch->GetColumnByName("i8"));
    ASSERT_TRUE(i8);
    EXPECT_EQ(i8->Value(0), -1);
    EXPECT_TRUE(i8->IsNull(1));
    EXPECT_EQ(i8->Value(2), 2);
    EXPECT_EQ(i8->Value(3), 127);
    EXPECT_TRUE(i8->IsNull(4));

    auto u8 = std::dynamic_pointer_cast<arrow::UInt8Array>(batch->GetColumnByName("u8"));
    ASSERT_TRUE(u8);
    EXPECT_EQ(u8->Value(0), 0u);
    EXPECT_EQ(u8->Value(2), 200u);
    EXPECT_EQ(u8->Value(3), 255u);

    auto u64 = std::dynamic_pointer_cast<arrow::UInt64Array>(batch->GetColumnByName("u64"));
    ASSERT_TRUE(u64);
    EXPECT_EQ(u64->Value(0), 0u);
    EXPECT_EQ(u64->Value(2), 1000000000000ULL);
    EXPECT_EQ(u64->Value(3), std::numeric_limits<uint64_t>::max());

    auto f32 = std::dynamic_pointer_cast<arrow::FloatArray>(batch->GetColumnByName("f32"));
    ASSERT_TRUE(f32);
    EXPECT_FLOAT_EQ(f32->Value(0), -1.5f);
    EXPECT_FLOAT_EQ(f32->Value(2), 0.5f);
    EXPECT_FLOAT_EQ(f32->Value(3), 2.25f);

    auto strings = std::dynamic_pointer_cast<arrow::StringArray>(batch->GetColumnByName("s"));
    ASSERT_TRUE(strings);
    EXPECT_EQ(strings->GetView(0), "alpha");
    EXPECT_TRUE(strings->IsNull(1));
    EXPECT_EQ(strings->GetView(2), "");
    EXPECT_EQ(strings->GetView(3), "gamma");
    EXPECT_TRUE(strings->IsNull(4));

    auto binary = std::dynamic_pointer_cast<arrow::BinaryArray>(batch->GetColumnByName("b"));
    ASSERT_TRUE(binary);
    EXPECT_EQ(binary->GetView(0), std::string_view("\x00\x01", 2));
    EXPECT_TRUE(binary->IsNull(1));
    EXPECT_EQ(binary->GetView(2), std::string_view("\xff", 1));
    EXPECT_EQ(binary->GetView(3), "abc");

    auto fixed = std::dynamic_pointer_cast<arrow::FixedSizeBinaryArray>(batch->GetColumnByName("fixed"));
    ASSERT_TRUE(fixed);
    EXPECT_EQ(fixed->GetView(0), "one");
    EXPECT_EQ(fixed->GetView(2), "two");
    EXPECT_EQ(fixed->GetView(3), "thr");
    EXPECT_TRUE(fixed->IsNull(4));

    EXPECT_FALSE(stream.read());
}

TEST(ParquetShim, ProjectsColumnsAndRowGroups)
{
    auto fixture = writeFixture();

    AH::ParquetBlockInputStream stream(fixture.file.path(), {0}, {4, 11});
    auto header = stream.getHeader();
    ASSERT_TRUE(header);
    ASSERT_EQ(header->num_fields(), 2);
    EXPECT_EQ(header->field(0)->name(), "i64");
    EXPECT_EQ(header->field(1)->name(), "s");

    auto batch = stream.read();
    ASSERT_TRUE(batch);
    EXPECT_EQ(batch->num_rows(), 5);
    EXPECT_EQ(batch->num_columns(), 2);
    EXPECT_FALSE(stream.read());
}

int main(int argc, char ** argv)
{
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
