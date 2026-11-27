#include <memory>
#include <vector>

#include <gtest/gtest.h>

#include <Common/CompositeKey.h>
#include <Common/SortDescription.h>

namespace
{

AH::Block MakeBatch()
{
    arrow::FieldVector fields = {
        std::make_shared<arrow::Field>("x", arrow::int32()),
        std::make_shared<arrow::Field>("s", arrow::utf8()),
    };

    arrow::Int32Builder x;
    EXPECT_TRUE(x.Append(2).ok());
    EXPECT_TRUE(x.Append(1).ok());
    EXPECT_TRUE(x.AppendNull().ok());
    EXPECT_TRUE(x.Append(1).ok());

    arrow::StringBuilder s;
    EXPECT_TRUE(s.Append("b").ok());
    EXPECT_TRUE(s.Append("a").ok());
    EXPECT_TRUE(s.Append("c").ok());
    EXPECT_TRUE(s.Append("a").ok());

    return arrow::RecordBatch::Make(
        std::make_shared<arrow::Schema>(std::move(fields)), 4, arrow::ArrayVector{*x.Finish(), *s.Finish()});
}

}

TEST(CompositeKey, ComparesRowsWithNulls)
{
    auto batch = MakeBatch();
    AH::SortDescription sort_descr = {{"x", 1}, {"s", 1}};

    auto k0 = AH::CompositeKey::FromBatch(batch, sort_descr, 0); // 2, "b"
    auto k1 = AH::CompositeKey::FromBatch(batch, sort_descr, 1); // 1, "a"
    auto k2 = AH::CompositeKey::FromBatch(batch, sort_descr, 2); // NULL, "c"
    auto k3 = AH::CompositeKey::FromBatch(batch, sort_descr, 3); // 1, "a"

    EXPECT_TRUE(k0 > k1);
    EXPECT_TRUE(k1 == k3);
    EXPECT_TRUE(k2 < k1); // NULL sorts before a value
    EXPECT_TRUE(k0.ToRaw() > k1.ToRaw());

    EXPECT_TRUE(k0.CompareNotNull(k1) > 0);
    EXPECT_TRUE(k0.ComparePartNotNull(k1, 1) > 0); // only the first key column

    auto scalar = AH::CompositeKey::ToScalar(k0);
    ASSERT_TRUE(scalar);
    auto typed = std::dynamic_pointer_cast<arrow::Int32Scalar>(scalar);
    ASSERT_TRUE(typed);
    EXPECT_EQ(typed->value, 2);

    auto fromScalar = AH::CompositeKey::FromScalar(scalar);
    EXPECT_TRUE(fromScalar == k0); // first key column of k0 is the same value
}

TEST(CompositeKey, UsesClickHouseProjectionInterface)
{
    auto batch = MakeBatch();
    AH::Header key = std::make_shared<arrow::Schema>(
        arrow::FieldVector{std::make_shared<arrow::Field>("s", arrow::utf8())});

    auto k0 = AH::CompositeKey::FromBatch(batch, key, 0);
    auto k1 = AH::CompositeKey::FromBatch(batch, key, 1);

    EXPECT_EQ(k0.Size(), 1);
    EXPECT_TRUE(k0 > k1); // "b" > "a"
}

int main(int argc, char ** argv)
{
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
