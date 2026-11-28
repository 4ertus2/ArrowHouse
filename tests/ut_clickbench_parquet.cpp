#include <algorithm>
#include <cstdlib>
#include <cstddef>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <cstdint>
#include <limits>
#include <memory>
#include <numeric>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <arrow/api.h>
#include <arrow/compute/api.h>

#include "AggregateTestHelpers.h"
#include "ClickBenchTestHelpers.h"

namespace
{

using AH::Test::AggregationKind;
using AH::Test::AggregationSpec;
using AH::Test::ClickBenchQuery;
using AH::Test::buildQueryStream;
using AH::Test::cellToString;
using AH::Test::cellsMatch;
using AH::Test::collectBlocks;
using AH::Test::expectedFilePath;
using AH::Test::loadExpectedTable;
using AH::Test::programOf;
using AH::Test::stepWithAssignments;
using AH::Test::stepWithFilter;
using AH::Test::stepWithFilterAndAssignments;
using AH::Test::stepWithProjection;

constexpr size_t NO_LIMIT = std::numeric_limits<size_t>::max();

AH::SortColumnDescription descending(const std::string & name)
{
    return AH::SortColumnDescription{name, -1};
}

AH::SortColumnDescription ascending(const std::string & name)
{
    return AH::SortColumnDescription{name, 1};
}

std::shared_ptr<arrow::compute::MatchSubstringOptions> contains(const std::string & pattern)
{
    return std::make_shared<arrow::compute::MatchSubstringOptions>(pattern);
}

std::shared_ptr<AH::ProgramStep> filterStepAll(std::vector<AH::Assign> assignments, std::vector<std::string> masks)
{
    auto step = AH::Test::stepWithAssignments(std::move(assignments));
    step->filters = std::move(masks);
    return step;
}

std::shared_ptr<AH::ProgramStep> filterStep(std::vector<AH::Assign> assignments, const std::string & mask)
{
    return filterStepAll(std::move(assignments), std::vector<std::string>{mask});
}

void appendCommonDateFilters(std::vector<AH::Assign> & assignments, const std::string & prefix, uint16_t from, uint16_t to)
{
    assignments.emplace_back(prefix + "_zero", static_cast<int16_t>(0));
    assignments.emplace_back(prefix + "_counter_value", static_cast<int32_t>(62));
    assignments.emplace_back(prefix + "_date_from_value", from);
    assignments.emplace_back(prefix + "_date_to_value", to);
    assignments.push_back(AH::Assign(prefix + "_counter", AH::Operation::Equal, {"CounterID", prefix + "_counter_value"}));
    assignments.push_back(AH::Assign(prefix + "_date_from", AH::Operation::GreaterEqual, {"EventDate", prefix + "_date_from_value"}));
    assignments.push_back(AH::Assign(prefix + "_date_to", AH::Operation::LessEqual, {"EventDate", prefix + "_date_to_value"}));
    assignments.push_back(AH::Assign(prefix + "_refresh", AH::Operation::Equal, {"IsRefresh", prefix + "_zero"}));
}

std::vector<std::string> datedFilters(const std::string & prefix)
{
    return {
        prefix + "_counter",
        prefix + "_date_from",
        prefix + "_date_to",
        prefix + "_refresh",
    };
}

ClickBenchQuery q1()
{
    ClickBenchQuery query;
    query.columns = {"EventDate"};
    query.aggregations = {{AggregationKind::Count, {}, "cnt"}};
    return query;
}

ClickBenchQuery q2()
{
    ClickBenchQuery query;
    query.columns = {"AdvEngineID"};
    query.pre = programOf({filterStep(
        {
            AH::Assign("zero", static_cast<int16_t>(0)),
            AH::Assign("nonzero", AH::Operation::NotEqual, {"AdvEngineID", "zero"}),
        },
        "nonzero")});
    query.aggregations = {{AggregationKind::Count, {}, "cnt"}};
    return query;
}

ClickBenchQuery q3()
{
    ClickBenchQuery query;
    query.columns = {"AdvEngineID", "ResolutionWidth"};
    query.aggregations = {
        {AggregationKind::Sum, "AdvEngineID", "sum_adv"},
        {AggregationKind::Count, {}, "cnt"},
        {AggregationKind::Avg, "ResolutionWidth", "avg_width"},
    };
    return query;
}

ClickBenchQuery q4()
{
    ClickBenchQuery query;
    query.columns = {"UserID"};
    query.aggregations = {{AggregationKind::Avg, "UserID", "avg_user"}};
    return query;
}

ClickBenchQuery q5()
{
    ClickBenchQuery query;
    query.columns = {"UserID"};
    query.aggregations = {{AggregationKind::CountDistinct, "UserID", "u"}};
    return query;
}

ClickBenchQuery q6()
{
    ClickBenchQuery query;
    query.columns = {"SearchPhrase"};
    query.aggregations = {{AggregationKind::CountDistinct, "SearchPhrase", "u"}};
    return query;
}

ClickBenchQuery q7()
{
    ClickBenchQuery query;
    query.columns = {"EventDate"};
    query.aggregations = {
        {AggregationKind::Min, "EventDate", "min_date"},
        {AggregationKind::Max, "EventDate", "max_date"},
    };
    return query;
}

ClickBenchQuery q8()
{
    ClickBenchQuery query;
    query.columns = {"AdvEngineID"};
    query.pre = programOf({filterStep(
        {
            AH::Assign("zero", static_cast<int16_t>(0)),
            AH::Assign("nonzero", AH::Operation::NotEqual, {"AdvEngineID", "zero"}),
        },
        "nonzero")});
    query.group_by_keys = {"AdvEngineID"};
    query.aggregations = {{AggregationKind::Count, {}, "cnt"}};
    query.order_by = {descending("cnt")};
    return query;
}

ClickBenchQuery q9()
{
    ClickBenchQuery query;
    query.columns = {"RegionID", "UserID"};
    query.group_by_keys = {"RegionID"};
    query.aggregations = {{AggregationKind::CountDistinct, "UserID", "u"}};
    query.order_by = {descending("u")};
    query.limit = 10;
    return query;
}

ClickBenchQuery q10()
{
    ClickBenchQuery query;
    query.columns = {"RegionID", "AdvEngineID", "ResolutionWidth", "UserID"};
    query.group_by_keys = {"RegionID"};
    query.aggregations = {
        {AggregationKind::Sum, "AdvEngineID", "sum_adv"},
        {AggregationKind::Count, {}, "c"},
        {AggregationKind::Avg, "ResolutionWidth", "avg_width"},
        {AggregationKind::CountDistinct, "UserID", "u"},
    };
    query.order_by = {descending("c")};
    query.limit = 10;
    return query;
}

ClickBenchQuery nonEmptySearchPhrase(std::vector<std::string> columns)
{
    ClickBenchQuery query;
    query.columns = std::move(columns);
    query.pre = programOf({filterStep(
        {
            AH::Assign("empty_phrase", std::string()),
            AH::Assign("has_phrase", AH::Operation::NotEqual, {"SearchPhrase", "empty_phrase"}),
        },
        "has_phrase")});
    return query;
}

ClickBenchQuery nonEmptyMobilePhoneModel(std::vector<std::string> columns)
{
    ClickBenchQuery query;
    query.columns = std::move(columns);
    query.pre = programOf({filterStep(
        {
            AH::Assign("empty_model", std::string()),
            AH::Assign("has_model", AH::Operation::NotEqual, {"MobilePhoneModel", "empty_model"}),
        },
        "has_model")});
    return query;
}

ClickBenchQuery q11()
{
    auto query = nonEmptyMobilePhoneModel({"MobilePhoneModel", "UserID"});
    query.group_by_keys = {"MobilePhoneModel"};
    query.aggregations = {{AggregationKind::CountDistinct, "UserID", "u"}};
    query.order_by = {descending("u")};
    query.limit = 10;
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery q12()
{
    auto query = nonEmptyMobilePhoneModel({"MobilePhone", "MobilePhoneModel", "UserID"});
    query.group_by_keys = {"MobilePhone", "MobilePhoneModel"};
    query.aggregations = {{AggregationKind::CountDistinct, "UserID", "u"}};
    query.order_by = {descending("u")};
    query.limit = 10;
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery q13()
{
    auto query = nonEmptySearchPhrase({"SearchPhrase"});
    query.group_by_keys = {"SearchPhrase"};
    query.aggregations = {{AggregationKind::Count, {}, "c"}};
    query.order_by = {descending("c")};
    query.limit = 10;
    return query;
}

ClickBenchQuery q14()
{
    auto query = nonEmptySearchPhrase({"SearchPhrase", "UserID"});
    query.group_by_keys = {"SearchPhrase"};
    query.aggregations = {{AggregationKind::CountDistinct, "UserID", "u"}};
    query.order_by = {descending("u")};
    query.limit = 10;
    return query;
}

ClickBenchQuery q15()
{
    auto query = nonEmptySearchPhrase({"SearchEngineID", "SearchPhrase"});
    query.group_by_keys = {"SearchEngineID", "SearchPhrase"};
    query.aggregations = {{AggregationKind::Count, {}, "c"}};
    query.order_by = {descending("c")};
    query.limit = 10;
    return query;
}

ClickBenchQuery q16()
{
    ClickBenchQuery query;
    query.columns = {"UserID"};
    query.group_by_keys = {"UserID"};
    query.aggregations = {{AggregationKind::Count, {}, "cnt"}};
    query.order_by = {descending("cnt")};
    query.limit = 10;
    return query;
}

ClickBenchQuery q17()
{
    ClickBenchQuery query;
    query.columns = {"UserID", "SearchPhrase"};
    query.group_by_keys = {"UserID", "SearchPhrase"};
    query.aggregations = {{AggregationKind::Count, {}, "cnt"}};
    query.order_by = {descending("cnt")};
    query.limit = 10;
    return query;
}

ClickBenchQuery q18()
{
    ClickBenchQuery query;
    query.columns = {"UserID", "SearchPhrase"};
    query.group_by_keys = {"UserID", "SearchPhrase"};
    query.aggregations = {{AggregationKind::Count, {}, "cnt"}};
    query.limit = 10;
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery q19()
{
    ClickBenchQuery query;
    query.columns = {"UserID", "EventTime", "SearchPhrase"};
    query.pre = programOf({stepWithAssignments({AH::Assign("m", AH::Operation::ExtractMinute, {"EventTime"})})});
    query.group_by_keys = {"UserID", "m", "SearchPhrase"};
    query.aggregations = {{AggregationKind::Count, {}, "cnt"}};
    query.order_by = {descending("cnt")};
    query.limit = 10;
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery q20()
{
    ClickBenchQuery query;
    query.columns = {"UserID"};
    query.pre = programOf({filterStep(
        {
            AH::Assign("target", static_cast<int64_t>(435090932899640449LL)),
            AH::Assign("match", AH::Operation::Equal, {"UserID", "target"}),
        },
        "match")});
    return query;
}

ClickBenchQuery q21()
{
    ClickBenchQuery query;
    query.columns = {"URL"};
    query.pre = programOf({filterStep(
        {AH::Assign("has_google", AH::Operation::MatchSubstring, {"URL"}, contains("google"))},
        "has_google")});
    query.aggregations = {{AggregationKind::Count, {}, "cnt"}};
    return query;
}

ClickBenchQuery q22()
{
    auto query = nonEmptySearchPhrase({"SearchPhrase", "URL"});
    query.pre.steps.push_back(filterStep(
        {AH::Assign("has_google", AH::Operation::MatchSubstring, {"URL"}, contains("google"))},
        "has_google"));
    query.group_by_keys = {"SearchPhrase"};
    query.aggregations = {
        {AggregationKind::Min, "URL", "min_url"},
        {AggregationKind::Count, {}, "c"},
    };
    query.order_by = {descending("c")};
    query.limit = 10;
    return query;
}

ClickBenchQuery q23()
{
    auto query = nonEmptySearchPhrase({"SearchPhrase", "URL", "Title", "UserID"});
    query.pre.steps.push_back(filterStep(
        {
            AH::Assign("title_google", AH::Operation::MatchSubstring, {"Title"}, contains("Google")),
            AH::Assign("url_dot_google", AH::Operation::MatchSubstring, {"URL"}, contains(".google.")),
            AH::Assign("not_dot_google", AH::Operation::Invert, {"url_dot_google"}),
        },
        "not_dot_google"));
    query.pre.steps.push_back(filterStep(
        {AH::Assign("title_google_mask", AH::Operation::MatchSubstring, {"Title"}, contains("Google"))},
        "title_google_mask"));
    query.group_by_keys = {"SearchPhrase"};
    query.aggregations = {
        {AggregationKind::Min, "URL", "min_url"},
        {AggregationKind::Min, "Title", "min_title"},
        {AggregationKind::Count, {}, "c"},
        {AggregationKind::CountDistinct, "UserID", "u"},
    };
    query.order_by = {descending("c")};
    query.limit = 10;
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery q24(const std::string & path)
{
    ClickBenchQuery query;
    query.columns = AH::Test::allClickBenchColumns(path);
    query.pre = programOf({filterStep(
        {AH::Assign("has_google", AH::Operation::MatchSubstring, {"URL"}, contains("google"))},
        "has_google")});
    query.order_by = {ascending("EventTime")};
    query.limit = 10;
    return query;
}

ClickBenchQuery q25()
{
    auto query = nonEmptySearchPhrase({"SearchPhrase", "EventTime"});
    query.order_by = {ascending("EventTime")};
    query.limit = 10;
    query.output_columns = {"SearchPhrase"};
    /// EventTime is not unique; the order of tied rows at the LIMIT boundary
    /// is unspecified by SQL and differs between engines/build modes.
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery q26()
{
    auto query = nonEmptySearchPhrase({"SearchPhrase"});
    query.order_by = {ascending("SearchPhrase")};
    query.limit = 10;
    return query;
}

ClickBenchQuery q27()
{
    auto query = nonEmptySearchPhrase({"SearchPhrase", "EventTime"});
    query.order_by = {ascending("EventTime"), ascending("SearchPhrase")};
    query.limit = 10;
    query.output_columns = {"SearchPhrase"};
    return query;
}

ClickBenchQuery q28()
{
    ClickBenchQuery query;
    query.columns = {"CounterID", "URL"};
    query.pre = programOf({filterStep(
        {
            AH::Assign("empty_url", std::string()),
            AH::Assign("non_empty_url", AH::Operation::NotEqual, {"URL", "empty_url"}),
            AH::Assign("url_length", AH::Operation::BinaryLength, {"URL"}),
        },
        "non_empty_url")});
    query.group_by_keys = {"CounterID"};
    query.aggregations = {
        {AggregationKind::Avg, "url_length", "l"},
        {AggregationKind::Count, {}, "c"},
    };
    query.post = programOf({stepWithFilterAndAssignments(
        "having_ok",
        {
            AH::Assign("having_limit", static_cast<uint32_t>(100000)),
            AH::Assign("having_ok", AH::Operation::Greater, {"c", "having_limit"}),
        })});
    query.order_by = {descending("l")};
    query.limit = 25;
    query.output_columns = {"CounterID", "l", "c"};
    return query;
}

ClickBenchQuery q30()
{
    ClickBenchQuery query;
    query.columns = {"ResolutionWidth"};
    std::vector<AH::Assign> assignments;
    for (int i = 1; i <= 89; ++i)
    {
        const std::string constant = "offset_" + std::to_string(i);
        const std::string summand = "width_plus_" + std::to_string(i);
        assignments.emplace_back(constant, static_cast<int16_t>(i));
        assignments.emplace_back(AH::Assign(summand, AH::Operation::Add, {"ResolutionWidth", constant}));
    }
    query.pre = programOf({AH::Test::stepWithAssignments(std::move(assignments))});
    query.aggregations.push_back({AggregationKind::Sum, "ResolutionWidth", "sum_0"});
    for (int i = 1; i <= 89; ++i)
        query.aggregations.push_back({AggregationKind::Sum, "width_plus_" + std::to_string(i), "sum_" + std::to_string(i)});
    return query;
}

ClickBenchQuery q31()
{
    auto query = nonEmptySearchPhrase({"SearchPhrase", "SearchEngineID", "ClientIP", "IsRefresh", "ResolutionWidth"});
    query.group_by_keys = {"SearchEngineID", "ClientIP"};
    query.aggregations = {
        {AggregationKind::Count, {}, "c"},
        {AggregationKind::Sum, "IsRefresh", "sum_refresh"},
        {AggregationKind::Avg, "ResolutionWidth", "avg_width"},
    };
    query.order_by = {descending("c")};
    query.limit = 10;
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery q32()
{
    auto query = nonEmptySearchPhrase({"SearchPhrase", "WatchID", "ClientIP", "IsRefresh", "ResolutionWidth"});
    query.group_by_keys = {"WatchID", "ClientIP"};
    query.aggregations = {
        {AggregationKind::Count, {}, "c"},
        {AggregationKind::Sum, "IsRefresh", "sum_refresh"},
        {AggregationKind::Avg, "ResolutionWidth", "avg_width"},
    };
    query.order_by = {descending("c")};
    query.limit = 10;
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery q33()
{
    ClickBenchQuery query;
    query.columns = {"WatchID", "ClientIP", "IsRefresh", "ResolutionWidth"};
    query.group_by_keys = {"WatchID", "ClientIP"};
    query.aggregations = {
        {AggregationKind::Count, {}, "c"},
        {AggregationKind::Sum, "IsRefresh", "sum_refresh"},
        {AggregationKind::Avg, "ResolutionWidth", "avg_width"},
    };
    query.order_by = {descending("c")};
    query.limit = 10;
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery q34()
{
    ClickBenchQuery query;
    query.columns = {"URL"};
    query.group_by_keys = {"URL"};
    query.aggregations = {{AggregationKind::Count, {}, "c"}};
    query.order_by = {descending("c")};
    query.limit = 10;
    return query;
}

ClickBenchQuery q35()
{
    ClickBenchQuery query;
    query.columns = {"URL"};
    query.pre = programOf({AH::Test::stepWithAssignments({AH::Assign("__one", static_cast<int32_t>(1))})});
    query.group_by_keys = {"__one", "URL"};
    query.aggregations = {{AggregationKind::Count, {}, "c"}};
    query.order_by = {descending("c")};
    query.limit = 10;
    query.output_columns = {"__one", "URL", "c"};
    return query;
}

ClickBenchQuery q36()
{
    ClickBenchQuery query;
    query.columns = {"ClientIP"};
    query.pre = programOf({AH::Test::stepWithAssignments({
        AH::Assign("__one", static_cast<int32_t>(1)),
        AH::Assign("cip1", AH::Operation::Subtract, {"ClientIP", "__one"}),
        AH::Assign("__two", static_cast<int32_t>(2)),
        AH::Assign("cip2", AH::Operation::Subtract, {"ClientIP", "__two"}),
        AH::Assign("__three", static_cast<int32_t>(3)),
        AH::Assign("cip3", AH::Operation::Subtract, {"ClientIP", "__three"}),
    })});
    query.group_by_keys = {"ClientIP", "cip1", "cip2", "cip3"};
    query.aggregations = {{AggregationKind::Count, {}, "c"}};
    query.order_by = {descending("c")};
    query.limit = 10;
    query.output_columns = {"ClientIP", "cip1", "cip2", "cip3", "c"};
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery datedQuery(std::vector<std::string> columns, uint16_t from, uint16_t to, const std::string & prefix = "q")
{
    ClickBenchQuery query;
    query.columns = std::move(columns);
    std::vector<AH::Assign> assignments;
    appendCommonDateFilters(assignments, prefix, from, to);
    query.pre = programOf({filterStepAll(std::move(assignments), datedFilters(prefix))});
    return query;
}

ClickBenchQuery q37()
{
    auto query = datedQuery({"CounterID", "EventDate", "DontCountHits", "IsRefresh", "URL"}, 15887, 15917);
    query.pre.steps.push_back(filterStepAll(
        {
            AH::Assign("zero", static_cast<int16_t>(0)),
            AH::Assign("dont_count", AH::Operation::Equal, {"DontCountHits", "zero"}),
            AH::Assign("empty_url", std::string()),
            AH::Assign("non_empty_url", AH::Operation::NotEqual, {"URL", "empty_url"}),
        },
        {"dont_count", "non_empty_url"}));
    query.group_by_keys = {"URL"};
    query.aggregations = {{AggregationKind::Count, {}, "PageViews"}};
    query.order_by = {descending("PageViews")};
    query.limit = 10;
    return query;
}

ClickBenchQuery q38()
{
    auto query = datedQuery({"CounterID", "EventDate", "DontCountHits", "IsRefresh", "Title"}, 15887, 15917);
    query.pre.steps.push_back(filterStepAll(
        {
            AH::Assign("zero", static_cast<int16_t>(0)),
            AH::Assign("dont_count", AH::Operation::Equal, {"DontCountHits", "zero"}),
            AH::Assign("empty_title", std::string()),
            AH::Assign("non_empty_title", AH::Operation::NotEqual, {"Title", "empty_title"}),
        },
        {"dont_count", "non_empty_title"}));
    query.group_by_keys = {"Title"};
    query.aggregations = {{AggregationKind::Count, {}, "PageViews"}};
    query.order_by = {descending("PageViews")};
    query.limit = 10;
    return query;
}

ClickBenchQuery q39()
{
    auto query = datedQuery(
        {"CounterID", "EventDate", "IsRefresh", "IsLink", "IsDownload", "URL"}, 15887, 15917, "q39");
    query.pre.steps.push_back(filterStepAll(
        {
            AH::Assign("zero", static_cast<int16_t>(0)),
            AH::Assign("is_link", AH::Operation::NotEqual, {"IsLink", "zero"}),
            AH::Assign("is_download", AH::Operation::Equal, {"IsDownload", "zero"}),
        },
        {"is_link", "is_download"}));
    query.group_by_keys = {"URL"};
    query.aggregations = {{AggregationKind::Count, {}, "PageViews"}};
    query.order_by = {descending("PageViews")};
    query.offset = 1000;
    query.limit = 10;
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery q40()
{
    auto query = datedQuery(
        {"CounterID", "EventDate", "IsRefresh", "TraficSourceID", "SearchEngineID", "AdvEngineID", "Referer", "URL"},
        15887,
        15917,
        "q40");
    query.pre.steps.push_back(AH::Test::stepWithAssignments({
        AH::Assign("zero", static_cast<int16_t>(0)),
        AH::Assign("engine_zero", AH::Operation::Equal, {"SearchEngineID", "zero"}),
        AH::Assign("adv_zero", AH::Operation::Equal, {"AdvEngineID", "zero"}),
        AH::Assign("both_zero", AH::Operation::And, {"engine_zero", "adv_zero"}),
        AH::Assign("empty_referer", std::string()),
        AH::Assign("Src", AH::Operation::If, {"both_zero", "Referer", "empty_referer"}),
    }));
    query.group_by_keys = {"TraficSourceID", "SearchEngineID", "AdvEngineID", "Src", "URL"};
    query.aggregations = {{AggregationKind::Count, {}, "PageViews"}};
    query.order_by = {descending("PageViews")};
    query.offset = 1000;
    query.limit = 10;
    query.output_columns = {"TraficSourceID", "SearchEngineID", "AdvEngineID", "Src", "URL", "PageViews"};
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery q41()
{
    auto query = datedQuery(
        {"CounterID", "EventDate", "IsRefresh", "TraficSourceID", "RefererHash", "URLHash"},
        15887,
        15917,
        "q41");

    arrow::Int16Builder builder;
    if (!builder.Append(static_cast<int16_t>(-1)).ok() || !builder.Append(static_cast<int16_t>(6)).ok())
        throw std::runtime_error("Cannot build IN value set");
    auto value_set = builder.Finish();
    if (!value_set.ok())
        throw std::runtime_error(value_set.status().ToString());

    auto options = std::make_shared<arrow::compute::SetLookupOptions>(*value_set);
    query.pre.steps.push_back(filterStep(
        {
            AH::Assign("source_in", AH::Operation::IsIn, {"TraficSourceID"}, options),
            AH::Assign("referer_hash", static_cast<int64_t>(3594120000172545465LL)),
            AH::Assign("referer_match", AH::Operation::Equal, {"RefererHash", "referer_hash"}),
        },
        "source_in"));
    query.pre.steps.push_back(stepWithFilter("referer_match"));
    query.group_by_keys = {"URLHash", "EventDate"};
    query.aggregations = {{AggregationKind::Count, {}, "PageViews"}};
    query.order_by = {descending("PageViews")};
    query.offset = 100;
    query.limit = 10;
    query.ambiguous_order = true;
    return query;
}

ClickBenchQuery q42()
{
    auto query = datedQuery(
        {"CounterID", "EventDate", "IsRefresh", "DontCountHits", "URLHash", "WindowClientWidth", "WindowClientHeight"},
        15887,
        15917,
        "q42");
    query.pre.steps.push_back(filterStep(
        {
            AH::Assign("zero", static_cast<int16_t>(0)),
            AH::Assign("dont_count", AH::Operation::Equal, {"DontCountHits", "zero"}),
            AH::Assign("url_hash", static_cast<int64_t>(2868770270353813622LL)),
            AH::Assign("url_match", AH::Operation::Equal, {"URLHash", "url_hash"}),
        },
        "dont_count"));
    query.pre.steps.push_back(stepWithFilter("url_match"));
    query.group_by_keys = {"WindowClientWidth", "WindowClientHeight"};
    query.aggregations = {{AggregationKind::Count, {}, "PageViews"}};
    query.order_by = {descending("PageViews")};
    query.offset = 10000;
    query.limit = 10;
    return query;
}

ClickBenchQuery q43()
{
    auto query = datedQuery({"CounterID", "EventDate", "IsRefresh", "DontCountHits", "EventTime"}, 15900, 15901, "q43");
    query.pre.steps.push_back(AH::Test::stepWithAssignments({
        AH::Assign("zero", static_cast<int16_t>(0)),
        AH::Assign("dont_count", AH::Operation::Equal, {"DontCountHits", "zero"}),
        AH::Assign("M", AH::Operation::DateTruncMinute, {"EventTime"}, std::make_shared<arrow::compute::RoundTemporalOptions>(1, "minute")),
    }));
    query.pre.steps.push_back(stepWithFilter("dont_count"));
    query.group_by_keys = {"M"};
    query.aggregations = {{AggregationKind::Count, {}, "PageViews"}};
    query.order_by = {ascending("M")};
    query.offset = 1000;
    query.limit = 10;
    return query;
}

ClickBenchQuery queryFor(int number, const std::string & path)
{
    switch (number)
    {
        case 1: return q1();
        case 2: return q2();
        case 3: return q3();
        case 4: return q4();
        case 5: return q5();
        case 6: return q6();
        case 7: return q7();
        case 8: return q8();
        case 9: return q9();
        case 10: return q10();
        case 11: return q11();
        case 12: return q12();
        case 13: return q13();
        case 14: return q14();
        case 15: return q15();
        case 16: return q16();
        case 17: return q17();
        case 18: return q18();
        case 19: return q19();
        case 20: return q20();
        case 21: return q21();
        case 22: return q22();
        case 23: return q23();
        case 24: return q24(path);
        case 25: return q25();
        case 26: return q26();
        case 27: return q27();
        case 28: return q28();
        case 30: return q30();
        case 31: return q31();
        case 32: return q32();
        case 33: return q33();
        case 34: return q34();
        case 35: return q35();
        case 36: return q36();
        case 37: return q37();
        case 38: return q38();
        case 39: return q39();
        case 40: return q40();
        case 41: return q41();
        case 42: return q42();
        case 43: return q43();
        default: throw std::runtime_error("No query plan for Q" + std::to_string(number));
    }
}

using ResultRow = std::vector<std::string>;

std::vector<ResultRow> collectResultRows(const std::vector<AH::Block> & blocks)
{
    std::vector<ResultRow> rows;
    for (const auto & block : blocks)
        for (int64_t row = 0; row < block->num_rows(); ++row)
        {
            ResultRow values;
            values.reserve(static_cast<size_t>(block->num_columns()));
            for (int column = 0; column < block->num_columns(); ++column)
                values.push_back(cellToString(block, static_cast<size_t>(column), row));
            rows.push_back(std::move(values));
        }
    return rows;
}

std::string canonicalCell(const std::string & value, const std::string & type)
{
    if (type.find("Float") == std::string::npos)
        return value;
    try
    {
        std::ostringstream out;
        out << std::setprecision(12) << std::stod(value);
        return out.str();
    }
    catch (const std::exception &)
    {
        return value;
    }
}

/// Check a query whose ORDER BY key is not unique. The order of rows inside a
/// tie group and the choice of rows at a LIMIT boundary are unspecified in SQL;
/// ClickHouse's hash table order is not reproducible by a different engine.
void expectAmbiguousRowsMatch(
    const AH::Test::ExpectedTable & expected, const std::vector<ResultRow> & actual,
    const std::vector<size_t> & key_columns, size_t offset, int number)
{
    if (key_columns.empty())
    {
        /// Q18 has neither ORDER BY nor a unique key: any ten groups are a
        /// valid result. Check that the counts are well formed.
        for (const auto & row : actual)
            EXPECT_NO_THROW(EXPECT_GT(std::stoull(row.back()), 0)) << "Q" << number << " invalid count";
        return;
    }

    /// Q25 orders by a column that is not projected. Without the key in the
    /// output the sequence of tied rows is unverifiable, so check that exactly
    /// the expected boundary rows were selected, ignoring their order.
    if (std::find(key_columns.begin(), key_columns.end(), std::numeric_limits<size_t>::max()) != key_columns.end())
    {
        std::vector<ResultRow> expected_rows;
        std::vector<ResultRow> actual_rows;
        for (const auto & row : expected.rows)
        {
            ResultRow values;
            for (size_t column = 0; column < expected.types.size(); ++column)
                values.push_back(canonicalCell(row[column], expected.types[column]));
            expected_rows.push_back(std::move(values));
        }
        for (const auto & row : actual)
        {
            ResultRow values;
            for (size_t column = 0; column < expected.types.size(); ++column)
                values.push_back(canonicalCell(row[column], expected.types[column]));
            actual_rows.push_back(std::move(values));
        }
        std::sort(expected_rows.begin(), expected_rows.end());
        std::sort(actual_rows.begin(), actual_rows.end());
        EXPECT_EQ(actual_rows, expected_rows) << "Q" << number << " boundary row mismatch";
        return;
    }

    const auto sortKey = [&](const ResultRow & row)
    {
        ResultRow key;
        key.reserve(key_columns.size());
        for (size_t column : key_columns)
            key.push_back(row.at(column));
        return key;
    };

    const auto groups = [&](const std::vector<ResultRow> & rows)
    {
        std::vector<std::pair<size_t, size_t>> result;
        for (size_t begin = 0; begin < rows.size();)
        {
            size_t end = begin + 1;
            while (end < rows.size() && sortKey(rows[end]) == sortKey(rows[begin]))
                ++end;
            result.emplace_back(begin, end);
            begin = end;
        }
        return result;
    };

    const auto expected_groups = groups(expected.rows);
    const auto actual_groups = groups(actual);
    ASSERT_EQ(actual_groups.size(), expected_groups.size()) << "Q" << number << " tie group count mismatch";

    for (size_t i = 0; i < expected_groups.size(); ++i)
    {
        const auto [expected_begin, expected_end] = expected_groups[i];
        const auto [actual_begin, actual_end] = actual_groups[i];
        ASSERT_EQ(actual_end - actual_begin, expected_end - expected_begin)
            << "Q" << number << " tie group size mismatch at group " << i;
        EXPECT_EQ(sortKey(actual[actual_begin]), sortKey(expected.rows[expected_begin]))
            << "Q" << number << " ORDER BY key mismatch at group " << i;

        /// OFFSET may start inside the first tie group and LIMIT may stop in
        /// the middle of the last one. Which tied rows appear there is
        /// unspecified; all fully contained groups must match exactly.
        if ((i + 1 == expected_groups.size()) || (i == 0 && offset != 0))
            continue;

        std::vector<ResultRow> expected_rows;
        std::vector<ResultRow> actual_rows;
        for (size_t row = expected_begin; row < expected_end; ++row)
        {
            ResultRow values;
            for (size_t column = 0; column < expected.types.size(); ++column)
                values.push_back(canonicalCell(expected.rows[row][column], expected.types[column]));
            expected_rows.push_back(std::move(values));
        }
        for (size_t row = actual_begin; row < actual_end; ++row)
        {
            ResultRow values;
            for (size_t column = 0; column < expected.types.size(); ++column)
                values.push_back(canonicalCell(actual[row][column], expected.types[column]));
            actual_rows.push_back(std::move(values));
        }
        std::sort(expected_rows.begin(), expected_rows.end());
        std::sort(actual_rows.begin(), actual_rows.end());
        EXPECT_EQ(actual_rows, expected_rows) << "Q" << number << " tie group " << i << " row mismatch";
    }
}

std::vector<int> supportedQueries()
{
    std::vector<int> numbers(43);
    std::iota(numbers.begin(), numbers.end(), 1);
    numbers.erase(std::find(numbers.begin(), numbers.end(), 29));
    return numbers;
}

class ClickBenchParquetTest : public ::testing::TestWithParam<int>
{
protected:
    void SetUp() override
    {
        AH::RegisterAggregates();
        auto dataset = AH::Test::findClickBenchDataset();
        if (!dataset)
            GTEST_SKIP() << "Set ARROWHOUSE_CLICKBENCH_PARQUET to hits_0.parquet or hits.parquet to run these tests";
        dataset_ = std::move(*dataset);
    }

    static size_t maxThreads()
    {
        if (const char * override_threads = std::getenv("ARROWHOUSE_CLICKBENCH_THREADS"); override_threads && *override_threads)
        {
            const unsigned value = std::strtoul(override_threads, nullptr, 10);
            if (value > 0)
                return value;
        }
        const unsigned concurrency = std::thread::hardware_concurrency();
        return std::max<size_t>(1, concurrency ? concurrency : 1);
    }

    AH::Test::ClickBenchDataset dataset_;
};

TEST_P(ClickBenchParquetTest, PhysicalPipeline)
{
    const int number = GetParam();
    const auto expected = loadExpectedTable(expectedFilePath(dataset_), number);
    const auto query = queryFor(number, dataset_.path);

    auto stream = buildQueryStream(dataset_.path, query, maxThreads());
    const auto blocks = collectBlocks(stream);

    size_t rows = 0;
    for (const auto & block : blocks)
        rows += static_cast<size_t>(block->num_rows());
    ASSERT_EQ(rows, expected.rows.size()) << "Q" << number << " row count mismatch";

    if (std::getenv("ARROWHOUSE_DUMP_CLICKBENCH_ACTUAL"))
    {
        std::cout << "Q" << number << " actual " << rows << " rows\n";
        for (const auto & block : blocks)
            for (int64_t row = 0; row < block->num_rows(); ++row)
            {
                for (int column = 0; column < block->num_columns(); ++column)
                    std::cout << (column ? "\t" : "") << cellToString(block, static_cast<size_t>(column), row);
                std::cout << '\n';
            }
    }

    for (const auto & block : blocks)
        ASSERT_EQ(static_cast<size_t>(block->num_columns()), expected.types.size()) << "Q" << number << " column count mismatch";

    if (query.ambiguous_order)
    {
        std::vector<size_t> key_columns;
        const AH::Header header = AH::IBlockInputStream::getHeader(stream);
        for (const auto & sort_column : query.order_by)
        {
            const int column = header->GetFieldIndex(sort_column.column_name);
            key_columns.push_back(column < 0 ? std::numeric_limits<size_t>::max() : static_cast<size_t>(column));
        }
        expectAmbiguousRowsMatch(expected, collectResultRows(blocks), key_columns, query.offset, number);
        return;
    }

    size_t row_offset = 0;
    for (const auto & block : blocks)
    {
        for (int64_t row = 0; row < block->num_rows(); ++row, ++row_offset)
        {
            for (size_t column = 0; column < expected.types.size(); ++column)
            {
                const std::string actual = cellToString(block, column, row);
                EXPECT_TRUE(cellsMatch(expected.rows[row_offset][column], actual, expected.types[column]))
                    << "Q" << number << " row " << row_offset << " column " << column
                    << " expected " << expected.rows[row_offset][column] << " actual " << actual;
            }
        }
    }
}

INSTANTIATE_TEST_SUITE_P(
    ClickBench,
    ClickBenchParquetTest,
    testing::ValuesIn(supportedQueries()),
    [](const testing::TestParamInfo<int> & info) { return "Q" + std::to_string(info.param); });

TEST(ClickBenchUnsupported, Q29RequiresCaptureGroupSubstitution)
{
    GTEST_SKIP() << "Q29 uses REGEXP_REPLACE with a capture group; RE2 substitution is intentionally unsupported";
}

} // namespace

int main(int argc, char ** argv)
{
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
