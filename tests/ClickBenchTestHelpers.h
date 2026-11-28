#pragma once

#include <DataStreams/AggregatingBlockInputStream.h>
#include <DataStreams/BlocksListBlockInputStream.h>
#include <DataStreams/IBlockInputStream.h>
#include <DataStreams/MergingAggregatedBlockInputStream.h>
#include <DataStreams/ParallelInputsSink.h>
#include <DataStreams/ParallelParquetBlockInputStream.h>
#include <DataStreams/ParquetBlockInputStream.h>
#include <DataStreams/ParquetRaw.h>
#include <DataStreams/ProgramBlockInputStream.h>
#include <DataStreams/TopNBlockInputStream.h>
#include <SsaProgram.h>

#include <arrow/api.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <fstream>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "AggregateTestHelpers.h"
#include "ParquetTestHelpers.h"

namespace AH::Test
{

struct ClickBenchExpected
{
    int64_t rows = 0;
    int64_t sum_adv_engine_id = 0;
    double avg_resolution_width = 0;
    uint16_t min_event_date = 0;
    uint16_t max_event_date = 0;
    int64_t rows_nonzero_adv_engine_id = 0;
};

struct ClickBenchDataset
{
    std::string path;
    ClickBenchExpected expected;
};

inline std::optional<ClickBenchDataset> findClickBenchDataset()
{
    std::string path;
    if (const char * override_path = std::getenv("ARROWHOUSE_CLICKBENCH_PARQUET"); override_path && *override_path)
        path = override_path;
    else if (const char * home = std::getenv("HOME"); home && *home)
        path = (std::filesystem::path(home) / "data" / "hits_0.parquet").string();
    else
        return std::nullopt;

    if (!std::filesystem::is_regular_file(path))
        return std::nullopt;

    ClickBenchExpected expected;
    const std::string name = std::filesystem::path(path).filename().string();
    if (name == "hits_0.parquet")
        expected = {1000000, 80778, 1604.08959, 15901, 15901, 14174};
    else if (name == "hits.parquet")
        expected = {99997497, 7280088, 1513.4879349030107, 15888, 15917, 630500};
    else
        return std::nullopt;

    return ClickBenchDataset{path, expected};
}

inline std::vector<std::string> allClickBenchColumns(const std::string & path)
{
    ParquetRaw::Reader reader(path);
    std::vector<std::string> names;
    names.reserve(reader.fields().size());
    for (const auto & field : reader.fields())
        names.push_back(field.name);
    return names;
}

inline std::vector<int> resolveColumnIndices(const ParquetRaw::Reader & reader, const std::vector<std::string> & names)
{
    std::vector<int> result;
    result.reserve(names.size());

    const auto & fields = reader.fields();
    for (const auto & name : names)
    {
        auto it = std::find_if(fields.begin(), fields.end(), [&](const auto & field) { return field.name == name; });
        if (it == fields.end())
            throw std::runtime_error("ClickBench Parquet file has no column '" + name + "'");
        result.push_back(static_cast<int>(std::distance(fields.begin(), it)));
    }

    return result;
}

/// Stream Parquet row groups through parallel ParquetBlockInputStreams. The
/// bounded queue keeps memory flat while downstream operators consume blocks.
inline InputStreamPtr makeParquetSource(
    const std::string & path,
    const std::vector<std::string> & columns,
    size_t max_threads)
{
    ParquetRaw::Reader reader(path);
    std::vector<int> row_groups = reader.row_groups();
    if (row_groups.empty())
        throw std::runtime_error("ClickBench Parquet file has no row groups");

    /// ARROWHOUSE_CLICKBENCH_ROW_GROUPS bounds a profiling run to the first N
    /// row groups without changing the queries or requiring a second file.
    if (const char * limit = std::getenv("ARROWHOUSE_CLICKBENCH_ROW_GROUPS"); limit && *limit)
    {
        const unsigned value = std::strtoul(limit, nullptr, 10);
        if (value > 0 && value < row_groups.size())
            row_groups.resize(value);
    }

    return std::make_shared<ParallelParquetBlockInputStream>(
        path, row_groups, resolveColumnIndices(reader, columns), static_cast<uint32_t>(max_threads));
}

/// ClickBench Q2 uses `AdvEngineID <> 0`. The shim intentionally has no scalar
/// comparison kernels, so the test builds the boolean mask directly and applies
/// it through the real ProgramStep filter path.
class AdvEngineNonZeroFilterStream final : public IBlockInputStream
{
public:
    static constexpr const char * MASK_COLUMN = "__adv_engine_nonzero";

    AdvEngineNonZeroFilterStream(InputStreamPtr input, std::string column_name)
        : column_name_(std::move(column_name))
    {
        children.push_back(std::move(input));
    }

    Header getHeader() const override
    {
        Header input_header = IBlockInputStream::getHeader(children.at(0));
        arrow::FieldVector fields = input_header->fields();
        fields.emplace_back(std::make_shared<arrow::Field>(MASK_COLUMN, arrow::boolean()));
        return std::make_shared<arrow::Schema>(std::move(fields));
    }

protected:
    Block readImpl() override
    {
        Block block = children.at(0)->read();
        if (!block)
            return {};

        const int column = block->schema()->GetFieldIndex(column_name_);
        if (column < 0)
            throw std::runtime_error("No column '" + column_name_ + "' for ClickBench Q2 filter");

        auto values = std::dynamic_pointer_cast<arrow::Int16Array>(block->column(column));
        if (!values)
            throw std::runtime_error("ClickBench Q2 expects AdvEngineID to be Int16");

        arrow::BooleanBuilder mask_builder;
        if (!mask_builder.Reserve(block->num_rows()).ok())
            throw std::runtime_error("Could not reserve ClickBench Q2 filter mask");
        for (int64_t row = 0; row < block->num_rows(); ++row)
        {
            const bool keep = !values->IsNull(row) && values->Value(row) != 0;
            if (!mask_builder.Append(keep).ok())
                throw std::runtime_error("Could not append ClickBench Q2 filter mask");
        }
        auto mask = *mask_builder.Finish();

        auto datum_batch = ProgramStep::DatumBatch::FromRecordBatch(block);
        if (!datum_batch)
            throw std::runtime_error("Could not convert ClickBench block for filtering");

        arrow::Datum mask_datum(mask);
        auto status = datum_batch->AddColumn(MASK_COLUMN, std::move(mask_datum));
        if (!status.ok())
            throw std::runtime_error(status.ToString());

        ProgramStep step;
        step.filters = {MASK_COLUMN};
        status = step.applyFilters(*datum_batch);
        if (!status.ok())
            throw std::runtime_error(status.ToString());

        Block filtered = datum_batch->ToRecordBatch();
        if (!filtered || !filtered->Validate().ok())
            throw std::runtime_error("Invalid filtered ClickBench block");
        return filtered;
    }

private:
    std::string column_name_;
};

inline Block readSingleFinalBlock(const InputStreamPtr & stream)
{
    Block result;
    while (Block block = stream->read())
    {
        if (!block || block->num_rows() == 0)
            continue;
        if (result)
            throw std::runtime_error("Expected one final aggregation block");
        result = block;
    }
    if (!result)
        throw std::runtime_error("No final aggregation block");
    return result;
}

inline const arrow::Array * finalColumn(const Block & block, const std::string & name)
{
    const int column = block->schema()->GetFieldIndex(name);
    if (column < 0)
        throw std::runtime_error("No final aggregate column '" + name + "'");
    return block->column(column).get();
}

inline int fieldIndex(const Header & header, const std::string & name)
{
    const int index = header->GetFieldIndex(name);
    if (index < 0)
        throw std::runtime_error("No source column '" + name + "'");
    return index;
}

////////////////////////////////////////////////////////////////////////////////////
/// Declarative query plans used by the physical ClickBench tests.
////////////////////////////////////////////////////////////////////////////////////

enum class AggregationKind
{
    Count,
    Sum,
    Avg,
    Min,
    Max,
    CountDistinct,
};

struct AggregationSpec
{
    AggregationKind kind;
    std::string argument;
    std::string name;
};

struct ClickBenchQuery
{
    std::vector<std::string> columns;
    Program pre;
    std::vector<std::string> group_by_keys;
    std::vector<AggregationSpec> aggregations;
    Program post;
    SortDescription order_by;
    size_t offset = 0;
    size_t limit = std::numeric_limits<size_t>::max();
    std::vector<std::string> output_columns;
    /// The SQL does not order by a unique key. Rows inside a tie group (and
    /// any rows selected at a LIMIT boundary) are interchangeable.
    bool ambiguous_order = false;
};

inline std::shared_ptr<ProgramStep> stepWithAssignments(std::vector<Assign> assignments)
{
    auto step = std::make_shared<ProgramStep>();
    step->assignes = std::move(assignments);
    return step;
}

inline std::shared_ptr<ProgramStep> stepWithFilter(std::string filter)
{
    auto step = std::make_shared<ProgramStep>();
    step->filters = {std::move(filter)};
    return step;
}

inline std::shared_ptr<ProgramStep> stepWithFilterAndAssignments(std::string filter, std::vector<Assign> assignments)
{
    auto step = std::make_shared<ProgramStep>();
    step->assignes = std::move(assignments);
    step->filters = {std::move(filter)};
    return step;
}

inline std::shared_ptr<ProgramStep> stepWithProjection(std::vector<std::string> columns)
{
    auto step = std::make_shared<ProgramStep>();
    step->projection = std::move(columns);
    return step;
}

inline Program programOf(std::vector<std::shared_ptr<ProgramStep>> steps)
{
    return Program(std::move(steps));
}

inline AggregateDescription makeAggregateDescription(const Header & header, const AggregationSpec & spec)
{
    switch (spec.kind)
    {
        case AggregationKind::Count:
            return MakeCountDescription(spec.name);
        case AggregationKind::Sum:
        {
            const int column = fieldIndex(header, spec.argument);
            return MakeSumDescription(header->field(column)->type(), static_cast<uint32_t>(column), spec.name);
        }
        case AggregationKind::Avg:
        {
            const int column = fieldIndex(header, spec.argument);
            return MakeAvgDescription(header->field(column)->type(), static_cast<uint32_t>(column), spec.name);
        }
        case AggregationKind::Min:
        {
            const int column = fieldIndex(header, spec.argument);
            return MakeMinMaxAnyDescription("ch.min", header->field(column)->type(), static_cast<uint32_t>(column), spec.name);
        }
        case AggregationKind::Max:
        {
            const int column = fieldIndex(header, spec.argument);
            return MakeMinMaxAnyDescription("ch.max", header->field(column)->type(), static_cast<uint32_t>(column), spec.name);
        }
        case AggregationKind::CountDistinct:
        {
            const int column = fieldIndex(header, spec.argument);
            return MakeCountDistinctDescription(header->field(column)->type(), static_cast<uint32_t>(column), spec.name);
        }
    }
    throw std::runtime_error("Unsupported aggregation kind");
}

inline InputStreamPtr buildQueryStream(const std::string & path, const ClickBenchQuery & query, size_t max_threads)
{
    InputStreamPtr stream = makeParquetSource(path, query.columns, max_threads);

    if (!query.pre.steps.empty())
        stream = std::make_shared<ProgramBlockInputStream>(stream, query.pre);

    if (!query.aggregations.empty())
    {
        const Header src_header = IBlockInputStream::getHeader(stream);
        ColumnNumbers keys;
        keys.reserve(query.group_by_keys.size());
        for (const auto & key : query.group_by_keys)
            keys.push_back(static_cast<size_t>(fieldIndex(src_header, key)));

        AggregateDescriptions aggregate_descriptions;
        aggregate_descriptions.reserve(query.aggregations.size());
        for (const auto & spec : query.aggregations)
            aggregate_descriptions.push_back(makeAggregateDescription(src_header, spec));

        Aggregator::Params params(false, src_header, keys, aggregate_descriptions, false, max_threads);
        auto partial = std::make_shared<AggregatingBlockInputStream>(stream, params, false);

        const Header partial_header = IBlockInputStream::getHeader(partial);
        ColumnNumbers merge_keys;
        merge_keys.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i)
        {
            const std::string & name = src_header->field(static_cast<int>(keys[i]))->name();
            merge_keys.push_back(static_cast<size_t>(fieldIndex(partial_header, name)));
        }

        Aggregator::Params merge_params(true, partial_header, merge_keys, aggregate_descriptions, false, max_threads);
        stream = std::make_shared<MergingAggregatedBlockInputStream>(partial, merge_params, true);
    }

    if (!query.post.steps.empty())
        stream = std::make_shared<ProgramBlockInputStream>(stream, query.post);

    const bool needs_top_n = !query.order_by.empty() || query.offset != 0 || query.limit != std::numeric_limits<size_t>::max();
    if (needs_top_n)
    {
        Header current_header = IBlockInputStream::getHeader(stream);
        Header output_header = current_header;
        if (!query.output_columns.empty())
            output_header = AH::projection(current_header, query.output_columns, true);
        else if (query.aggregations.empty())
            /// Pre-SSA steps add helper columns; SELECT * and plain SELECT must
            /// project only the columns named in the query.
            output_header = AH::projection(current_header, query.columns, true);
        stream = std::make_shared<TopNBlockInputStream>(stream, query.order_by, query.offset, query.limit, output_header);
    }

    return stream;
}

inline std::vector<Block> collectBlocks(const InputStreamPtr & stream)
{
    std::vector<Block> blocks;
    while (Block block = stream->read())
    {
        if (block && block->num_rows() > 0)
            blocks.push_back(std::move(block));
    }
    return blocks;
}

////////////////////////////////////////////////////////////////////////////////////
/// Expected results produced by ClickBench/ClickHouse and stored as TSV.
////////////////////////////////////////////////////////////////////////////////////

struct ExpectedTable
{
    std::vector<std::string> names;
    std::vector<std::string> types;
    std::vector<std::vector<std::string>> rows;
};

/// ClickHouse TSVWithNamesAndTypes escapes control characters and quotes in
/// string values. The expected tables are compared against raw Arrow strings,
/// so decode those escapes before comparison.
inline std::string unescapeTsv(const std::string & value)
{
    std::string result;
    result.reserve(value.size());
    for (size_t i = 0; i < value.size(); ++i)
    {
        if (value[i] != '\\' || i + 1 == value.size())
        {
            result.push_back(value[i]);
            continue;
        }
        switch (value[++i])
        {
            case '0': result.push_back('\0'); break;
            case 'b': result.push_back('\b'); break;
            case 'f': result.push_back('\f'); break;
            case 'n': result.push_back('\n'); break;
            case 'r': result.push_back('\r'); break;
            case 't': result.push_back('\t'); break;
            case 'v': result.push_back('\v'); break;
            case '\\': result.push_back('\\'); break;
            case '\'': result.push_back('\''); break;
            default:
                result.push_back('\\');
                result.push_back(value[i]);
                break;
        }
    }
    return result;
}

inline ExpectedTable loadExpectedTable(const std::string & path, int query_number)
{
    std::ifstream input(path);
    if (!input)
        throw std::runtime_error("Cannot open ClickBench expected results '" + path + "'");

    std::string line;
    ExpectedTable table;
    bool found = false;
    int phase = 0; /// 0 - names, 1 - types, 2 - rows.
    while (std::getline(input, line))
    {
        if (!line.empty() && line[0] == 'Q')
        {
            if (found)
                return table;
            found = line == "Q" + std::to_string(query_number);
            phase = 0;
            continue;
        }
        if (!found)
            continue;

        std::vector<std::string> fields;
        std::string field;
        std::istringstream fields_stream(line);
        while (std::getline(fields_stream, field, '\t'))
            fields.push_back(field);

        if (phase == 0)
        {
            table.names = std::move(fields);
            phase = 1;
        }
        else if (phase == 1)
        {
            table.types = std::move(fields);
            phase = 2;
        }
        else
        {
            for (auto & field : fields)
                field = unescapeTsv(field);
            table.rows.push_back(std::move(fields));
        }
    }
    if (!found)
        throw std::runtime_error("No expected results for Q" + std::to_string(query_number) + " in '" + path + "'");
    return table;
}

inline std::string expectedFilePath(const ClickBenchDataset & dataset)
{
    const std::string name = std::filesystem::path(dataset.path).filename().string();
#ifdef ARROWHOUSE_SOURCE_DIR
    const std::string root = ARROWHOUSE_SOURCE_DIR;
#else
    const std::string root = ".";
#endif
    if (name == "hits_0.parquet")
        return (std::filesystem::path(root) / "tests" / "data" / "clickbench_hits_0.tsv").string();
    if (name == "hits.parquet")
        return (std::filesystem::path(root) / "tests" / "data" / "clickbench_hits.tsv").string();
    throw std::runtime_error("No expected results for dataset '" + name + "'");
}

inline std::string cellToString(const Block & block, size_t column, int64_t row)
{
    const auto & array = *block->column(static_cast<int>(column));
    const auto id = array.type()->id();
    if (array.IsNull(row))
        return "\\N";

    switch (id)
    {
        case arrow::Type::BOOL:
        case arrow::Type::INT8:
        case arrow::Type::UINT8:
        case arrow::Type::INT16:
        case arrow::Type::UINT16:
        case arrow::Type::INT32:
        case arrow::Type::UINT32:
        case arrow::Type::INT64:
        case arrow::Type::UINT64:
        {
            std::ostringstream out;
            switch (id)
            {
#define AH_CELL_NUMERIC(TYPE_ID, ARRAY_TYPE)                                                                           \
    case arrow::Type::TYPE_ID:                                                                                          \
        out << static_cast<const arrow::ARRAY_TYPE &>(array).Value(row);                                                \
        break

                AH_CELL_NUMERIC(BOOL, BooleanArray);
                AH_CELL_NUMERIC(INT8, Int8Array);
                AH_CELL_NUMERIC(UINT8, UInt8Array);
                AH_CELL_NUMERIC(INT16, Int16Array);
                AH_CELL_NUMERIC(UINT16, UInt16Array);
                AH_CELL_NUMERIC(INT32, Int32Array);
                AH_CELL_NUMERIC(UINT32, UInt32Array);
                AH_CELL_NUMERIC(INT64, Int64Array);
                AH_CELL_NUMERIC(UINT64, UInt64Array);
#undef AH_CELL_NUMERIC
                default: break;
            }
            return out.str();
        }
        case arrow::Type::FLOAT:
        case arrow::Type::DOUBLE:
        {
            std::ostringstream out;
            out << std::setprecision(17);
            if (id == arrow::Type::FLOAT)
                out << static_cast<double>(static_cast<const arrow::FloatArray &>(array).Value(row));
            else
                out << static_cast<const arrow::DoubleArray &>(array).Value(row);
            return out.str();
        }
        case arrow::Type::STRING:
            return std::string(static_cast<const arrow::StringArray &>(array).GetView(row));
        case arrow::Type::BINARY:
            return std::string(static_cast<const arrow::BinaryArray &>(array).GetView(row));
        case arrow::Type::TIMESTAMP:
            return std::to_string(static_cast<const arrow::TimestampArray &>(array).Value(row));
        default:
            throw std::runtime_error("Cannot convert column type " + array.type()->ToString() + " to string");
    }
}

inline bool cellsMatch(const std::string & expected, const std::string & actual, const std::string & type)
{
    if (expected == actual)
        return true;
    if (type.find("Float") != std::string::npos)
    {
        try
        {
            const double lhs = std::stod(expected);
            const double rhs = std::stod(actual);
            return std::fabs(lhs - rhs) <= 1e-9 * std::max(1.0, std::fabs(lhs));
        }
        catch (const std::exception &)
        {
            return false;
        }
    }
    return false;
}

} // namespace AH::Test
