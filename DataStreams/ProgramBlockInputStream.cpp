#include <DataStreams/ProgramBlockInputStream.h>

#include <arrow/api.h>

#include <stdexcept>
#include <utility>

namespace AH
{

namespace
{

Block makeEmptyBlock(const Header & header)
{
    arrow::FieldVector fields;
    arrow::ArrayVector columns;
    fields.reserve(static_cast<size_t>(header->num_fields()));
    columns.reserve(static_cast<size_t>(header->num_fields()));

    for (const auto & field : header->fields())
    {
        auto array = arrow::MakeArrayOfNull(field->type(), 0);
        if (!array.ok())
            throw std::runtime_error("Cannot create empty column '" + field->name() + "': " + array.status().ToString());
        fields.push_back(field);
        columns.push_back(*array);
    }
    return arrow::RecordBatch::Make(header, 0, std::move(columns));
}

void checkStatus(const arrow::Status & status, const char * context)
{
    if (!status.ok())
        throw std::runtime_error(std::string(context) + ": " + status.ToString());
}

} // namespace

ProgramBlockInputStream::ProgramBlockInputStream(InputStreamPtr input, Program program)
    : program_(std::move(program))
{
    addChild(std::move(input));

    header_ = IBlockInputStream::getHeader(children.at(0));
    if (program_.steps.empty())
        return;

    Block empty = makeEmptyBlock(header_);
    checkStatus(program_.applyTo(empty), "Cannot build program header");
    header_ = empty->schema();
    if (!header_)
        throw std::runtime_error("Program returned a null header");
}

Block ProgramBlockInputStream::readImpl()
{
    Block block = children.at(0)->read();
    if (!block)
        return {};

    checkStatus(program_.applyTo(block), "Cannot apply program");
    if (!block->Validate().ok())
        throw std::runtime_error("Program produced an invalid block");
    return block;
}

} // namespace AH
