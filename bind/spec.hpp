#pragma once

#include "spill/codec.hpp"

#include <filesystem>

namespace wk {

enum class Direction : std::uint8_t { ascending, descending };
enum class NullOrder : std::uint8_t { first, last };
enum class FrameUnit : std::uint8_t { rows, range };
enum class BoundKind : std::uint8_t {
    unbounded_preceding, preceding, current, following, unbounded_following
};

struct FrameBound {
    BoundKind kind;
    std::uint64_t offset = 0;
    bool operator==(const FrameBound&) const = default;
};

struct FrameSpec {
    FrameUnit unit;
    FrameBound start;
    FrameBound end;
    bool operator==(const FrameSpec&) const = default;
};

enum class Function : std::uint8_t { sum, count, count_all, row_number, rank, dense_rank };

struct FunctionSpec {
    Function function;
    std::string source;
    std::string alias;
};

struct WindowSpec {
    // Name binding resolves references through WKCB1 column names. ID binding resolves
    // decimal field references through the stable WKCB2 column identifiers.
    bool bind_by_id = false;
    std::string partition;
    std::string order;
    Direction direction = Direction::ascending;
    NullOrder nulls = NullOrder::last;
    FrameSpec frame{FrameUnit::rows, {BoundKind::unbounded_preceding}, {BoundKind::current}};
    std::vector<std::string> project;
    std::vector<FunctionSpec> functions;
};

struct BoundCall {
    Function function;
    std::uint16_t slot;
    std::string alias;
};

struct BoundWindow {
    WindowSpec spec;
    Schema input_schema;
    Schema output_schema;
    std::uint16_t partition_physical;
    std::uint16_t order_physical;
    std::uint16_t partition_slot;
    std::uint16_t order_slot;
    std::vector<std::uint16_t> scan_slots;
    std::vector<std::uint16_t> project_slots;
    std::vector<BoundCall> calls;
    // Stable identifiers of the bound partition and order columns. Zero for name-bound jobs.
    std::uint64_t partition_id = 0;
    std::uint64_t order_id = 0;
    Digest digest{};
    Digest comparator{};
};

constexpr std::size_t max_calls = 64;
constexpr std::size_t max_spec_bytes = 32768;
constexpr std::size_t output_receipt_columns = 8;

WindowSpec parse_spec(std::string_view text);
WindowSpec read_spec(const std::filesystem::path& path);
BoundWindow bind_window(const Schema& schema, WindowSpec spec);
std::string encode_bound_spec(const BoundWindow& bound);
BoundWindow decode_bound_spec(std::string_view text);
std::string_view type_name(ColumnType type);
std::string_view function_name(Function function);
Wide relative_offset(const FrameBound& bound);

// Parses a decimal WKCB2 field reference. Throws when the text is not a positive u64.
std::uint64_t parse_field_id(std::string_view text);
bool is_field_id(std::string_view text) noexcept;

} // namespace wk
