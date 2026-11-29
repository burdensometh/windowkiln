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
    std::vector<std::string> partitions;
    std::string order;
    Direction direction = Direction::ascending;
    NullOrder nulls = NullOrder::last;
    FrameSpec frame{FrameUnit::rows, {BoundKind::unbounded_preceding}, {BoundKind::current}};
    std::vector<std::string> project;
    std::vector<FunctionSpec> functions;

    // The leading partition column. Single-key jobs expose only this one.
    const std::string& partition() const { return partitions.front(); }
    std::size_t partition_count() const noexcept { return partitions.size(); }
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
    std::vector<std::uint16_t> partition_physical;
    std::uint16_t order_physical;
    std::vector<std::uint16_t> partition_slot;
    std::uint16_t order_slot;
    std::vector<std::uint16_t> scan_slots;
    std::vector<std::uint16_t> project_slots;
    std::vector<BoundCall> calls;
    Digest digest{};
    Digest comparator{};

    std::uint16_t partition_physical_at(std::size_t index) const { return partition_physical.at(index); }
    std::uint16_t partition_slot_at(std::size_t index) const { return partition_slot.at(index); }
    std::size_t partition_count() const noexcept { return partition_slot.size(); }
    bool composite() const noexcept { return partition_count() > 1; }

    // Receipt column positions in the bound output schema.
    std::size_t partition_receipt(std::size_t index) const noexcept { return index; }
    std::size_t order_receipt() const noexcept { return partition_count(); }
    std::size_t ordinal_receipt() const noexcept { return partition_count() + 1; }
    std::size_t partition_ordinal_receipt() const noexcept { return partition_count() + 2; }
    std::size_t frame_begin_receipt() const noexcept { return partition_count() + 3; }
    std::size_t frame_end_receipt() const noexcept { return partition_count() + 4; }
    std::size_t peer_begin_receipt() const noexcept { return partition_count() + 5; }
    std::size_t peer_end_receipt() const noexcept { return partition_count() + 6; }
    std::size_t receipt_columns() const noexcept { return partition_count() + 7; }
    std::size_t first_projection_receipt() const noexcept { return receipt_columns(); }
};

constexpr std::size_t max_calls = 64;
constexpr std::size_t max_partition_columns = 2;
constexpr std::size_t max_spec_bytes = 32768;
// Single-key jobs keep the historical eight-column receipt layout byte for byte.
constexpr std::size_t output_receipt_columns = 8;

WindowSpec parse_spec(std::string_view text);
WindowSpec read_spec(const std::filesystem::path& path);
BoundWindow bind_window(const Schema& schema, WindowSpec spec);
std::string encode_bound_spec(const BoundWindow& bound);
BoundWindow decode_bound_spec(std::string_view text);
std::string_view type_name(ColumnType type);
std::string_view function_name(Function function);
Wide relative_offset(const FrameBound& bound);

} // namespace wk
