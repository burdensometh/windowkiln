#include "batch/file.hpp"

#include <algorithm>
#include <array>
#include <utility>

namespace wk {
namespace {

constexpr std::uint32_t header_bytes = 48;
constexpr std::size_t field_bytes = 72;
constexpr std::size_t batch_header_bytes = 32;

const CommonHeader input_header{tag("WKCB1"), header_bytes};

std::uint64_t column_bytes(std::uint32_t rows) {
    return checked_add(bitmap_bytes(rows), checked_mul(rows, sizeof(std::int64_t)));
}

std::uint64_t schema_end(std::size_t columns) {
    return checked_add(header_bytes, checked_mul(columns, field_bytes));
}

std::array<Byte, field_bytes> encode_field(const Field& field) {
    std::array<Byte, field_bytes> result{};
    result[0] = static_cast<Byte>(field.type);
    result[1] = static_cast<Byte>(field.nullable);
    result[2] = static_cast<Byte>(field.name.size());
    auto name = std::as_bytes(std::span(field.name.data(), field.name.size()));
    std::copy(name.begin(), name.end(), result.begin() + 4);
    seal_crc(result);
    return result;
}

Field decode_field(std::span<const Byte> bytes) {
    require_crc(bytes, "WKCB1 schema field");
    require_zero(bytes.subspan(3, 1), "WKCB1 schema field");
    auto length = std::to_integer<std::size_t>(bytes[2]);
    const auto nullable = std::to_integer<unsigned>(bytes[1]);
    if (length > max_name_bytes || nullable > 1) {
        throw FormatError("invalid WKCB1 schema field");
    }
    require_zero(bytes.subspan(4 + length, field_bytes - 8 - length), "WKCB1 schema field");
    const char* name = reinterpret_cast<const char*>(bytes.data() + 4);
    return {{name, length}, static_cast<ColumnType>(bytes[0]), nullable != 0};
}

std::uint32_t read_crc(const File& file, std::uint64_t offset, std::uint64_t length) {
    std::array<Byte, 4096> buffer{};
    Crc32 crc;
    while (length != 0) {
        auto chunk = std::span(buffer).first(as_size(std::min<std::uint64_t>(length, buffer.size())));
        file.read_exact(offset, chunk);
        crc.append(chunk);
        offset += chunk.size();
        length -= chunk.size();
    }
    return crc.finish();
}

void check_unused_bits(std::span<const Byte> bytes, std::uint32_t rows) {
    if (rows % 8 != 0) {
        auto mask = (1u << (rows % 8)) - 1u;
        if ((std::to_integer<unsigned>(bytes.back()) & ~mask) != 0) {
            throw FormatError("WKCB1 nonzero padding bits in validity");
        }
    }
}

} // namespace

BatchReader::BatchReader(const fs::path& path, const Hooks* hooks, Metrics* metrics)
    : file_(path, File::Mode::read, hooks, metrics), file_bytes_(file_.size()) {
    std::array<Byte, header_bytes> bytes{};
    file_.read_exact(0, bytes);
    check_common(bytes, input_header);
    require_crc(bytes, "WKCB1 header");
    require_zero(std::span(bytes).subspan(36, 8), "WKCB1 header");
    const auto columns = load_le<std::uint32_t>(bytes, 16);
    declared_batches_ = load_le<std::uint64_t>(bytes, 20);
    declared_rows_ = load_le<std::uint64_t>(bytes, 28);
    if (columns == 0 || columns > max_columns) {
        throw FormatError("invalid WKCB1 column count");
    }
    next_offset_ = schema_end(columns);
    if (next_offset_ > file_bytes_ ||
        declared_batches_ > (file_bytes_ - next_offset_) / batch_header_bytes) {
        throw FormatError("WKCB1 batch count exceeds input size");
    }
    schema_.reserve(columns);
    for (std::uint32_t index = 0; index < columns; ++index) {
        std::array<Byte, field_bytes> record{};
        file_.read_exact(header_bytes + index * field_bytes, record);
        schema_.push_back(decode_field(record));
    }
    validate_input_schema(schema_);
}

std::optional<BatchDescriptor> BatchReader::next(bool verify_payload) {
    if (batch_number_ == declared_batches_) {
        if (next_offset_ != file_bytes_ || next_row_ != declared_rows_) {
            throw FormatError("WKCB1 final row count or file length differs from header");
        }
        return std::nullopt;
    }
    std::array<Byte, batch_header_bytes> bytes{};
    file_.read_exact(next_offset_, bytes);
    require_crc(bytes, "WKCB1 batch header");
    const auto rows = load_le<std::uint32_t>(bytes, 0);
    const auto payload = load_le<std::uint64_t>(bytes, 8);
    const auto begin = checked_add(next_offset_, bytes.size());
    require_zero(std::span(bytes).subspan(4, 4), "WKCB1 batch header");
    require_zero(std::span(bytes).subspan(20, 8), "WKCB1 batch header");
    if (payload != checked_mul(schema_.size(), column_bytes(rows)) ||
        checked_add(begin, payload) > file_bytes_) {
        throw FormatError("WKCB1 invalid payload length for batch " + std::to_string(batch_number_));
    }
    if (verify_payload && read_crc(file_, begin, payload) != load_le<std::uint32_t>(bytes, 16)) {
        throw FormatError("WKCB1 payload CRC32 mismatch in batch " + std::to_string(batch_number_));
    }
    if (verify_payload && rows != 0) {
        for (std::size_t slot = 0; slot < schema_.size(); ++slot) {
            const auto first = begin + slot * column_bytes(rows);
            const auto bit_bytes = bitmap_bytes(rows);
            std::array<Byte, 4096> validity{};
            if (schema_[slot].nullable) {
                file_.read_exact(first + bit_bytes - 1, std::span(validity).first(1));
                check_unused_bits(std::span(validity).first(1), rows);
                continue;
            }
            for (std::size_t at = 0; at < bit_bytes;) {
                auto chunk = std::span(validity).first(std::min(bit_bytes - at, validity.size()));
                file_.read_exact(first + at, chunk);
                for (std::size_t i = 0; i < chunk.size(); ++i) {
                    auto expected = (at + i == bit_bytes - 1 && rows % 8 != 0)
                                        ? (1u << (rows % 8)) - 1u
                                        : 255u;
                    if (std::to_integer<unsigned>(chunk[i]) != expected) {
                        throw FormatError("WKCB1 NULL or padding error in non-nullable column");
                    }
                }
                at += chunk.size();
            }
        }
    }
    BatchDescriptor result{batch_number_, next_row_, rows, begin, payload};
    next_offset_ = begin + payload;
    next_row_ = checked_add(next_row_, rows);
    if (next_row_ > declared_rows_) {
        throw FormatError("WKCB1 batch rows exceed declared rows");
    }
    ++batch_number_;
    return result;
}

ColumnBatch BatchReader::project(const BatchDescriptor& batch, std::uint32_t begin,
                                 std::uint32_t rows, std::span<const std::uint16_t> slots,
                                 std::pmr::memory_resource* memory) {
    if (begin > batch.rows || rows > batch.rows - begin) {
        throw std::out_of_range("batch projection exceeds batch extent");
    }
    ColumnBatch projected(slots.size(), rows, checked_add(batch.first, begin), memory);
    if (rows == 0) {
        return projected;
    }
    const auto bit_shift = begin % 8;
    std::pmr::vector<Byte> validity(bitmap_bytes(std::size_t(rows) + bit_shift), memory);
    std::pmr::vector<Byte> values(as_size(checked_mul(rows, sizeof(std::int64_t))), memory);
    for (std::size_t index = 0; index < slots.size(); ++index) {
        const auto slot = slots[index];
        if (slot >= schema_.size()) {
            throw std::out_of_range("batch projection slot");
        }
        const auto first = checked_add(batch.payload_offset, checked_mul(slot, column_bytes(batch.rows)));
        file_.read_exact(first + begin / 8, validity);
        file_.read_exact(first + bitmap_bytes(batch.rows) + std::uint64_t(begin) * sizeof(std::int64_t),
                         values);
        auto& column = projected.column(index);
        for (std::size_t row = 0; row < rows; ++row) {
            if (valid_at(validity, row + bit_shift)) {
                column.put(row, load_le<std::int64_t>(values, row * sizeof(std::int64_t)));
            } else if (!schema_[slot].nullable) {
                throw FormatError("WKCB1 NULL in non-nullable column " + schema_[slot].name);
            }
        }
    }
    return projected;
}

ColumnBatch BatchReader::project_rows(const BatchDescriptor& batch,
                                      std::span<const std::uint32_t> positions,
                                      std::span<const std::uint16_t> slots,
                                      std::pmr::memory_resource* memory) {
    const auto rows = positions.size();
    ColumnBatch projected(slots.size(), rows, batch.first, memory);
    if (rows == 0) {
        return projected;
    }
    std::pmr::vector<RowOrdinal> ordinals(rows, memory);
    for (std::size_t row = 0; row < rows; ++row) {
        if (positions[row] >= batch.rows ||
            (row != 0 && positions[row] <= positions[row - 1])) {
            throw std::out_of_range("batch selection positions must be increasing and in range");
        }
        ordinals[row] = checked_add(batch.first, positions[row]);
    }
    projected.set_ordinals(std::move(ordinals));

    // Materialise only the selected cells. Reading one cell at a time keeps the
    // scan's working set bounded by the projected chunk rather than the gap
    // between the first and last selected physical position.
    std::array<Byte, 1> validity{};
    std::array<Byte, sizeof(std::int64_t)> value{};
    for (std::size_t index = 0; index < slots.size(); ++index) {
        const auto slot = slots[index];
        if (slot >= schema_.size()) {
            throw std::out_of_range("batch projection slot");
        }
        const auto base = checked_add(batch.payload_offset, checked_mul(slot, column_bytes(batch.rows)));
        const auto value_base = checked_add(base, bitmap_bytes(batch.rows));
        auto& column = projected.column(index);
        for (std::size_t row = 0; row < rows; ++row) {
            const auto position = positions[row];
            file_.read_exact(base + position / 8, validity);
            const bool present = (std::to_integer<unsigned>(validity[0]) &
                                  (1u << (position % 8))) != 0;
            if (!present) {
                if (!schema_[slot].nullable) {
                    throw FormatError("WKCB1 NULL in non-nullable column " + schema_[slot].name);
                }
                continue;
            }
            file_.read_exact(value_base + std::uint64_t(position) * sizeof(std::int64_t), value);
            column.put(row, load_le<std::int64_t>(value, 0));
        }
    }
    return projected;
}

InputDescription BatchReader::describe(const BatchVisitor& visitor,
                                       const SelectionProvider& selection) {
    if (batch_number_ != 0) {
        throw std::logic_error("describe requires the beginning of the input");
    }
    InputDescription result{schema_, {}, file_bytes_, declared_batches_, declared_rows_, 0, 0, {}};
    // The digest is over the selected absolute physical ordinals, which are
    // strictly increasing across the whole file because batches partition the
    // physical range. This makes the identity depend on the selected rows and
    // not on how a provider happens to spell "select every row".
    Sha256 selection_hash;
    std::array<Byte, 8> encoded{};
    std::optional<RowOrdinal> last_ordinal;
    const bool selected = static_cast<bool>(selection);
    while (auto batch = next()) {
        result.empty_batches += batch->rows == 0;
        if (visitor) {
            visitor(*batch);
        }
        if (!selected) {
            result.selected_rows = checked_add(result.selected_rows, batch->rows);
            continue;
        }
        auto positions = selection(*batch);
        std::optional<std::uint32_t> previous;
        const auto append = [&](std::uint32_t position) {
            if (position >= batch->rows || (previous && position <= *previous)) {
                throw std::invalid_argument("selection positions must be increasing and in range");
            }
            previous = position;
            const auto ordinal = checked_add(batch->first, position);
            if (last_ordinal && ordinal <= *last_ordinal) {
                throw std::invalid_argument("selection produced a non-increasing physical ordinal");
            }
            last_ordinal = ordinal;
            put_le(encoded, 0, ordinal);
            selection_hash.append(encoded);
            result.selected_rows = checked_add(result.selected_rows, 1);
        };
        if (!positions) {
            // Selecting a whole batch is identical to selecting every physical
            // position, so the identity does not depend on which spelling a
            // provider chooses.
            for (std::uint32_t row = 0; row < batch->rows; ++row) {
                append(row);
            }
            continue;
        }
        // Validate the range here so a nondeterministic provider is detected
        // well before ordering starts.
        for (const auto position : *positions) {
            append(position);
        }
    }
    result.digest = hash_file(file_);
    if (selected) {
        result.selection_digest = selection_hash.finish();
    }
    return result;
}

BatchWriter::BatchWriter(const fs::path& path, Schema schema)
    : file_((validate_input_schema(schema), path), File::Mode::create), schema_(std::move(schema)),
      next_offset_(schema_end(schema_.size())) {
    for (std::size_t index = 0; index < schema_.size(); ++index) {
        file_.write_exact(header_bytes + index * field_bytes, encode_field(schema_[index]));
    }
}

void BatchWriter::append(const ColumnBatch& batch) {
    if (finished_ || batch.columns() != schema_.size() ||
        batch.rows() > std::numeric_limits<std::uint32_t>::max()) {
        throw std::invalid_argument("batch does not match writer schema, state or row limit");
    }
    const auto rows = static_cast<std::uint32_t>(batch.rows());
    const auto total = checked_mul(schema_.size(), column_bytes(rows));
    const auto bit_bytes = bitmap_bytes(rows);
    std::vector<Byte> column(as_size(column_bytes(rows)));
    auto offset = checked_add(next_offset_, batch_header_bytes);
    Crc32 crc;
    for (std::size_t slot = 0; slot < schema_.size(); ++slot) {
        auto view = batch.column(slot).view();
        std::fill(column.begin(), column.end(), Byte{});
        for (std::size_t row = 0; row < rows; ++row) {
            auto value = view.value(row);
            if (value) {
                set_valid(column, row);
                put_le(column, bit_bytes + row * sizeof(std::int64_t), *value);
            } else if (!schema_[slot].nullable) {
                throw std::invalid_argument("NULL supplied for column " + schema_[slot].name);
            }
        }
        file_.write_exact(offset, column);
        crc.append(column);
        offset = checked_add(offset, column.size());
    }
    std::array<Byte, batch_header_bytes> header{};
    put_le(header, 0, rows);
    put_le(header, 8, total);
    put_le(header, 16, crc.finish());
    seal_crc(header);
    file_.write_exact(next_offset_, header);
    rows_ = checked_add(rows_, rows);
    batches_ = checked_add(batches_, 1);
    next_offset_ = offset;
}

void BatchWriter::finish() {
    if (finished_) {
        throw std::logic_error("input writer already finished");
    }
    std::array<Byte, header_bytes> bytes{};
    put_common(bytes, input_header);
    put_le(bytes, 16, static_cast<std::uint32_t>(schema_.size()));
    put_le(bytes, 20, batches_);
    put_le(bytes, 28, rows_);
    seal_crc(bytes);
    file_.write_exact(0, bytes);
    file_.sync();
    sync_directory(file_.path().parent_path());
    finished_ = true;
}

} // namespace wk
