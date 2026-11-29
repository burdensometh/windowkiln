#pragma once

#include "spill/io.hpp"

namespace wk {

struct BatchDescriptor {
    std::uint64_t number;
    RowOrdinal first;
    std::uint32_t rows;
    std::uint64_t payload_offset;
    std::uint64_t payload_bytes;
};

struct InputDescription {
    Schema schema;
    Digest digest{};
    std::uint64_t bytes = 0;
    std::uint64_t batches = 0;
    std::uint64_t rows = 0;
    std::uint64_t empty_batches = 0;
    // Rows that survive the caller's selection, and the canonical digest of
    // that selection. Both are zero when no selection is supplied.
    std::uint64_t selected_rows = 0;
    Digest selection_digest{};
};

using BatchVisitor = std::function<void(const BatchDescriptor&)>;

// A selection vector holds physical row positions within one input batch. The
// positions must be strictly increasing and lie inside the batch. Returning an
// empty optional selects every row of the batch; an empty vector selects none.
// The provider is consulted once per batch during the prepare pass and again
// during ordering, so it must be deterministic.
using SelectionPositions = std::vector<std::uint32_t>;
using SelectionProvider = std::function<std::optional<SelectionPositions>(const BatchDescriptor&)>;

class BatchReader {
public:
    explicit BatchReader(const fs::path& path, const Hooks* hooks = nullptr,
                         Metrics* metrics = nullptr);

    const Schema& schema() const noexcept { return schema_; }
    std::optional<BatchDescriptor> next(bool verify_payload = true);
    ColumnBatch project(const BatchDescriptor& batch, std::uint32_t begin, std::uint32_t rows,
                        std::span<const std::uint16_t> slots, std::pmr::memory_resource* memory);
    // Projects an arbitrary, strictly increasing set of physical positions. The
    // returned batch keeps the original physical ordinals for every row.
    ColumnBatch project_rows(const BatchDescriptor& batch,
                             std::span<const std::uint32_t> positions,
                             std::span<const std::uint16_t> slots,
                             std::pmr::memory_resource* memory);
    InputDescription describe(const BatchVisitor& visitor = {},
                              const SelectionProvider& selection = {});

private:
    File file_;
    Schema schema_;
    std::uint64_t file_bytes_;
    std::uint64_t declared_batches_;
    std::uint64_t declared_rows_;
    std::uint64_t batch_number_ = 0;
    std::uint64_t next_offset_;
    RowOrdinal next_row_ = 0;
};

class BatchWriter {
public:
    BatchWriter(const fs::path& path, Schema schema);
    void append(const ColumnBatch& batch);
    void finish();

private:
    File file_;
    Schema schema_;
    std::uint64_t next_offset_;
    std::uint64_t batches_ = 0;
    std::uint64_t rows_ = 0;
    bool finished_ = false;
};

} // namespace wk
