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
};

using BatchVisitor = std::function<void(const BatchDescriptor&)>;

class BatchReader {
public:
    explicit BatchReader(const fs::path& path, const Hooks* hooks = nullptr,
                         Metrics* metrics = nullptr);

    const Schema& schema() const noexcept { return schema_; }
    std::optional<BatchDescriptor> next(bool verify_payload = true);
    ColumnBatch project(const BatchDescriptor& batch, std::uint32_t begin, std::uint32_t rows,
                        std::span<const std::uint16_t> slots, std::pmr::memory_resource* memory);
    InputDescription describe(const BatchVisitor& visitor = {});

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
    // True when the schema carries stable field ids and the file is published as WKCB2.
    bool identified() const noexcept { return v2_; }

private:
    File file_;
    Schema schema_;
    bool v2_;
    std::size_t field_bytes_;
    std::uint64_t next_offset_;
    std::uint64_t batches_ = 0;
    std::uint64_t rows_ = 0;
    bool finished_ = false;
};

} // namespace wk
