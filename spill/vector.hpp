#pragma once

#include "spill/page.hpp"

namespace wk {

struct VectorField {
    ColumnType type;
    bool nullable;
};

template<class T>
class EncodedColumnSlice {
public:
    std::size_t size() const noexcept { return values_.size() / sizeof(T); }
    bool nullable() const noexcept { return nullable_; }

    std::optional<T> value(std::size_t row) const {
        if (row >= size()) {
            throw std::out_of_range("encoded vector slice row");
        }
        if (nullable_ && !valid_at(validity_, bit_offset_ + row)) {
            return std::nullopt;
        }
        return load_le<T>(values_, row * sizeof(T));
    }

    EncodedColumnSlice slice(std::size_t begin, std::size_t length) const {
        if (begin > size() || length > size() - begin) {
            throw std::out_of_range("encoded vector subslice");
        }
        return {values_.subspan(begin * sizeof(T), length * sizeof(T)), validity_,
                bit_offset_ + begin, nullable_};
    }

private:
    friend class VectorLayout;
    EncodedColumnSlice(std::span<const Byte> values, std::span<const Byte> validity,
                       std::size_t offset, bool nullable)
        : values_(values), validity_(validity), bit_offset_(offset), nullable_(nullable) {}

    std::span<const Byte> values_;
    std::span<const Byte> validity_;
    std::size_t bit_offset_;
    bool nullable_;
};

class VectorLayout {
public:
    VectorLayout(std::span<const VectorField> fields, std::pmr::memory_resource* memory);
    void resize(std::uint32_t rows);
    std::size_t bytes() const noexcept { return bytes_; }
    std::size_t fields() const noexcept { return fields_.size(); }
    std::uint32_t rows() const noexcept { return rows_; }

    template<class T>
    EncodedColumnSlice<T> column(std::span<const Byte> page, std::size_t field) const {
        static_assert(std::is_same_v<T, std::int64_t> || std::is_same_v<T, std::uint64_t> ||
                      std::is_same_v<T, Wide>);
        constexpr auto type = std::is_same_v<T, std::int64_t> ? ColumnType::int64
                            : std::is_same_v<T, std::uint64_t> ? ColumnType::uint64
                            : ColumnType::int128;
        const auto& entry = fields_.at(field);
        if (entry.field.type != type || page.size() < bytes_) {
            throw std::logic_error("encoded column access has an incompatible field or payload");
        }
        return {page.subspan(entry.values, rows_ * sizeof(T)),
                page.subspan(entry.offset, entry.values - entry.offset),
                0, entry.field.nullable};
    }

    std::optional<Wide> get(std::span<const Byte> page, std::size_t field, std::size_t row) const;
    Cell get_int64(std::span<const Byte> page, std::size_t field, std::size_t row) const;
    std::uint64_t get_uint64(std::span<const Byte> page, std::size_t field, std::size_t row) const;
    void put(std::span<Byte> page, std::size_t field, std::size_t row,
             std::optional<Wide> value) const;
    std::span<const Byte> compact(std::span<Byte> storage, std::uint32_t actual_rows) const;
    void validate(std::span<const Byte> payload) const;
    static std::size_t bytes_for(std::span<const VectorField> fields, std::uint32_t rows);

private:
    struct Entry {
        VectorField field;
        std::size_t offset = 0;
        std::size_t values = 0;
        std::size_t width;
    };

    std::pmr::vector<Entry> fields_;
    std::uint32_t rows_ = 0;
    std::size_t bytes_ = 0;
};

class VectorPageWriter {
public:
    VectorPageWriter(const fs::path& path, PageDescriptor descriptor,
                     std::span<const VectorField> fields, Budget& memory, Metrics& metrics);

    const VectorLayout& layout() const noexcept { return layout_; }
    std::span<Byte> payload() { return storage_; }
    std::uint32_t slot() const noexcept { return filled_; }
    void advance();
    void finish();
    const PageDescriptor& descriptor() const noexcept { return writer_.descriptor(); }

private:
    void flush();

    VectorLayout layout_;
    std::pmr::vector<Byte> storage_;
    PageWriter writer_;
    std::uint32_t filled_ = 0;
};

class VectorPageReader {
public:
    VectorPageReader(const fs::path& path, PageRole role, const JobIdentity& identity,
                     std::span<const VectorField> fields, Budget& memory, const Hooks* hooks,
                     Metrics* metrics, std::uint32_t expected_page_rows);

    void seek(std::uint64_t row);
    void load(std::uint64_t page);
    std::size_t slot(std::uint64_t row) const;
    std::span<const Byte> payload() const { return storage_; }
    const VectorLayout& layout() const noexcept { return layout_; }
    const PageReader& reader() const noexcept { return reader_; }
    const PageIndex& entry() const noexcept { return entry_; }
    const PageDescriptor& descriptor() const noexcept { return reader_.descriptor(); }

private:
    PageReader reader_;
    VectorLayout layout_;
    std::pmr::vector<Byte> storage_;
    std::optional<std::uint64_t> cached_;
    PageIndex entry_{};
};

} // namespace wk
