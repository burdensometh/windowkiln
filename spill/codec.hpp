#pragma once

#include "batch/column.hpp"

#include <array>
#include <bit>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string_view>
#include <type_traits>

namespace wk {

class FormatError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

using Digest = std::array<Byte, 32>;
using Tag = std::array<Byte, 8>;

Tag tag(std::string_view value);
std::string hex(const Digest& digest);
std::string decimal(Wide value);
// Decimal spelling of a fixed-point signed value whose scale is 10^decimals.
// The declared number of fractional digits is always emitted (zero padded).
std::string decimal_fixed(Wide scaled, unsigned decimals);

constexpr unsigned max_average_decimals = 6;

// Rounds sum/count to scale 10^decimals using round-half-to-even (banker's
// rounding) in exact integer arithmetic. nullopt means no non-NULL member was
// present; a zero sum still yields a valid signed zero (0). The magnitude path
// keeps positive and negative exact halves symmetric.
std::optional<Wide> average_scaled(Wide sum, std::uint64_t count, unsigned decimals);

std::uint64_t checked_add(std::uint64_t a, std::uint64_t b);
std::uint64_t checked_mul(std::uint64_t a, std::uint64_t b);
std::size_t as_size(std::uint64_t value);

struct CommonHeader {
    Tag type;
    std::uint32_t header_bytes;
};

constexpr std::size_t common_header_bytes = 16;
void put_common(std::span<Byte> buffer, CommonHeader header);
void check_common(std::span<const Byte> buffer, CommonHeader expected);

template<class T> struct UnsignedWidth {
    using type = std::make_unsigned_t<T>;
};

template<> struct UnsignedWidth<Wide> {
    using type = UWide;
};

template<> struct UnsignedWidth<UWide> {
    using type = UWide;
};

template<class T>
T load_le(std::span<const Byte> bytes, std::size_t at) {
    if (at > bytes.size() || sizeof(T) > bytes.size() - at) {
        throw FormatError("truncated integer field");
    }
    UWide value = 0;
    for (std::size_t i = 0; i < sizeof(T); ++i) {
        value |= UWide(std::to_integer<unsigned>(bytes[at + i])) << (8 * i);
    }
    return std::bit_cast<T>(static_cast<typename UnsignedWidth<T>::type>(value));
}

template<class T>
void put_le(std::span<Byte> bytes, std::size_t at, T value) {
    if (at > bytes.size() || sizeof(T) > bytes.size() - at) {
        throw std::logic_error("integer field exceeds output buffer");
    }
    auto bits = std::bit_cast<typename UnsignedWidth<T>::type>(value);
    for (std::size_t i = 0; i < sizeof(T); ++i) {
        bytes[at + i] = static_cast<Byte>(bits & 255u);
        bits = static_cast<decltype(bits)>(bits >> 8);
    }
}

void put_digest(std::span<Byte> bytes, std::size_t offset, const Digest& digest);
Digest get_digest(std::span<const Byte> bytes, std::size_t offset);
void seal_crc(std::span<Byte> bytes);
void require_crc(std::span<const Byte> bytes, std::string_view subject);
void require_zero(std::span<const Byte> bytes, std::string_view subject);

class Crc32 {
public:
    void append(std::span<const Byte> bytes);
    std::uint32_t finish() const noexcept { return state_ ^ 0xffffffffu; }
    static std::uint32_t of(std::span<const Byte> bytes);

private:
    std::uint32_t state_ = 0xffffffffu;
};

class Sha256 {
public:
    Sha256();
    ~Sha256();
    Sha256(const Sha256&) = delete;
    Sha256& operator=(const Sha256&) = delete;

    void append(std::span<const Byte> bytes);
    void append(std::string_view text);
    Digest finish();

private:
    struct State;
    std::unique_ptr<State> state_;
};

Digest sha256(std::string_view text);
Digest extend_digest(const Digest& previous, std::span<const Byte> bytes);

} // namespace wk
